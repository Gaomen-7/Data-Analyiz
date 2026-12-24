#!/usr/bin/env python3
r"""OPT-REAL-1 宿主机编排器：容器内顺序执行 ETL → 独立质检 → 353 万行倾斜 A/B 压测，全程采集 docker stats 与零破坏校验。

用法（宿主机、仓库根目录）：
    .\.venv\Scripts\python.exe etl\opt_rees46\run_opt_rees46.py
    .\.venv\Scripts\python.exe etl\opt_rees46\run_opt_rees46.py --steps benchmark   # 跳过 ETL/质检，仅重跑压测

红线校验（任一不满足即 exit 1，并写入 verification）：
  * 6 容器全程 running+healthy、container_id 不变、mem_limit 不变（合计 10.0 GiB）、端口全部仅 127.0.0.1；
  * `mage-etl` 峰值内存 < 85%（< 3.825 GiB）且全栈所有容器峰值 < 85%；
  * P0 主线数仓 `warehouse_hdfs/{ods,dwd,dws,ads}` 文件集合与 SHA256 树指纹前后完全一致（2,165 个数据文件）；
  * PG 元数据基线不变：`gov_etl_runs=1313`、`gov_quality_results=1322`、`gov_rca_reports=5`；
  * P0 既有证据文件（T5/T11/T12）SHA256 不变；只写 `logs/opt_rees46_*.json`。
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Sequence

_REPO_ROOT = Path(__file__).resolve().parents[2]
_LOGS_DIR = _REPO_ROOT / "logs"
_OUT_REL = "logs/opt_rees46_resource_peak.json"
_OPT_ROOT_CONTAINER = "/data/hdfs_warehouse/_opt_rees46"
_OPT_ROOT_HOST = _REPO_ROOT / "warehouse_hdfs" / "_opt_rees46"
_INPUT_CONTAINER = "/home/src/data/external/2019-Dec.csv"

_EXPECTED_LIMITS_GIB = {
    "pg-meta-source": 0.7,
    "mssql-source": 2.0,
    "mongo-source": 0.8,
    "mage-etl": 4.5,
    "ai-rca": 1.5,
    "web-dashboard": 0.5,
}
_PG_BASELINE = {"gov_etl_runs": 1313, "gov_quality_results": 1322, "gov_rca_reports": 5}
_PROTECTED_RELS = (
    "logs/t5_skew_benchmark.json",
    "logs/spark_benchmark.json",
    "logs/t11_skew_benchmark_10x.json",
    "logs/t12_final_acceptance.json",
    "logs/t12_test_results.json",
    "logs/t12_verify_t11_rerun.json",
    "logs/t12_resource_peak.json",
)
_MAIN_WAREHOUSE_LAYERS = ("ods", "dwd", "dws", "ads")
_OPT_OUTPUT_RELS = {
    "etl": "logs/opt_rees46_etl_stats.json",
    "verify": "logs/opt_rees46_quality_report.json",
    "benchmark": "logs/opt_rees46_skew_benchmark.json",
}
_CMD_ETL = (
    f"cd /home/src && python -m etl.opt_rees46.rees46_etl --input {_INPUT_CONTAINER} "
    f"--root {_OPT_ROOT_CONTAINER} --stats-file /home/src/{_OPT_OUTPUT_RELS['etl']}"
)
_CMD_VERIFY = (
    f"cd /home/src && python -m etl.opt_rees46.verify_opt_rees46 --root {_OPT_ROOT_CONTAINER} "
    f"--out /home/src/{_OPT_OUTPUT_RELS['verify']}"
)
_CMD_BENCHMARK = (
    f"cd /home/src && python -m etl.opt_rees46.rees46_skew_benchmark --mode both --salt-buckets 16 "
    f"--root {_OPT_ROOT_CONTAINER} --output /home/src/{_OPT_OUTPUT_RELS['benchmark']} --work-dir /tmp/opt_rees46_bench"
)
_STEPS_ORDER = ("etl", "verify", "benchmark")


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker_exe() -> str:
    found = shutil.which("docker")
    if found:
        return found
    for candidate in (
        Path(os.path.expandvars(r"C:\Users\admin\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe")),
        Path(r"C:\Program Files\Docker\Docker\resources\bin\docker.exe"),
    ):
        if candidate.exists():
            return str(candidate)
    return "docker"


DOCKER = docker_exe()


def docker(args: list[str], timeout: float = 60.0) -> subprocess.CompletedProcess:
    return subprocess.run([DOCKER, *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


_MEM_RE = re.compile(r"([0-9.]+)\s*([KMGTP]?i?B)", re.IGNORECASE)
_MEM_MULT = {"B": 1 / 1024 ** 2, "KB": 1 / 1024, "KIB": 1 / 1024, "MB": 1.0, "MIB": 1.0, "GB": 1024.0, "GIB": 1024.0}


def parse_mem_to_mib(text: str) -> float:
    m = _MEM_RE.search(text or "")
    if not m:
        return 0.0
    return float(m.group(1)) * _MEM_MULT.get(m.group(2).upper(), 1.0)


def parse_pct(text: str) -> float:
    m = re.search(r"([0-9.]+)", text or "")
    return float(m.group(1)) if m else 0.0


def sha256_file(path: Path) -> str | None:
    if not path.exists():
        return None
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def warehouse_tree_fingerprint(root: Path) -> dict[str, Any]:
    """P0 主线数仓（`warehouse_hdfs/{ods,dwd,dws,ads}`）文件数 + SHA256 树指纹（不含 `_opt_rees46` / `_state`）。"""
    entries: list[str] = []
    total_bytes = 0
    files = 0
    for layer in _MAIN_WAREHOUSE_LAYERS:
        base = root / layer
        if not base.exists():
            continue
        for fp in sorted(p for p in base.rglob("*") if p.is_file() and p.name != "_SUCCESS"):
            rel = fp.relative_to(root).as_posix()
            digest = sha256_file(fp)
            entries.append(f"{rel}:{digest}")
            files += 1
            total_bytes += fp.stat().st_size
    tree = hashlib.sha256("\n".join(sorted(entries)).encode("utf-8")).hexdigest()
    return {"files": files, "bytes": total_bytes, "tree_sha256": tree}


def pg_counts() -> dict[str, int]:
    query = (
        "SELECT 'gov_etl_runs='||count(*) FROM gov_etl_runs "
        "UNION ALL SELECT 'gov_quality_results='||count(*) FROM gov_quality_results "
        "UNION ALL SELECT 'gov_rca_reports='||count(*) FROM gov_rca_reports;"
    )
    user = os.getenv("PG_USER", "dataops")
    db = os.getenv("PG_DB", "bigdata_gov")
    proc = docker(["exec", "pg-meta-source", "psql", "-U", user, "-d", db, "-t", "-A", "-c", query], timeout=20)
    out: dict[str, int] = {}
    for line in (proc.stdout or "").splitlines():
        if "=" in line:
            key, value = line.strip().split("=", 1)
            try:
                out[key] = int(value)
            except ValueError:
                continue
    return out


def container_snapshot() -> dict[str, Any]:
    snap: dict[str, Any] = {}
    for name in _EXPECTED_LIMITS_GIB:
        info = json.loads(docker(["inspect", name], timeout=15).stdout)[0]
        host_cfg = info.get("HostConfig") or {}
        state = info.get("State") or {}
        ports = (info.get("NetworkSettings") or {}).get("Ports") or {}
        bindings = [b for lst in ports.values() if lst for b in lst]
        snap[name] = {
            "container_id": (info.get("Id") or "")[:12],
            "mem_limit_bytes": int(host_cfg.get("Memory") or 0),
            "status": state.get("Status"),
            "health": (state.get("Health") or {}).get("Status"),
            "restart_count": state.get("RestartCount"),
            "ports_all_loopback": bool(bindings) and all((b.get("HostIp") == "127.0.0.1") for b in bindings),
            "port_bindings": sorted({f"{b.get('HostIp')}:{b.get('HostPort')}->{k}" for k, lst in ports.items() if lst for b in lst}),
        }
    return snap


class Sampler(threading.Thread):
    def __init__(self, interval: float = 0.5) -> None:
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.samples: list[dict[str, Any]] = []
        self.errors: list[str] = []

    def sample_once(self) -> None:
        try:
            proc = docker(["stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}"], timeout=25)
            if proc.returncode != 0:
                return
            row: dict[str, Any] = {"ts": now_iso(), "epoch": round(time.time(), 3), "containers": {}}
            for line in proc.stdout.splitlines():
                parts = line.strip().split("|")
                if len(parts) < 4:
                    continue
                name = parts[0].strip()
                if name not in _EXPECTED_LIMITS_GIB:
                    continue
                row["containers"][name] = {
                    "mem_mib": round(parse_mem_to_mib(parts[1].split("/")[0]), 2),
                    "mem_pct_reported": round(parse_pct(parts[2]), 2),
                    "cpu_pct": round(parse_pct(parts[3]), 2),
                }
            if row["containers"]:
                with self.lock:
                    self.samples.append(row)
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.errors.append(str(exc)[:200])

    def run(self) -> None:
        self.sample_once()
        while not self.stop_event.wait(self.interval):
            self.sample_once()
        self.sample_once()


def run_phase_container(step: str, command: str, timeout: float) -> dict[str, Any]:
    t0 = time.perf_counter()
    start_epoch = time.time()
    try:
        proc = docker(["exec", "mage-etl", "bash", "-lc", command], timeout=timeout)
        rc = proc.returncode
        stdout = proc.stdout or ""
        stderr = proc.stderr or ""
    except subprocess.TimeoutExpired as exc:
        rc = -9
        stdout = str(exc)[:800]
        stderr = f"timeout after {timeout}s"
    return {
        "step": step,
        "command": f"docker exec mage-etl bash -lc \"{command}\"",
        "exit_code": rc,
        "wall_sec": round(time.perf_counter() - t0, 2),
        "start_epoch": round(start_epoch, 3),
        "end_epoch": round(time.time(), 3),
        "stdout_tail": "\n".join(stdout.splitlines()[-30:]),
        "stderr_tail": "\n".join(stderr.splitlines()[-30:]),
    }


def _peaks_for_window(samples: Sequence[dict[str, Any]], start: float | None, end: float | None) -> dict[str, Any]:
    picked = [
        s for s in samples
        if (start is None or s["epoch"] >= start - 0.01) and (end is None or s["epoch"] <= end + 0.01)
    ]
    out: dict[str, Any] = {name: {"peak_mem_mib": 0.0, "peak_cpu_pct": 0.0} for name in _EXPECTED_LIMITS_GIB}
    for sample in picked:
        for name, metrics in sample["containers"].items():
            out[name]["peak_mem_mib"] = max(out[name]["peak_mem_mib"], metrics["mem_mib"])
            out[name]["peak_cpu_pct"] = max(out[name]["peak_cpu_pct"], metrics["cpu_pct"])
    return {"samples": len(picked), "peaks": out}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="OPT-REAL-1 编排器：ETL → 质检 → 353 万行倾斜 A/B 压测 + 资源/零破坏校验")
    parser.add_argument("--steps", default="etl,verify,benchmark", help="逗号分隔：etl,verify,benchmark（默认全部顺序执行）")
    parser.add_argument("--out", default=str(_LOGS_DIR / Path(_OUT_REL).name))
    args = parser.parse_args(argv)
    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    unknown = [s for s in steps if s not in _STEPS_ORDER]
    if unknown or not steps:
        raise SystemExit(f"非法 --steps: {args.steps!r}（可选 {','.join(_STEPS_ORDER)}）")

    errors: list[str] = []
    out_path = Path(args.out)

    # 清理本次将重写的 OPT 证据文件，确保校验读到的是本轮产物（绝不删 P0 文件）
    for step in steps:
        target = _REPO_ROOT / _OPT_OUTPUT_RELS[step]
        if target.exists():
            target.unlink()

    # ---- before snapshot ----
    before_containers = container_snapshot()
    before_warehouse = warehouse_tree_fingerprint(_REPO_ROOT / "warehouse_hdfs")
    before_pg = pg_counts()
    before_protected = {rel: sha256_file(_REPO_ROOT / rel) for rel in _PROTECTED_RELS}

    commands = {"etl": _CMD_ETL, "verify": _CMD_VERIFY, "benchmark": _CMD_BENCHMARK}
    timeouts = {"etl": 2400, "verify": 300, "benchmark": 2400}

    results: dict[str, Any] = {
        "task": "OPT-REAL-1",
        "title": "OPT-REAL-1 REES46 2019-Dec（3,533,286 行真实电商事件流）入湖清洗 + 独立质检 + 353 万行倾斜 A/B 压测 + 资源峰值",
        "generated_at": now_iso(),
        "steps_run": steps,
        "isolation_note": "仅操作 warehouse_hdfs/_opt_rees46 与 logs/opt_rees46_*.json；不触碰 P0 主线数仓、PG 元数据表、容器配置（未重建/未改 mem_limit/未改端口）",
        "phases": {},
        "docker_stats": {"sampler_interval_sec": 0.5, "samples_count": 0, "samples": [], "sampler_errors": []},
        "containers": {},
        "stack_memory": {},
        "etl": {},
        "quality": {},
        "benchmark": {},
        "protection": {},
        "verification": {},
        "errors": errors,
    }

    sampler = Sampler(interval=0.5)
    sampler.start()
    try:
        for step in steps:
            print(f"[OPT-REAL-1] running {step} ...", flush=True)
            phase = run_phase_container(step, commands[step], timeouts[step])
            results["phases"][step] = phase
            print(f"[OPT-REAL-1] {step}: exit={phase['exit_code']} wall={phase['wall_sec']}s", flush=True)
            if phase["exit_code"] != 0:
                errors.append(f"{step} exit code {phase['exit_code']}: {phase['stderr_tail'][-300:]}")
    finally:
        time.sleep(1.5)
        sampler.stop_event.set()
        sampler.join(timeout=30)

    results["docker_stats"]["samples_count"] = len(sampler.samples)
    results["docker_stats"]["samples"] = sampler.samples
    results["docker_stats"]["sampler_errors"] = sampler.errors

    # ---- 解析各阶段产物 ----
    etl_stats: dict[str, Any] = {}
    quality_report: dict[str, Any] = {}
    bench: dict[str, Any] = {}
    for step, store in (("etl", etl_stats), ("verify", quality_report), ("benchmark", bench)):
        path = _REPO_ROOT / _OPT_OUTPUT_RELS[step]
        if path.exists():
            try:
                store.update(json.loads(path.read_text(encoding="utf-8")))
            except Exception as exc:  # noqa: BLE001
                errors.append(f"parse {path.name} failed: {exc}")
        elif step in steps:
            errors.append(f"missing output {path}")

    if etl_stats:
        results["etl"] = {
            "passed": etl_stats.get("passed"),
            "source_file": etl_stats.get("source_file"),
            "timings_sec": etl_stats.get("timings_sec"),
            "conservation": etl_stats.get("conservation"),
            "gmv_reconciliation": etl_stats.get("gmv_reconciliation"),
            "quality_checks": etl_stats.get("quality_checks"),
            "tables": {k: {"rows": v.get("rows"), "parquet_files": v.get("parquet_files"), "partitions": v.get("partitions"), "size_bytes": v.get("size_bytes")} for k, v in (etl_stats.get("tables") or {}).items()},
            "metrics_summary": {
                "ods": {k: etl_stats["metrics"]["ods"].get(k) for k in ("rows", "event_counts", "brand_missing", "category_missing", "session_missing", "price_negative", "price_zero", "negative_by_event", "purchase_positive_gmv_cents")},
                "dwd": {k: etl_stats["metrics"]["dwd"].get(k) for k in ("rows", "event_counts", "brand_missing", "category_missing", "session_missing", "brand_keys_count", "purchase_positive_gmv_cents")},
                "quarantine": {k: etl_stats["metrics"]["quarantine"].get(k) for k in ("rows", "reason_counts", "event_counts", "price_negative")},
                "dws": {k: etl_stats["metrics"]["dws"].get(k) for k in ("rows", "brand_keys_count", "total_events_sum", "purchase_gmv_cents")},
                "ads": {k: etl_stats["metrics"]["ads"].get(k) for k in ("rows", "valid_events_sum", "raw_events_sum", "quarantined_sum", "purchase_cnt_sum", "positive_purchase_gmv_cents")},
            },
        }
    if quality_report:
        results["quality"] = {
            "passed": quality_report.get("passed"),
            "summary": quality_report.get("summary"),
            "gmv_reconciliation": quality_report.get("gmv_reconciliation"),
            "metrics_summary": quality_report.get("metrics_summary"),
            "failed_checks": [c for c in (quality_report.get("checks") or []) if not c.get("passed")],
        }
    if bench:
        run = (bench.get("runs") or [{}])[0]
        eq = run.get("equivalence") or {}
        cmp_ = run.get("comparison") or {}
        scenarios_brief = {}
        for scenario, worker in (run.get("scenarios") or {}).items():
            metrics = worker.get("spark_metrics") or {}
            scenarios_brief[scenario] = {
                "timings": worker.get("timings"),
                "output_part_files": worker.get("output_part_files"),
                "brand_summary": worker.get("brand_summary"),
                "anchor_check_passed": (worker.get("anchor_check") or {}).get("passed"),
                "spark_metrics_totals": metrics.get("totals"),
                "slowest_stage": {k: (metrics.get("slowest_stage") or {}).get(k) for k in ("stage_id", "name", "num_tasks", "stage_duration_sec", "stage_exec_sec", "task_duration_ms", "records_basis", "records")},
                "most_skewed_stage": {k: (metrics.get("most_skewed_stage") or {}).get(k) for k in ("stage_id", "name", "num_tasks", "stage_duration_sec", "stage_exec_sec", "task_duration_ms", "records_basis", "records", "top_partitions", "shuffle_read_bytes", "shuffle_write_bytes")},
                "physical_plan_operators": (worker.get("physical_plan") or {}).get("operator_counts"),
            }
        results["benchmark"] = {
            "passed": bench.get("passed"),
            "headline": bench.get("headline"),
            "equivalence": {k: eq.get(k) for k in ("passed", "exact_match", "diff_zero", "rows_compared", "mismatched_rows", "diff", "totals_baseline", "totals_optimized", "anchor_check_baseline", "anchor_check_optimized")},
            "comparison": {k: cmp_.get(k) for k in ("pipeline_elapsed_sec", "jobs_span_sec", "skewed_stage_task_duration_ms", "skewed_stage_source", "partition_records_basis", "task_duration_max_ms", "task_duration_skew_max_over_median", "partition_records_skew_max_over_median", "top_partition_records", "top1_partition_share_pct", "shuffle_read_bytes", "shuffle_write_bytes", "shuffle_read_records", "shuffle_write_records", "spill_bytes", "output_part_files", "physical_plan_operators")},
            "scenarios": scenarios_brief,
            "environment": bench.get("environment"),
            "reference_anchors": bench.get("reference_anchors"),
        }

    # ---- after snapshot + peaks ----
    after_containers = container_snapshot()
    after_warehouse = warehouse_tree_fingerprint(_REPO_ROOT / "warehouse_hdfs")
    after_pg = pg_counts()
    after_protected = {rel: sha256_file(_REPO_ROOT / rel) for rel in _PROTECTED_RELS}

    overall = _peaks_for_window(sampler.samples, None, None)["peaks"]
    containers: dict[str, Any] = {}
    total_limit = 0
    total_peak_mib = 0.0
    for name, expected_gib in _EXPECTED_LIMITS_GIB.items():
        before, after = before_containers[name], after_containers[name]
        mem_limit = after["mem_limit_bytes"]
        total_limit += mem_limit
        pk = overall[name]
        pk_bytes = int(round(pk["peak_mem_mib"] * 1024 * 1024))
        total_peak_mib += pk["peak_mem_mib"]
        containers[name] = {
            "container_name": name,
            "container_id": after["container_id"],
            "container_id_unchanged": after["container_id"] == before["container_id"],
            "status": after["status"],
            "health": after["health"],
            "restart_count": after["restart_count"],
            "mem_limit_bytes": mem_limit,
            "mem_limit_gib": round(mem_limit / (1024 ** 3), 4),
            "expected_mem_limit_gib": expected_gib,
            "mem_limit_unchanged": mem_limit == before["mem_limit_bytes"],
            "ports_all_loopback": after["ports_all_loopback"],
            "port_bindings": after["port_bindings"],
            "peak_mem_mib": round(pk["peak_mem_mib"], 2),
            "peak_mem_bytes": pk_bytes,
            "peak_pct_of_limit": round(pk_bytes / mem_limit * 100.0, 2) if mem_limit else None,
            "peak_cpu_pct": round(pk["peak_cpu_pct"], 2),
        }
        if after["status"] != "running" or after["health"] != "healthy":
            errors.append(f"{name} not healthy after OPT run: {after['status']}/{after['health']}")
        if after["container_id"] != before["container_id"]:
            errors.append(f"{name} container id changed during OPT run")
        if round(mem_limit / (1024 ** 3), 3) != expected_gib:
            errors.append(f"{name} mem_limit changed: {mem_limit}")
        if not after["ports_all_loopback"]:
            errors.append(f"{name} ports not bound to 127.0.0.1 only: {after['port_bindings']}")

    phase_peaks: dict[str, Any] = {}
    for step, phase in results["phases"].items():
        window = _peaks_for_window(sampler.samples, phase.get("start_epoch"), phase.get("end_epoch"))
        mage_peak = window["peaks"]["mage-etl"]["peak_mem_mib"]
        phase_peaks[step] = {
            "samples": window["samples"],
            "mage_etl_peak_mem_mib": round(mage_peak, 2),
            "mage_etl_peak_pct_of_limit": round(mage_peak * 1024 * 1024 / (4.5 * 1024 ** 3) * 100.0, 2),
            "all_peaks_mib": {n: round(p["peak_mem_mib"], 2) for n, p in window["peaks"].items()},
        }

    results["containers"] = containers
    results["phase_peaks"] = phase_peaks
    results["stack_memory"] = {
        "mem_limit_total_bytes": total_limit,
        "mem_limit_total_gib": round(total_limit / (1024 ** 3), 4),
        "peak_mem_total_mib": round(total_peak_mib, 2),
        "peak_mem_total_gib": round(total_peak_mib / 1024.0, 3),
        "peak_mem_total_pct_of_10gib": round(total_peak_mib * 1024 * 1024 / total_limit * 100.0, 2) if total_limit else None,
    }
    protected_after_map = {
        rel: {"before": before_protected[rel], "after": after_protected[rel], "unchanged": before_protected[rel] == after_protected[rel] and before_protected[rel] is not None}
        for rel in _PROTECTED_RELS
    }
    warehouse_unchanged = before_warehouse == after_warehouse
    pg_unchanged = before_pg == after_pg == _PG_BASELINE
    results["protection"] = {
        "main_warehouse": {
            "scope": "warehouse_hdfs/{ods,dwd,dws,ads}（不含 _opt_rees46 / _state）",
            "before": before_warehouse,
            "after": after_warehouse,
            "unchanged": warehouse_unchanged,
        },
        "pg_counts_before": before_pg,
        "pg_counts_after": after_pg,
        "pg_baseline": _PG_BASELINE,
        "pg_unchanged": pg_unchanged,
        "protected_evidence": protected_after_map,
        "protected_evidence_unchanged": all(v["unchanged"] for v in protected_after_map.values()),
        "opt_only_outputs": sorted(_OPT_OUTPUT_RELS.values()) + ["logs/opt_rees46_resource_peak.json"],
    }
    if not warehouse_unchanged:
        errors.append(f"P0 main warehouse changed: before={before_warehouse} after={after_warehouse}")
    if not pg_unchanged:
        errors.append(f"PG baseline counts changed: before={before_pg} after={after_pg}")
    if not results["protection"]["protected_evidence_unchanged"]:
        errors.append("P0 protected evidence file changed")

    def _phase_ok(step: str) -> bool:
        phase = results["phases"].get(step)
        return bool(phase and phase.get("exit_code") == 0)

    etl_ok = bool(etl_stats.get("passed")) if "etl" in steps else bool(etl_stats.get("passed", True))
    quality_ok = bool(quality_report.get("passed")) if "verify" in steps else bool(quality_report.get("passed", True))
    bench_ok = bool(bench.get("passed")) if "benchmark" in steps else bool(bench.get("passed", True))
    eq = ((bench.get("runs") or [{}])[0].get("equivalence") or {})
    anchors_ok = bool((eq.get("anchor_check_baseline") or {}).get("passed")) and bool((eq.get("anchor_check_optimized") or {}).get("passed"))

    verification = {
        "phase_exit_codes_zero": all(_phase_ok(s) for s in steps),
        "etl_stats_written": (_REPO_ROOT / _OPT_OUTPUT_RELS["etl"]).exists(),
        "etl_passed": etl_ok,
        "quality_report_written": (_REPO_ROOT / _OPT_OUTPUT_RELS["verify"]).exists(),
        "quality_gate_passed": quality_ok,
        "benchmark_written": (_REPO_ROOT / _OPT_OUTPUT_RELS["benchmark"]).exists(),
        "benchmark_passed": bench_ok,
        "equivalence_exact_match_diff_zero": bool(eq.get("passed")) and bool(eq.get("exact_match")) and bool(eq.get("diff_zero")),
        "benchmark_anchors_passed": anchors_ok,
        "all_six_healthy": all(c["status"] == "running" and c["health"] == "healthy" for c in containers.values()),
        "all_container_ids_unchanged": all(c["container_id_unchanged"] for c in containers.values()),
        "all_mem_limits_unchanged": all(c["mem_limit_unchanged"] for c in containers.values()),
        "all_ports_loopback_127": all(c["ports_all_loopback"] for c in containers.values()),
        "stack_mem_limit_10gib": abs(total_limit - int(10.0 * 1024 ** 3)) <= 8,
        "mage_etl_peak_under_85pct": (containers["mage-etl"]["peak_pct_of_limit"] or 0) < 85.0,
        "all_peaks_under_85pct": all((c["peak_pct_of_limit"] or 0) < 85.0 for c in containers.values()),
        "main_warehouse_unchanged": warehouse_unchanged,
        "pg_baseline_unchanged": pg_unchanged,
        "protected_evidence_unchanged": results["protection"]["protected_evidence_unchanged"],
        "no_errors": len(errors) == 0,
    }
    results["verification"] = verification
    results["passed"] = all(verification.values())
    results["finished_at"] = now_iso()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        json.dumps(
            {
                "out": str(out_path),
                "passed": results["passed"],
                "phases": {k: {"exit_code": v["exit_code"], "wall_sec": v["wall_sec"]} for k, v in results["phases"].items()},
                "phase_peaks": phase_peaks,
                "verification": verification,
                "headline": results["benchmark"].get("headline"),
                "etl_conservation": results["etl"].get("conservation"),
                "gmv": (results["etl"].get("gmv_reconciliation") or {}).get("layers"),
                "main_warehouse": results["protection"]["main_warehouse"],
                "pg_counts_after": after_pg,
                "errors": errors,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if results["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())