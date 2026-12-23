r"""T11 Spark 扩量压测：受控放大 10x（SRS FR-01.2 / FR-02.2 支持的 --amplify 上限）A/B 压测与 mage-etl 资源峰值采样。

用法（宿主机、仓库根目录）：
    .\.venv\Scripts\python.exe etl\spark\run_t11_scale_benchmark.py

说明 / 红线：
  - 仅在容器内通过 `python -m etl.spark.spark_skew_benchmark --mode both --amplify 10` 顺序执行 Baseline / Optimized 两个独立子进程，
    每个子进程结束 spark.stop()，不开 Hive/Derby，不改任何 mem_limit，不重建 mage-etl；写 /tmp 临时 Parquet，不落主数仓；
  - 输出仅写 logs/t11_skew_benchmark_10x.json（不覆盖 T5 的 logs/t5_skew_benchmark.json / logs/spark_benchmark.json）；
  - 同步后台采样 docker stats，落盘 logs/t11_skew_resource_peak.json：
    校验等价性（exact_match / diff=0）、10x 锚点（item_cnt/price_sum/freight_sum/item_amount/delivered_item_amount）、
    mage-etl 峰值 < 85% 限额、6 容器 healthy 且 container_id 未变化、T5 证据文件未被改写。
"""
from __future__ import annotations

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
from decimal import Decimal
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[2]
_LOGS_DIR = _REPO_ROOT / "logs"
_AMPLIFY = 10
_BENCH_REL = "logs/t11_skew_benchmark_10x.json"
_OUT_REL = "logs/t11_skew_resource_peak.json"
_EXPECTED_LIMITS_GIB = {
    "pg-meta-source": 0.7,
    "mssql-source": 2.0,
    "mongo-source": 0.8,
    "mage-etl": 4.5,
    "ai-rca": 1.5,
    "web-dashboard": 0.5,
}
_T5_PROTECTED = ["logs/t5_skew_benchmark.json", "logs/spark_benchmark.json"]


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker_exe() -> str:
    found = shutil.which("docker")
    if found:
        return found
    for c in (
        Path(os.path.expandvars(r"C:\Users\admin\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe")),
        Path(r"C:\Program Files\Docker\Docker\resources\bin\docker.exe"),
    ):
        if c.exists():
            return str(c)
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
    return hashlib.sha256(path.read_bytes()).hexdigest()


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
            p = docker(["stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}"], timeout=25)
            if p.returncode != 0:
                return
            row: dict[str, Any] = {"ts": now_iso(), "containers": {}}
            for line in p.stdout.splitlines():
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


def main() -> int:
    errors: list[str] = []
    out_path = _LOGS_DIR / Path(_OUT_REL).name
    bench_host_path = _REPO_ROOT / _BENCH_REL
    if bench_host_path.exists():
        bench_host_path.unlink()

    # ---- snapshot before ----
    before: dict[str, Any] = {}
    for name in _EXPECTED_LIMITS_GIB:
        info = json.loads(docker(["inspect", name], timeout=15).stdout)[0]
        before[name] = {
            "container_id": (info.get("Id") or "")[:12],
            "mem_limit_bytes": int((info.get("HostConfig") or {}).get("Memory") or 0),
            "status": (info.get("State") or {}).get("Status"),
        }
    protected_before = {rel: sha256_file(_REPO_ROOT / rel) for rel in _T5_PROTECTED}

    command = (
        "cd /home/src && python -m etl.spark.spark_skew_benchmark "
        f"--mode both --amplify {_AMPLIFY} --output /home/src/{_BENCH_REL} --work-dir /tmp/t11_skew_benchmark"
    )
    sampler = Sampler(interval=0.5)
    results: dict[str, Any] = {
        "task": "T11",
        "title": "T11 Spark 扩量压测：受控放大 10x A/B（Baseline vs Optimized）与 mage-etl 资源峰值",
        "generated_at": now_iso(),
        "amplify": _AMPLIFY,
        "scope_note": "受控放大 10x：在内存中对 Olist 表结构脱敏仿真数据（seed=42）做受控复制放大，属于压测/倾斜调优口径，非真实业务数据统计",
        "command": command,
        "container_before": {n: {"container_id": v["container_id"], "mem_limit_bytes": v["mem_limit_bytes"]} for n, v in before.items()},
        "docker_stats": {"sampler_interval_sec": 0.5, "samples_count": 0, "samples": []},
        "benchmark": {},
        "containers": {},
        "verification": {},
        "errors": errors,
    }

    t0 = time.perf_counter()
    sampler.start()
    try:
        proc = docker(["exec", "mage-etl", "bash", "-lc", command], timeout=1200)
        rc = proc.returncode
        stdout_tail = "\n".join((proc.stdout or "").splitlines()[-25:])
        stderr_tail = "\n".join((proc.stderr or "").splitlines()[-25:])
    except subprocess.TimeoutExpired as exc:
        rc = -9
        stdout_tail = str(exc)[:800]
        stderr_tail = "timeout after 1200s"
    wall = round(time.perf_counter() - t0, 2)
    time.sleep(1.5)
    sampler.stop_event.set()
    sampler.join(timeout=30)

    results["exit_code"] = rc
    results["wall_sec"] = wall
    results["stdout_tail"] = stdout_tail
    results["stderr_tail"] = stderr_tail
    results["docker_stats"]["samples_count"] = len(sampler.samples)
    results["docker_stats"]["samples"] = sampler.samples
    results["docker_stats"]["sampler_errors"] = sampler.errors
    if rc != 0:
        errors.append(f"benchmark exit code {rc}: {stderr_tail[-300:]}")

    # ---- parse benchmark output ----
    bench: dict[str, Any] = {}
    summary: dict[str, Any] = {}
    if bench_host_path.exists():
        try:
            bench = json.loads(bench_host_path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            errors.append(f"parse benchmark json failed: {exc}")
    else:
        errors.append(f"benchmark output missing: {bench_host_path}")

    anchors = {}
    try:
        t5 = json.loads((_LOGS_DIR / "t5_skew_benchmark.json").read_text(encoding="utf-8"))
        anchors = t5.get("reference_anchors_1x") or {}
    except Exception as exc:  # noqa: BLE001
        errors.append(f"load t5 anchors failed: {exc}")

    expected = {}
    if anchors:
        expected = {
            "seller_cnt": int(anchors["seller_cnt"]),
            "item_cnt": int(anchors["item_cnt"]) * _AMPLIFY,
            "price_sum": f"{Decimal(anchors['price_sum']) * _AMPLIFY:.2f}",
            "freight_sum": f"{Decimal(anchors['freight_sum']) * _AMPLIFY:.2f}",
            "item_amount": f"{Decimal(anchors['item_amount']) * _AMPLIFY:.2f}",
            "delivered_item_amount": f"{Decimal(anchors['delivered_item_amount']) * _AMPLIFY:.2f}",
        }

    run = next((r for r in (bench.get("runs") or []) if r.get("amplify") == _AMPLIFY), None)
    totals_ok = False
    if run:
        eq = run.get("equivalence") or {}
        cmp_ = run.get("comparison") or {}
        base_worker = (run.get("scenarios") or {}).get("baseline") or {}
        opt_worker = (run.get("scenarios") or {}).get("optimized") or {}
        base_totals = ((base_worker.get("seller_summary") or {}).get("totals")) or {}
        opt_totals = ((opt_worker.get("seller_summary") or {}).get("totals")) or {}
        totals_ok = bool(expected) and all(str(base_totals.get(k)) == str(v) and str(opt_totals.get(k)) == str(v) for k, v in expected.items())
        summary = {
            "label": run.get("label"),
            "amplify": run.get("amplify"),
            "data_scope": run.get("data_scope"),
            "equivalence": {k: eq.get(k) for k in ("passed", "exact_match", "diff", "rows_compared", "mismatched_rows")},
            "baseline_totals": {k: base_totals.get(k) for k in ("seller_cnt", "item_cnt", "delivered_item_cnt", "price_sum", "freight_sum", "item_amount", "delivered_item_amount")},
            "optimized_totals": {k: opt_totals.get(k) for k in ("seller_cnt", "item_cnt", "delivered_item_cnt", "price_sum", "freight_sum", "item_amount", "delivered_item_amount")},
            "expected_totals_10x": expected,
            "comparison": {
                "pipeline_elapsed_sec": cmp_.get("pipeline_elapsed_sec"),
                "jobs_span_sec": cmp_.get("jobs_span_sec"),
                "task_duration_max_ms": cmp_.get("task_duration_max_ms"),
                "task_duration_skew_max_over_median": cmp_.get("task_duration_skew_max_over_median"),
                "partition_records_skew_max_over_median": cmp_.get("partition_records_skew_max_over_median"),
                "top_partition_records": cmp_.get("top_partition_records"),
                "shuffle_read_bytes": cmp_.get("shuffle_read_bytes"),
                "shuffle_write_bytes": cmp_.get("shuffle_write_bytes"),
                "shuffle_read_records": cmp_.get("shuffle_read_records"),
                "shuffle_write_records": cmp_.get("shuffle_write_records"),
                "spill_bytes": cmp_.get("spill_bytes"),
                "output_part_files": cmp_.get("output_part_files"),
                "most_skewed_stage": cmp_.get("most_skewed_stage"),
            },
            "scenario_timings": {
                "baseline": {k: (base_worker.get("timings") or {}).get(k) for k in ("pipeline_elapsed_sec",)},
                "optimized": {k: (opt_worker.get("timings") or {}).get(k) for k in ("pipeline_elapsed_sec",)},
            },
        }
    results["benchmark"] = {
        "exists": bool(bench),
        "generated_at": bench.get("generated_at"),
        "data_source_tag": bench.get("data_source_tag"),
        "data_source_note": bench.get("data_source_note"),
        "runs_count": len(bench.get("runs") or []),
        "environment": {k: (bench.get("environment") or {}).get(k) for k in ("spark_master", "spark_version", "driver_memory", "shuffle_partitions", "salt_buckets", "hive_enabled", "execution_model")},
        "summary": summary,
    }

    # ---- after snapshot + peaks ----
    peaks: dict[str, dict[str, Any]] = {n: {"peak_mem_mib": 0.0, "peak_cpu_pct": 0.0} for n in _EXPECTED_LIMITS_GIB}
    for s in sampler.samples:
        for n, m in s["containers"].items():
            peaks[n]["peak_mem_mib"] = max(peaks[n]["peak_mem_mib"], m["mem_mib"])
            peaks[n]["peak_cpu_pct"] = max(peaks[n]["peak_cpu_pct"], m["cpu_pct"])
    containers: dict[str, Any] = {}
    total_limit = 0
    total_peak_mib = 0.0
    for name, expected_gib in _EXPECTED_LIMITS_GIB.items():
        info = json.loads(docker(["inspect", name], timeout=15).stdout)[0]
        state = info.get("State") or {}
        health = (state.get("Health") or {}).get("Status")
        mem_limit = int((info.get("HostConfig") or {}).get("Memory") or 0)
        total_limit += mem_limit
        cid = (info.get("Id") or "")[:12]
        pk = peaks[name]
        pk_bytes = int(round(pk["peak_mem_mib"] * 1024 * 1024))
        total_peak_mib += pk["peak_mem_mib"]
        containers[name] = {
            "container_name": name,
            "container_id": cid,
            "container_id_unchanged": cid == before[name]["container_id"],
            "status": state.get("Status"),
            "health": health,
            "restart_count": state.get("RestartCount"),
            "mem_limit_bytes": mem_limit,
            "mem_limit_gib": round(mem_limit / (1024 ** 3), 4),
            "expected_mem_limit_gib": expected_gib,
            "mem_limit_unchanged": mem_limit == before[name]["mem_limit_bytes"],
            "peak_mem_mib": round(pk["peak_mem_mib"], 2),
            "peak_mem_bytes": pk_bytes,
            "peak_pct_of_limit": round(pk_bytes / mem_limit * 100.0, 2) if mem_limit else None,
            "peak_cpu_pct": round(pk["peak_cpu_pct"], 2),
        }
        if state.get("Status") != "running" or health != "healthy":
            errors.append(f"{name} not healthy after benchmark: {state.get('Status')}/{health}")
        if cid != before[name]["container_id"]:
            errors.append(f"{name} container id changed during benchmark")
        if round(mem_limit / (1024 ** 3), 3) != expected_gib:
            errors.append(f"{name} mem_limit changed: {mem_limit}")
        if name == "mage-etl" and (containers[name]["peak_pct_of_limit"] or 0) >= 85.0:
            errors.append(f"mage-etl peak {containers[name]['peak_pct_of_limit']}% >= 85% of limit")

    protected_after = {rel: sha256_file(_REPO_ROOT / rel) for rel in _T5_PROTECTED}
    protected_unchanged = protected_before == protected_after
    if not protected_unchanged:
        errors.append("T5 benchmark evidence file was overwritten")

    results["containers"] = containers
    results["stack_memory"] = {
        "mem_limit_total_bytes": total_limit,
        "mem_limit_total_gib": round(total_limit / (1024 ** 3), 4),
        "peak_mem_total_mib": round(total_peak_mib, 2),
        "peak_mem_total_gib": round(total_peak_mib / 1024.0, 3),
        "peak_mem_total_pct_of_10gib": round(total_peak_mib * 1024 * 1024 / total_limit * 100.0, 2) if total_limit else None,
    }
    eq_ok = bool(run) and bool((run.get("equivalence") or {}).get("passed")) and bool((run.get("equivalence") or {}).get("exact_match"))
    verification = {
        "exit_code_0": rc == 0,
        "benchmark_output_written": bench_host_path.exists(),
        "runs_count_1": len(bench.get("runs") or []) == 1,
        "equivalence_exact_match_diff_zero": eq_ok,
        "totals_match_10x_anchors": totals_ok,
        "all_six_healthy": all(c["status"] == "running" and c["health"] == "healthy" for c in containers.values()),
        "all_container_ids_unchanged": all(c["container_id_unchanged"] for c in containers.values()),
        "all_mem_limits_unchanged": all(c["mem_limit_unchanged"] for c in containers.values()),
        "stack_mem_limit_10gib": abs(total_limit - int(10.0 * 1024 ** 3)) <= 8,
        "mage_etl_peak_under_85pct": (containers["mage-etl"]["peak_pct_of_limit"] or 0) < 85.0,
        "all_peaks_under_85pct": all((c["peak_pct_of_limit"] or 0) < 85.0 for c in containers.values()),
        "t5_evidence_files_untouched": protected_unchanged,
        "no_errors": len(errors) == 0,
    }
    results["verification"] = verification
    results["finished_at"] = now_iso()
    out_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    print(json.dumps({
        "out": str(out_path),
        "exit_code": rc,
        "wall_sec": wall,
        "verification": verification,
        "comparison": (summary or {}).get("comparison"),
        "equivalence": (summary or {}).get("equivalence"),
        "baseline_totals": (summary or {}).get("baseline_totals"),
        "expected_totals_10x": expected,
        "peaks": {n: {k: c.get(k) for k in ("peak_mem_mib", "peak_pct_of_limit", "peak_cpu_pct", "health")} for n, c in containers.items()},
        "total_peak_mib": results["stack_memory"]["peak_mem_total_mib"],
        "samples_count": len(sampler.samples),
        "errors": errors,
    }, ensure_ascii=False, indent=2))
    return 0 if all(v is True for k, v in verification.items() if k != "no_errors") and not errors else 1


if __name__ == "__main__":
    sys.exit(main())