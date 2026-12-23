r"""T11 扩量并发压测 + 全栈 6 容器 docker stats 峰值证据脚本（宿主机执行）。

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t11_resource.py
    # 可选：--base-url http://localhost:8080 --out logs\t11_resource_peak.json --concurrency 8 --per-worker 36

流程：
  1) 可选 `docker restart ai-rca` 清理测试页缓存并等待 healthy（容器 ID 不变，不重建容器）；
  2) 后台线程约每 0.5s 采样 `docker stats --no-stream`，窗口覆盖 8 并发 × 36 轮混合负载
     （overview / analyze force_fallback / analyze 默认降级 / 静态首页 / /api/health），共 288 请求；
  3) 统计各类型延迟 min/avg/p50/p90/p95/p99/max、状态码分布、吞吐；
  4) 汇总 6 容器峰值内存与 CPU、占限额比例、全栈预算（10.0 GiB）核算、基础 4 容器未重建校验；
  5) 清理 `run_id LIKE 't11-%'` 的 DRILL 压测记录，确认 PROD 基线与 gov_etl_runs / gov_quality_results 零污染。
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as _dt
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
_LOGS_DIR = _REPO_ROOT / "logs"

CONTAINERS_EXPECTED_GIB = {
    "pg-meta-source": 0.7,
    "mssql-source": 2.0,
    "mongo-source": 0.8,
    "mage-etl": 4.5,
    "ai-rca": 1.5,
    "web-dashboard": 0.5,
}
INFRA_FOUR = ["pg-meta-source", "mssql-source", "mongo-source", "mage-etl"]
STACK_BUDGET_GIB = 10.0
PEAK_LIMIT_RATIO = 0.85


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


def docker(args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess:
    return subprocess.run([DOCKER, *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


def docker_inspect(name: str) -> dict[str, Any]:
    p = docker(["inspect", name], timeout=15)
    if p.returncode != 0:
        raise RuntimeError(f"docker inspect {name} failed: {p.stderr.strip()}")
    return json.loads(p.stdout)[0]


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


class Sampler(threading.Thread):
    def __init__(self, interval: float = 0.5) -> None:
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.samples: list[dict[str, Any]] = []
        self.errors: list[str] = []

    def sample_once(self, force: bool = False) -> None:
        try:
            p = docker(["stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}"], timeout=25)
            if p.returncode != 0:
                if force:
                    with self.lock:
                        self.errors.append(p.stderr.strip()[:200])
                return
            row: dict[str, Any] = {"ts": now_iso(), "containers": {}}
            for line in p.stdout.splitlines():
                parts = line.strip().split("|")
                if len(parts) < 4:
                    continue
                name = parts[0].strip()
                row["containers"][name] = {
                    "mem_mib": round(parse_mem_to_mib(parts[1].split("/")[0]), 2),
                    "mem_pct_reported": round(parse_pct(parts[2]), 2),
                    "cpu_pct": round(parse_pct(parts[3]), 2),
                }
            with self.lock:
                self.samples.append(row)
        except Exception as exc:  # noqa: BLE001
            if force:
                with self.lock:
                    self.errors.append(str(exc)[:200])

    def run(self) -> None:
        self.sample_once(force=True)
        while not self.stop_event.wait(self.interval):
            self.sample_once()
        self.sample_once(force=True)


def http_call(base: str, path: str, method: str = "GET", body: dict | None = None, headers: dict[str, str] | None = None, timeout: float = 45.0) -> tuple[int, float, str]:
    url = base.rstrip("/") + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Accept", "application/json")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = resp.read()
            return resp.status, (time.perf_counter() - t0) * 1000.0, payload[:160].decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, (time.perf_counter() - t0) * 1000.0, exc.read()[:160].decode("utf-8", errors="replace")


def percentile(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round(q * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def stat_block(latencies: list[float]) -> dict[str, Any]:
    if not latencies:
        return {}
    s = sorted(latencies)
    return {
        "count": len(s),
        "min_ms": round(s[0], 2),
        "avg_ms": round(statistics.mean(s), 2),
        "p50_ms": round(percentile(s, 0.50), 2),
        "p90_ms": round(percentile(s, 0.90), 2),
        "p95_ms": round(percentile(s, 0.95), 2),
        "p99_ms": round(percentile(s, 0.99), 2),
        "max_ms": round(s[-1], 2),
    }


def psql_scalar(sql: str) -> str:
    p = docker(["exec", "pg-meta-source", "psql", "-U", "dataops", "-d", "bigdata_gov", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", sql], timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def wait_health(base: str, timeout_sec: float = 90.0) -> bool:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            st, _, body = http_call(base, "/api/health", timeout=5)
            if st == 200 and '"status":"ok"' in body.replace(" ", ""):
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1.0)
    return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("WEB_BASE_URL", "http://localhost:8080"))
    parser.add_argument("--out", default=str(_LOGS_DIR / "t11_resource_peak.json"))
    parser.add_argument("--t10-evidence", default=str(_LOGS_DIR / "t10_resource_peak.json"))
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--per-worker", type=int, default=36)
    parser.add_argument("--skip-restart", action="store_true")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    run_tag = f"t11-load-{_dt.datetime.now().strftime('%Y%m%d%H%M%S')}"
    errors: list[str] = []

    evidence: dict[str, Any] = {
        "task": "T11",
        "title": "T11 扩量并发压测（8 并发 × 36 轮 = 288 请求）与全栈 6 容器 docker stats 峰值证据",
        "generated_at": now_iso(),
        "environment": {
            "host_os": "Windows / PowerShell 7.6.4",
            "sampler_method": "后台线程约每 0.5s 执行 `docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}'`；采样窗口覆盖 8 并发经 Nginx 反代的混合 HTTP 压测及窗口尾部等待；峰值占限额比 = peak_bytes / mem_limit_bytes",
            "web_base_url": base,
            "ai_rca_restarted_before_sampling": False,
        },
        "http_load": {},
        "docker_stats": {},
        "containers": {},
        "stack_memory": {},
        "db_cleanup": {},
        "verification": {},
        "errors": errors,
    }

    # ---- optional restart ai-rca (same container, cleans page cache; ID unchanged) ----
    if not args.skip_restart:
        t0 = time.perf_counter()
        p = docker(["restart", "ai-rca"], timeout=90)
        ok = p.returncode == 0 and wait_health(base, timeout_sec=90.0)
        evidence["environment"]["ai_rca_restarted_before_sampling"] = bool(ok)
        evidence["environment"]["ai_rca_restart_wall_sec"] = round(time.perf_counter() - t0, 2)
        if not ok:
            errors.append(f"ai-rca restart/health wait failed: rc={p.returncode} {p.stderr.strip()[:160]}")

    # ---- baseline ids for unchanged checks ----
    t10_containers: dict[str, Any] = {}
    try:
        t10 = json.loads(Path(args.t10_evidence).read_text(encoding="utf-8"))
        t10_containers = dict(t10.get("containers") or {})
    except Exception as exc:  # noqa: BLE001
        errors.append(f"load t10 evidence failed: {exc}")

    # ---- workload: 8 concurrent × 36 rounds mixed ----
    plan: list[tuple[str, str, str, dict | None, dict | None, str]] = []
    anomaly_dts = ["2026-11-24", "2026-12-05", "2026-12-17"]
    for wi in range(args.concurrency):
        for i in range(args.per_worker):
            kind = i % 6
            if kind in (0, 3):
                plan.append(("overview", "/api/dashboard/overview?dt=2026-12-21", "GET", None, None, "overview"))
            elif kind == 1:
                dt = anomaly_dts[(wi + i) % len(anomaly_dts)]
                plan.append(("analyze_drill", "/api/rca/analyze", "POST",
                             {"table": "dwd_order_wide", "dt": dt, "force_fallback": True},
                             {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-analyze-w{wi}-{i}"}, "analyze_drill_force_fallback"))
            elif kind == 4:
                plan.append(("analyze_default", "/api/rca/analyze", "POST",
                             {"table": "dwd_order_wide", "dt": "2026-10-26", "force_fallback": False},
                             {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-analyze-default-w{wi}-{i}"}, "analyze_default_fallback"))
            elif kind == 2:
                plan.append(("static_index", "/", "GET", None, None, "static_index"))
            else:
                plan.append(("api_health", "/api/health", "GET", None, None, "api_health"))

    sampler = Sampler(interval=0.5)
    results: list[dict[str, Any]] = []
    load_started = now_iso()
    t_load = time.perf_counter()
    sampler.start()

    def run_one(item: tuple[str, str, str, dict | None, dict | None, str]) -> dict[str, Any]:
        _, path, method, body, headers, bucket = item
        status, ms, snippet = http_call(base, path, method=method, body=body, headers=headers)
        return {"kind": bucket, "status": status, "ms": ms, "snippet": snippet[:80]}

    with cf.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        for r in pool.map(run_one, plan):
            results.append(r)
    load_elapsed_ms = (time.perf_counter() - t_load) * 1000.0
    time.sleep(2.5)
    sampler.stop_event.set()
    sampler.join(timeout=30)

    buckets: dict[str, list[dict[str, Any]]] = {}
    for r in results:
        buckets.setdefault(r["kind"], []).append(r)
    status_counts: dict[str, int] = {}
    for r in results:
        status_counts[str(r["status"])] = status_counts.get(str(r["status"]), 0) + 1
    elapsed_sec = load_elapsed_ms / 1000.0
    http_load = {
        "started_at": load_started,
        "finished_at": now_iso(),
        "elapsed_ms": round(load_elapsed_ms, 1),
        "elapsed_sec": round(elapsed_sec, 2),
        "concurrency": args.concurrency,
        "per_worker": args.per_worker,
        "requests_total": len(results),
        "throughput_rps": round(len(results) / elapsed_sec, 2) if elapsed_sec > 0 else None,
        "status_counts": status_counts,
        "all_200": all(r["status"] == 200 for r in results),
        "workers_plan": f"{args.concurrency} 并发 × {args.per_worker} 轮，每轮 6 类混合：overview×2 / analyze force_fallback / analyze 默认降级 / 静态首页 / /api/health",
        "run_id_prefix": run_tag,
        "overall": stat_block([r["ms"] for r in results]),
        "by_kind": {k: {"status_200": sum(1 for x in v if x["status"] == 200), **stat_block([x["ms"] for x in v])} for k, v in sorted(buckets.items())},
    }
    evidence["http_load"] = http_load
    if not http_load["all_200"]:
        errors.append(f"http load non-200: {status_counts}")

    # ---- docker stats aggregation ----
    samples = sampler.samples
    peaks: dict[str, dict[str, Any]] = {name: {"peak_mem_mib": 0.0, "peak_mem_bytes": 0, "peak_cpu_pct": 0.0, "samples": 0} for name in CONTAINERS_EXPECTED_GIB}
    for s in samples:
        for name, m in s["containers"].items():
            if name not in peaks:
                continue
            p = peaks[name]
            p["samples"] += 1
            p["peak_mem_mib"] = max(p["peak_mem_mib"], m["mem_mib"])
            p["peak_cpu_pct"] = max(p["peak_cpu_pct"], m["cpu_pct"])

    # ---- inspect all 6 containers after workload ----
    total_limit = 0
    total_peak_mib = 0.0
    containers: dict[str, Any] = {}
    for name, expected_gib in CONTAINERS_EXPECTED_GIB.items():
        try:
            info = docker_inspect(name)
            state = info.get("State") or {}
            health = (state.get("Health") or {}).get("Status")
            mem_limit = int((info.get("HostConfig") or {}).get("Memory") or 0)
            total_limit += mem_limit
            pk = peaks[name]
            pk["peak_mem_bytes"] = int(round(pk["peak_mem_mib"] * 1024 * 1024))
            pk["peak_pct_of_limit"] = round(pk["peak_mem_bytes"] / mem_limit * 100.0, 2) if mem_limit else None
            total_peak_mib += pk["peak_mem_mib"]
            prev = t10_containers.get(name) or {}
            prev_id = str(prev.get("container_id") or "")[:12]
            cid = (info.get("Id") or "")[:12]
            entry = {
                "container_name": name,
                "container_id": cid,
                "t10_container_id": prev_id or None,
                "image": (info.get("Config") or {}).get("Image"),
                "status": state.get("Status"),
                "health": health,
                "restart_count": state.get("RestartCount"),
                "created": info.get("Created"),
                "started_at": state.get("StartedAt"),
                "mem_limit_bytes": mem_limit,
                "mem_limit_gib": round(mem_limit / (1024 ** 3), 4),
                "expected_mem_limit_gib": expected_gib,
                "mem_limit_unchanged_since_t10": (not prev) or int(prev.get("mem_limit_bytes") or 0) == mem_limit,
                "container_id_unchanged_since_t10": cid == prev_id if prev_id else None,
                **pk,
            }
            containers[name] = entry
            if state.get("Status") != "running" or health != "healthy":
                errors.append(f"{name} not healthy: status={state.get('Status')} health={health}")
            if round(mem_limit / (1024 ** 3), 3) != expected_gib:
                errors.append(f"{name} mem_limit mismatch: {mem_limit} bytes != {expected_gib} GiB")
            if pk["peak_pct_of_limit"] is None or pk["peak_pct_of_limit"] >= PEAK_LIMIT_RATIO * 100:
                errors.append(f"{name} peak mem ratio too high: {pk['peak_pct_of_limit']}%")
            if name in INFRA_FOUR and prev_id and cid != prev_id:
                errors.append(f"infra container {name} was rebuilt in T11 (id {prev_id} -> {cid})")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"inspect {name} failed: {exc}")
            containers[name] = {"container_name": name, "error": str(exc)}

    budget_bytes = int(STACK_BUDGET_GIB * 1024 ** 3)
    stack = {
        "mem_limit_total_bytes": total_limit,
        "mem_limit_total_gib": round(total_limit / (1024 ** 3), 4),
        "budget_gib": STACK_BUDGET_GIB,
        "within_budget_bytes_diff": total_limit - budget_bytes,
        "stack_budget_ok": abs(total_limit - budget_bytes) <= 8,
        "breakdown_gib": {n: c.get("mem_limit_gib") for n, c in containers.items()},
        "peak_mem_total_mib": round(total_peak_mib, 2),
        "peak_mem_total_gib": round(total_peak_mib / 1024.0, 3),
        "peak_mem_total_pct_of_10gib": round(total_peak_mib * 1024 * 1024 / budget_bytes * 100.0, 2),
        "all_peaks_under_85pct_of_limit": all((c.get("peak_pct_of_limit") or 0) < 85.0 for c in containers.values() if "error" not in c),
        "all_six_healthy": all(c.get("status") == "running" and c.get("health") == "healthy" for c in containers.values()),
        "infra_four_unchanged_since_t10": all((containers.get(n) or {}).get("container_id_unchanged_since_t10") is not False for n in INFRA_FOUR),
        "all_mem_limits_unchanged_since_t10": all((containers.get(n) or {}).get("mem_limit_unchanged_since_t10") is not False for n in CONTAINERS_EXPECTED_GIB),
    }
    if not stack["stack_budget_ok"]:
        errors.append(f"stack mem limit != 10.0 GiB: {total_limit} bytes")
    evidence["containers"] = containers
    evidence["stack_memory"] = stack
    evidence["docker_stats"] = {
        "sampler_interval_sec": 0.5,
        "samples_count": len(samples),
        "sampler_errors": sampler.errors,
        "samples": [
            {"ts": s["ts"], **{n: m["mem_mib"] for n, m in s["containers"].items() if n in CONTAINERS_EXPECTED_GIB}}
            for s in samples
        ],
    }

    # ---- DB cleanup of t11-* drill rows ----
    try:
        prod_before = int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0)
        etl_before = int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0)
        qual_before = int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0)
        load_rows = int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't11-%'") or 0)
        deleted_out = psql_scalar("DELETE FROM gov_rca_reports WHERE run_id LIKE 't11-%' RETURNING report_id")
        deleted = len([x for x in deleted_out.splitlines() if x.strip()])
        remaining = int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't11-%'") or 0)
        prod_after = int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0)
        etl_after = int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0)
        qual_after = int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0)
        evidence["db_cleanup"] = {
            "load_drill_rows_created": load_rows,
            "deleted_rows": deleted,
            "remaining_t11_rows": remaining,
            "prod_rows_before": prod_before,
            "prod_rows_after": prod_after,
            "gov_etl_runs_unchanged": etl_before == etl_after,
            "gov_quality_results_unchanged": qual_before == qual_after,
            "prod_baseline_preserved": prod_before == prod_after == 2 and remaining == 0 and etl_before == etl_after and qual_before == qual_after,
        }
        if not evidence["db_cleanup"]["prod_baseline_preserved"]:
            errors.append(f"db cleanup issue: remaining={remaining} prod {prod_before}->{prod_after} etl {etl_before}->{etl_after} qual {qual_before}->{qual_after}")
    except Exception as exc:  # noqa: BLE001
        errors.append(f"db cleanup failed: {exc}")

    verification = {
        "all_six_healthy": stack["all_six_healthy"],
        "stack_mem_limit_10gib": stack["stack_budget_ok"],
        "all_mem_limits_unchanged_since_t10": stack["all_mem_limits_unchanged_since_t10"],
        "infra_four_containers_unchanged_since_t10": stack["infra_four_unchanged_since_t10"],
        "all_peaks_under_85pct_of_limit": stack["all_peaks_under_85pct_of_limit"],
        "http_load_all_200": http_load["all_200"],
        "http_requests_ge_256": len(results) >= 256,
        "sampler_samples_sufficient": len(samples) >= 5,
        "no_docker_stats_errors": len(sampler.errors) == 0,
        "prod_baseline_preserved": bool((evidence.get("db_cleanup") or {}).get("prod_baseline_preserved")),
        "no_errors": len(errors) == 0,
    }
    evidence["verification"] = verification
    evidence["finished_at"] = now_iso()
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({
        "out": str(out_path),
        "verification": verification,
        "stack": {k: stack[k] for k in ("mem_limit_total_bytes", "mem_limit_total_gib", "peak_mem_total_mib", "peak_mem_total_gib", "peak_mem_total_pct_of_10gib", "all_six_healthy")},
        "http_load": {k: http_load[k] for k in ("elapsed_sec", "requests_total", "throughput_rps", "status_counts", "all_200", "overall", "by_kind")},
        "peaks": {n: {k: c.get(k) for k in ("peak_mem_mib", "peak_pct_of_limit", "peak_cpu_pct", "container_id_unchanged_since_t10")} for n, c in containers.items()},
        "db_cleanup": evidence.get("db_cleanup"),
        "errors": errors,
    }, ensure_ascii=False, indent=2))
    return 0 if all(v is True for k, v in verification.items() if k != "no_docker_stats_errors") and not errors else 1


if __name__ == "__main__":
    sys.exit(main())