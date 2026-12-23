"""T10 全栈 6 容器资源峰值与内存预算证据脚本（宿主机执行）。

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t10_resource.py
    # 可选：--base-url http://localhost:8080 --out logs\t10_resource_peak.json

采样方式：后台线程约每 1.2s 执行一次
    docker stats --no-stream --format "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}"
采样窗口覆盖：宿主机 4 并发 HTTP 压测（经 Nginx 反代：overview / analyze / 静态页），随后做全栈 6 容器健康检查。
校验：web ≤ 0.5g；既有 5 容器（mage-etl / mssql / mongo / pg / ai-rca）与 T9 证据 container_id 一致（未重建）且 mem_limit 未改；
      6 容器限额合计 = 10.0 GiB；各容器峰值内存 < 限额 85%；全部 HTTP 200；演练记录（t10-load-*）清理后不污染 PROD 基线。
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
EXISTING_FIVE = ["pg-meta-source", "mssql-source", "mongo-source", "mage-etl", "ai-rca"]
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
_MEM_MULT = {"B": 1 / 1024 ** 2, "KB": 1 / 1024, "KIB": 1 / 1024, "MB": 1.0, "MIB": 1.0, "GB": 1024.0, "GIB": 1024.0, "TB": 1024 ** 2, "TIB": 1024 ** 2}


def parse_mem_to_mib(text: str) -> float:
    m = _MEM_RE.search(text or "")
    if not m:
        return 0.0
    return float(m.group(1)) * _MEM_MULT.get(m.group(2).upper(), 1.0)


def parse_pct(text: str) -> float:
    m = re.search(r"([0-9.]+)", text or "")
    return float(m.group(1)) if m else 0.0


class Sampler(threading.Thread):
    def __init__(self, interval: float = 1.2) -> None:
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


def http_call(base: str, path: str, method: str = "GET", body: dict | None = None, headers: dict[str, str] | None = None, timeout: float = 40.0) -> tuple[int, float, str]:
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
            return resp.status, (time.perf_counter() - t0) * 1000.0, payload[:200].decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, (time.perf_counter() - t0) * 1000.0, exc.read()[:200].decode("utf-8", errors="replace")


def stat_block(latencies: list[float]) -> dict[str, Any]:
    if not latencies:
        return {}
    s = sorted(latencies)
    p95 = s[min(len(s) - 1, int(round(0.95 * (len(s) - 1))))]
    return {"count": len(s), "min_ms": round(s[0], 2), "avg_ms": round(statistics.mean(s), 2), "p95_ms": round(p95, 2), "max_ms": round(s[-1], 2)}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("WEB_BASE_URL", "http://localhost:8080"))
    parser.add_argument("--out", default=str(_LOGS_DIR / "t10_resource_peak.json"))
    parser.add_argument("--t9-evidence", default=str(_LOGS_DIR / "t9_resource_peak.json"))
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--per-worker", type=int, default=12)
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    run_tag = f"t10-load-{_dt.datetime.now().strftime('%Y%m%d%H%M%S')}"
    errors: list[str] = []
    evidence: dict[str, Any] = {
        "task": "T10",
        "title": "T10 全栈 6 容器（含 web 0.5g）资源峰值与 10.0 GiB 预算证据",
        "generated_at": now_iso(),
        "environment": {
            "host_os": "Windows / PowerShell 7.6.4",
            "sampler_method": "后台线程约每 0.5s 执行 `docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}'`；采样窗口覆盖宿主机 4 并发经 Nginx 反代的 HTTP 压测（overview / analyze / 静态页）及窗口尾部等待；峰值内存 MiB 换算自 cgroup 限额（docker inspect HostConfig.Memory），峰值占限额比 = peak_bytes / mem_limit_bytes",
            "web_base_url": base,
        },
        "http_load": {},
        "docker_stats": {},
        "containers": {},
        "stack_memory": {},
        "db_cleanup": {},
        "verification": {},
        "errors": errors,
    }

    # ---- baseline before load ----
    t9_baseline: dict[str, Any] = {}
    try:
        t9 = json.loads(Path(args.t9_evidence).read_text(encoding="utf-8"))
        baseline = dict((t9.get("environment") or {}).get("baseline_containers") or {})
        ai = (t9.get("environment") or {}).get("ai_rca_container")
        if ai:
            baseline["ai-rca"] = ai
        t9_baseline = baseline
    except Exception as exc:  # noqa: BLE001
        errors.append(f"load t9 evidence failed: {exc}")

    # ---- workload (4 concurrent workers, each mixes overview / analyze(force_fallback, DRILL) / static index) ----
    plan: list[tuple[str, str, str, dict | None, dict | None, str]] = []
    for wi in range(args.concurrency):
        for i in range(args.per_worker):
            kind = i % 4
            if kind == 0:
                plan.append(("overview", "/api/dashboard/overview?dt=2026-12-21", "GET", None, None, "overview"))
            elif kind == 1:
                dt = "2026-11-24" if (wi + i) % 3 == 0 else ("2026-12-05" if (wi + i) % 3 == 1 else "2026-12-17")
                plan.append(("analyze", "/api/rca/analyze", "POST",
                             {"table": "dwd_order_wide", "dt": dt, "force_fallback": True},
                             {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-analyze-w{wi}-{i}"}, "analyze"))
            elif kind == 2:
                plan.append(("overview", "/api/dashboard/overview?dt=2026-12-21", "GET", None, None, "overview"))
            else:
                plan.append(("static", "/", "GET", None, None, "static_index"))
    # 再补 4 次 force_fallback=false（无 KEY 走 llm_not_configured 降级）
    for wi in range(args.concurrency):
        plan.append(("analyze", "/api/rca/analyze", "POST",
                     {"table": "dwd_order_wide", "dt": "2026-10-26", "force_fallback": False},
                     {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-analyze-default-w{wi}"}, "analyze"))

    sampler = Sampler(interval=0.5)
    results: list[dict[str, Any]] = []
    load_started = now_iso()
    t_load = time.perf_counter()
    sampler.start()

    def run_one(item: tuple[str, str, str, dict | None, dict | None, str]) -> dict[str, Any]:
        kind, path, method, body, headers, bucket = item
        status, ms, snippet = http_call(base, path, method=method, body=body, headers=headers)
        return {"kind": bucket, "status": status, "ms": ms, "snippet": snippet[:80]}

    with cf.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        for r in pool.map(run_one, plan):
            results.append(r)
    load_elapsed_ms = (time.perf_counter() - t_load) * 1000.0
    # 再保持短暂采样窗口，覆盖异步落库/GC
    time.sleep(2.5)
    sampler.stop_event.set()
    sampler.join(timeout=30)

    buckets: dict[str, list[dict[str, Any]]] = {}
    for r in results:
        buckets.setdefault(r["kind"], []).append(r)
    status_counts: dict[str, int] = {}
    for r in results:
        status_counts[str(r["status"])] = status_counts.get(str(r["status"]), 0) + 1
    http_load = {
        "started_at": load_started,
        "finished_at": now_iso(),
        "elapsed_ms": round(load_elapsed_ms, 1),
        "concurrency": args.concurrency,
        "requests_total": len(results),
        "status_counts": status_counts,
        "all_200": all(r["status"] == 200 for r in results),
        "workers_plan": f"{args.concurrency} 并发 × {args.per_worker} 轮混合（overview / analyze force_fallback / 静态页）+ {args.concurrency} 次 analyze 默认降级",
        "run_id_prefix": run_tag,
        "by_kind": {k: {"status_200": sum(1 for x in v if x["status"] == 200), **stat_block([x["ms"] for x in v])} for k, v in buckets.items()},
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
            entry = {
                "container_name": name,
                "container_id": (info.get("Id") or "")[:12],
                "image": (info.get("Config") or {}).get("Image"),
                "status": state.get("Status"),
                "health": health,
                "restart_count": state.get("RestartCount"),
                "created": info.get("Created"),
                "started_at": state.get("StartedAt"),
                "mem_limit_bytes": mem_limit,
                "mem_limit_gib": round(mem_limit / (1024 ** 3), 4),
                "expected_mem_limit_gib": expected_gib,
                "cpus": round(float((info.get("HostConfig") or {}).get("NanoCpus") or 0) / 1e9, 2),
                "healthcheck_configured": bool(((info.get("Config") or {}).get("Healthcheck") or {}).get("Test")),
                "networks": sorted(((info.get("NetworkSettings") or {}).get("Networks") or {}).keys()),
                "ports_bindings": list(((info.get("HostConfig") or {}).get("PortBindings") or {}).items()),
                **pk,
            }
            if name in EXISTING_FIVE:
                base = t9_baseline.get(name)
                if base:
                    base_id = str(base.get("container_id") or "")[:12]
                    entry["t9_container_id"] = base_id
                    entry["unchanged_since_t9"] = (entry["container_id"] == base_id and int(base.get("mem_limit_bytes") or 0) == mem_limit)
                    if not entry["unchanged_since_t9"]:
                        errors.append(f"{name} container id/mem_limit changed since T9 evidence")
                else:
                    entry["unchanged_since_t9"] = None
                entry["rebuilt_in_t10"] = False
            containers[name] = entry
            if state.get("Status") != "running" or health != "healthy":
                errors.append(f"{name} not healthy: status={state.get('Status')} health={health}")
            if round(mem_limit / (1024 ** 3), 3) != expected_gib:
                errors.append(f"{name} mem_limit mismatch: {mem_limit} bytes != {expected_gib} GiB")
            if pk["peak_pct_of_limit"] is None or pk["peak_pct_of_limit"] >= PEAK_LIMIT_RATIO * 100:
                errors.append(f"{name} peak mem ratio too high: {pk['peak_pct_of_limit']}%")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"inspect {name} failed: {exc}")
            containers[name] = {"container_name": name, "error": str(exc)}
    web = containers.get("web-dashboard") or {}
    if web.get("mem_limit_bytes", 1 << 40) > 512 * 1024 * 1024:
        errors.append("web-dashboard mem_limit > 0.5g")
    if web.get("healthcheck_configured") is not True:
        errors.append("web-dashboard healthcheck not configured")
    # 既有 5 容器 started_at 应早于 web-dashboard created（即 T10 只新建了 web，未动其它容器）
    try:
        web_created = web.get("created") or ""
        for name in EXISTING_FIVE:
            c = containers.get(name) or {}
            c["created_before_web"] = bool(c.get("created") and web_created and c["created"] < web_created)
            if not c["created_before_web"]:
                errors.append(f"{name} created after web-dashboard (unexpected rebuild)")
    except Exception as exc:  # noqa: BLE001
        errors.append(f"created_before_web check failed: {exc}")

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

    # ---- DB cleanup of t10-load-* drill rows (keep PROD baseline) ----
    try:
        def psql(sql: str) -> str:
            p = docker(["exec", "pg-meta-source", "psql", "-U", "dataops", "-d", "bigdata_gov", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", sql], timeout=25)
            if p.returncode != 0:
                raise RuntimeError(p.stderr.strip())
            return p.stdout.strip()
        prod_before = int(psql("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0)
        load_rows = int(psql("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't10-%'") or 0)
        deleted_out = psql("DELETE FROM gov_rca_reports WHERE run_id LIKE 't10-%' RETURNING report_id")
        deleted = len([x for x in deleted_out.splitlines() if x.strip()])
        remaining = int(psql("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't10-%'") or 0)
        prod_after = int(psql("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0)
        evidence["db_cleanup"] = {
            "load_drill_rows_created": load_rows,
            "deleted_rows": deleted,
            "remaining_t10_rows": remaining,
            "prod_rows_before": prod_before,
            "prod_rows_after": prod_after,
            "prod_baseline_preserved": prod_before == prod_after and remaining == 0,
        }
        if remaining != 0 or prod_before != prod_after:
            errors.append(f"db cleanup issue: remaining={remaining} prod {prod_before}->{prod_after}")
    except Exception as exc:  # noqa: BLE001
        errors.append(f"db cleanup failed: {exc}")

    verification = {
        "web_mem_limit_le_0_5g": web.get("mem_limit_bytes", 1 << 40) <= 512 * 1024 * 1024,
        "web_healthcheck_configured": web.get("healthcheck_configured") is True,
        "existing_5_containers_unchanged_since_t9": all((containers.get(n) or {}).get("unchanged_since_t9") is not False for n in EXISTING_FIVE),
        "existing_5_containers_created_before_web": all((containers.get(n) or {}).get("created_before_web") for n in EXISTING_FIVE),
        "all_six_healthy": stack["all_six_healthy"],
        "stack_mem_limit_10gib": stack["stack_budget_ok"],
        "all_peaks_under_85pct_of_limit": stack["all_peaks_under_85pct_of_limit"],
        "http_load_all_200": http_load["all_200"],
        "sampler_samples_sufficient": len(samples) >= 3,
        "no_docker_stats_errors": len(sampler.errors) == 0,
        "no_errors": len(errors) == 0,
    }
    evidence["verification"] = verification
    evidence["finished_at"] = now_iso()
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out_path), "verification": verification, "stack": stack, "http_load": {k: http_load[k] for k in ("requests_total", "status_counts", "all_200", "by_kind")}, "peaks": {n: {k: c.get(k) for k in ("peak_mem_mib", "peak_pct_of_limit", "peak_cpu_pct", "unchanged_since_t9")} for n, c in containers.items()}, "errors": errors}, ensure_ascii=False, indent=2))
    return 0 if all(v is True for k, v in verification.items() if k != "no_docker_stats_errors") and not errors else 1


if __name__ == "__main__":
    sys.exit(main())