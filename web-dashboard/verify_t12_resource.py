r"""T12 终验资源采样：6 容器健康/限额/端口 + 轻量只读 HTTP 负载下 docker stats 峰值（宿主机执行，只读、不写任何 PG 记录）。

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t12_resource.py
    # 可选：--base-url http://127.0.0.1:8080 --out logs\t12_resource_peak.json --concurrency 4 --per-worker 12

负载：4 并发 × 12 轮 = 48 个只读 GET（overview 24 / /api/health 12 / 静态首页 12），不触及 analyze/demo 等写接口，
      结束后核对 PG 元数据行数未变化（gov_rca_reports=5）。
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
STACK_BUDGET_GIB = 10.0
PEAK_LIMIT_RATIO = 0.85
EXPECTED_HOST_PORTS = {"pg-meta-source": "5432", "mssql-source": "1433", "mongo-source": "27017", "mage-etl": "6789", "ai-rca": "8000", "web-dashboard": "8080"}


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker_exe() -> str:
    return shutil.which("docker") or "docker"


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
                row["containers"][parts[0].strip()] = {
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


def http_get(url: str, timeout: float = 45.0) -> tuple[int, float]:
    req = urllib.request.Request(url, method="GET")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp.read()
            return resp.status, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        return exc.code, (time.perf_counter() - t0) * 1000.0


def stat_block(vals: list[float]) -> dict[str, Any]:
    if not vals:
        return {}
    s = sorted(vals)
    idx = lambda q: s[min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))]  # noqa: E731
    return {"count": len(s), "min_ms": round(s[0], 2), "avg_ms": round(statistics.mean(s), 2), "p50_ms": round(idx(0.5), 2), "p95_ms": round(idx(0.95), 2), "max_ms": round(s[-1], 2)}


def psql_scalar(sql: str) -> str:
    p = docker(["exec", "pg-meta-source", "psql", "-U", "dataops", "-d", "bigdata_gov", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", sql], timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("WEB_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--out", default=str(_LOGS_DIR / "t12_resource_peak.json"))
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--per-worker", type=int, default=12)
    args = parser.parse_args()
    base = args.base_url.rstrip("/")

    errors: list[str] = []
    # 1) 容器状态 / 限额 / 端口
    containers: dict[str, Any] = {}
    total_limit = 0
    for name, exp_gib in CONTAINERS_EXPECTED_GIB.items():
        info = docker_inspect(name)
        state = info.get("State") or {}
        mem_limit = int((info.get("HostConfig") or {}).get("Memory") or 0)
        total_limit += mem_limit
        raw_ports = ((info.get("NetworkSettings") or {}).get("Ports") or {})
        binds = []
        for cport, arr in sorted(raw_ports.items()):
            for b in (arr or []):
                binds.append({"container_port": cport, "host_ip": b.get("HostIp"), "host_port": b.get("HostPort")})
        loopback_only = bool(binds) and all(b["host_ip"] == "127.0.0.1" and b["host_port"] == EXPECTED_HOST_PORTS[name] for b in binds)
        containers[name] = {
            "container_id": (info.get("Id") or "")[:12],
            "image": (info.get("Config") or {}).get("Image"),
            "status": state.get("Status"),
            "health": (state.get("Health") or {}).get("Status"),
            "mem_limit_bytes": mem_limit,
            "mem_limit_gib": round(mem_limit / 1024 ** 3, 4),
            "mem_limit_mib": round(mem_limit / 1024 ** 2, 2),
            "port_bindings": binds,
            "loopback_127_0_0_1_only": loopback_only,
        }
        if not (state.get("Status") == "running" and (state.get("Health") or {}).get("Status") == "healthy"):
            errors.append(f"{name} not healthy: {state.get('Status')} {(state.get('Health') or {}).get('Status')}")
        if not loopback_only:
            errors.append(f"{name} port not loopback-only: {binds}")

    # 2) PG 计数基准（负载前后对比，负载只读不写）
    pg_before = {
        "gov_rca_reports": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports") or 0),
        "gov_etl_runs": int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0),
        "gov_quality_results": int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0),
    }

    # 3) 只读负载 + docker stats 采样
    paths = ["/api/dashboard/overview?dt=2026-12-21", "/api/health", "/"]
    sampler = Sampler(interval=0.5)
    sampler.start()

    def worker(wid: int) -> list[dict[str, Any]]:
        rows = []
        for i in range(args.per_worker):
            path = paths[(wid + i) % len(paths)]
            st, ms = http_get(base + path)
            rows.append({"path": path, "status": st, "ms": round(ms, 2)})
        return rows

    t0 = time.perf_counter()
    results: list[dict[str, Any]] = []
    with cf.ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        for rows in ex.map(worker, range(args.concurrency)):
            results.extend(rows)
    wall = round(time.perf_counter() - t0, 2)
    time.sleep(0.6)
    sampler.stop_event.set()
    sampler.join(timeout=10)

    by_path: dict[str, list[float]] = {}
    status_counts: dict[str, int] = {}
    for r in results:
        by_path.setdefault(r["path"], []).append(r["ms"])
        status_counts[str(r["status"])] = status_counts.get(str(r["status"]), 0) + 1
    total_requests = len(results)
    non_200 = [r for r in results if r["status"] != 200]
    if non_200:
        errors.append(f"non-200 responses: {len(non_200)}")

    # 4) 汇总峰值
    peaks: dict[str, Any] = {}
    for name, meta in containers.items():
        mems = [s["containers"].get(name, {}).get("mem_mib", 0.0) for s in sampler.samples if name in s["containers"]]
        cpus = [s["containers"].get(name, {}).get("cpu_pct", 0.0) for s in sampler.samples if name in s["containers"]]
        peak_mib = max(mems) if mems else 0.0
        limit_mib = meta["mem_limit_mib"]
        pct = round(peak_mib / limit_mib * 100.0, 2) if limit_mib else 0.0
        peaks[name] = {
            "peak_mem_mib": round(peak_mib, 2),
            "peak_mem_pct_of_limit": pct,
            "peak_cpu_pct": round(max(cpus) if cpus else 0.0, 2),
            "limit_mib": limit_mib,
            "samples": len(mems),
            "under_85pct_limit": pct < PEAK_LIMIT_RATIO * 100.0,
        }
        if not peaks[name]["under_85pct_limit"]:
            errors.append(f"{name} peak {pct}% >= 85% limit")
    stack_peak_mib = round(sum(p["peak_mem_mib"] for p in peaks.values()), 2)
    pg_after = {
        "gov_rca_reports": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports") or 0),
        "gov_etl_runs": int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0),
        "gov_quality_results": int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0),
    }
    if pg_before != pg_after:
        errors.append(f"PG counts changed during read-only load: {pg_before} -> {pg_after}")

    budget_bytes = int(STACK_BUDGET_GIB * 1024 ** 3)
    evidence = {
        "task": "T12",
        "title": "T12 终验资源采样（6 容器健康/127.0.0.1 端口/10.0 GiB 限额 + 48 只读请求下 docker stats 峰值）",
        "generated_at": now_iso(),
        "base_url": base,
        "load": {
            "concurrency": args.concurrency, "per_worker": args.per_worker, "total_requests": total_requests,
            "wall_sec": wall, "rps": round(total_requests / wall, 2) if wall else None,
            "status_counts": status_counts, "all_200": not non_200,
            "by_path": {k: stat_block(v) for k, v in by_path.items()},
            "overall": stat_block([r["ms"] for r in results]),
        },
        "containers": containers,
        "docker_stats_samples": len(sampler.samples),
        "sampler_errors": sampler.errors,
        "peaks": peaks,
        "stack": {
            "mem_limit_total_bytes": total_limit,
            "mem_limit_total_gib": round(total_limit / 1024 ** 3, 4),
            "budget_gib": STACK_BUDGET_GIB,
            "stack_budget_ok": abs(total_limit - budget_bytes) <= 8,
            "sum_of_container_peaks_mib": stack_peak_mib,
            "sum_of_container_peaks_gib": round(stack_peak_mib / 1024, 3),
            "all_six_healthy": all(c["status"] == "running" and c["health"] == "healthy" for c in containers.values()),
            "all_six_ports_loopback_only": all(c["loopback_127_0_0_1_only"] for c in containers.values()),
            "all_peaks_under_85pct": all(p["under_85pct_limit"] for p in peaks.values()),
        },
        "pg_counts_before": pg_before,
        "pg_counts_after": pg_after,
        "pg_counts_unchanged": pg_before == pg_after,
        "errors": errors,
    }
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out_path), "load": evidence["load"], "peaks": peaks, "stack": evidence["stack"], "pg_counts_unchanged": evidence["pg_counts_unchanged"], "errors": errors}, ensure_ascii=False, indent=2))
    return 0 if not errors else 1


if __name__ == "__main__":
    sys.exit(main())