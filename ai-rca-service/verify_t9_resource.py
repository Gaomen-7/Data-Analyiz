"""T9 资源峰值与全栈预算验收脚本（宿主机执行，通过 docker CLI 采样 ai-rca 容器）。

流程：
  1. 通过 docker inspect 核实 ai-rca mem_limit / cpus / healthcheck 以及现有 4 容器 mem_limit 未被修改；
  2. 后台线程循环执行 `docker stats --no-stream` 采集 ai-rca 内存/CPU；
  3. 采样窗口内先运行容器内 verify_t9.py（落盘 logs/t9_acceptance_stats.json），
     再从宿主机并发调用 /api/rca/analyze（覆盖 T8 的 15 个异常日 + 2026-12-21 近实时日）与 /api/dashboard/overview，
     记录请求状态与耗时；
  4. 计算 ai-rca 峰值内存、占 1.5g 限额比例（要求 < 85%）、峰值 CPU、全栈预算（4 容器 8.0G + ai-rca 1.5G + 预留 web 0.5G = 10.0G）；
  5. 落盘 logs/t9_resource_peak.json。
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as _dt
import json
import re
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
BASE_CONTAINERS_EXPECTED_GIB = {
    "mage-etl": 4.5,
    "mssql-source": 2.0,
    "mongo-source": 0.8,
    "pg-meta-source": 0.7,
}
AI_RCA_LIMIT_GIB = 1.5
RESERVED_WEB_GIB = 0.5
STACK_BUDGET_GIB = 10.0

T8_DATES = [
    "2026-07-10", "2026-07-11", "2026-07-12", "2026-07-27", "2026-08-23",
    "2026-08-28", "2026-08-29", "2026-09-01", "2026-10-19", "2026-10-26",
    "2026-11-10", "2026-11-20", "2026-11-24", "2026-12-05", "2026-12-17",
]


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker(args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


def docker_inspect(name: str) -> dict[str, Any]:
    p = docker(["inspect", name], timeout=15)
    if p.returncode != 0:
        raise RuntimeError(f"docker inspect {name} failed: {p.stderr.strip()}")
    return json.loads(p.stdout)[0]


def parse_mem_to_bytes(text: str) -> int:
    s = text.strip()
    m = re.match(r"^([\d.]+)\s*([KMGT]?i?B)$", s, flags=re.I)
    if not m:
        raise ValueError(f"cannot parse memory string: {text!r}")
    val = float(m.group(1))
    unit = m.group(2).lower()
    factors = {
        "b": 1,
        "kb": 1000, "kib": 1024,
        "mb": 1000 ** 2, "mib": 1024 ** 2,
        "gb": 1000 ** 3, "gib": 1024 ** 3,
        "tb": 1000 ** 4, "tib": 1024 ** 4,
    }
    return int(val * factors[unit])


def sample_once() -> tuple[list[dict[str, Any]], dict[str, str]]:
    p = docker(["stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}"], timeout=25)
    rows: list[dict[str, Any]] = []
    raw: dict[str, str] = {}
    ts = now_iso()
    if p.returncode != 0:
        return rows, {"error": p.stderr.strip()}
    for line in p.stdout.splitlines():
        parts = [x.strip() for x in line.split("|")]
        if len(parts) != 4:
            continue
        name, usage, mem_pct, cpu_pct = parts
        raw[name] = line
        if name != "ai-rca":
            continue
        try:
            used_s, limit_s = usage.split("/")
            used_b = parse_mem_to_bytes(used_s)
            limit_b = parse_mem_to_bytes(limit_s)
            cpu = float(cpu_pct.rstrip("%")) if cpu_pct.endswith("%") else 0.0
        except Exception:  # noqa: BLE001
            continue
        rows.append({
            "ts": ts,
            "name": name,
            "mem_usage": usage,
            "mem_used_bytes": used_b,
            "mem_used_mib": round(used_b / (1024 ** 2), 2),
            "mem_limit_reported": limit_s.strip(),
            "mem_limit_bytes": limit_b,
            "mem_pct_of_limit": round(used_b / limit_b * 100.0, 2) if limit_b else None,
            "docker_mem_pct_raw": mem_pct,
            "cpu_pct": round(cpu, 2),
        })
    return rows, raw


def http_json(method: str, url: str, payload: dict | None = None, headers: dict | None = None, timeout: float = 60.0):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Accept", "application/json")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            return resp.status, body, round((time.perf_counter() - t0) * 1000, 2), None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return exc.code, None, round((time.perf_counter() - t0) * 1000, 2), f"HTTP {exc.code}: {raw[:200]}"
    except Exception as exc:  # noqa: BLE001
        return 0, None, round((time.perf_counter() - t0) * 1000, 2), f"{type(exc).__name__}: {exc}"


def run_load(base: str, load_run_id: str, workers: int = 4) -> dict[str, Any]:
    tasks: list[tuple[str, str, dict | None]] = []
    # 15 个 T8 异常日各 1 次 + 近实时 2026-12-21 两次（第二次命中证据缓存）+ 2026-12-20 一次 +
    # overview 6 次；全部带 VERIFY + t9-load-* 隔离标记
    dts = list(T8_DATES) + ["2026-12-21", "2026-12-21", "2026-12-20"]
    for dt in dts:
        tasks.append(("analyze", dt, {"table": "dwd_order_wide", "dt": dt, "force_fallback": False}))
    for i in range(6):
        tasks.append(("overview", f"ov-{i}", None))

    def one(task):
        kind, tag, payload = task
        if kind == "analyze":
            st, body, ms, err = http_json(
                "POST", f"{base}/api/rca/analyze", payload,
                {"X-Record-Class": "VERIFY", "X-Run-Id": load_run_id},
            )
            return {
                "kind": kind, "tag": tag, "http_status": st, "latency_ms": ms, "error": err,
                "mode": body.get("mode") if isinstance(body, dict) else None,
                "guardrail_status": body.get("guardrail_status") if isinstance(body, dict) else None,
                "report_id": body.get("report_id") if isinstance(body, dict) else None,
                "citations": body.get("citations") if isinstance(body, dict) else None,
            }
        st, body, ms, err = http_json("GET", f"{base}/api/dashboard/overview?dt=2026-12-21")
        return {
            "kind": kind, "tag": tag, "http_status": st, "latency_ms": ms, "error": err,
            "trend_len": len(body.get("trend_series") or []) if isinstance(body, dict) else None,
        }

    results: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for res in pool.map(one, tasks):
            results.append(res)
    ok = [r for r in results if r["http_status"] == 200 and not r["error"]]
    analyze = [r for r in results if r["kind"] == "analyze"]
    overview = [r for r in results if r["kind"] == "overview"]
    return {
        "load_run_id": load_run_id,
        "workers": workers,
        "total_requests": len(results),
        "ok_requests": len(ok),
        "failed_requests": len(results) - len(ok),
        "analyze_requests": len(analyze),
        "analyze_ok": sum(1 for r in analyze if r["http_status"] == 200 and not r["error"]),
        "overview_requests": len(overview),
        "overview_ok": sum(1 for r in overview if r["http_status"] == 200 and not r["error"]),
        "analyze_latency_ms": {
            "min": min((r["latency_ms"] for r in analyze), default=None),
            "avg": round(sum(r["latency_ms"] for r in analyze) / len(analyze), 2) if analyze else None,
            "max": max((r["latency_ms"] for r in analyze), default=None),
        },
        "overview_latency_ms": {
            "min": min((r["latency_ms"] for r in overview), default=None),
            "avg": round(sum(r["latency_ms"] for r in overview) / len(overview), 2) if overview else None,
            "max": max((r["latency_ms"] for r in overview), default=None),
        },
        "modes": sorted({r.get("mode") for r in analyze if r.get("mode")}),
        "sample_failures": [r for r in results if r["error"]][:5],
        "requests": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="T9 resource peak verification (host-side)")
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--out", default=str(_LOGS_DIR / "t9_resource_peak.json"))
    parser.add_argument("--skip-verify", action="store_true", help="跳过容器内 verify_t9.py（调试用）")
    args = parser.parse_args()

    started_wall = time.perf_counter()
    errors: list[str] = []

    # 1) inspect 容器限额 / 健康检查 / 现有 4 容器 mem_limit
    base_inspects: dict[str, Any] = {}
    for name in BASE_CONTAINERS_EXPECTED_GIB:
        try:
            ins = docker_inspect(name)
            mem_b = int(ins.get("HostConfig", {}).get("Memory") or 0)
            base_inspects[name] = {
                "container_id": ins.get("Id", "")[:12],
                "image": ins.get("Config", {}).get("Image"),
                "status": ins.get("State", {}).get("Status"),
                "health": (ins.get("State", {}).get("Health") or {}).get("Status"),
                "mem_limit_bytes": mem_b,
                "mem_limit_gib": round(mem_b / (1024 ** 3), 4),
                "expected_gib": BASE_CONTAINERS_EXPECTED_GIB[name],
                "unchanged": abs(mem_b / (1024 ** 3) - BASE_CONTAINERS_EXPECTED_GIB[name]) < 0.01,
                "created_at": ins.get("Created"),
                "started_at": ins.get("State", {}).get("StartedAt"),
            }
        except Exception as exc:  # noqa: BLE001
            errors.append(f"inspect_{name}_failed:{exc}")
            base_inspects[name] = {"error": str(exc), "unchanged": False}
    if not all(v.get("unchanged") for v in base_inspects.values()):
        errors.append("existing_container_mem_limit_changed")

    ai = docker_inspect("ai-rca")
    ai_mem_limit_b = int(ai.get("HostConfig", {}).get("Memory") or 0)
    ai_nano_cpus = int(ai.get("HostConfig", {}).get("NanoCpus") or 0)
    hc_cfg = (ai.get("Config", {}).get("Healthcheck") or {})
    ai_state = ai.get("State", {})
    ai_info = {
        "container_name": ai.get("Name", "").lstrip("/"),
        "container_id": ai.get("Id", "")[:12],
        "image": ai.get("Config", {}).get("Image"),
        "image_id": ai.get("Image", "")[:19],
        "status": ai_state.get("Status"),
        "health": (ai_state.get("Health") or {}).get("Status"),
        "restart_count": ai_state.get("RestartCount"),
        "started_at": ai_state.get("StartedAt"),
        "mem_limit_bytes": ai_mem_limit_b,
        "mem_limit_gib": round(ai_mem_limit_b / (1024 ** 3), 4),
        "mem_limit_configured": "1.5g",
        "mem_limit_le_1_5g": ai_mem_limit_b <= int(AI_RCA_LIMIT_GIB * (1024 ** 3)),
        "cpus": round(ai_nano_cpus / 1e9, 2) if ai_nano_cpus else None,
        "healthcheck": {
            "test": hc_cfg.get("Test"),
            "interval_ns": hc_cfg.get("Interval"),
            "timeout_ns": hc_cfg.get("Timeout"),
            "retries": hc_cfg.get("Retries"),
            "start_period_ns": hc_cfg.get("StartPeriod"),
        },
        "ports": list(((ai.get("NetworkSettings", {}).get("Ports") or {}).keys())),
        "networks": sorted((ai.get("NetworkSettings", {}).get("Networks") or {}).keys()),
    }
    if not (ai_info["mem_limit_le_1_5g"] and ai_info["health"] == "healthy"):
        errors.append(f"ai_rca_limit_or_health_bad:{ai_info}")

    base_total_gib = round(sum(v.get("mem_limit_gib", 0.0) for v in base_inspects.values()), 4)
    stack_total_gib = round(base_total_gib + ai_info["mem_limit_gib"] + RESERVED_WEB_GIB, 4)

    # 2) 采样线程
    samples: list[dict[str, Any]] = []
    sample_raw_tail: list[dict[str, str]] = []
    stop_flag = threading.Event()
    sampler_error: list[str] = []

    def _sampler() -> None:
        while not stop_flag.is_set():
            try:
                rows, raw = sample_once()
                samples.extend(rows)
                if raw:
                    sample_raw_tail.append(raw)
                    if len(sample_raw_tail) > 10:
                        del sample_raw_tail[0]
            except Exception as exc:  # noqa: BLE001
                sampler_error.append(f"{type(exc).__name__}: {exc}")
            stop_flag.wait(0.2)

    sampler = threading.Thread(target=_sampler, name="t9-docker-stats-sampler", daemon=True)
    sampler.start()

    # 给采样线程一个初始样本
    time.sleep(1.2)

    # 3) 采样窗口内：容器内 verify_t9 + 并发负载
    verify_exec: dict[str, Any] = {"skipped": args.skip_verify}
    if not args.skip_verify:
        t0 = time.perf_counter()
        p = subprocess.run(
            ["docker", "exec", "ai-rca", "python", "/app/verify_t9.py", "--out", "/app/logs/t9_acceptance_stats.json"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180,
        )
        verify_exec = {
            "skipped": False,
            "exit_code": p.returncode,
            "wall_sec": round(time.perf_counter() - t0, 2),
            "stdout_tail": p.stdout.strip().splitlines()[-2:],
            "stderr_tail": p.stderr.strip().splitlines()[-2:],
        }
        if p.returncode != 0:
            errors.append(f"verify_t9_exit_{p.returncode}")

    load_run_id = "t9-load-" + time.strftime("%Y%m%d%H%M%S")
    load_started = time.perf_counter()
    load = run_load(args.base.rstrip("/"), load_run_id, workers=4)
    load["wall_sec"] = round(time.perf_counter() - load_started, 2)
    if load["failed_requests"] > 0:
        errors.append(f"load_failed_requests_{load['failed_requests']}")

    st, health, hms, herr = http_json("GET", f"{args.base.rstrip('/')}/health")
    time.sleep(1.0)
    stop_flag.set()
    sampler.join(timeout=30)
    if sampler_error:
        errors.append("sampler_error:" + sampler_error[0][:120])

    # 4) 汇总峰值
    if not samples:
        errors.append("no_docker_stats_samples")
        peak = {}
    else:
        peak_row = max(samples, key=lambda s: s["mem_used_bytes"])
        max_cpu_row = max(samples, key=lambda s: s["cpu_pct"])
        limit_b = peak_row["mem_limit_bytes"] or ai_mem_limit_b
        peak = {
            "peak_mem_usage": peak_row["mem_usage"],
            "peak_mem_used_bytes": peak_row["mem_used_bytes"],
            "peak_mem_mib": peak_row["mem_used_mib"],
            "peak_mem_gib": round(peak_row["mem_used_bytes"] / (1024 ** 3), 4),
            "mem_limit_mib": round(limit_b / (1024 ** 2), 2),
            "peak_mem_pct_of_limit": peak_row["mem_pct_of_limit"],
            "threshold_85_pct_of_limit_mib": round(limit_b * 0.85 / (1024 ** 2), 2),
            "under_85_pct_limit": bool(peak_row["mem_pct_of_limit"] is not None and peak_row["mem_pct_of_limit"] < 85.0),
            "peak_cpu_pct": max_cpu_row["cpu_pct"],
            "peak_cpu_ts": max_cpu_row["ts"],
            "peak_mem_ts": peak_row["ts"],
            "sample_count": len(samples),
            "min_mem_mib": min(s["mem_used_mib"] for s in samples),
            "avg_mem_mib": round(sum(s["mem_used_mib"] for s in samples) / len(samples), 2),
            "observed_total_peak_mem_gib": round(
                peak_row["mem_used_bytes"] / (1024 ** 3)
                + sum((v.get("mem_limit_gib", 0.0) for v in base_inspects.values())), 4
            ),
        }
        if not peak["under_85_pct_limit"]:
            errors.append(f"peak_mem_over_85_pct:{peak['peak_mem_pct_of_limit']}")

    # 5) 验收统计摘要（verify_t9.py 输出，如存在）
    accept_path = _LOGS_DIR / "t9_acceptance_stats.json"
    accept_summary: dict[str, Any] = {}
    if accept_path.exists():
        try:
            acc = json.loads(accept_path.read_text(encoding="utf-8"))
            accept_summary = {
                "generated_at": acc.get("generated_at"),
                "summary": acc.get("summary"),
                "environment": acc.get("environment"),
            }
        except Exception as exc:  # noqa: BLE001
            accept_summary = {"error": str(exc)}

    total_wall = round(time.perf_counter() - started_wall, 2)
    report = {
        "task": "T9",
        "generated_at": now_iso(),
        "title": "T9 AI-RCA 容器资源峰值与全栈内存预算证据",
        "environment": {
            "host_os": "Windows / PowerShell 7.6.4",
            "sampler_method": "后台线程循环 `docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}'`（约每 1.2s 一组），"
                              "采样窗口覆盖 `docker exec ai-rca python /app/verify_t9.py` 与宿主机 4 并发 HTTP 压测（analyze 18 次 + overview 6 次）；"
                              "ai-rca mem_limit 来自 docker inspect HostConfig.Memory，峰值占比 = 采样峰值内存 / 1.5GiB 限额",
            "ai_rca_container": ai_info,
            "baseline_containers": base_inspects,
            "baseline_total_mem_limit_gib": base_total_gib,
            "existing_4_containers_unchanged": all(v.get("unchanged") for v in base_inspects.values()),
            "mage_etl_created_at": base_inspects.get("mage-etl", {}).get("created_at"),
            "mage_etl_started_at": base_inspects.get("mage-etl", {}).get("started_at"),
            "reserved_web_container_gib": RESERVED_WEB_GIB,
            "stack_budget_gib": STACK_BUDGET_GIB,
            "stack_mem_limit_total_gib": stack_total_gib,
            "stack_budget_ok": stack_total_gib <= STACK_BUDGET_GIB,
        },
        "docker_stats": {
            "sample_count": len(samples),
            "peaks": peak,
            "samples": samples,
            "last_raw_sample": sample_raw_tail[-1] if sample_raw_tail else None,
        },
        "workload": {
            "container_verify": verify_exec,
            "http_load": load,
            "health_after": {"http_status": st, "latency_ms": hms, "error": herr,
                             "body": health if isinstance(health, dict) else None},
            "load_rows_cleanup_note": "HTTP 压测请求均带 X-Record-Class: VERIFY 与 X-Run-Id t9-load-*，采样结束后由宿主机清理该 run_id 的演练记录，仅保留 verify_t9.py 的验收记录",
        },
        "acceptance_stats_snapshot": accept_summary,
        "timings": {
            "resource_verify_total_wall_sec": total_wall,
            "verify_t9_wall_sec": verify_exec.get("wall_sec"),
            "http_load_wall_sec": load.get("wall_sec"),
        },
        "verification": {
            "ai_rca_mem_limit_gib": ai_info["mem_limit_gib"],
            "mem_limit_le_1_5g": ai_info["mem_limit_le_1_5g"],
            "peak_mem_pct_of_limit": peak.get("peak_mem_pct_of_limit"),
            "under_85_pct_limit": peak.get("under_85_pct_limit"),
            "stack_mem_limit_total_gib": stack_total_gib,
            "stack_budget_ok": stack_total_gib <= STACK_BUDGET_GIB,
            "existing_4_containers_unchanged": all(v.get("unchanged") for v in base_inspects.values()),
        },
        "errors": errors,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    brief = {
        "ai_rca_mem_limit_gib": ai_info["mem_limit_gib"],
        "ai_rca_health": ai_info["health"],
        "peak_mem_mib": peak.get("peak_mem_mib"),
        "peak_mem_pct_of_limit": peak.get("peak_mem_pct_of_limit"),
        "under_85_pct_limit": peak.get("under_85_pct_limit"),
        "peak_cpu_pct": peak.get("peak_cpu_pct"),
        "samples": peak.get("sample_count"),
        "verify_exit": verify_exec.get("exit_code"),
        "load": f"{load.get('ok_requests')}/{load.get('total_requests')} ok in {load.get('wall_sec')}s",
        "stack_mem_limit_total_gib": stack_total_gib,
        "existing_4_unchanged": all(v.get("unchanged") for v in base_inspects.values()),
        "errors": errors,
    }
    print("[T9][RESOURCE] " + json.dumps(brief, ensure_ascii=False, default=str))
    print(f"[T9][OUT] {out}")
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())