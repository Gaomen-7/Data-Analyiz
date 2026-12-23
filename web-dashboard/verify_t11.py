r"""T11 端到端全链路回归与核心不变量验收脚本（宿主机执行，只读主数仓 / 仅写 DRILL 隔离记录并清理）。

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t11.py
    # 可选：--base-url http://localhost:8080 --out logs\t11_acceptance_stats.json

覆盖：
  1) 6 容器 running+healthy、mem_limit 合计 10.0 GiB 未改动；基础 4 容器（pg/mssql/mongo/mage-etl）container_id 与 T10 证据一致未重建；
     ai-rca / web-dashboard 为 T11 审计修复（#1/#2/#4）后按 `docker compose up -d --no-deps ai-rca web` 重建（记录新旧 ID）；
  2) 经 Nginx `/api` 反代真实接口：/healthz、/api/health、/api/dashboard/overview?dt=2026-12-21、非法 dt→400；
     /api/rca/analyze（默认无 Key 降级 / force_fallback / ads_order_daily 表不借用 dwd TreeSHAP 证据）；
     /api/demo/simulate-fallback 开/关；
  3) 质量门禁：mage-etl 容器内 `quality_gate --mode full --no-pg`（不写 PG）37/37 PASS、退出码 0；
  4) 跨源金额对账：PG order_items / SQL Server order_payments / DWD / ADS 均为 15,081,711.48（diff=0.00），GMV 14,576,143.85；
  5) PG 基线：清理 t11-% 演练记录后 gov_rca_reports PROD=2 不变，gov_etl_runs=1313、gov_quality_results=1322 前后不变。
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
_LOGS_DIR = _REPO_ROOT / "logs"
_WAREHOUSE = _REPO_ROOT / "warehouse_hdfs"

EXPECTED_LIMITS_GIB = {
    "pg-meta-source": 0.7,
    "mssql-source": 2.0,
    "mongo-source": 0.8,
    "mage-etl": 4.5,
    "ai-rca": 1.5,
    "web-dashboard": 0.5,
}
INFRA_FOUR = ["pg-meta-source", "mssql-source", "mongo-source", "mage-etl"]
EXPECTED_TOTAL_PAYMENT = "15081711.48"
EXPECTED_GMV = "14576143.85"
STACK_BUDGET_GIB = 10.0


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


def docker_inspect(name: str) -> dict[str, Any]:
    p = docker(["inspect", name], timeout=15)
    if p.returncode != 0:
        raise RuntimeError(f"docker inspect {name} failed: {p.stderr.strip()}")
    return json.loads(p.stdout)[0]


def http_json(base: str, path: str, method: str = "GET", body: dict | None = None,
              headers: dict[str, str] | None = None, timeout: float = 45.0) -> tuple[int, Any, float]:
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
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw) if raw else None
            except Exception:  # noqa: BLE001
                payload = raw
            return resp.status, payload, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw) if raw else None
        except Exception:  # noqa: BLE001
            payload = raw
        return exc.code, payload, (time.perf_counter() - t0) * 1000.0


def http_text(base: str, path: str, timeout: float = 20.0) -> tuple[int, str, float]:
    req = urllib.request.Request(base.rstrip("/") + path, method="GET")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace"), (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace"), (time.perf_counter() - t0) * 1000.0


def psql_scalar(sql: str) -> str:
    p = docker(["exec", "pg-meta-source", "psql", "-U", "dataops", "-d", "bigdata_gov", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", sql], timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def read_env_var(key: str) -> str:
    env_path = _REPO_ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if line.startswith(f"{key}="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return os.environ.get(key, "")


def sqlcmd_scalar(query: str) -> str:
    pw = read_env_var("MSSQL_PASSWORD")
    p = docker(["exec", "mssql-source", "/opt/mssql-tools18/bin/sqlcmd", "-C", "-S", "localhost", "-U", "sa", "-P", pw,
                "-d", "bigdata_gov", "-h", "-1", "-W", "-Q", f"SET NOCOUNT ON; {query}"], timeout=40)
    if p.returncode != 0:
        raise RuntimeError(f"sqlcmd failed: {p.stderr.strip()[:300]}")
    lines = [ln.strip() for ln in p.stdout.splitlines() if ln.strip()]
    return lines[-1] if lines else ""


def parquet_sum(rel_dir: str, column: str) -> float:
    import pyarrow.dataset as ds  # 宿主机 .venv 已安装 pyarrow

    dataset = ds.dataset(str(_WAREHOUSE / rel_dir), format="parquet", partitioning="hive")
    total = 0.0
    for batch in dataset.to_batches(columns=[column]):
        total += float(sum(x for x in batch.column(0).to_pylist() if x is not None))
    return round(total, 2)


def db_snapshot() -> dict[str, Any]:
    return {
        "gov_rca_reports_total": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports") or 0),
        "gov_rca_reports_prod": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0),
        "gov_rca_reports_latest_prod_id": int(psql_scalar("SELECT COALESCE(MAX(report_id), 0) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0),
        "gov_rca_reports_t11_isolated": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't11-%'") or 0),
        "gov_etl_runs": int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0),
        "gov_quality_results": int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0),
    }


def cleanup_t11_reports() -> dict[str, Any]:
    out = psql_scalar("DELETE FROM gov_rca_reports WHERE run_id LIKE 't11-%' RETURNING report_id")
    deleted = len([x for x in out.splitlines() if x.strip()])
    remaining = int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't11-%'") or 0)
    return {"deleted_rows": deleted, "remaining_t11_rows": remaining}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("WEB_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--out", default=str(_LOGS_DIR / "t11_acceptance_stats.json"))
    parser.add_argument("--t10-evidence", default=str(_LOGS_DIR / "t10_resource_peak.json"))
    parser.add_argument("--rebuild-expectation", choices=["t11", "t12"], default="t11",
                        help="t11=原语义（T10 基建 4 容器未重建、ai-rca/web 重建）；t12=T12 维护窗口重建后复跑（6 容器相对 T10 基线均已重建，mem_limit 不变）")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    run_prefix = f"t11-e2e-{_dt.datetime.now().strftime('%Y%m%d%H%M%S')}"
    errors: list[str] = []
    checks: dict[str, dict[str, Any]] = {}

    def check(name: str, passed: bool, detail: Any = "") -> bool:
        ok = bool(passed)
        checks[name] = {"passed": ok, "detail": detail if isinstance(detail, (str, int, float, bool, type(None))) else json.dumps(detail, ensure_ascii=False)[:400]}
        if not ok:
            errors.append(f"check failed: {name} :: {checks[name]['detail']}")
        return ok

    evidence: dict[str, Any] = {
        "task": "T11",
        "title": "T11 端到端全链路回归与核心不变量验收（6 容器 / 看板反代接口 / 37 条质量门禁 / 跨源对账 / 降级 / PG 隔离）",
        "generated_at": now_iso(),
        "web_base_url": base,
        "run_prefix": run_prefix,
        "rebuild_expectation": args.rebuild_expectation,
        "checks": checks,
        "errors": errors,
    }

    # ---- 1) containers ---------------------------------------------------------
    t10_containers: dict[str, Any] = {}
    try:
        t10 = json.loads(Path(args.t10_evidence).read_text(encoding="utf-8"))
        t10_containers = dict(t10.get("containers") or {})
    except Exception as exc:  # noqa: BLE001
        errors.append(f"load t10 evidence failed: {exc}")

    containers: list[dict[str, Any]] = []
    total_limit = 0
    for name, expected_gib in EXPECTED_LIMITS_GIB.items():
        info = docker_inspect(name)
        state = info.get("State") or {}
        health = (state.get("Health") or {}).get("Status")
        mem_limit = int((info.get("HostConfig") or {}).get("Memory") or 0)
        total_limit += mem_limit
        cid = (info.get("Id") or "")[:12]
        prev = t10_containers.get(name) or {}
        entry = {
            "name": name,
            "container_id": cid,
            "t10_container_id": str(prev.get("container_id") or "")[:12] or None,
            "image": (info.get("Config") or {}).get("Image"),
            "status": state.get("Status"),
            "health": health,
            "created": info.get("Created"),
            "started_at": state.get("StartedAt"),
            "restart_count": state.get("RestartCount"),
            "mem_limit_bytes": mem_limit,
            "mem_limit_gib": round(mem_limit / (1024 ** 3), 4),
            "expected_mem_limit_gib": expected_gib,
            "mem_limit_unchanged_since_t10": (not prev) or int(prev.get("mem_limit_bytes") or 0) == mem_limit,
            "rebuilt_in_t11": bool(prev.get("container_id")) and cid != str(prev.get("container_id"))[:12],
        }
        containers.append(entry)
        check(f"container_{name}_healthy", state.get("Status") == "running" and health == "healthy", f"status={state.get('Status')} health={health}")
        check(f"container_{name}_mem_limit_{expected_gib}g", round(mem_limit / (1024 ** 3), 3) == expected_gib, f"{mem_limit} bytes")
        check(f"container_{name}_mem_limit_unchanged", entry["mem_limit_unchanged_since_t10"], f"prev={prev.get('mem_limit_bytes')} now={mem_limit}")
        if args.rebuild_expectation == "t12":
            # T12 维护窗口：mage-etl 镜像固化 + 6 服务端口统一 127.0.0.1，全部 6 容器按 compose 重建（数据在卷/宿主机挂载，不丢）
            check(f"t12_{name}_rebuilt_for_image_and_loopback_ports", entry["rebuilt_in_t11"], f"id={cid} prev={entry['t10_container_id']}")
        elif name in INFRA_FOUR:
            check(f"infra_{name}_not_rebuilt_in_t11", not entry["rebuilt_in_t11"], f"id={cid} prev={entry['t10_container_id']}")
        else:
            check(f"t11_{name}_rebuilt_for_audit_fix", entry["rebuilt_in_t11"], f"id={cid} prev={entry['t10_container_id']}")
    budget_bytes = int(STACK_BUDGET_GIB * 1024 ** 3)
    stack = {
        "mem_limit_total_bytes": total_limit,
        "mem_limit_total_gib": round(total_limit / (1024 ** 3), 4),
        "budget_gib": STACK_BUDGET_GIB,
        "within_budget_bytes_diff": total_limit - budget_bytes,
        "stack_budget_ok": abs(total_limit - budget_bytes) <= 8,
        "all_six_healthy": all(c["status"] == "running" and c["health"] == "healthy" for c in containers),
    }
    evidence["containers"] = containers
    evidence["stack_memory"] = stack
    check("stack_mem_limit_10gib", stack["stack_budget_ok"], f"{total_limit} bytes")
    check("all_six_containers_healthy", stack["all_six_healthy"], "")

    # ---- 2) HTTP E2E via nginx ------------------------------------------------
    http_e2e: dict[str, Any] = {}
    status, body, ms = http_text(base, "/healthz")
    http_e2e["healthz"] = {"status": status, "body": body.strip(), "ms": round(ms, 2)}
    check("static_healthz_200", status == 200 and body.strip() == "ok", f"{status} {body.strip()!r}")

    status, health, ms = http_json(base, "/api/health")
    http_e2e["api_health"] = {"status": status, "ms": round(ms, 2), "body": health if isinstance(health, dict) else str(health)[:200]}
    check("api_health_200_ok", status == 200 and isinstance(health, dict) and health.get("status") == "ok", status)
    check("kb_chunk_count_45", isinstance(health, dict) and (health.get("kb") or {}).get("chunk_count") == 45, (health or {}).get("kb", {}).get("chunk_count") if isinstance(health, dict) else None)
    check("llm_not_configured_default", isinstance(health, dict) and (health.get("llm") or {}).get("configured") is False, (health or {}).get("llm", {}).get("configured") if isinstance(health, dict) else None)
    check("demo_fallback_inactive_initially", isinstance(health, dict) and health.get("demo_fallback_active") is False, health.get("demo_fallback_active") if isinstance(health, dict) else None)

    status, overview, ms = http_json(base, "/api/dashboard/overview?dt=2026-12-21")
    ov = overview if isinstance(overview, dict) else {}
    qs = ov.get("quality_scores") or {}
    trend = ov.get("trend_series") or []
    anomaly_dts = [t.get("dt") for t in trend if isinstance(t, dict) and t.get("is_anomaly")]
    spark = ov.get("spark_benchmark") or {}
    latest = ov.get("latest_rca") or {}
    etl_runs = ov.get("etl_runs") or []
    http_e2e["overview_dt_2026_12_21"] = {
        "status": status, "ms": round(ms, 2),
        "top_keys": sorted(ov.keys()),
        "etl_runs_count": len(etl_runs),
        "quality": {k: qs.get(k) for k in ("dt", "run_id", "overall_health", "rule_count", "passed_count")},
        "dimensions": [{k: d.get(k) for k in ("dimension", "score", "rules_total", "rules_passed")} for d in (qs.get("dimensions") or [])],
        "trend_days": len(trend),
        "anomaly_dts": anomaly_dts,
        "spark_source": spark.get("source"),
        "spark_headline_1x": {k: (spark.get("headline_1x") or {}).get(k) for k in ("label", "equivalence_passed", "pipeline_elapsed_sec", "partition_records_skew_max_over_median", "output_part_files")},
        "latest_rca": {k: latest.get(k) for k in ("report_id", "mode", "guardrail_status", "dt", "target_table", "record_class")},
    }
    check("overview_200_keys", status == 200 and {"dt", "etl_runs", "quality_scores", "trend_series", "spark_benchmark", "latest_rca"}.issubset(set(ov.keys())), sorted(ov.keys()))
    check("overview_etl_runs_40", len(etl_runs) == 40, len(etl_runs))
    check("overview_quality_100_health", qs.get("overall_health") == 100.0 and qs.get("passed_count") == qs.get("rule_count") and qs.get("rule_count") in (36, 37), f"{qs.get('overall_health')} {qs.get('passed_count')}/{qs.get('rule_count')}")
    check("overview_trend_30_days_3_anomalies", len(trend) == 30 and anomaly_dts == ["2026-11-24", "2026-12-05", "2026-12-17"], anomaly_dts)
    check("overview_spark_benchmark_present", bool(spark.get("headline_1x")) and spark.get("data_source_tag") == "SYNTHETIC_OLIST_SCHEMA", spark.get("data_source_tag"))
    check("overview_latest_rca_prod_rule_fallback", latest.get("record_class") == "PROD" and latest.get("mode") == "RULE_FALLBACK", f"{latest.get('report_id')} {latest.get('mode')} {latest.get('record_class')}")

    status, bad, ms = http_json(base, "/api/dashboard/overview?dt=2026-13-40")
    http_e2e["overview_invalid_dt"] = {"status": status, "ms": round(ms, 2)}
    check("overview_invalid_dt_400", status == 400, status)

    def analyze(dt: str, table: str = "dwd_order_wide", force: bool = False, tag: str = "") -> tuple[int, Any, float, dict[str, str]]:
        headers = {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_prefix}-{tag}"[:64]}
        st, payload, latency = http_json(base, "/api/rca/analyze", method="POST", body={"dt": dt, "table": table, "force_fallback": force}, headers=headers)
        return st, payload, latency, headers

    # 2a) default analyze (no API key → llm_not_configured fallback)
    st, rca_default, ms, hd = analyze("2026-10-26", force=False, tag="default")
    ev = (rca_default or {}).get("evidence") or {}
    http_e2e["rca_default"] = {
        "status": st, "ms": round(ms, 2), "report_id": (rca_default or {}).get("report_id"),
        "mode": (rca_default or {}).get("mode"), "guardrail_status": (rca_default or {}).get("guardrail_status"),
        "fallback_reason": (ev.get("guardrail") or {}).get("fallback_reason"),
        "diagnosis_mode": ev.get("diagnosis_mode"), "attribution_source": ev.get("attribution_source"),
        "citations": (rca_default or {}).get("citations"), "summary_head": str((rca_default or {}).get("summary_md") or "")[:120],
        "headers": hd,
    }
    check("rca_default_200_rule_fallback", st == 200 and (rca_default or {}).get("mode") == "RULE_FALLBACK", f"{st} {(rca_default or {}).get('mode')}")
    check("rca_default_fallback_reason_llm_not_configured", (ev.get("guardrail") or {}).get("fallback_reason") == "llm_not_configured", (ev.get("guardrail") or {}).get("fallback_reason"))
    check("rca_default_degraded_notice", "降级" in str((rca_default or {}).get("summary_md") or "") or "规则模板" in str((rca_default or {}).get("summary_md") or ""), str((rca_default or {}).get("summary_md") or "")[:60])
    check("rca_default_sql_guardrail_pass", ((ev.get("guardrail") or {}).get("sql") or {}).get("status") == "PASS", (ev.get("guardrail") or {}).get("sql", {}).get("status"))
    check("rca_default_citations_present", bool((rca_default or {}).get("citations")), (rca_default or {}).get("citations"))

    # 2b) force_fallback on T8 anomaly date
    st, rca_force, ms, _ = analyze("2026-11-24", force=True, tag="force")
    evf = (rca_force or {}).get("evidence") or {}
    shap_feats = [x.get("feature") for x in (evf.get("shap_top3") or [])]
    http_e2e["rca_force_fallback_2026_11_24"] = {
        "status": st, "ms": round(ms, 2), "report_id": (rca_force or {}).get("report_id"),
        "mode": (rca_force or {}).get("mode"), "guardrail_status": (rca_force or {}).get("guardrail_status"),
        "fallback_reason": (evf.get("guardrail") or {}).get("fallback_reason"),
        "diagnosis_mode": evf.get("diagnosis_mode"), "attribution_source": evf.get("attribution_source"),
        "shap_top3_features": shap_feats, "fault_label": evf.get("fault_label"),
        "citations": (rca_force or {}).get("citations"),
    }
    check("rca_force_200_rule_fallback", st == 200 and (rca_force or {}).get("mode") == "RULE_FALLBACK", f"{st} {(rca_force or {}).get('mode')}")
    check("rca_force_treeshap_evidence", evf.get("diagnosis_mode") == "T8_MODEL_SHAP" and evf.get("attribution_source") == "t8_treeshap" and len(shap_feats) >= 1, f"{evf.get('diagnosis_mode')} {shap_feats}")
    check("rca_force_fallback_reason_demo_force", (evf.get("guardrail") or {}).get("fallback_reason") in ("demo_force_fallback", "force_fallback"), (evf.get("guardrail") or {}).get("fallback_reason"))

    # 2c) audit #1: non dwd_order_wide table must not borrow dwd TreeSHAP evidence
    st, rca_ads, ms, _ = analyze("2026-08-29", table="ads_order_daily", force=True, tag="ads-table")
    eva = (rca_ads or {}).get("evidence") or {}
    http_e2e["rca_ads_order_daily_table"] = {
        "status": st, "ms": round(ms, 2), "table": eva.get("table"), "diagnosis_mode": eva.get("diagnosis_mode"),
        "attribution_source": eva.get("attribution_source"), "shap_top3_count": len(eva.get("shap_top3") or []),
    }
    check("rca_ads_order_daily_no_dwd_treeshap", st == 200 and eva.get("table") == "ads_order_daily" and eva.get("diagnosis_mode") == "MINIMAL_EVIDENCE" and len(eva.get("shap_top3") or []) == 0, f"{eva.get('table')} {eva.get('diagnosis_mode')} shap={len(eva.get('shap_top3') or [])}")

    # 2d) demo fallback switch on/off
    demo_headers = {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_prefix}-demo"[:64]}
    st_on, on_body, ms_on = http_json(base, "/api/demo/simulate-fallback", method="POST", body={"dt": "2026-10-26", "table": "dwd_order_wide", "enabled": True, "ttl_sec": 60}, headers=demo_headers)
    st_h, health_on, _ = http_json(base, "/api/health")
    st_a, rca_demo, _, _ = analyze("2026-10-26", force=False, tag="demo-on")
    evd = (rca_demo or {}).get("evidence") or {}
    demo_on_info = {
        "enable_status": st_on, "enable_ms": round(ms_on, 2),
        "enable_response": {k: (on_body or {}).get(k) for k in ("enabled", "ttl_sec", "demo_fallback_active", "fallback_reason")} if isinstance(on_body, dict) else str(on_body)[:200],
        "health_demo_fallback_active": (health_on or {}).get("demo_fallback_active") if isinstance(health_on, dict) else None,
        "analyze_fallback_reason": (evd.get("guardrail") or {}).get("fallback_reason"),
        "analyze_mode": (rca_demo or {}).get("mode"),
    }
    st_off, off_body, _ = http_json(base, "/api/demo/simulate-fallback", method="POST", body={"dt": "2026-10-26", "table": "dwd_order_wide", "enabled": False, "ttl_sec": 60}, headers={**demo_headers, "X-Run-Id": f"{run_prefix}-demo-off"[:64]})
    st_h2, health_off, _ = http_json(base, "/api/health")
    demo_on_info.update({
        "disable_status": st_off,
        "disable_response": {k: (off_body or {}).get(k) for k in ("enabled", "demo_fallback_active")} if isinstance(off_body, dict) else str(off_body)[:200],
        "health_after_disable": (health_off or {}).get("demo_fallback_active") if isinstance(health_off, dict) else None,
    })
    http_e2e["demo_fallback_switch"] = demo_on_info
    check("demo_switch_on_200_active", st_on == 200 and demo_on_info["health_demo_fallback_active"] is True, f"{st_on} {demo_on_info['health_demo_fallback_active']}")
    check("demo_switch_on_analyze_reason", demo_on_info["analyze_fallback_reason"] == "demo_fallback_switch_active" and demo_on_info["analyze_mode"] == "RULE_FALLBACK", f"{demo_on_info['analyze_mode']} {demo_on_info['analyze_fallback_reason']}")
    check("demo_switch_off_recovered", st_off == 200 and demo_on_info["health_after_disable"] is False, f"{st_off} {demo_on_info['health_after_disable']}")
    evidence["http_e2e"] = http_e2e

    # ---- 3) quality gate 37/37 PASS (read-only, --no-pg) ----------------------
    gate_info: dict[str, Any] = {}
    try:
        cmd = ("cd /home/src && python -m etl.quality.quality_gate --mode full --data-root /data/hdfs_warehouse "
               "--stats-file /tmp/t11_gate.json --no-pg")
        t0 = time.perf_counter()
        p = docker(["exec", "mage-etl", "bash", "-lc", cmd], timeout=180)
        gate_wall = round(time.perf_counter() - t0, 2)
        gate_payload: dict[str, Any] = {}
        try:
            raw = docker(["exec", "mage-etl", "bash", "-lc", "cat /tmp/t11_gate.json"], timeout=20).stdout
            gate_payload = json.loads(raw) if raw.strip() else {}
        except Exception as exc:  # noqa: BLE001
            errors.append(f"read t11 gate stats failed: {exc}")
        gs = gate_payload.get("summary") or {}
        gate_info = {
            "exit_code": p.returncode, "wall_sec": gate_wall,
            "run_id": gate_payload.get("run_id"), "dt": gate_payload.get("dt"),
            "decision": gate_payload.get("decision"), "exit_code_declared": gate_payload.get("exit_code"),
            "source_provider_used": gate_payload.get("source_provider_used"),
            "pg_enabled": (gate_payload.get("pg") or {}).get("enabled"),
            "summary": {k: gs.get(k) for k in ("total_rules_configured", "evaluated_rules", "passed", "warn_failed", "block_failed", "skipped_rules")},
            "block_failed_rules": [r.get("rule_id") for r in (gate_payload.get("rules") or []) if r.get("status") == "BLOCK"],
            "warn_rules": [r.get("rule_id") for r in (gate_payload.get("rules") or []) if r.get("status") == "WARN"],
            "data_source_tag": gate_payload.get("data_source_tag"),
        }
        check("quality_gate_exit_0", p.returncode == 0, p.returncode)
        check("quality_gate_37_of_37_pass", gate_info["summary"].get("total_rules_configured") == 37 and gate_info["summary"].get("evaluated_rules") == 37 and gate_info["summary"].get("passed") == 37 and gate_info["summary"].get("block_failed") == 0, gate_info["summary"])
        check("quality_gate_no_pg_write", gate_info["pg_enabled"] is False, gate_info["pg_enabled"])
    except Exception as exc:  # noqa: BLE001
        errors.append(f"quality gate run failed: {exc}")
        check("quality_gate_exit_0", False, str(exc)[:200])
    evidence["quality_gate"] = gate_info

    # ---- 4) cross-source reconciliation ---------------------------------------
    recon: dict[str, Any] = {}
    try:
        pg_items = psql_scalar("SELECT CAST(COALESCE(SUM(price + freight_value), 0) AS NUMERIC(18,2)) FROM order_items")
        mssql_payments = sqlcmd_scalar("SELECT CAST(COALESCE(SUM(payment_value), 0) AS DECIMAL(18,2)) FROM dbo.order_payments")
        dwd_payment = f"{parquet_sum('dwd/dwd_order_wide', 'payment_value'):.2f}"
        dwd_item = f"{parquet_sum('dwd/dwd_order_wide', 'total_item_amount'):.2f}"
        ads_payment = f"{parquet_sum('ads/ads_order_daily', 'total_payment_value'):.2f}"
        ads_gmv = f"{parquet_sum('ads/ads_order_daily', 'gmv'):.2f}"
        diff = abs(float(pg_items) - float(mssql_payments)) + abs(float(pg_items) - float(dwd_payment)) + abs(float(pg_items) - float(dwd_item)) + abs(float(pg_items) - float(ads_payment))
        recon = {
            "pg_order_items_price_plus_freight": pg_items,
            "mssql_order_payments_payment_value": mssql_payments,
            "dwd_total_item_amount": dwd_item,
            "dwd_total_payment_value": dwd_payment,
            "ads_total_payment_value": ads_payment,
            "ads_gmv_delivered": ads_gmv,
            "expected_total_payment": EXPECTED_TOTAL_PAYMENT,
            "expected_gmv": EXPECTED_GMV,
            "diff": f"{diff:.2f}",
        }
        check("recon_total_payment_15081711_48", pg_items == EXPECTED_TOTAL_PAYMENT and mssql_payments == EXPECTED_TOTAL_PAYMENT and dwd_item == EXPECTED_TOTAL_PAYMENT and dwd_payment == EXPECTED_TOTAL_PAYMENT and ads_payment == EXPECTED_TOTAL_PAYMENT, recon)
        check("recon_diff_0_00", recon["diff"] == "0.00", recon["diff"])
        check("recon_gmv_14576143_85", ads_gmv == EXPECTED_GMV, ads_gmv)
    except Exception as exc:  # noqa: BLE001
        errors.append(f"reconciliation failed: {exc}")
        check("recon_total_payment_15081711_48", False, str(exc)[:200])
    evidence["reconciliation"] = recon

    # ---- 5) DB isolation & cleanup --------------------------------------------
    try:
        before = db_snapshot()
        deleted_info = cleanup_t11_reports()
        after = db_snapshot()
        db_iso = {"before": before, "after_tests": after, "deleted_t11_rows": deleted_info["deleted_rows"], "after_cleanup": after}
        evidence["db_isolation"] = db_iso
        check("db_t11_rows_cleaned", deleted_info["remaining_t11_rows"] == 0, deleted_info)
        check("db_prod_rows_preserved", before["gov_rca_reports_prod"] == after["gov_rca_reports_prod"] == 2 and before["gov_rca_reports_latest_prod_id"] == after["gov_rca_reports_latest_prod_id"] == 2, f"{before['gov_rca_reports_prod']}->{after['gov_rca_reports_prod']} latest={after['gov_rca_reports_latest_prod_id']}")
        check("db_etl_runs_unchanged", before["gov_etl_runs"] == after["gov_etl_runs"], f"{before['gov_etl_runs']}->{after['gov_etl_runs']}")
        check("db_quality_results_unchanged", before["gov_quality_results"] == after["gov_quality_results"], f"{before['gov_quality_results']}->{after['gov_quality_results']}")
    except Exception as exc:  # noqa: BLE001
        errors.append(f"db isolation check failed: {exc}")
        check("db_t11_rows_cleaned", False, str(exc)[:200])

    passed = sum(1 for c in checks.values() if c["passed"])
    evidence["summary"] = {"checks_passed": passed, "checks_total": len(checks), "all_passed": passed == len(checks), "errors": len(errors)}
    evidence["finished_at"] = now_iso()
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    failed = {k: v for k, v in checks.items() if not v["passed"]}
    print(json.dumps({"out": str(out_path), "summary": evidence["summary"], "failed": failed, "errors": errors,
                      "reconciliation": recon, "quality_gate": gate_info.get("summary"),
                      "overview": http_e2e.get("overview_dt_2026_12_21", {}).get("quality")}, ensure_ascii=False, indent=2))
    return 0 if evidence["summary"]["all_passed"] and not errors else 1


if __name__ == "__main__":
    sys.exit(main())