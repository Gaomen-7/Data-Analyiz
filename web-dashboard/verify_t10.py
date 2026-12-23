r"""T10 看板验收脚本（宿主机执行；经 Nginx 反代端口 8080 做 HTTP 全链路联调 + 全栈 6 容器健康检查）。

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t10.py
    # 可选：--base-url http://localhost:8080 --ui-check-json <headless UI check result.json>

验收项：
  1) 全栈 6 容器 docker inspect：running + healthy、mem_limit 与预算（web 0.5g / 既有 5 容器未改动 / 合计 10.0 GiB）；
  2) 静态托管：GET / 200、/healthz 200、index.html 无外网 CDN、/assets/*.js|css 200 且包含护栏状态与 API 前缀标记；
  3) Nginx 代理真实接口：/api/health、/api/dashboard/overview?dt=2026-12-21（契约校验）、非法 dt → 400；
  4) 交互接口（真实写入 DRILL/隔离 run_id）：/api/rca/analyze（force_fallback=true 与默认路径）、
     /api/demo/simulate-fallback（开启 60s TTL → 关闭），校验 mode/guardrail/citations/shap_top3/SQL 只读；
  5) 记录隔离与清理：交互前后 gov_rca_reports 的 PROD 基线 / gov_etl_runs / gov_quality_results 计数不变，
     t10-* 演练记录清理为 0；
  6) 落盘 logs/t10_acceptance_stats.json（可选合并浏览器端 ui_check_result.json 摘要）。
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
CITATION_RE = re.compile(r"^(DOC-[A-Z]+-\d+|CASE-\d+|SOP-\d+)$")


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker_exe() -> str:
    found = shutil.which("docker")
    if found:
        return found
    candidates = [
        Path(os.path.expandvars(r"C:\Users\admin\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe")),
        Path(r"C:\Program Files\Docker\Docker\resources\bin\docker.exe"),
    ]
    for c in candidates:
        if c.exists():
            return str(c)
    return "docker"


DOCKER = docker_exe()


def docker(args: list[str], timeout: float = 40.0) -> subprocess.CompletedProcess:
    return subprocess.run([DOCKER, *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


def docker_inspect(name: str) -> dict[str, Any]:
    p = docker(["inspect", name], timeout=15)
    if p.returncode != 0:
        raise RuntimeError(f"docker inspect {name} failed: {p.stderr.strip()}")
    return json.loads(p.stdout)[0]


def http_json(base: str, path: str, method: str = "GET", body: dict | None = None,
              headers: dict[str, str] | None = None, timeout: float = 40.0) -> tuple[int, Any, float]:
    import time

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
            elapsed = (time.perf_counter() - t0) * 1000.0
            try:
                return resp.status, json.loads(raw), elapsed
            except json.JSONDecodeError:
                return resp.status, raw, elapsed
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        elapsed = (time.perf_counter() - t0) * 1000.0
        try:
            return exc.code, json.loads(raw), elapsed
        except json.JSONDecodeError:
            return exc.code, raw, elapsed


def http_text(base: str, path: str, timeout: float = 20.0) -> tuple[int, str, dict[str, str], float]:
    import time

    url = base.rstrip("/") + path
    req = urllib.request.Request(url, method="GET")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, raw, dict(resp.headers), (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return exc.code, raw, dict(exc.headers), (time.perf_counter() - t0) * 1000.0


def psql_scalar(sql: str) -> str:
    p = docker(["exec", "pg-meta-source", "psql", "-U", "dataops", "-d", "bigdata_gov", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", sql], timeout=25)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def db_snapshot() -> dict[str, Any]:
    return {
        "gov_rca_reports_total": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports") or 0),
        "gov_rca_reports_prod": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0),
        "gov_rca_reports_latest_prod_id": int(psql_scalar("SELECT COALESCE(MAX(report_id), 0) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0),
        "gov_rca_reports_t10_isolated": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't10-%'") or 0),
        "gov_etl_runs": int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0),
        "gov_quality_results": int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0),
    }


def cleanup_t10_reports() -> int:
    out = psql_scalar("DELETE FROM gov_rca_reports WHERE run_id LIKE 't10-%' RETURNING report_id")
    remaining = int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE run_id LIKE 't10-%'") or 0)
    if remaining != 0:
        raise RuntimeError(f"t10-* records still present after cleanup: {remaining}")
    lines = [x for x in out.splitlines() if x.strip()]
    return len(lines)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("WEB_BASE_URL", "http://localhost:8080"))
    parser.add_argument("--out", default=str(_LOGS_DIR / "t10_acceptance_stats.json"))
    parser.add_argument("--ui-check-json", default=str(_LOGS_DIR / "t10_ui_check.json"))
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    run_tag = f"t10-accept-{_dt.datetime.now().strftime('%Y%m%d%H%M%S')}"

    stats: dict[str, Any] = {
        "task": "T10",
        "title": "Vue3 四视图治理看板联调验收",
        "generated_at": now_iso(),
        "web_base_url": base,
        "checks": {},
        "errors": [],
        "interactions": {},
        "db_isolation": {},
        "containers": [],
        "stack_memory": {},
        "static_assets": {},
        "api_contract": {},
    }

    def check(name: str, cond: bool, detail: Any = "") -> bool:
        stats["checks"][name] = {"passed": bool(cond), "detail": detail}
        if not cond:
            stats["errors"].append(f"{name}: {detail}")
        return bool(cond)

    # ---------- 1. containers ----------
    containers = []
    total_limit_bytes = 0
    for name, expected_gib in CONTAINERS_EXPECTED_GIB.items():
        try:
            info = docker_inspect(name)
            state = info.get("State", {})
            health = (state.get("Health") or {}).get("Status")
            mem = int((info.get("HostConfig") or {}).get("Memory") or 0)
            total_limit_bytes += mem
            entry = {
                "name": name,
                "container_id": (info.get("Id") or "")[:12],
                "image": (info.get("Config") or {}).get("Image"),
                "status": state.get("Status"),
                "health": health,
                "started_at": state.get("StartedAt"),
                "created": info.get("Created"),
                "mem_limit_bytes": mem,
                "mem_limit_gib": round(mem / (1024 ** 3), 4),
                "expected_mem_limit_gib": expected_gib,
            }
            containers.append(entry)
            check(f"container_{name}_healthy", state.get("Status") == "running" and health == "healthy", f"status={state.get('Status')} health={health}")
            check(f"container_{name}_mem_limit", round(mem / (1024 ** 3), 3) == expected_gib, f"{mem} bytes = {mem / 1024 ** 3:.4f} GiB")
        except Exception as exc:  # noqa: BLE001
            containers.append({"name": name, "error": str(exc)})
            check(f"container_{name}_healthy", False, str(exc))
    stats["containers"] = containers
    budget_bytes = int(STACK_BUDGET_GIB * 1024 ** 3)
    stats["stack_memory"] = {
        "mem_limit_total_bytes": total_limit_bytes,
        "mem_limit_total_gib": round(total_limit_bytes / (1024 ** 3), 4),
        "budget_gib": STACK_BUDGET_GIB,
        "within_budget": abs(total_limit_bytes - budget_bytes) <= 8,  # docker 对 0.7g/0.8g 向下取整的字节误差
        "breakdown_gib": {c["name"]: c.get("mem_limit_gib") for c in containers},
    }
    check("stack_mem_limit_within_10gib", stats["stack_memory"]["within_budget"], stats["stack_memory"])
    web_mem = next((c.get("mem_limit_bytes") for c in containers if c.get("name") == "web-dashboard"), None)
    check("web_mem_limit_le_512mib", web_mem is not None and web_mem <= 512 * 1024 * 1024, f"web mem_limit={web_mem}")

    # ---------- 2. static assets ----------
    try:
        status, html, headers, ms = http_text(base, "/")
        stats["static_assets"]["index"] = {"status": status, "bytes": len(html.encode("utf-8")), "latency_ms": round(ms, 2)}
        check("static_index_200", status == 200 and 'id="app"' in html, f"status={status}")
        refs = re.findall(r'(?:src|href)="([^"]+)"', html)
        external = [r for r in refs if r.startswith("http://") or r.startswith("https://") or r.startswith("//")]
        check("index_no_external_cdn", len(external) == 0, f"refs={refs}")
        assets = [r for r in refs if r.startswith("/assets/")]
        check("index_has_hashed_assets", len(assets) >= 2, f"assets={assets}")
        js_markers = ["SYNTHETIC_OLIST_SCHEMA", "RULE_FALLBACK", "TIMEOUT_FALLBACK", "BLOCKED_SQL", "BLOCKED_NUM", "AI_VERIFIED", "TreeSHAP", "X-Record-Class", "/api/rca/analyze", "/api/dashboard/overview", "/api/demo/simulate-fallback", "不是大模型生成的结论"]
        asset_results = []
        for asset in assets:
            st, body, hdrs, ams = http_text(base, asset)
            entry = {"path": asset, "status": st, "bytes": len(body.encode("utf-8")), "latency_ms": round(ams, 2)}
            if asset.endswith(".js"):
                missing = [m for m in js_markers if m not in body]
                entry["missing_markers"] = missing
                check("js_bundle_contains_contract_markers", len(missing) == 0, f"missing={missing}")
            asset_results.append(entry)
            check(f"asset_200_{Path(asset).name[:18]}", st == 200)
        stats["static_assets"]["assets"] = asset_results
        st_hz, body_hz, _, _ = http_text(base, "/healthz")
        stats["static_assets"]["healthz"] = {"status": st_hz, "body": body_hz.strip()}
        check("static_healthz_200", st_hz == 200 and body_hz.strip() == "ok", f"status={st_hz} body={body_hz!r}")
    except Exception as exc:  # noqa: BLE001
        check("static_index_200", False, str(exc))

    # ---------- 3. API proxy contract ----------
    db_before = db_snapshot()
    stats["db_isolation"]["before"] = db_before
    try:
        st, health, ms = http_json(base, "/api/health")
        stats["api_contract"]["health"] = {"status": st, "latency_ms": round(ms, 2), "chunk_count": (health or {}).get("kb", {}).get("chunk_count"), "llm_configured": (health or {}).get("llm", {}).get("configured"), "demo_fallback_active": (health or {}).get("demo_fallback_active")}
        check("proxy_health_200", st == 200 and health.get("status") == "ok" and health.get("service") == "ai-rca", f"status={st}")
        check("proxy_health_kb_45", (health.get("kb") or {}).get("chunk_count") == 45, (health.get("kb") or {}).get("chunk_count"))
        check("health_demo_initially_off", health.get("demo_fallback_active") is False, health.get("demo_fallback_active"))

        st, ov, ms = http_json(base, "/api/dashboard/overview?dt=2026-12-21")
        top_keys = sorted(ov.keys()) if isinstance(ov, dict) else []
        q = (ov or {}).get("quality_scores") or {}
        spark = (ov or {}).get("spark_benchmark") or {}
        latest = (ov or {}).get("latest_rca") or {}
        stats["api_contract"]["overview"] = {
            "status": st,
            "latency_ms": round(ms, 2),
            "top_keys": top_keys,
            "dt": (ov or {}).get("dt"),
            "etl_runs_count": len((ov or {}).get("etl_runs") or []),
            "quality_rule_count": q.get("rule_count"),
            "quality_passed_count": q.get("passed_count"),
            "quality_dimensions": len(q.get("dimensions") or []),
            "overall_health": q.get("overall_health"),
            "trend_len": len((ov or {}).get("trend_series") or []),
            "trend_anomaly_days": sum(1 for t in ((ov or {}).get("trend_series") or []) if t.get("is_anomaly")),
            "spark_headline_speedup": ((spark.get("headline_1x") or {}).get("pipeline_elapsed_sec") or {}).get("speedup"),
            "spark_runs": len(spark.get("runs") or []),
            "latest_rca_report_id": latest.get("report_id"),
            "latest_rca_mode": latest.get("mode"),
            "latest_rca_record_class": latest.get("record_class"),
        }
        check("proxy_overview_200", st == 200)
        check("overview_top_keys", set(top_keys) == {"dt", "generated_at", "etl_runs", "quality_scores", "trend_series", "spark_benchmark", "latest_rca"}, top_keys)
        check("overview_quality_contract", q.get("rule_count", 0) >= 36 and len(q.get("dimensions") or []) == 6 and q.get("overall_health") == 100.0, {"rules": q.get("rule_count"), "dims": len(q.get("dimensions") or []), "health": q.get("overall_health")})
        check("overview_trend_30", len((ov or {}).get("trend_series") or []) == 30)
        check("overview_trend_has_anomalies", sum(1 for t in (ov.get("trend_series") or []) if t.get("is_anomaly")) >= 1)
        check("overview_spark_benchmark", bool(spark.get("headline_1x")) and len(spark.get("runs") or []) >= 1, {"headline": bool(spark.get("headline_1x")), "runs": len(spark.get("runs") or [])})
        check("overview_latest_rca_prod", latest.get("mode") in ("AI_VERIFIED", "RULE_FALLBACK") and latest.get("record_class") == "PROD" and latest.get("guardrail_status") in ("PASS", "TIMEOUT_FALLBACK", "BLOCKED_SQL", "BLOCKED_NUM"), {"id": latest.get("report_id"), "mode": latest.get("mode"), "record_class": latest.get("record_class")})

        st_bad, body_bad, _ = http_json(base, "/api/dashboard/overview?dt=2026-13-40")
        check("overview_invalid_dt_400", st_bad == 400, f"status={st_bad}")
    except Exception as exc:  # noqa: BLE001
        check("proxy_overview_200", False, str(exc))

    # ---------- 4. interactive RCA + demo fallback via proxy (DRILL isolated) ----------
    try:
        headers = {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-analyze-force"}
        st, res, ms = http_json(base, "/api/rca/analyze", method="POST", body={"table": "dwd_order_wide", "dt": "2026-11-24", "force_fallback": True}, headers=headers)
        ev = (res or {}).get("evidence") or {}
        guard = ev.get("guardrail") or {}
        citations = (res or {}).get("citations") or []
        sql = (res or {}).get("suggested_sql") or ""
        shape = ev.get("shap_top3") or []
        stats["interactions"]["analyze_force_fallback"] = {
            "status": st, "latency_ms": round(ms, 2), "report_id": (res or {}).get("report_id"),
            "mode": (res or {}).get("mode"), "guardrail_status": (res or {}).get("guardrail_status"),
            "fallback_reason": guard.get("fallback_reason"), "citations": citations,
            "shap_top3_features": [x.get("feature") for x in shape],
            "rag_hit_count": (guard.get("rag") or {}).get("hit_count"),
            "sql_status": (guard.get("sql") or {}).get("status"),
            "sql_checks": (guard.get("sql") or {}).get("checks"),
            "run_id": headers["X-Run-Id"], "record_class": "DRILL",
        }
        check("analyze_force_200", st == 200, f"status={st}")
        check("analyze_force_rule_fallback", res.get("mode") == "RULE_FALLBACK" and res.get("guardrail_status") == "TIMEOUT_FALLBACK", {"mode": res.get("mode"), "guard": res.get("guardrail_status")})
        check("analyze_force_reason", guard.get("fallback_reason") == "demo_force_fallback", guard.get("fallback_reason"))
        check("analyze_has_shap_top3", len(shape) >= 1 and all(x.get("feature") for x in shape), len(shape))
        check("analyze_citations_valid", len(citations) >= 1 and all(CITATION_RE.match(str(c)) for c in citations), citations)
        check("analyze_summary_not_llm", "规则模板降级" in (res.get("summary_md") or ""), (res.get("summary_md") or "")[:60])
        check("analyze_sql_readonly_select", sql.strip().upper().startswith("SELECT") and "LIMIT" in sql.upper() and (guard.get("sql") or {}).get("passed") is True, sql[:120])
        check("analyze_rag_hits", ((guard.get("rag") or {}).get("hit_count") or 0) >= 1, (guard.get("rag") or {}).get("hit_count"))

        headers2 = {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-analyze-default"}
        st2, res2, ms2 = http_json(base, "/api/rca/analyze", method="POST", body={"table": "dwd_order_wide", "dt": "2026-10-26", "force_fallback": False}, headers=headers2)
        guard2 = ((res2 or {}).get("evidence") or {}).get("guardrail") or {}
        stats["interactions"]["analyze_default_no_llm_key"] = {
            "status": st2, "latency_ms": round(ms2, 2), "report_id": (res2 or {}).get("report_id"),
            "mode": (res2 or {}).get("mode"), "guardrail_status": (res2 or {}).get("guardrail_status"),
            "fallback_reason": guard2.get("fallback_reason"), "citations": (res2 or {}).get("citations"),
            "run_id": headers2["X-Run-Id"],
        }
        check("analyze_default_200", st2 == 200)
        check("analyze_default_fallback_no_key", res2.get("mode") == "RULE_FALLBACK" and guard2.get("fallback_reason") == "llm_not_configured", guard2.get("fallback_reason"))

        headers3 = {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-demo-on"}
        st3, res3, ms3 = http_json(base, "/api/demo/simulate-fallback", method="POST", body={"table": "dwd_order_wide", "dt": "2026-12-17", "enabled": True, "ttl_sec": 60}, headers=headers3)
        guard3 = ((res3 or {}).get("evidence") or {}).get("guardrail") or {}
        stats["interactions"]["demo_fallback_on"] = {
            "status": st3, "latency_ms": round(ms3, 2), "report_id": (res3 or {}).get("report_id"),
            "demo_fallback_active": (res3 or {}).get("demo_fallback_active"), "demo_ttl_sec": (res3 or {}).get("demo_ttl_sec"),
            "fallback_reason": guard3.get("fallback_reason"), "run_id": headers3["X-Run-Id"],
        }
        check("demo_on_200", st3 == 200 and res3.get("demo_fallback_active") is True and res3.get("demo_ttl_sec") == 60, {"status": st3, "active": (res3 or {}).get("demo_fallback_active"), "ttl": (res3 or {}).get("demo_ttl_sec")})
        check("demo_on_reason", guard3.get("fallback_reason") == "demo_fallback_switch_active", guard3.get("fallback_reason"))
        st_h, health_on, _ = http_json(base, "/api/health")
        check("demo_on_health_flag", health_on.get("demo_fallback_active") is True, health_on.get("demo_fallback_active"))

        headers4 = {"X-Record-Class": "DRILL", "X-Run-Id": f"{run_tag}-demo-off"}
        st4, res4, ms4 = http_json(base, "/api/demo/simulate-fallback", method="POST", body={"table": "dwd_order_wide", "dt": "2026-12-17", "enabled": False, "ttl_sec": 60}, headers=headers4)
        stats["interactions"]["demo_fallback_off"] = {
            "status": st4, "latency_ms": round(ms4, 2), "report_id": (res4 or {}).get("report_id"),
            "demo_fallback_active": (res4 or {}).get("demo_fallback_active"), "run_id": headers4["X-Run-Id"],
        }
        check("demo_off_200", st4 == 200 and res4.get("demo_fallback_active") is False, {"status": st4, "active": (res4 or {}).get("demo_fallback_active")})
        st_h2, health_off, _ = http_json(base, "/api/health")
        check("demo_off_health_flag", health_off.get("demo_fallback_active") is False)
    except Exception as exc:  # noqa: BLE001
        check("analyze_force_200", False, str(exc))

    # ---------- 5. DB isolation & cleanup ----------
    db_after_tests = db_snapshot()
    stats["db_isolation"]["after_tests"] = db_after_tests
    created = db_after_tests["gov_rca_reports_total"] - db_before["gov_rca_reports_total"]
    check("interactions_created_isolated_rows", created >= 1 and db_after_tests["gov_rca_reports_t10_isolated"] >= created, {"created": created, "t10_rows": db_after_tests["gov_rca_reports_t10_isolated"]})
    check("prod_baseline_untouched_by_tests", db_after_tests["gov_rca_reports_prod"] == db_before["gov_rca_reports_prod"] and db_after_tests["gov_rca_reports_latest_prod_id"] == db_before["gov_rca_reports_latest_prod_id"], {"before": db_before, "after": db_after_tests})
    check("etl_quality_tables_untouched", db_after_tests["gov_etl_runs"] == db_before["gov_etl_runs"] and db_after_tests["gov_quality_results"] == db_before["gov_quality_results"])
    deleted = cleanup_t10_reports()
    db_after = db_snapshot()
    stats["db_isolation"]["deleted_t10_rows"] = deleted
    stats["db_isolation"]["after_cleanup"] = db_after
    check("cleanup_removes_t10_rows", db_after["gov_rca_reports_t10_isolated"] == 0 and deleted >= created, {"deleted": deleted})
    expected_after_total = db_before["gov_rca_reports_total"] - db_before["gov_rca_reports_t10_isolated"]
    stats["db_isolation"]["expected_baseline_after_cleanup"] = expected_after_total
    check("prod_baseline_restored", db_after["gov_rca_reports_total"] == expected_after_total and db_after["gov_rca_reports_prod"] == db_before["gov_rca_reports_prod"] and db_after["gov_rca_reports_latest_prod_id"] == db_before["gov_rca_reports_latest_prod_id"], {"before_total": db_before["gov_rca_reports_total"], "before_t10_rows": db_before["gov_rca_reports_t10_isolated"], "expected_after_total": expected_after_total, "after_total": db_after["gov_rca_reports_total"], "prod_before": db_before["gov_rca_reports_prod"], "prod_after": db_after["gov_rca_reports_prod"]})

    # latest_rca via proxy still points to PROD baseline
    try:
        st_l, ov_l, _ = http_json(base, "/api/dashboard/overview?dt=2026-12-21")
        latest_l = (ov_l or {}).get("latest_rca") or {}
        check("overview_latest_rca_still_prod_after_cleanup", latest_l.get("record_class") == "PROD" and latest_l.get("report_id") == db_after["gov_rca_reports_latest_prod_id"], {"report_id": latest_l.get("report_id"), "record_class": latest_l.get("record_class")})
    except Exception as exc:  # noqa: BLE001
        check("overview_latest_rca_still_prod_after_cleanup", False, str(exc))

    # ---------- 6. optional headless UI check summary ----------
    ui_path = Path(args.ui_check_json) if args.ui_check_json else None
    if ui_path and ui_path.exists():
        try:
            ui = json.loads(ui_path.read_text(encoding="utf-8"))
            checks = ui.get("checks") or {}
            failed = [k for k, v in checks.items() if not (v or {}).get("passed")]
            stats["ui_browser_check"] = {
                "all_checks_passed": bool(ui.get("all_checks_passed")),
                "checks_total": len(checks),
                "checks_failed": failed,
                "console_errors": len(ui.get("console_errors") or []),
                "page_errors": len(ui.get("page_errors") or []),
                "request_failures": len(ui.get("request_failures") or []),
                "interactions": ui.get("interactions") or {},
                "finished_at": ui.get("finished_at"),
            }
            check("ui_browser_check_all_passed", bool(ui.get("all_checks_passed")) and not failed, {"failed": failed})
            check("ui_browser_zero_console_page_errors", len(ui.get("console_errors") or []) == 0 and len(ui.get("page_errors") or []) == 0)
        except Exception as exc:  # noqa: BLE001
            check("ui_browser_check_all_passed", False, f"parse error: {exc}")

    passed = sum(1 for c in stats["checks"].values() if c["passed"])
    total = len(stats["checks"])
    stats["summary"] = {"checks_passed": passed, "checks_total": total, "all_passed": passed == total and not stats["errors"]}
    stats["finished_at"] = now_iso()
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out_path), "checks_passed": passed, "checks_total": total, "all_passed": stats["summary"]["all_passed"], "errors": stats["errors"][:10]}, ensure_ascii=False, indent=2))
    return 0 if stats["summary"]["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())