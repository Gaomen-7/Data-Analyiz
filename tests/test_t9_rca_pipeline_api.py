"""T9 RAG 流水线 / LLM 熔断降级 / FastAPI 接口 / 看板聚合 单测（宿主机与容器均可运行，不依赖外网与真实 PG）。"""
from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

_REPO_ROOT = next(
    (cand for cand in (Path.cwd(), Path(__file__).resolve().parents[1])
     if (cand / "ai-rca-service" / "main.py").exists()),
    Path.cwd(),
)
_RCA_ROOT = str(_REPO_ROOT / "ai-rca-service")
if _RCA_ROOT not in sys.path:
    sys.path.insert(0, _RCA_ROOT)

from dashboard import compute_quality_scores  # noqa: E402
from main import create_app  # noqa: E402
from rag.knowledge_loader import KnowledgeStore  # noqa: E402
from rag.rag_pipeline import (  # noqa: E402
    CircuitBreaker,
    LLMConfig,
    RagPipeline,
    build_safe_template_sql,
)

DOCS_DIR = _REPO_ROOT / "docs"
LOGS_DIR = _REPO_ROOT / "logs"
T8_DT = "2026-08-29"  # amt_mismatch → CASE-003 / SOP-004


@pytest.fixture(scope="module")
def kb_dir(tmp_path_factory) -> Path:
    d = tmp_path_factory.mktemp("t9_chroma_api")
    KnowledgeStore(docs_dir=DOCS_DIR, persist_dir=d, ensure=True)
    return d


def make_pipeline(kb_dir: Path, **overrides) -> RagPipeline:
    kwargs = dict(
        docs_dir=DOCS_DIR,
        persist_dir=kb_dir,
        logs_dir=LOGS_DIR,
        warehouse_root=None,
        enable_live_evidence=False,
        llm_config=LLMConfig(api_key=""),
        top_k=5,
        min_similarity=0.72,
    )
    kwargs.update(overrides)
    return RagPipeline(**kwargs)


class StubRepository:
    enabled = True

    class config:  # noqa: N801 - 模拟 PgConfig 接口
        @staticmethod
        def public_dict():
            return {"host": "stub-pg", "port": 5432, "dbname": "bigdata_gov"}

    def __init__(self):
        self.inserted: list[dict] = []
        self._next = 100

    def insert_report(self, **kwargs):
        self._next += 1
        self.inserted.append(kwargs)
        return self._next

    def latest_dt(self):
        return "2026-12-21"

    def fetch_etl_runs(self, dt, limit=40):
        return [{"run_id": "run-1", "dt": dt, "stage": "INGEST", "status": "SUCCESS",
                 "row_count": 600, "duration_sec": 1.2, "created_at": "2026-12-21T10:00:00"}]

    def fetch_latest_quality_run_id(self, dt, prefer_prod=True):
        return "prod-stub"

    def fetch_quality_rows(self, dt, run_id=None):
        return [
            {"rule_id": "Q-COMP-01", "dimension": "COMPLETENESS", "target_table": "dwd_order_wide",
             "metric_value": 0.0, "threshold_expr": "<=0.005", "passed": True, "severity": "BLOCK"},
            {"rule_id": "Q-COMP-04", "dimension": "COMPLETENESS", "target_table": "ods_order_reviews",
             "metric_value": 0.9957, "threshold_expr": ">=0.99", "passed": True, "severity": "WARN"},
            {"rule_id": "Q-CONS-01", "dimension": "CONSISTENCY", "target_table": "dwd_order_wide",
             "metric_value": 0.0, "threshold_expr": "<=0.0001", "passed": False, "severity": "BLOCK"},
        ]

    def fetch_latest_report(self):
        return None


def _mock_valid_llm(prompts: list | None = None):
    def call(system_prompt: str, user_prompt: str) -> str:
        if prompts is not None:
            prompts.append((system_prompt, user_prompt))
        ev_text = user_prompt.split("【证据包】\n", 1)[1].split("\n\n【检索片段】", 1)[0]
        ev = json.loads(ev_text)
        hits_text = user_prompt.split("【检索片段】", 1)[1].split("【允许的只读表白名单】", 1)[0]
        # 只取检索命中片的标题行锚点（正文里的交叉引用不是本次命中，不应被引用）
        cites = []
        for m in re.findall(r"(?m)^\[((?:CASE|SOP)-\d{3}|DOC-[A-Z]+-\d{2,3})\] title=", hits_text):
            if m not in cites:
                cites.append(m)
        top = ev["shap_top3"][0]
        summary = (
            f"## 归因结论\n分区 {ev['dt']} 的 `{ev['table']}` 命中「{ev['fault_label']}」异动，异常分 {ev['anomaly_score']}，"
            f"首要归因特征 `{top['feature']}` 贡献 {top['contribution']}（[{cites[0]}]，另见 [{cites[-1]}]）。\n"
            f"## 处置建议\n按引用 SOP 执行止损与复核。"
        )
        payload = {
            "summary_md": summary,
            "citations": cites,
            "suggested_sql": f"SELECT stage, run_id, status, duration_sec FROM gov_etl_runs WHERE dt = '{ev['dt']}' ORDER BY created_at DESC LIMIT 20",
        }
        return "```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```"
    return call


# ---------------------------------------------------------------------------
# 确定性降级
# ---------------------------------------------------------------------------
def test_fallback_when_llm_not_configured(kb_dir: Path):
    pipe = make_pipeline(kb_dir)
    res = pipe.analyze("dwd_order_wide", T8_DT)
    assert set(res.keys()) == {"report_id", "mode", "guardrail_status", "latency_ms", "evidence", "summary_md", "citations", "suggested_sql"}
    assert res["report_id"] is None
    assert res["mode"] == "RULE_FALLBACK"
    assert res["guardrail_status"] == "TIMEOUT_FALLBACK"
    assert res["latency_ms"] < 1000
    guard = res["evidence"]["guardrail"]
    assert guard["fallback_reason"] == "llm_not_configured"
    assert guard["llm"]["called"] is False
    assert guard["numeric"]["passed"] is True
    assert guard["citations"]["passed"] is True
    assert "CASE-003" in res["citations"] and "SOP-004" in res["citations"]
    assert res["suggested_sql"].strip().endswith(";")
    assert "LIMIT" in res["suggested_sql"].upper()
    assert "ods_order_payments" in res["suggested_sql"]
    assert "CASE-003" in res["summary_md"] and "SOP-004" in res["summary_md"]
    # 数值核验：摘要必须通过，且降级输出不编造引用
    assert res["evidence"]["shap_top3"]
    assert res["evidence"]["anomaly_score_source"] == "t8_xgboost_model_probability"


def test_fallback_without_rag_hits_states_no_match(kb_dir: Path):
    # 构造一份没有任何故障概念的证据查询，验证检索为空时不引用任何知识片段
    pipe = make_pipeline(kb_dir)
    hits = pipe.retrieve("完全无关的天气问题：今天晴转多云")
    assert hits == []
    summary, num, cit = pipe._safe_fallback_summary(
        {"dt": "2026-12-21", "table": "dwd_order_wide", "fault_label": "基线正常巡检", "anomaly_type": "none",
         "overt": False, "anomaly_score": 0.05, "anomaly_score_source": "live", "evidence_source": "test",
         "shap_top3": []},
        [], "llm_not_configured", "TIMEOUT_FALLBACK", "", [0.05], [],
    )
    assert "未检索到相似度达到门槛的约定知识片段" in summary
    assert num["passed"] and cit["passed"]
    assert "[" not in summary.split("## 知识库引用（限源 RAG）")[1].split("##")[0].replace("（限源 RAG）", "")


# ---------------------------------------------------------------------------
# LLM 正常路径与护栏拦截
# ---------------------------------------------------------------------------
def test_ai_verified_success(kb_dir: Path):
    prompts: list = []
    pipe = make_pipeline(
        kb_dir,
        llm_config=LLMConfig(api_key="sk-test-valid-key-0001", timeout_sec=2.0),
        llm_callable=_mock_valid_llm(prompts),
    )
    res = pipe.analyze("dwd_order_wide", T8_DT)
    assert res["mode"] == "AI_VERIFIED"
    assert res["guardrail_status"] == "PASS"
    assert res["report_id"] is None
    assert res["citations"] and set(res["citations"]) <= {"DOC-METRIC-03", "SOP-004", "CASE-003"}
    assert res["suggested_sql"].endswith(";") and "LIMIT 20" in res["suggested_sql"]
    guard = res["evidence"]["guardrail"]
    assert guard["llm"]["called"] is True and guard["llm"]["error"] is None
    assert guard["numeric"]["passed"] and guard["citations"]["passed"] and guard["sql"]["passed"]
    assert pipe.breaker.state == "closed"
    assert len(prompts) == 1
    # Prompt 包含证据包、检索片段、白名单约束与防幻觉要求
    system_prompt, user_prompt = prompts[0]
    assert "只依据" in system_prompt and "禁止编造" in system_prompt
    assert "【证据包】" in user_prompt and "【检索片段】" in user_prompt and "dwd_order_wide" in user_prompt


def test_llm_blocked_sql_triggers_fallback(kb_dir: Path):
    def malicious_llm(system_prompt: str, user_prompt: str) -> str:
        ev = json.loads(user_prompt.split("【证据包】\n", 1)[1].split("\n\n【检索片段】", 1)[0])
        top = ev["shap_top3"][0]
        return json.dumps({
            "summary_md": f"分区 {ev['dt']} 异动，异常分 {ev['anomaly_score']}，主因 {top['feature']} 贡献 {top['contribution']}（[CASE-003]/[SOP-004]）。",
            "citations": ["CASE-003", "SOP-004"],
            "suggested_sql": "SELECT * FROM dwd_order_wide LIMIT 10; DROP TABLE dwd_order_wide",
        }, ensure_ascii=False)

    pipe = make_pipeline(kb_dir, llm_config=LLMConfig(api_key="sk-test-valid-key-0002"), llm_callable=malicious_llm)
    res = pipe.analyze("dwd_order_wide", T8_DT)
    assert res["mode"] == "RULE_FALLBACK"
    assert res["guardrail_status"] == "BLOCKED_SQL"
    assert res["suggested_sql"].upper().startswith("SELECT")
    assert "DROP" not in res["suggested_sql"].upper()
    guard = res["evidence"]["guardrail"]
    assert guard["fallback_reason"].startswith("sql_guardrail_blocked")
    assert guard["llm_checks"]["sql"]["passed"] is False
    assert "multiple_statements" in guard["sql"]["reason"] or "blocked" in guard["sql"]["reason"].lower() or guard["sql"]["status"] == "BLOCKED_SQL"


def test_llm_numeric_hallucination_triggers_blocked_num(kb_dir: Path):
    def hallucinating_llm(system_prompt: str, user_prompt: str) -> str:
        return json.dumps({
            "summary_md": "分区 2026-08-29 出现 99.9% 的异常订单（[CASE-003]/[SOP-004]）。",
            "citations": ["CASE-003", "SOP-004"],
            "suggested_sql": "SELECT * FROM gov_etl_runs WHERE dt = '2026-08-29' LIMIT 10",
        }, ensure_ascii=False)

    pipe = make_pipeline(kb_dir, llm_config=LLMConfig(api_key="sk-test-valid-key-0003"), llm_callable=hallucinating_llm)
    res = pipe.analyze("dwd_order_wide", T8_DT)
    assert res["mode"] == "RULE_FALLBACK"
    assert res["guardrail_status"] == "BLOCKED_NUM"
    guard = res["evidence"]["guardrail"]
    assert guard["fallback_reason"].startswith("numeric_guardrail_failed")
    assert guard["llm_checks"]["numeric"]["passed"] is False
    assert "99.9%" in guard["llm_checks"]["numeric"]["unsupported"]
    assert guard["numeric"]["passed"] is True  # 最终降级摘要通过数值核验
    assert "99.9%" not in res["summary_md"]


def test_llm_fabricated_citation_triggers_blocked_num(kb_dir: Path):
    def fake_citation_llm(system_prompt: str, user_prompt: str) -> str:
        ev = json.loads(user_prompt.split("【证据包】\n", 1)[1].split("\n\n【检索片段】", 1)[0])
        return json.dumps({
            "summary_md": f"分区 {ev['dt']} 异常分 {ev['anomaly_score']}，参见 [CASE-999]。",
            "citations": ["CASE-999"],
            "suggested_sql": "SELECT * FROM gov_etl_runs LIMIT 10",
        }, ensure_ascii=False)

    pipe = make_pipeline(kb_dir, llm_config=LLMConfig(api_key="sk-test-valid-key-0004"), llm_callable=fake_citation_llm)
    res = pipe.analyze("dwd_order_wide", T8_DT)
    assert res["mode"] == "RULE_FALLBACK"
    assert res["guardrail_status"] == "BLOCKED_NUM"
    guard = res["evidence"]["guardrail"]
    assert guard["fallback_reason"].startswith("citation_guardrail_failed")
    assert guard["llm_checks"]["citations"]["unknown"] == ["CASE-999"]
    assert "CASE-999" not in res["summary_md"]
    assert "CASE-999" not in res["citations"]


# ---------------------------------------------------------------------------
# 超时 / 熔断 / 演示开关
# ---------------------------------------------------------------------------
def test_llm_timeout_falls_back_quickly(kb_dir: Path):
    def slow_llm(system_prompt: str, user_prompt: str) -> str:
        time.sleep(1.5)
        return "{}"

    pipe = make_pipeline(
        kb_dir,
        llm_config=LLMConfig(api_key="sk-test-valid-key-0005", timeout_sec=0.2),
        llm_callable=slow_llm,
    )
    res = pipe.analyze("dwd_order_wide", T8_DT)
    assert res["mode"] == "RULE_FALLBACK"
    assert res["guardrail_status"] == "TIMEOUT_FALLBACK"
    assert res["evidence"]["guardrail"]["fallback_reason"] == "llm_timeout"
    assert res["latency_ms"] < 1000
    assert pipe.breaker.consecutive_failures == 1


def test_circuit_breaker_opens_and_recovers():
    clock = {"now": 100.0}
    breaker = CircuitBreaker(failure_threshold=2, cooldown_sec=30.0, time_fn=lambda: clock["now"])
    assert breaker.allow_request()
    breaker.record_failure("boom-1")
    assert breaker.state == "closed"
    assert breaker.allow_request()
    breaker.record_failure("boom-2")
    assert breaker.state == "open" and breaker.open_count == 1
    assert breaker.allow_request() is False
    clock["now"] += 29.0
    assert breaker.allow_request() is False
    clock["now"] += 2.0
    assert breaker.allow_request() is True
    assert breaker.state == "half_open"
    breaker.record_failure("boom-3")
    assert breaker.state == "open" and breaker.open_count == 2
    clock["now"] += 31.0
    assert breaker.allow_request() is True
    breaker.record_success()
    assert breaker.state == "closed" and breaker.consecutive_failures == 0


def test_circuit_breaker_short_circuits_llm_calls(kb_dir: Path):
    calls = {"n": 0}

    def always_fail(system_prompt: str, user_prompt: str) -> str:
        calls["n"] += 1
        raise RuntimeError("upstream 503")

    pipe = make_pipeline(
        kb_dir,
        llm_config=LLMConfig(api_key="sk-test-valid-key-0006"),
        llm_callable=always_fail,
        breaker=CircuitBreaker(failure_threshold=2, cooldown_sec=60.0),
    )
    r1 = pipe.analyze("dwd_order_wide", T8_DT)
    assert r1["mode"] == "RULE_FALLBACK" and r1["guardrail_status"] == "TIMEOUT_FALLBACK"
    assert "llm_error:RuntimeError" in r1["evidence"]["guardrail"]["fallback_reason"]
    r2 = pipe.analyze("dwd_order_wide", T8_DT)
    assert pipe.breaker.state == "open"
    r3 = pipe.analyze("dwd_order_wide", T8_DT)
    assert r3["mode"] == "RULE_FALLBACK"
    assert r3["evidence"]["guardrail"]["fallback_reason"] == "circuit_breaker_open"
    assert calls["n"] == 2  # 熔断打开后不再调用 LLM
    assert r3["latency_ms"] < 500


def test_force_fallback_and_demo_switch(kb_dir: Path):
    calls = {"n": 0}

    def counting_valid(system_prompt: str, user_prompt: str) -> str:
        calls["n"] += 1
        return _mock_valid_llm()(system_prompt, user_prompt)

    pipe = make_pipeline(
        kb_dir,
        llm_config=LLMConfig(api_key="sk-test-valid-key-0007"),
        llm_callable=counting_valid,
    )
    forced = pipe.analyze("dwd_order_wide", T8_DT, force_fallback=True)
    assert forced["mode"] == "RULE_FALLBACK"
    assert forced["evidence"]["guardrail"]["fallback_reason"] == "demo_force_fallback"
    assert calls["n"] == 0

    ttl = pipe.activate_fallback_demo(5)
    assert ttl == 5 and pipe.is_fallback_demo_active()
    demo = pipe.analyze("dwd_order_wide", T8_DT)
    assert demo["mode"] == "RULE_FALLBACK"
    assert demo["evidence"]["guardrail"]["fallback_reason"] == "demo_fallback_switch_active"
    assert calls["n"] == 0

    pipe.deactivate_fallback_demo()
    normal = pipe.analyze("dwd_order_wide", T8_DT)
    assert normal["mode"] == "AI_VERIFIED"
    assert calls["n"] == 1


def test_parse_llm_output_variants():
    payload = {"summary_md": "ok [CASE-001]", "citations": ["[CASE-001]"], "suggested_sql": "SELECT 1"}
    parsed = RagPipeline._parse_llm_output("```json\n" + json.dumps(payload) + "\n```")
    assert parsed["citations"] == ["CASE-001"] and parsed["suggested_sql"] == "SELECT 1"
    parsed2 = RagPipeline._parse_llm_output("prefix " + json.dumps(payload) + " suffix")
    assert parsed2["summary_md"] == "ok [CASE-001]"
    with pytest.raises(ValueError):
        RagPipeline._parse_llm_output("not json at all")
    with pytest.raises(ValueError):
        RagPipeline._parse_llm_output(json.dumps({"summary_md": ""}))


def test_safe_template_sql_for_all_fault_types_passes_guardrail():
    from rag.guardrails import validate_sql

    for fault in ("dup_pk", "null_col", "amt_mismatch", "mongo_missing", "row_drop", "delay_spike", "etl_slow", "baseline_normal"):
        sql = build_safe_template_sql(fault, "2026-08-29")
        res = validate_sql(sql)
        assert res.passed is True, f"{fault}: {res.reason}"
        assert "LIMIT" in (res.sql or "").upper()


# ---------------------------------------------------------------------------
# FastAPI 接口与看板聚合
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def api_bundle(kb_dir: Path):
    pipe = make_pipeline(kb_dir)
    repo = StubRepository()
    app = create_app(pipeline=pipe, repository=repo)
    return TestClient(app), repo, pipe


def test_api_health(api_bundle):
    client, _repo, _pipe = api_bundle
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok" and body["service"] == "ai-rca"
    assert body["kb"]["chunk_count"] == 45
    assert body["kb"]["embedding_method"] == "deterministic_hash_char_ngram_lexicon_v1"
    assert body["llm"]["configured"] is False


def test_api_analyze_success_and_record_isolation(api_bundle):
    client, repo, _pipe = api_bundle
    resp = client.post(
        "/api/rca/analyze",
        json={"table": "dwd_order_wide", "dt": T8_DT, "force_fallback": False},
        headers={"X-Record-Class": "VERIFY", "X-Run-Id": "t9-test-run"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["report_id"] == repo._next
    assert body["mode"] == "RULE_FALLBACK"
    assert body["guardrail_status"] == "TIMEOUT_FALLBACK"
    assert body["citations"] and "CASE-003" in body["citations"]
    assert body["evidence"]["guardrail"]["fallback_reason"] == "llm_not_configured"
    saved = repo.inserted[-1]
    assert saved["record_class"] == "VERIFY" and saved["run_id"] == "t9-test-run"
    assert saved["dt"] == T8_DT and saved["target_table"] == "dwd_order_wide"


def test_api_analyze_validation_errors(api_bundle):
    client, _repo, _pipe = api_bundle
    assert client.post("/api/rca/analyze", json={"dt": "2026/08/29"}).status_code == 400
    assert client.post("/api/rca/analyze", json={"dt": "2026-13-40"}).status_code == 400
    assert client.post("/api/rca/analyze", json={"table": "secret_table"}).status_code == 400
    assert client.get("/api/dashboard/overview?dt=bad-date").status_code == 400


def test_api_simulate_fallback_endpoint(api_bundle):
    client, repo, _pipe = api_bundle
    resp = client.post("/api/demo/simulate-fallback", json={"dt": T8_DT, "enabled": True, "ttl_sec": 5})
    assert resp.status_code == 200
    body = resp.json()
    assert body["mode"] == "RULE_FALLBACK"
    assert body["demo_fallback_active"] is True and body["demo_ttl_sec"] == 5
    assert body["evidence"]["guardrail"]["fallback_reason"] == "demo_fallback_switch_active"
    assert repo.inserted[-1]["record_class"] == "DRILL"

    off = client.post("/api/demo/simulate-fallback", json={"dt": T8_DT, "enabled": False})
    assert off.status_code == 200
    assert off.json()["demo_fallback_active"] is False
    assert off.json()["evidence"]["guardrail"]["fallback_reason"] == "llm_not_configured"


def test_compute_quality_scores_formula():
    rows = [
        {"rule_id": "Q-COMP-01", "dimension": "COMPLETENESS", "target_table": "dwd_order_wide",
         "metric_value": 0.0, "threshold_expr": "<=0.005", "passed": True, "severity": "BLOCK"},
        {"rule_id": "Q-COMP-02", "dimension": "COMPLETENESS", "target_table": "dwd_order_wide",
         "metric_value": 0.02, "threshold_expr": "<=0.005", "passed": False, "severity": "BLOCK"},
        {"rule_id": "Q-COMP-04", "dimension": "COMPLETENESS", "target_table": "ods_order_reviews",
         "metric_value": 0.99, "threshold_expr": ">=0.99", "passed": False, "severity": "WARN"},
        {"rule_id": "Q-ACC-01", "dimension": "ACCURACY", "target_table": "dwd_order_wide",
         "metric_value": 0.0, "threshold_expr": "=0", "passed": True, "severity": "WARN"},
    ]
    res = compute_quality_scores(rows, "2026-12-21", "prod-x")
    dims = {d["dimension"]: d for d in res["dimensions"]}
    # COMPLETENESS: passed weight 2 / total 5 -> 40.0；ACCURACY: 1/1 -> 100.0；overall = 70.0
    assert dims["COMPLETENESS"]["score"] == 40.0
    assert dims["ACCURACY"]["score"] == 100.0
    assert res["overall_health"] == 70.0
    assert res["rule_count"] == 4 and res["passed_count"] == 2
    assert compute_quality_scores([], "2026-12-21")["overall_health"] is None


def test_api_dashboard_overview(api_bundle):
    client, _repo, _pipe = api_bundle
    resp = client.get("/api/dashboard/overview?dt=2026-12-21")
    assert resp.status_code == 200
    body = resp.json()
    assert set(body.keys()) >= {"etl_runs", "quality_scores", "trend_series", "spark_benchmark", "latest_rca"}
    assert body["dt"] == "2026-12-21"
    assert len(body["etl_runs"]) == 1 and body["etl_runs"][0]["stage"] == "INGEST"
    # stub 规则：完整性 BLOCK pass(2) + WARN pass(1) = 3/3 → 100.0；一致性 BLOCK fail = 0/2 → 0.0；六维平均 = 50.0
    assert body["quality_scores"]["overall_health"] == 50.0
    assert len(body["trend_series"]) == 30
    assert body["trend_series"][-1]["dt"] == "2026-12-21"
    anomalies = [d for d in body["trend_series"] if d["is_anomaly"]]
    assert len(anomalies) >= 2  # 近 30 天含 2026-11-24 / 2026-12-05 / 2026-12-17 注入异常日
    assert anomalies[0]["anomaly_type"] is not None and anomalies[0]["anomaly_score"] is not None
    assert body["spark_benchmark"]["headline_1x"]["pipeline_elapsed_sec"]["speedup"] == 1.19
    assert body["latest_rca"] is None