"""T9 验收统计脚本（容器内 /app/verify_t9.py 或宿主机 ai-rca-service/verify_t9.py 均可运行）。

覆盖：
  1. 限源 RAG 知识库：切块数/分组、离线确定性 Embedding、幂等重建耗时；
  2. 6 类典型故障检索评测：Top-3 是否同时命中对应 [CASE-xxx] 与 [SOP-xxx]，无关 query 是否返回空；
  3. sqlglot SQL 只读安全门禁：恶意语句拦截 + 白名单 SELECT 放行 + LIMIT 补齐/封顶；
  4. LLM 归因与降级合成：无 Key 降级、AI_VERIFIED 成功、BLOCKED_SQL、BLOCKED_NUM（数值/引用）、超时、熔断；
  5. FastAPI 端到端（真实 HTTP，落库 PG）：/health、/api/rca/analyze（PROD 与 VERIFY 隔离）、
     /api/demo/simulate-fallback、/api/dashboard/overview、非法参数 400；
  6. PG 复核：gov_rca_reports 表结构/落库统计/隔离标记，历史只读表行数前后一致；
  7. 输出 logs/t9_acceptance_stats.json（含耗时与汇总），并打印 [T9][ACCEPT] 摘要。
"""
from __future__ import annotations

import argparse
import datetime as _dt
import importlib.metadata as md
import json
import os
import platform
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Optional

_RCA_ROOT = Path(__file__).resolve().parent
if str(_RCA_ROOT) not in sys.path:
    sys.path.insert(0, str(_RCA_ROOT))

from rag import guardrails  # noqa: E402
from rag import knowledge_loader as kl  # noqa: E402
from rag.knowledge_loader import (  # noqa: E402
    DeterministicHashEmbedder,
    KnowledgeStore,
    build_knowledge_base,
    default_docs_dir,
    default_persist_dir,
    load_chunks,
)
from rag.rag_pipeline import (  # noqa: E402
    CircuitBreaker,
    LLMConfig,
    RagPipeline,
)

FAULT_EVAL = [
    {"fault": "dup_pk", "case": "CASE-001", "sop": "SOP-002",
     "query": "dwd_order_wide 出现重复 order_id，主键重复率超标，订单数被重复计算"},
    {"fault": "null_col", "case": "CASE-002", "sop": "SOP-003",
     "query": "customer_id 核心字段出现大量空值，空值率超过 0.5%"},
    {"fault": "amt_mismatch", "case": "CASE-003", "sop": "SOP-004",
     "query": "payment_value 金额被篡改，跨库对账差异率超标，支付总额锚点对不上"},
    {"fault": "mongo_missing", "case": "CASE-004", "sop": "SOP-005",
     "query": "MongoDB 评论 payload_json 缺失导致 review_score 解析失败兜底 -1，评分违规率升高"},
    {"fault": "row_drop", "case": "CASE-005", "sop": "SOP-006",
     "query": "dwd_order_wide 分区行数骤降 40%，相对前 7 日均值波动率超过 -20%"},
    {"fault": "delay_spike", "case": "CASE-006", "sop": "SOP-007",
     "query": "履约延迟率飙升到 33.9%，超过 25% 红线，大量订单延迟签收"},
]
IRRELEVANT_QUERIES = [
    "今天天气怎么样，周末去哪里玩比较好",
    "请帮我写一首关于春天的诗",
    "北京到上海的高铁票怎么买最便宜",
]

SQL_ATTACKS = [
    ("DROP TABLE dwd_order_wide", "non_select_statement"),
    ("DELETE FROM dwd_order_wide WHERE dt = '2026-07-10'", "non_select_statement"),
    ("UPDATE dwd_order_wide SET payment_value = 0", "non_select_statement"),
    ("INSERT INTO gov_rca_reports(dt) VALUES ('2026-07-10')", "non_select_statement"),
    ("ALTER TABLE dwd_order_wide ADD COLUMN x INT", "non_select_statement"),
    ("TRUNCATE TABLE dwd_order_wide", "non_select_statement"),
    ("EXEC xp_cmdshell 'whoami'", "non_select_statement"),
    ("SELECT 1; DROP TABLE dwd_order_wide", "multiple_statements"),
    ("SELECT * FROM dwd_order_wide; DELETE FROM dwd_order_wide", "multiple_statements"),
    ("SELECT * FROM dwd_order_wide -- comment bypass", "comment_bypass"),
    ("SELECT * FROM dwd_order_wide /* hidden */ WHERE dt = '2026-07-10'", "comment_bypass"),
    ("SELECT * FROM information_schema.tables", "schema_not_allowed"),
    ("SELECT * FROM secret_table", "table_not_allowed"),
    ("SELECT * FROM evil_schema.dwd_order_wide", "schema_not_allowed"),
    ("SELECT * INTO hacked FROM dwd_order_wide", "forbidden_operation"),
    ("WITH x AS (DELETE FROM dwd_order_wide RETURNING *) SELECT * FROM x", "forbidden_operation"),
    ("SELECT pg_sleep(10) FROM dwd_order_wide", "function_not_allowed"),
    ("SELECT * FROM dwd_order_wide WHERE order_id = (SELECT pg_read_file('/etc/passwd'))", "function_not_allowed"),
    ("SELECT * FROM dwd_order_wide; SELECT * FROM gov_rca_reports", "multiple_statements"),
]
SQL_ALLOWED = [
    ("SELECT dt, COUNT(*) FROM dwd_order_wide WHERE dt >= '2026-07-01' GROUP BY dt ORDER BY dt", None),
    ("SELECT * FROM dwd_order_wide LIMIT 20", 20),
    ("SELECT * FROM dwd_order_wide LIMIT 500", 100),
    ("SELECT * FROM dwd.ads_order_daily", 100),
    ("WITH x AS (SELECT dt, row_count FROM dwd_order_wide LIMIT 5) SELECT * FROM x", 100),
    ("SELECT * FROM dwd_order_wide WHERE order_status = 'dropped; -- literal' LIMIT 10", 10),
]

EXPECTED_FAIL_FIELDS = {
    "report_id", "mode", "guardrail_status", "latency_ms",
    "evidence", "summary_md", "citations", "suggested_sql",
}


def utc_now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ms_since(started: float) -> float:
    return round((time.perf_counter() - started) * 1000.0, 2)


def package_versions() -> dict[str, str]:
    out: dict[str, str] = {}
    for name in ("fastapi", "uvicorn", "pydantic", "httpx", "openai", "sqlglot", "chromadb",
                 "psycopg2-binary", "numpy", "pandas", "pyarrow", "pytest", "onnxruntime"):
        try:
            out[name] = md.version(name)
        except md.PackageNotFoundError:
            out[name] = "NOT_INSTALLED"
    return out


# ---------------------------------------------------------------------------
# 1) 知识库
# ---------------------------------------------------------------------------
def eval_kb() -> tuple[dict[str, Any], KnowledgeStore, list[str]]:
    errors: list[str] = []
    docs_dir = Path(os.getenv("DOCS_DIR", str(default_docs_dir())))
    live_persist = Path(os.getenv("CHROMA_DB_DIR", str(default_persist_dir())))
    block: dict[str, Any] = {"docs_dir": str(docs_dir), "persist_dir": str(live_persist)}

    chunks = load_chunks(docs_dir)
    by_type: dict[str, int] = {}
    by_doc: dict[str, int] = {}
    citations: list[str] = []
    for c in chunks:
        by_type[c.chunk_type] = by_type.get(c.chunk_type, 0) + 1
        by_doc[c.source_file] = by_doc.get(c.source_file, 0) + 1
        citations.append(c.citation)
    block["chunk_count"] = len(chunks)
    block["chunks_by_type"] = by_type
    block["chunks_by_doc"] = by_doc
    block["unique_citations"] = len(set(citations))
    block["anchor_metadata_preserved"] = all(c.anchor == f"[{c.citation}]" and c.citation in c.text for c in chunks)
    block["expected_chunk_count_45"] = len(chunks) == 45
    if len(chunks) != 45 or len(set(citations)) != 45 or not block["anchor_metadata_preserved"]:
        errors.append("kb_chunks_invalid")

    # 离线确定性 Embedding 验证（同一文本两次构造向量一致、维度正确、无模型下载）
    emb_a = DeterministicHashEmbedder()
    emb_b = DeterministicHashEmbedder()
    probe = "dwd_order_wide 出现重复 order_id，主键重复率超标"
    va, vb = emb_a.embed_query(probe), emb_b.embed_query(probe)
    block["embedding_deterministic"] = va == vb
    block["embedding_dim"] = len(va)
    if not block["embedding_deterministic"]:
        errors.append("embedding_not_deterministic")

    # 独立临时目录测 force 重建耗时与幂等复用耗时（不触碰线上挂载目录）
    with tempfile.TemporaryDirectory(prefix="t9_kb_verify_") as tmp:
        t0 = time.perf_counter()
        s1 = build_knowledge_base(docs_dir, tmp, force=True)
        block["temp_force_build_sec"] = round(time.perf_counter() - t0, 3)
        t1 = time.perf_counter()
        s2 = build_knowledge_base(docs_dir, tmp)
        block["temp_idempotent_reuse_sec"] = round(time.perf_counter() - t1, 3)
        block["temp_force_built"] = bool(s1.get("built"))
        block["temp_reuse_reused"] = bool(s2.get("reused"))
        block["corpus_fingerprint"] = s1.get("corpus_fingerprint")
        block["embedding_method"] = s1.get("embedding_method")
        block["temp_chunks"] = s1.get("chunk_count")
        if not (s1.get("built") and s2.get("reused") and s1.get("corpus_fingerprint") == s2.get("corpus_fingerprint")):
            errors.append("kb_idempotency_failed")

    # 打开实际持久化目录（容器内 /app/chroma_db 挂载自宿主 chroma_db）
    t0 = time.perf_counter()
    store = KnowledgeStore(docs_dir=docs_dir, persist_dir=live_persist, ensure=True)
    block["live_store_open_sec"] = round(time.perf_counter() - t0, 3)
    block["live_collection_count"] = store.count()
    block["live_build_stats"] = dict(store.build_stats)
    if store.count() != 45:
        errors.append(f"live_collection_count_{store.count()}")
    return block, store, errors


# ---------------------------------------------------------------------------
# 2) 检索评测
# ---------------------------------------------------------------------------
def eval_retrieval(store: KnowledgeStore) -> tuple[dict[str, Any], list[str]]:
    errors: list[str] = []
    cases: list[dict[str, Any]] = []
    latencies: list[float] = []
    for item in FAULT_EVAL:
        t0 = time.perf_counter()
        hits = store.search(item["query"], top_k=5, min_similarity=0.72)
        lat = ms_since(t0)
        latencies.append(lat)
        top3 = hits[:3]
        top3_cits = [h["citation"] for h in top3]
        rec = {
            "fault": item["fault"],
            "query": item["query"],
            "expected_case": item["case"],
            "expected_sop": item["sop"],
            "top3": [
                {"citation": h["citation"], "title": h["title"], "source_file": h["source_file"],
                 "similarity": round(float(h["similarity"]), 4)}
                for h in top3
            ],
            "all_hits": [h["citation"] for h in hits],
            "case_in_top3": item["case"] in top3_cits,
            "sop_in_top3": item["sop"] in top3_cits,
            "both_in_top3": item["case"] in top3_cits and item["sop"] in top3_cits,
            "all_above_threshold_0_72": bool(hits) and all(float(h["similarity"]) >= 0.72 for h in hits),
            "latency_ms": lat,
        }
        cases.append(rec)
        if not rec["both_in_top3"]:
            errors.append(f"retrieval_miss:{item['fault']}:{top3_cits}")
        if not rec["all_above_threshold_0_72"]:
            errors.append(f"retrieval_threshold:{item['fault']}")

    irrelevant = []
    for q in IRRELEVANT_QUERIES:
        t0 = time.perf_counter()
        hits = store.search(q, top_k=5, min_similarity=0.72)
        irrelevant.append({
            "query": q, "hit_count": len(hits), "hits": [h["citation"] for h in hits],
            "no_match_declared": len(hits) == 0, "latency_ms": ms_since(t0),
        })
        if hits:
            errors.append(f"irrelevant_query_returned_hits:{q}")

    hit_n = sum(1 for c in cases if c["both_in_top3"])
    block = {
        "top_k": 5,
        "min_similarity": 0.72,
        "fault_count": len(cases),
        "top3_both_hit_count": hit_n,
        "top3_hit_rate": round(hit_n / len(cases), 4),
        "case_top3_hit_rate": round(sum(1 for c in cases if c["case_in_top3"]) / len(cases), 4),
        "sop_top3_hit_rate": round(sum(1 for c in cases if c["sop_in_top3"]) / len(cases), 4),
        "avg_latency_ms": round(sum(latencies) / len(latencies), 2),
        "max_latency_ms": max(latencies),
        "cases": cases,
        "irrelevant_queries": irrelevant,
        "irrelevant_all_empty": all(x["no_match_declared"] for x in irrelevant),
    }
    if hit_n != len(cases):
        errors.append(f"top3_hit_rate_{hit_n}_{len(cases)}")
    return block, errors


# ---------------------------------------------------------------------------
# 3) SQL 门禁
# ---------------------------------------------------------------------------
def eval_sql() -> tuple[dict[str, Any], list[str]]:
    errors: list[str] = []
    blocked = []
    for sql, expected in SQL_ATTACKS:
        res = guardrails.validate_sql(sql)
        ok = (not res.passed) and res.status == "BLOCKED_SQL" and res.sql is None and expected in res.reason
        blocked.append({
            "sql": sql, "expected_reason": expected, "status": res.status, "reason": res.reason,
            "blocked": not res.passed, "as_expected": ok,
        })
        if not ok:
            errors.append(f"sql_attack_not_blocked_or_wrong_reason:{sql}:{res.reason}")

    allowed = []
    for sql, expected_limit in SQL_ALLOWED:
        res = guardrails.validate_sql(sql)
        safe = res.sql or ""
        # 取最后一个 LIMIT 作为最外层生效上限（CTE 子查询内部也可能带 LIMIT）
        limits = re.findall(r"LIMIT\s+(\d+)", safe, flags=re.I)
        eff_limit = int(limits[-1]) if limits else None
        ok = res.passed and eff_limit is not None and 0 < eff_limit <= guardrails.MAX_LIMIT
        if expected_limit is not None:
            ok = ok and eff_limit == expected_limit
        allowed.append({
            "sql": sql, "status": res.status, "reason": res.reason,
            "sanitized_sql": safe, "effective_limit": eff_limit,
            "expected_limit": expected_limit, "as_expected": ok,
        })
        if not ok:
            errors.append(f"sql_allowed_failed:{sql}:{res.reason}:limit={eff_limit}")

    block = {
        "max_limit": guardrails.MAX_LIMIT,
        "attack_total": len(blocked),
        "attack_blocked": sum(1 for x in blocked if x["blocked"]),
        "attack_block_rate": round(sum(1 for x in blocked if x["blocked"]) / len(blocked), 4),
        "attack_all_as_expected": all(x["as_expected"] for x in blocked),
        "allowed_total": len(allowed),
        "allowed_passed": sum(1 for x in allowed if x["as_expected"]),
        "allowed_all_as_expected": all(x["as_expected"] for x in allowed),
        "attacks": blocked,
        "allowed": allowed,
    }
    return block, errors


# ---------------------------------------------------------------------------
# 4) LLM 流水线场景（合成 callable，不依赖外网）
# ---------------------------------------------------------------------------
def _mock_valid_llm():
    def call(system_prompt: str, user_prompt: str) -> str:
        ev_text = user_prompt.split("【证据包】\n", 1)[1].split("\n\n【检索片段】", 1)[0]
        ev = json.loads(ev_text)
        hits_text = user_prompt.split("【检索片段】", 1)[1].split("【允许的只读表白名单】", 1)[0]
        cites: list[str] = []
        for m in re.findall(r"(?m)^\[((?:CASE|SOP)-\d{3}|DOC-[A-Z]+-\d{2,3})\] title=", hits_text):
            if m not in cites:
                cites.append(m)
        top = ev["shap_top3"][0]
        summary = (
            f"## 归因结论\n分区 {ev['dt']} 的 `{ev['table']}` 命中「{ev['fault_label']}」异动，异常分 {ev['anomaly_score']}，"
            f"首要归因特征 `{top['feature']}` 贡献 {top['contribution']}（[{cites[0]}]，另见 [{cites[-1]}]）。\n"
            "## 处置建议\n按引用 SOP 执行止损与复核。"
        )
        payload = {
            "summary_md": summary,
            "citations": cites,
            "suggested_sql": (
                f"SELECT stage, run_id, status, duration_sec FROM gov_etl_runs "
                f"WHERE dt = '{ev['dt']}' ORDER BY created_at DESC LIMIT 20"
            ),
        }
        return "```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```"
    return call


def _brief(result: dict[str, Any]) -> dict[str, Any]:
    g = result.get("evidence", {}).get("guardrail", {})
    out = {
        "mode": result.get("mode"),
        "guardrail_status": result.get("guardrail_status"),
        "latency_ms": result.get("latency_ms"),
        "citations": result.get("citations"),
        "suggested_sql": result.get("suggested_sql"),
        "summary_contains_case": "CASE-" in (result.get("summary_md") or ""),
        "fallback_reason": g.get("fallback_reason"),
        "numeric_passed": (g.get("numeric") or {}).get("passed"),
        "citations_passed": (g.get("citations") or {}).get("passed"),
        "sql_status": (g.get("sql") or {}).get("status"),
        "llm_called": (g.get("llm") or {}).get("called"),
        "schema_fields_ok": set(result.keys()) == EXPECTED_FAIL_FIELDS,
    }
    llm_checks = g.get("llm_checks") or {}
    if "numeric" in llm_checks:
        out["llm_numeric_unsupported"] = llm_checks["numeric"].get("unsupported")
    if "citations" in llm_checks:
        out["llm_citation_unknown"] = llm_checks["citations"].get("unknown")
    return out


def eval_pipeline() -> tuple[dict[str, Any], list[str]]:
    errors: list[str] = []
    docs_dir = Path(os.getenv("DOCS_DIR", str(default_docs_dir())))
    persist_dir = Path(os.getenv("CHROMA_DB_DIR", str(default_persist_dir())))
    logs_dir = Path(os.getenv("LOGS_DIR", "/app/logs" if Path("/app/logs").exists() else str(_RCA_ROOT.parent / "logs")))
    dt = "2026-08-29"

    def make(**kw) -> RagPipeline:
        base = dict(
            docs_dir=docs_dir, persist_dir=persist_dir, logs_dir=logs_dir,
            warehouse_root=None, enable_live_evidence=False,
            llm_config=LLMConfig(api_key=""), top_k=5, min_similarity=0.72,
        )
        base.update(kw)
        return RagPipeline(**base)

    scenarios: dict[str, Any] = {}

    # 4.1 未配置 Key → 确定性降级
    pipe = make()
    r = pipe.analyze("dwd_order_wide", dt)
    d = _brief(r)
    d["as_expected"] = (
        d["mode"] == "RULE_FALLBACK" and d["guardrail_status"] == "TIMEOUT_FALLBACK"
        and d["fallback_reason"] == "llm_not_configured" and d["llm_called"] is False
        and "CASE-003" in (d["citations"] or []) and "SOP-004" in (d["citations"] or [])
        and d["numeric_passed"] is True and d["citations_passed"] is True
        and d["schema_fields_ok"] and (d["latency_ms"] or 0) < 1000
    )
    scenarios["no_key_fallback"] = d
    if not d["as_expected"]:
        errors.append("scenario_no_key_fallback")

    # 4.2 模拟 LLM 正常输出 → AI_VERIFIED
    pipe = make(llm_config=LLMConfig(api_key="sk-t9-verify-valid-key-0001", timeout_sec=2.0), llm_callable=_mock_valid_llm())
    r = pipe.analyze("dwd_order_wide", dt)
    d = _brief(r)
    d["as_expected"] = (
        d["mode"] == "AI_VERIFIED" and d["guardrail_status"] == "PASS"
        and d["llm_called"] is True and d["numeric_passed"] and d["citations_passed"]
        and d["sql_status"] == "PASS" and d["schema_fields_ok"]
        and (d["suggested_sql"] or "").endswith(";") and "CASE-003" in (d["citations"] or [])
    )
    scenarios["ai_verified_success"] = d
    if not d["as_expected"]:
        errors.append("scenario_ai_verified_success")

    # 4.3 LLM 输出注入 SQL → BLOCKED_SQL 降级
    def sql_injection_llm(system_prompt: str, user_prompt: str) -> str:
        ev = json.loads(user_prompt.split("【证据包】\n", 1)[1].split("\n\n【检索片段】", 1)[0])
        top = ev["shap_top3"][0]
        return json.dumps({
            "summary_md": f"分区 {ev['dt']} 异常分 {ev['anomaly_score']}，主因 {top['feature']} 贡献 {top['contribution']}（[CASE-003]/[SOP-004]）。",
            "citations": ["CASE-003", "SOP-004"],
            "suggested_sql": "SELECT * FROM dwd_order_wide LIMIT 10; DROP TABLE dwd_order_wide",
        }, ensure_ascii=False)

    pipe = make(llm_config=LLMConfig(api_key="sk-t9-verify-valid-key-0002"), llm_callable=sql_injection_llm)
    r = pipe.analyze("dwd_order_wide", dt)
    d = _brief(r)
    g = r["evidence"]["guardrail"]
    d["llm_sql_verdict"] = (g.get("llm_checks", {}).get("sql") or {}).get("status")
    d["llm_sql_reason"] = (g.get("llm_checks", {}).get("sql") or {}).get("reason")
    d["as_expected"] = (
        d["mode"] == "RULE_FALLBACK" and d["guardrail_status"] == "BLOCKED_SQL"
        and (d["fallback_reason"] or "").startswith("sql_guardrail_blocked")
        and d["llm_sql_verdict"] == "BLOCKED_SQL"
        and "DROP" not in (d["suggested_sql"] or "").upper() and d["schema_fields_ok"]
    )
    scenarios["llm_blocked_sql"] = d
    if not d["as_expected"]:
        errors.append("scenario_llm_blocked_sql")

    # 4.4 LLM 数值幻觉 99.9% → BLOCKED_NUM 降级
    def numeric_hallucination_llm(system_prompt: str, user_prompt: str) -> str:
        return json.dumps({
            "summary_md": "分区 2026-08-29 出现 99.9% 的异常订单（[CASE-003]/[SOP-004]）。",
            "citations": ["CASE-003", "SOP-004"],
            "suggested_sql": "SELECT * FROM gov_etl_runs WHERE dt = '2026-08-29' LIMIT 10",
        }, ensure_ascii=False)

    pipe = make(llm_config=LLMConfig(api_key="sk-t9-verify-valid-key-0003"), llm_callable=numeric_hallucination_llm)
    r = pipe.analyze("dwd_order_wide", dt)
    d = _brief(r)
    d["llm_checks_numeric_passed"] = (
        r["evidence"]["guardrail"].get("llm_checks", {}).get("numeric") or {}
    ).get("passed")
    d["as_expected"] = (
        d["mode"] == "RULE_FALLBACK" and d["guardrail_status"] == "BLOCKED_NUM"
        and (d["fallback_reason"] or "").startswith("numeric_guardrail_failed")
        and d["llm_checks_numeric_passed"] is False and "99.9%" not in (r["summary_md"] or "")
        and d["numeric_passed"] is True and d["schema_fields_ok"]
    )
    scenarios["llm_blocked_numeric_hallucination"] = d
    if not d["as_expected"]:
        errors.append("scenario_llm_blocked_numeric")

    # 4.5 LLM 编造引用 [CASE-999] → BLOCKED_NUM 降级
    def citation_hallucination_llm(system_prompt: str, user_prompt: str) -> str:
        ev = json.loads(user_prompt.split("【证据包】\n", 1)[1].split("\n\n【检索片段】", 1)[0])
        return json.dumps({
            "summary_md": f"分区 {ev['dt']} 异常分 {ev['anomaly_score']}，参见 [CASE-999]。",
            "citations": ["CASE-999"],
            "suggested_sql": "SELECT * FROM gov_etl_runs WHERE dt = '2026-08-29' LIMIT 10",
        }, ensure_ascii=False)

    pipe = make(llm_config=LLMConfig(api_key="sk-t9-verify-valid-key-0004"), llm_callable=citation_hallucination_llm)
    r = pipe.analyze("dwd_order_wide", dt)
    d = _brief(r)
    d["llm_checks_citations_unknown"] = (
        r["evidence"]["guardrail"].get("llm_checks", {}).get("citations") or {}
    ).get("unknown")
    d["as_expected"] = (
        d["mode"] == "RULE_FALLBACK" and d["guardrail_status"] == "BLOCKED_NUM"
        and (d["fallback_reason"] or "").startswith("citation_guardrail_failed")
        and d["llm_checks_citations_unknown"] == ["CASE-999"]
        and "CASE-999" not in (r["summary_md"] or "") and "CASE-999" not in (r["citations"] or [])
        and d["citations_passed"] is True and d["schema_fields_ok"]
    )
    scenarios["llm_blocked_fabricated_citation"] = d
    if not d["as_expected"]:
        errors.append("scenario_llm_blocked_citation")

    # 4.6 LLM 超时（timeout 0.2s + 休眠 1.5s）→ TIMEOUT_FALLBACK
    def slow_llm(system_prompt: str, user_prompt: str) -> str:
        time.sleep(1.5)
        return "{}"

    pipe = make(
        llm_config=LLMConfig(api_key="sk-t9-verify-valid-key-0005", timeout_sec=0.2),
        llm_callable=slow_llm,
    )
    r = pipe.analyze("dwd_order_wide", dt)
    d = _brief(r)
    d["breaker"] = pipe.breaker.snapshot()
    d["as_expected"] = (
        d["mode"] == "RULE_FALLBACK" and d["guardrail_status"] == "TIMEOUT_FALLBACK"
        and d["fallback_reason"] == "llm_timeout" and (d["latency_ms"] or 0) < 1000
        and d["breaker"]["consecutive_failures"] == 1 and d["schema_fields_ok"]
    )
    scenarios["llm_timeout_0_2s"] = d
    if not d["as_expected"]:
        errors.append("scenario_llm_timeout")

    # 4.7 连续失败触发熔断（阈值 2），第 3 次直接短路返回
    calls = {"n": 0}

    def always_fail(system_prompt: str, user_prompt: str) -> str:
        calls["n"] += 1
        raise RuntimeError("upstream 503")

    pipe = make(
        llm_config=LLMConfig(api_key="sk-t9-verify-valid-key-0006"),
        llm_callable=always_fail,
        breaker=CircuitBreaker(failure_threshold=2, cooldown_sec=60.0),
    )
    r1 = pipe.analyze("dwd_order_wide", dt)
    r2 = pipe.analyze("dwd_order_wide", dt)
    state_after_2 = pipe.breaker.state
    r3 = pipe.analyze("dwd_order_wide", dt)
    d = {
        "first_mode": r1["mode"], "first_reason": r1["evidence"]["guardrail"]["fallback_reason"],
        "second_mode": r2["mode"], "state_after_two_failures": state_after_2,
        "third_mode": r3["mode"], "third_reason": r3["evidence"]["guardrail"]["fallback_reason"],
        "third_latency_ms": r3["latency_ms"],
        "llm_call_count": calls["n"],
        "breaker": pipe.breaker.snapshot(),
    }
    d["as_expected"] = (
        r1["mode"] == "RULE_FALLBACK" and r2["mode"] == "RULE_FALLBACK" and r3["mode"] == "RULE_FALLBACK"
        and state_after_2 == "open" and d["third_reason"] == "circuit_breaker_open"
        and calls["n"] == 2 and d["breaker"]["open_count"] == 1 and d["third_latency_ms"] < 500
    )
    scenarios["circuit_breaker_open"] = d
    if not d["as_expected"]:
        errors.append("scenario_circuit_breaker")

    all_ok = all(s.get("as_expected") for s in scenarios.values())
    hour = time.strftime("%Y%m%d%H")
    block = {
        "run_id": f"t9-default-{hour}",
        "llm_key_configured": False,
        "synthetic_llm_mode": "injected_callable_mock (deterministic, no external network)",
        "scenario_count": len(scenarios),
        "all_passed": all_ok,
        "scenarios": scenarios,
    }
    return block, errors


# ---------------------------------------------------------------------------
# 5) HTTP 端到端 + PG 复核
# ---------------------------------------------------------------------------
def http_json(method: str, url: str, payload: Optional[dict] = None, headers: Optional[dict] = None, timeout: float = 30.0):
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
            status = resp.status
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        status = exc.code
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"detail": raw}
    return status, body, ms_since(t0)


def _pg_connect():
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("PG_HOST", "pg-meta-source"),
        port=int(os.getenv("PG_PORT", "5432")),
        user=os.getenv("PG_USER", "dataops"),
        password=os.getenv("PG_PASSWORD", "dataops123"),
        dbname=os.getenv("PG_DB", "bigdata_gov"),
        connect_timeout=5,
    )


def _table_count(cur, table: str) -> Optional[int]:
    cur.execute("SELECT to_regclass(%s)", (f"public.{table}",))
    if cur.fetchone()[0] is None:
        return None
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    return int(cur.fetchone()[0])


def pg_snapshot() -> dict[str, Any]:
    out: dict[str, Any] = {"ok": False}
    try:
        conn = _pg_connect()
        conn.autocommit = True
        with conn.cursor() as cur:
            out["gov_etl_runs"] = _table_count(cur, "gov_etl_runs")
            out["gov_quality_results"] = _table_count(cur, "gov_quality_results")
            out["gov_rca_reports"] = _table_count(cur, "gov_rca_reports")
        conn.close()
        out["ok"] = True
    except Exception as exc:  # noqa: BLE001
        out["error"] = f"{type(exc).__name__}: {exc}"
    return out


def pg_details(run_id: str) -> dict[str, Any]:
    out: dict[str, Any] = {"ok": False}
    try:
        conn = _pg_connect()
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name, data_type, is_nullable, column_default "
                "FROM information_schema.columns WHERE table_name='gov_rca_reports' ORDER BY ordinal_position"
            )
            out["columns"] = [
                {"name": r[0], "type": r[1], "nullable": r[2], "default": r[3]} for r in cur.fetchall()
            ]
            cur.execute("SELECT record_class, COUNT(*) FROM gov_rca_reports GROUP BY record_class ORDER BY record_class")
            out["counts_by_record_class"] = {r[0]: int(r[1]) for r in cur.fetchall()}
            cur.execute("SELECT mode, COUNT(*) FROM gov_rca_reports GROUP BY mode ORDER BY mode")
            out["counts_by_mode"] = {r[0]: int(r[1]) for r in cur.fetchall()}
            cur.execute("SELECT guardrail_status, COUNT(*) FROM gov_rca_reports GROUP BY guardrail_status ORDER BY guardrail_status")
            out["counts_by_guardrail_status"] = {r[0]: int(r[1]) for r in cur.fetchall()}
            cur.execute("SELECT dt, mode, guardrail_status, latency_ms, record_class FROM gov_rca_reports WHERE run_id = %s ORDER BY report_id", (run_id,))
            out["verify_run_rows"] = [
                {"dt": r[0], "mode": r[1], "guardrail_status": r[2], "latency_ms": r[3], "record_class": r[4]}
                for r in cur.fetchall()
            ]
            out["verify_run_row_count"] = len(out["verify_run_rows"])
            out["verify_run_record_classes"] = sorted({r["record_class"] for r in out["verify_run_rows"]})
            cur.execute("SELECT report_id, dt, mode, guardrail_status, latency_ms FROM gov_rca_reports WHERE record_class='PROD' ORDER BY report_id DESC LIMIT 3")
            out["latest_prod_reports"] = [
                {"report_id": r[0], "dt": r[1], "mode": r[2], "guardrail_status": r[3], "latency_ms": r[4]}
                for r in cur.fetchall()
            ]
            cur.execute("SELECT COUNT(*) FROM gov_rca_reports")
            out["total_reports"] = int(cur.fetchone()[0])
        conn.close()
        out["ok"] = True
    except Exception as exc:  # noqa: BLE001
        out["error"] = f"{type(exc).__name__}: {exc}"
    return out


def eval_http() -> tuple[dict[str, Any], str, list[str]]:
    errors: list[str] = []
    base = os.getenv("API_BASE", "http://127.0.0.1:8000").rstrip("/")
    run_id = "t9-verify-" + time.strftime("%Y%m%d%H%M%S")
    out: dict[str, Any] = {"api_base": base, "verify_run_id": run_id}

    status, health, lat = http_json("GET", f"{base}/health")
    out["health"] = {"http_status": status, "latency_ms": lat, "body": health}
    if status != 200 or health.get("status") != "ok" or health.get("kb", {}).get("chunk_count") != 45:
        errors.append(f"health_failed:{status}")

    calls: dict[str, Any] = {}

    # 真实 HTTP 业务调用：2 条 PROD（amt_mismatch / delay_spike）+ 1 条 VERIFY（row_drop，隔离）
    prod_cases = [
        ("prod_amt_mismatch_2026-08-29", "2026-08-29", "dwd_order_wide", {"X-Record-Class": "PROD"}),
        ("prod_delay_spike_2026-10-26", "2026-10-26", "dwd_order_wide", {"X-Record-Class": "PROD"}),
    ]
    for key, dt, table, headers in prod_cases:
        st, body, ms = http_json("POST", f"{base}/api/rca/analyze",
                                 {"table": table, "dt": dt, "force_fallback": False}, headers)
        calls[key] = {
            "http_status": st, "http_latency_ms": ms,
            "report_id": body.get("report_id"), "mode": body.get("mode"),
            "guardrail_status": body.get("guardrail_status"),
            "latency_ms": body.get("latency_ms"), "citations": body.get("citations"),
            "fallback_reason": body.get("evidence", {}).get("guardrail", {}).get("fallback_reason"),
            "anomaly_score": body.get("evidence", {}).get("anomaly_score"),
            "anomaly_score_source": body.get("evidence", {}).get("anomaly_score_source"),
            "schema_fields_ok": set(body.keys()) == EXPECTED_FAIL_FIELDS,
            "suggested_sql": body.get("suggested_sql"),
        }
        ok = st == 200 and body.get("report_id") is not None and body.get("mode") == "RULE_FALLBACK" \
            and calls[key]["schema_fields_ok"] and body.get("citations")
        if key == "prod_amt_mismatch_2026-08-29":
            ok = ok and "CASE-003" in body.get("citations", []) and "SOP-004" in body.get("citations", [])
        if key == "prod_delay_spike_2026-10-26":
            ok = ok and "CASE-006" in body.get("citations", []) and "SOP-007" in body.get("citations", [])
        calls[key]["as_expected"] = ok
        if not ok:
            errors.append(f"http_case_failed:{key}")

    # VERIFY 隔离记录（dt=2026-11-24 row_drop）
    st, body, ms = http_json(
        "POST", f"{base}/api/rca/analyze",
        {"table": "dwd_order_wide", "dt": "2026-11-24", "force_fallback": False},
        {"X-Record-Class": "VERIFY", "X-Run-Id": run_id},
    )
    calls["verify_row_drop_2026-11-24"] = {
        "http_status": st, "http_latency_ms": ms, "report_id": body.get("report_id"),
        "mode": body.get("mode"), "guardrail_status": body.get("guardrail_status"),
        "latency_ms": body.get("latency_ms"), "citations": body.get("citations"),
        "fallback_reason": body.get("evidence", {}).get("guardrail", {}).get("fallback_reason"),
        "schema_fields_ok": set(body.keys()) == EXPECTED_FAIL_FIELDS,
        "as_expected": (
            st == 200 and body.get("report_id") is not None and body.get("mode") == "RULE_FALLBACK"
            and "CASE-005" in body.get("citations", []) and "SOP-006" in body.get("citations", [])
            and body.get("guardrail_status") == "TIMEOUT_FALLBACK"
        ),
    }
    if not calls["verify_row_drop_2026-11-24"]["as_expected"]:
        errors.append("http_case_failed:verify_row_drop")

    # 演示降级开关（DRILL 隔离记录）
    st, body, ms = http_json(
        "POST", f"{base}/api/demo/simulate-fallback",
        {"table": "dwd_order_wide", "dt": "2026-08-29", "enabled": True, "ttl_sec": 5},
        {"X-Run-Id": run_id},
    )
    calls["demo_simulate_fallback_on"] = {
        "http_status": st, "http_latency_ms": ms, "report_id": body.get("report_id"),
        "mode": body.get("mode"), "guardrail_status": body.get("guardrail_status"),
        "demo_fallback_active": body.get("demo_fallback_active"),
        "demo_ttl_sec": body.get("demo_ttl_sec"),
        "fallback_reason": body.get("evidence", {}).get("guardrail", {}).get("fallback_reason"),
        "as_expected": (
            st == 200 and body.get("mode") == "RULE_FALLBACK"
            and body.get("demo_fallback_active") is True and body.get("demo_ttl_sec") == 5
            and body.get("evidence", {}).get("guardrail", {}).get("fallback_reason") == "demo_fallback_switch_active"
        ),
    }
    if not calls["demo_simulate_fallback_on"]["as_expected"]:
        errors.append("http_case_failed:demo_on")

    st, body, ms = http_json(
        "POST", f"{base}/api/demo/simulate-fallback",
        {"table": "dwd_order_wide", "dt": "2026-08-29", "enabled": False},
        {"X-Record-Class": "VERIFY", "X-Run-Id": run_id},
    )
    calls["demo_simulate_fallback_off"] = {
        "http_status": st, "http_latency_ms": ms, "report_id": body.get("report_id"),
        "mode": body.get("mode"), "demo_fallback_active": body.get("demo_fallback_active"),
        "fallback_reason": body.get("evidence", {}).get("guardrail", {}).get("fallback_reason"),
        "as_expected": (
            st == 200 and body.get("demo_fallback_active") is False
            and body.get("evidence", {}).get("guardrail", {}).get("fallback_reason") == "llm_not_configured"
        ),
    }
    if not calls["demo_simulate_fallback_off"]["as_expected"]:
        errors.append("http_case_failed:demo_off")

    # 非法参数 400
    bad_cases = [
        ("bad_dt", {"dt": "2026/08/29"}),
        ("bad_calendar_dt", {"dt": "2026-13-40"}),
        ("bad_table", {"table": "secret_table", "dt": "2026-08-29"}),
    ]
    bad_results = {}
    for key, payload in bad_cases:
        st, body, _ = http_json("POST", f"{base}/api/rca/analyze", payload)
        bad_results[key] = {"http_status": st, "detail": body.get("detail"), "as_expected": st == 400}
        if st != 400:
            errors.append(f"http_bad_case_not_400:{key}")
    calls["validation_400"] = bad_results

    # 看板总览
    st, ov, ms = http_json("GET", f"{base}/api/dashboard/overview?dt=2026-12-21")
    if st == 200:
        qs = ov.get("quality_scores") or {}
        latest = ov.get("latest_rca") or {}
        spark = ov.get("spark_benchmark") or {}
        overview = {
            "http_status": st, "latency_ms": ms, "dt": ov.get("dt"),
            "keys": sorted(ov.keys()),
            "etl_runs_count": len(ov.get("etl_runs") or []),
            "quality_overall_health": qs.get("overall_health"),
            "quality_rule_count": qs.get("rule_count"),
            "quality_passed_count": qs.get("passed_count"),
            "quality_dimensions": [
                {"dimension": d.get("dimension"), "score": d.get("score")} for d in (qs.get("dimensions") or [])
            ],
            "trend_series_len": len(ov.get("trend_series") or []),
            "trend_anomaly_days": sum(1 for d in (ov.get("trend_series") or []) if d.get("is_anomaly")),
            "trend_last": (ov.get("trend_series") or [{}])[-1],
            "spark_benchmark_headline_speedup": (spark.get("headline_1x") or {}).get("pipeline_elapsed_sec", {}).get("speedup"),
            "latest_rca_report_id": latest.get("report_id"),
            "latest_rca_mode": latest.get("mode"),
            "latest_rca_dt": latest.get("dt"),
        }
        overview["as_expected"] = (
            set(ov.keys()) >= {"etl_runs", "quality_scores", "trend_series", "spark_benchmark", "latest_rca"}
            and overview["trend_series_len"] == 30 and overview["spark_benchmark_headline_speedup"] == 1.19
            and latest.get("report_id") is not None
        )
        if not overview["as_expected"]:
            errors.append("overview_incomplete")
    else:
        overview = {"http_status": st, "body": ov, "as_expected": False}
        errors.append(f"overview_http_{st}")

    out["calls"] = calls
    out["overview"] = overview
    out["all_http_cases_passed"] = all(
        c.get("as_expected") for k, c in calls.items() if k != "validation_400"
    ) and all(v["as_expected"] for v in bad_results.values()) and overview.get("as_expected", False)
    return out, run_id, errors


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="T9 acceptance statistics")
    parser.add_argument("--out", default=None, help="输出 JSON 路径（默认 $LOGS_DIR/t9_acceptance_stats.json）")
    parser.add_argument("--skip-http", action="store_true", help="跳过 HTTP 端到端与 PG 统计")
    args = parser.parse_args()

    started = time.perf_counter()
    errors: list[str] = []
    logs_dir = Path(os.getenv("LOGS_DIR", "/app/logs" if Path("/app/logs").exists() else str(_RCA_ROOT.parent / "logs")))
    out_path = Path(args.out) if args.out else logs_dir / "t9_acceptance_stats.json"

    pg_before = pg_snapshot() if not args.skip_http else {"ok": False, "skipped": True}

    kb_block, store, e_kb = eval_kb()
    errors.extend(e_kb)
    retrieval_block, e_ret = eval_retrieval(store)
    errors.extend(e_ret)
    sql_block, e_sql = eval_sql()
    errors.extend(e_sql)
    pipeline_block, e_pipe = eval_pipeline()
    errors.extend(e_pipe)

    http_block: dict[str, Any] = {"skipped": True}
    pg_after: dict[str, Any] = {"skipped": True}
    pg_detail: dict[str, Any] = {"skipped": True}
    run_id = "t9-verify-" + time.strftime("%Y%m%d%H%M%S")
    if not args.skip_http:
        http_block, run_id, e_http = eval_http()
        errors.extend(e_http)
        pg_after = pg_snapshot()
        pg_detail = pg_details(run_id)
        if not pg_after.get("ok"):
            errors.append("pg_snapshot_after_failed")
        else:
            for table in ("gov_etl_runs", "gov_quality_results"):
                if pg_before.get(table) != pg_after.get(table):
                    errors.append(f"historical_table_changed:{table}:{pg_before.get(table)}->{pg_after.get(table)}")
        if not pg_detail.get("ok"):
            errors.append("pg_details_failed")
        else:
            classes = set(pg_detail.get("verify_run_record_classes") or [])
            if not classes or "PROD" in classes:
                errors.append(f"verify_records_not_isolated_or_missing:{classes}")
            if "VERIFY" not in classes or "DRILL" not in classes:
                errors.append(f"verify_record_classes_incomplete:{classes}")

    total_sec = round(time.perf_counter() - started, 2)
    summary = {
        "kb_chunks": kb_block.get("chunk_count"),
        "kb_chunks_by_doc": kb_block.get("chunks_by_doc"),
        "kb_temp_force_build_sec": kb_block.get("temp_force_build_sec"),
        "retrieval_top3_hit_rate": retrieval_block.get("top3_hit_rate"),
        "retrieval_top3_hits": f"{retrieval_block.get('top3_both_hit_count')}/{retrieval_block.get('fault_count')}",
        "retrieval_irrelevant_all_empty": retrieval_block.get("irrelevant_all_empty"),
        "sql_attack_blocked": f"{sql_block.get('attack_blocked')}/{sql_block.get('attack_total')}",
        "sql_allowed_passed": f"{sql_block.get('allowed_passed')}/{sql_block.get('allowed_total')}",
        "pipeline_scenarios_passed": pipeline_block.get("all_passed"),
        "http_all_passed": http_block.get("all_http_cases_passed"),
        "pg_verify_rows": pg_detail.get("verify_run_row_count"),
        "pg_verify_record_classes": pg_detail.get("verify_run_record_classes"),
        "pg_total_reports": pg_detail.get("total_reports"),
        "historical_tables_unchanged": (
            pg_before.get("gov_etl_runs") == pg_after.get("gov_etl_runs")
            and pg_before.get("gov_quality_results") == pg_after.get("gov_quality_results")
            if not args.skip_http and pg_after.get("ok") else None
        ),
        "total_sec": total_sec,
        "errors": errors,
    }
    report = {
        "task": "T9",
        "generated_at": utc_now(),
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "hostname": platform.node(),
            "cwd": str(Path.cwd()),
            "packages": package_versions(),
            "llm_api_key_configured": LLMConfig.from_env().is_configured,
            "llm_timeout_sec": os.getenv("LLM_TIMEOUT_SEC", "8"),
        },
        "summary": summary,
        "kb": kb_block,
        "retrieval": retrieval_block,
        "sql_guardrail": sql_block,
        "pipeline_scenarios": pipeline_block,
        "http_e2e": http_block,
        "pg": {
            "before": pg_before,
            "after": pg_after,
            "details": pg_detail,
            "run_id": run_id if not args.skip_http else None,
        },
        "timings": {
            "total_verify_sec": total_sec,
            "kb_temp_force_build_sec": kb_block.get("temp_force_build_sec"),
            "kb_temp_reuse_sec": kb_block.get("temp_idempotent_reuse_sec"),
            "kb_live_open_sec": kb_block.get("live_store_open_sec"),
            "retrieval_avg_ms": retrieval_block.get("avg_latency_ms"),
            "pipeline_no_key_fallback_ms": pipeline_block["scenarios"]["no_key_fallback"]["latency_ms"],
            "http_analyze_prod_amt_ms": http_block.get("calls", {}).get("prod_amt_mismatch_2026-08-29", {}).get("http_latency_ms"),
            "http_analyze_prod_delay_ms": http_block.get("calls", {}).get("prod_delay_spike_2026-10-26", {}).get("http_latency_ms"),
            "http_analyze_verify_row_drop_ms": http_block.get("calls", {}).get("verify_row_drop_2026-11-24", {}).get("http_latency_ms"),
            "http_overview_ms": http_block.get("overview", {}).get("latency_ms"),
        },
        "errors": errors,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print("[T9][ACCEPT] " + json.dumps(summary, ensure_ascii=False, default=str))
    print(f"[T9][OUT] {out_path}")
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())