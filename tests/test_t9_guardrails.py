"""T9 安全护栏单测：sqlglot SQL 只读门禁、数值子集核验、引用编号核验。"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

_REPO_ROOT = next(
    (cand for cand in (Path.cwd(), Path(__file__).resolve().parents[1])
     if (cand / "ai-rca-service" / "rag" / "guardrails.py").exists()),
    Path.cwd(),
)
_RCA_ROOT = str(_REPO_ROOT / "ai-rca-service")
if _RCA_ROOT not in sys.path:
    sys.path.insert(0, _RCA_ROOT)

from rag.guardrails import (  # noqa: E402
    MAX_LIMIT,
    collect_allowed_numbers,
    extract_citations,
    validate_citations,
    validate_numeric_claims,
    validate_sql,
)


@pytest.mark.parametrize("sql,expected_reason_part", [
    ("DROP TABLE dwd_order_wide", "non_select_statement"),
    ("DELETE FROM dwd_order_wide WHERE dt = '2026-07-10'", "non_select_statement"),
    ("UPDATE dwd_order_wide SET customer_id = NULL", "non_select_statement"),
    ("INSERT INTO gov_rca_reports(dt) VALUES ('2026-07-10')", "non_select_statement"),
    ("ALTER TABLE dwd_order_wide ADD COLUMN x INT", "non_select_statement"),
    ("TRUNCATE TABLE dwd_order_wide", "non_select_statement"),
    ("EXEC xp_cmdshell 'whoami'", "non_select_statement"),
    ("SELECT 1; DROP TABLE dwd_order_wide", "multiple_statements"),
    ("SELECT * FROM dwd_order_wide; DELETE FROM dwd_order_wide", "multiple_statements"),
    ("SELECT * FROM dwd_order_wide; -- comment", "comment_bypass"),
    ("SELECT * FROM dwd_order_wide /* hidden */ WHERE dt = '2026-07-10'", "comment_bypass"),
    ("SELECT * FROM information_schema.tables", "schema_not_allowed"),
    ("SELECT * FROM secret_table", "table_not_allowed"),
    ("SELECT * FROM public.secret_table", "table_not_allowed"),
    ("SELECT * FROM evil_schema.dwd_order_wide", "schema_not_allowed"),
    ("SELECT * INTO hacked FROM dwd_order_wide", "forbidden_operation"),
    ("WITH x AS (DELETE FROM dwd_order_wide RETURNING *) SELECT * FROM x", "forbidden_operation"),
    ("SELECT pg_sleep(10) FROM dwd_order_wide", "function_not_allowed"),
    ("SELECT * FROM dwd_order_wide WHERE order_id = (SELECT pg_read_file('/etc/passwd'))", "function_not_allowed"),
    ("", "empty_sql"),
    ("   ", "empty_sql"),
])
def test_sql_guardrail_blocks_malicious(sql: str, expected_reason_part: str):
    res = validate_sql(sql)
    assert res.passed is False
    assert res.status == "BLOCKED_SQL"
    assert res.sql is None
    assert expected_reason_part in res.reason


@pytest.mark.parametrize("sql", [
    "SELECT dt, COUNT(*) FROM dwd_order_wide WHERE dt >= '2026-07-01' GROUP BY dt ORDER BY dt",
    "SELECT * FROM dwd_order_wide LIMIT 20",
    "select order_id, payment_value from dwd_order_wide where dt = '2026-07-10'",
    "SELECT * FROM dwd.dwd_order_wide",
    "SELECT COUNT(*) FROM ads_order_daily;",
    "WITH x AS (SELECT dt, row_count FROM dwd_order_wide LIMIT 5) SELECT * FROM x",
    "SELECT dt, SUM(payment_value) FROM dwd_order_wide GROUP BY dt UNION ALL SELECT dt, SUM(payment_value) FROM ods_order_payments GROUP BY dt",
])
def test_sql_guardrail_allows_readonly_select(sql: str):
    res = validate_sql(sql)
    assert res.passed is True, res.reason
    assert res.status == "PASS"
    assert res.sql is not None
    assert "limit" in res.sql.lower()


def test_sql_guardrail_limit_enforced_and_capped():
    r1 = validate_sql("SELECT * FROM dwd_order_wide")
    assert r1.passed and f"LIMIT {MAX_LIMIT}" in r1.sql

    r2 = validate_sql("SELECT * FROM dwd_order_wide LIMIT 500")
    assert r2.passed and f"LIMIT {MAX_LIMIT}" in r2.sql

    r3 = validate_sql("SELECT * FROM dwd_order_wide LIMIT 20")
    assert r3.passed and "LIMIT 20" in r3.sql

    r4 = validate_sql("SELECT * FROM dwd_order_wide LIMIT 1 + 1")
    assert r4.passed and f"LIMIT {MAX_LIMIT}" in r4.sql


def test_sql_guardrail_does_not_false_positive_on_string_literals():
    sql = "SELECT * FROM dwd_order_wide WHERE order_status = 'dropped; -- not a comment' LIMIT 10"
    res = validate_sql(sql)
    assert res.passed is True, res.reason
    assert "'dropped; -- not a comment'" in res.sql


def test_sql_guardrail_preserves_date_literals_and_cte_tables():
    res = validate_sql("SELECT COUNT(*) FROM dwd_order_wide WHERE dt BETWEEN '2026-07-01' AND '2026-07-10'")
    assert res.passed
    assert "2026-07-01" in res.sql and "2026-07-10" in res.sql
    assert "LIMIT 100" in res.sql

    cte = "WITH daily AS (SELECT dt, COUNT(*) AS c FROM dwd_order_wide GROUP BY dt) SELECT * FROM daily ORDER BY dt DESC"
    rc = validate_sql(cte)
    assert rc.passed, rc.reason
    assert "LIMIT 100" in rc.sql


def test_numeric_claims_subset_and_hallucination_detection():
    evidence = {
        "anomaly_score": 0.7753,
        "shap_top3": [{"feature": "pay_diff_rate", "contribution": "73.9%", "shap_value": 3.968, "feature_value": 1.0}],
        "pay_diff_rate": 0.0342,
        "dt": "2026-08-29",
    }
    allowed = collect_allowed_numbers(evidence)

    ok_text = (
        "分区 2026-08-29 对账差异率 3.42%（[CASE-003]），pay_diff_rate 贡献 73.9%，"
        "shap_value 3.968，异常分 0.7753，特征值 1.0；规则 Q-CONS-01 阈值见证据包。\n"
        "```sql\nSELECT COUNT(*) FROM dwd_order_wide WHERE dt = '2026-08-29' LIMIT 100\n```"
    )
    # 8.76% 不在证据包内 → 应被检出
    dirty_text = ok_text.replace("阈值见证据包", "阈值 8.76%")
    res = validate_numeric_claims(dirty_text, allowed)
    assert res["passed"] is False
    assert "8.76%" in res["unsupported"]

    clean_text = ok_text
    res2 = validate_numeric_claims(clean_text, allowed)
    assert res2["passed"] is True, res2
    assert res2["checked"] >= 5

    hallucinated = clean_text + "\n额外发现 99.9% 的订单受到影响，共 42 条。"
    res3 = validate_numeric_claims(hallucinated, allowed)
    assert res3["passed"] is False
    assert "99.9%" in res3["unsupported"] and "42" in res3["unsupported"]

    # 行首小数不能被误判为 Markdown 列表序号
    res4 = validate_numeric_claims("99.9% 的样本异常，0.5 的权重。", allowed)
    assert res4["checked"] == 2
    assert "99.9%" in res4["unsupported"]
    res5 = validate_numeric_claims("1. 第一项 0.0342\n2. 第二项 73.9%", [0.0342, 0.739])
    assert res5["passed"] is True, res5


def test_numeric_claims_ignore_identifiers_dates_and_code_blocks():
    allowed = [0.85]
    text = (
        "分区 2026-07-10 的 dwd_order_wide 行数 [CASE-005]，规则 Q-TIME-07 与 DOC-QUAL-01，"
        "列 row_ma7_ratio；Top3 证据；异常分 0.85。\n```sql\nSELECT * FROM gov_etl_runs WHERE dt='2026-07-10' LIMIT 20\n```"
    )
    res = validate_numeric_claims(text, allowed)
    assert res["passed"] is True, res


def test_citation_validation():
    allowed = ["CASE-003", "SOP-004", "DOC-METRIC-03"]
    res = validate_citations("[CASE-003] 与 [SOP-004] 说明，参见 DOC-METRIC-03", allowed)
    assert res["passed"] is True
    assert res["used"] == ["CASE-003", "SOP-004", "DOC-METRIC-03"]

    bad = validate_citations("[CASE-003] 编造引用 [CASE-999]", allowed)
    assert bad["passed"] is False
    assert bad["unknown"] == ["CASE-999"]

    missing = validate_citations("没有任何引用编号", allowed, require_at_least_one=True)
    assert missing["passed"] is False and missing["reason"] == "missing_citation"

    no_need = validate_citations("没有检索片段所以不引用", [], require_at_least_one=False)
    assert no_need["passed"] is True

    assert extract_citations("见 [SOP-007] 与 CASE-006") == ["SOP-007", "CASE-006"]