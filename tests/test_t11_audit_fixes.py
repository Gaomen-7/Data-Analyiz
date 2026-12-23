"""T10 ponytail-audit #1 / #2 / #4 修复回归单测（T11 开工前顺手修复）。

覆盖：
  1) EvidenceBuilder.build() 仅在 target_table == "dwd_order_wide" 时复用 T8 TreeSHAP 证据；
     选 ads_order_daily / dws_seller_daily 等其他表时落到 _minimal，不得返回 dwd_order_wide 的 SHAP；
  2) 看板 ECharts tooltip 对后端动态字段统一 escapeHtml 转义（源码 + 工具合约）；
  4) nginx /api/ 反代 proxy_read_timeout=45s，大于前端 client.js 的 40s 超时。
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

_REPO_ROOT = next(
    (cand for cand in (Path.cwd(), Path(__file__).resolve().parents[1])
     if (cand / "ai-rca-service" / "main.py").exists()),
    Path(__file__).resolve().parents[1],
)
_RCA_ROOT = str(_REPO_ROOT / "ai-rca-service")
if _RCA_ROOT not in sys.path:
    sys.path.insert(0, _RCA_ROOT)

from rag.evidence_builder import EvidenceBuilder  # noqa: E402

_LOGS_DIR = _REPO_ROOT / "logs"
_WEB_DIR = _REPO_ROOT / "web-dashboard"
_T8_DT = "2026-08-29"  # logs/t8_shap_validation.json 中的 T8 异常日（amt_mismatch）


# ---------------------------------------------------------------------------
# #1 EvidenceBuilder: 仅 dwd_order_wide 使用 T8 TreeSHAP 证据
# ---------------------------------------------------------------------------
def test_dwd_order_wide_still_uses_t8_treeshap():
    eb = EvidenceBuilder(logs_dir=_LOGS_DIR, warehouse_root=None, allow_live=False)
    ev = eb.build(table="dwd_order_wide", dt=_T8_DT)
    assert ev["table"] == "dwd_order_wide"
    assert ev["dt"] == _T8_DT
    assert ev["diagnosis_mode"] == "T8_MODEL_SHAP"
    assert ev["attribution_source"] == "t8_treeshap"
    assert ev["shap_top3"], "T8 异常日应返回 TreeSHAP Top3"


@pytest.mark.parametrize("table", ["ads_order_daily", "dws_seller_daily", "dwd_order_quarantine"])
def test_other_tables_do_not_borrow_dwd_treeshap_evidence(table: str):
    eb = EvidenceBuilder(logs_dir=_LOGS_DIR, warehouse_root=None, allow_live=False)
    ev = eb.build(table=table, dt=_T8_DT)
    assert ev["table"] == table
    assert ev["diagnosis_mode"] != "T8_MODEL_SHAP"
    assert ev["attribution_source"] != "t8_treeshap"
    assert ev["shap_top3"] == []
    assert ev["dimension_top3"] == []
    assert ev["diagnosis_mode"] == "MINIMAL_EVIDENCE"


def test_non_t8_date_on_dwd_wide_falls_back_to_live_or_minimal():
    eb = EvidenceBuilder(logs_dir=_LOGS_DIR, warehouse_root=None, allow_live=False)
    ev = eb.build(table="dwd_order_wide", dt="2026-12-21")
    assert ev["diagnosis_mode"] == "MINIMAL_EVIDENCE"
    assert ev["table"] == "dwd_order_wide"


# ---------------------------------------------------------------------------
# #2 / #4 前端与 Nginx 契约（ai-rca 容器未挂载 web-dashboard 时 skip）
# ---------------------------------------------------------------------------
_web_available = pytest.mark.skipif(
    not (_WEB_DIR / "src" / "components" / "TrendSparkPanel.vue").exists(),
    reason="web-dashboard 未挂载到当前运行环境（如 ai-rca 容器内全量 pytest）",
)


@_web_available
def test_tooltip_formatters_escape_backend_fields():
    markdown = (_WEB_DIR / "src" / "utils" / "markdown.js").read_text(encoding="utf-8")
    for helper in ("trendTooltipHtml", "anomalyPointTooltipHtml", "shapTooltipHtml"):
        assert f"export function {helper}" in markdown
    # 三个 tooltip 构造器内部均使用 escapeHtml 处理动态字段
    for helper in ("trendTooltipHtml", "anomalyPointTooltipHtml", "shapTooltipHtml"):
        body = markdown.split(f"export function {helper}", 1)[1]
        body = body.split("\nexport ", 1)[0]
        assert "escapeHtml(" in body, f"{helper} must escape dynamic fields"

    trend = (_WEB_DIR / "src" / "components" / "TrendSparkPanel.vue").read_text(encoding="utf-8")
    assert "trendTooltipHtml" in trend and "anomalyPointTooltipHtml" in trend
    assert "${t." not in trend, "TrendSparkPanel tooltip 不应直接拼接后端字段"

    detail = (_WEB_DIR / "src" / "components" / "RcaDetail.vue").read_text(encoding="utf-8")
    assert "shapTooltipHtml" in detail
    assert "${r." not in detail, "RcaDetail tooltip 不应直接拼接后端字段"


@_web_available
def test_nginx_proxy_read_timeout_matches_client_timeout():
    conf = (_WEB_DIR / "nginx.conf").read_text(encoding="utf-8")
    api_block = conf.split("location /api/ {", 1)[1].split("}", 1)[0]
    m = re.search(r"proxy_read_timeout\s+(\d+)s;", api_block)
    assert m, "location /api/ 缺少 proxy_read_timeout"
    nginx_read = int(m.group(1))
    client = (_WEB_DIR / "src" / "api" / "client.js").read_text(encoding="utf-8")
    analyze_block = client.split("export function analyzeRca", 1)[1]
    client_timeout_ms = int(re.search(r"timeoutMs:\s*(\d+)", analyze_block).group(1))
    assert nginx_read == 45
    assert nginx_read * 1000 > client_timeout_ms, "Nginx 读超时必须大于前端分析请求超时"