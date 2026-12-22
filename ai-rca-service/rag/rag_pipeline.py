"""T9 限源 RAG 归因流水线：证据包 → 限源检索（Cosine ≥ 0.72）→ LLM 归因（8s 超时 + 熔断）→ 护栏核验 → 自动降级。

降级原则（docs/srs.md FR-05 / FR-06）：
  - 未配置外部 LLM API Key、熔断打开、超时（默认 8s）、异常、JSON 非法、数值/引用核验失败、
    SQL 门禁拦截或演示开关触发时，一律返回 mode=RULE_FALLBACK，且 1s 内返回（无外部调用时毫秒级）；
  - AI_VERIFIED 与 RULE_FALLBACK 共用同一响应 JSON Schema，前端无感切换；
  - 降级摘要完全由证据包 + 限源 RAG 命中片段模板合成，引用编号只来自命中片段，不编造引用；
  - suggested_sql 无论 AI 还是降级模式都必须通过 sqlglot 只读门禁（白名单表 + 强制 LIMIT ≤ 100）。
"""
from __future__ import annotations

import datetime as _dt
import json
import os
import re
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional

from rag.evidence_builder import EvidenceBuilder
from rag.guardrails import (
    ALLOWED_TABLES,
    MAX_LIMIT,
    collect_allowed_numbers,
    validate_citations,
    validate_numeric_claims,
    validate_sql,
)
from rag.knowledge_loader import (
    EMBEDDING_DIM,
    KnowledgeStore,
    default_docs_dir,
    default_persist_dir,
)

DEFAULT_TOP_K = 5
DEFAULT_MIN_SIMILARITY = 0.72
DEFAULT_LLM_TIMEOUT_SEC = 8.0
PLACEHOLDER_MARKERS = ("your_", "your-", "xxx", "placeholder", "changeme", "replace_me", "replace-me", "<", ">")


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_logs_dir() -> Path:
    env_dir = os.getenv("LOGS_DIR")
    if env_dir:
        return Path(env_dir)
    for cand in (Path("/app/logs"), _repo_root() / "logs"):
        if cand.exists():
            return cand
    return _repo_root() / "logs"


def _default_warehouse_root() -> Optional[Path]:
    env_root = os.getenv("DQ_DATA_ROOT")
    if env_root:
        return Path(env_root)
    for cand in (_repo_root() / "warehouse_hdfs", Path("/data/hdfs_warehouse")):
        if cand.exists():
            return cand
    return None


def _is_placeholder_key(key: str) -> bool:
    k = (key or "").strip()
    if len(k) < 8:
        return True
    low = k.lower()
    return any(marker in low for marker in PLACEHOLDER_MARKERS) or low in ("none", "null", "false", "test", "demo")


class LLMConfig:
    """外部 OpenAI 兼容 LLM 配置（从环境变量读取；未配置时自动走确定性降级）。"""

    def __init__(
        self,
        api_key: str = "",
        api_base: str = "https://api.openai.com/v1",
        model: str = "deepseek-chat",
        timeout_sec: float = DEFAULT_LLM_TIMEOUT_SEC,
        temperature: float = 0.0,
    ):
        self.api_key = (api_key or "").strip()
        self.api_base = (api_base or "").strip()
        self.model = (model or "").strip() or "deepseek-chat"
        try:
            self.timeout_sec = float(timeout_sec)
        except (TypeError, ValueError):
            self.timeout_sec = DEFAULT_LLM_TIMEOUT_SEC
        if self.timeout_sec <= 0:
            self.timeout_sec = DEFAULT_LLM_TIMEOUT_SEC
        try:
            self.temperature = float(temperature)
        except (TypeError, ValueError):
            self.temperature = 0.0

    @classmethod
    def from_env(cls) -> "LLMConfig":
        return cls(
            api_key=os.getenv("LLM_API_KEY", ""),
            api_base=os.getenv("LLM_API_BASE", "https://api.openai.com/v1"),
            model=os.getenv("LLM_MODEL", "deepseek-chat"),
            timeout_sec=os.getenv("LLM_TIMEOUT_SEC", str(DEFAULT_LLM_TIMEOUT_SEC)),
            temperature=os.getenv("LLM_TEMPERATURE", "0.0"),
        )

    @property
    def is_configured(self) -> bool:
        return bool(self.api_key) and not _is_placeholder_key(self.api_key)

    def public_dict(self) -> dict[str, Any]:
        return {
            "configured": self.is_configured,
            "api_base": self.api_base,
            "model": self.model,
            "timeout_sec": self.timeout_sec,
        }


class CircuitBreaker:
    """简单熔断器：连续失败达到阈值后打开，cooldown 内直接走降级；冷却后半开试探一次。"""

    def __init__(self, failure_threshold: int = 2, cooldown_sec: float = 60.0, time_fn: Callable[[], float] = time.monotonic):
        self.failure_threshold = max(1, int(failure_threshold))
        self.cooldown_sec = max(0.0, float(cooldown_sec))
        self._time = time_fn
        self._lock = threading.Lock()
        self.state = "closed"
        self.consecutive_failures = 0
        self.opened_at: Optional[float] = None
        self.open_count = 0
        self.last_error: Optional[str] = None

    def allow_request(self) -> bool:
        with self._lock:
            if self.state == "open":
                if self.opened_at is not None and (self._time() - self.opened_at) >= self.cooldown_sec:
                    self.state = "half_open"
                    return True
                return False
            return True

    def record_success(self) -> None:
        with self._lock:
            self.state = "closed"
            self.consecutive_failures = 0
            self.opened_at = None
            self.last_error = None

    def record_failure(self, reason: str = "") -> None:
        with self._lock:
            self.consecutive_failures += 1
            self.last_error = reason or self.last_error
            if self.state == "half_open" or self.consecutive_failures >= self.failure_threshold:
                if self.state != "open":
                    self.open_count += 1
                self.state = "open"
                self.opened_at = self._time()

    def reset(self) -> None:
        with self._lock:
            self.state = "closed"
            self.consecutive_failures = 0
            self.opened_at = None
            self.last_error = None

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "state": self.state,
                "consecutive_failures": self.consecutive_failures,
                "open_count": self.open_count,
                "failure_threshold": self.failure_threshold,
                "cooldown_sec": self.cooldown_sec,
                "last_error": self.last_error,
            }


class OpenAICompatibleLLM:
    """OpenAI SDK 调用 OpenAI 兼容 Chat Completions 端点（可替换为任意兼容服务）。"""

    def __init__(self, config: LLMConfig):
        self.config = config

    def __call__(self, system_prompt: str, user_prompt: str) -> str:
        from openai import OpenAI

        kwargs: dict[str, Any] = {
            "api_key": self.config.api_key,
            "timeout": self.config.timeout_sec,
            "max_retries": 0,
        }
        if self.config.api_base:
            kwargs["base_url"] = self.config.api_base
        client = OpenAI(**kwargs)
        resp = client.chat.completions.create(
            model=self.config.model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            temperature=self.config.temperature,
        )
        content = resp.choices[0].message.content if resp.choices else ""
        return content or ""


SYSTEM_PROMPT = (
    "你是大数据治理平台的异动归因助手。必须严格遵守：\n"
    "1. 只依据用户提供的【证据包】与【检索片段】作答，禁止编造指标、数值、案例或处置步骤；\n"
    "2. 摘要 summary_md 中出现的每一个百分比/数值都必须直接来自证据包或检索片段；\n"
    "3. 引用编号只能使用检索片段中的 [CASE-xxx] / [SOP-xxx] / [DOC-xxx]，至少引用 1 个（若提供了片段）；\n"
    "4. suggested_sql 只能写单条只读 SELECT，仅允许白名单表，必须带 LIMIT 且不超过 100；\n"
    "5. 只输出一个 JSON 对象，字段为 summary_md（Markdown 字符串）、citations（字符串数组，元素形如 \"CASE-003\"）、suggested_sql（字符串）。"
)


def _json_safe(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k): _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    if isinstance(obj, float):
        if obj != obj or obj in (float("inf"), float("-inf")):
            return None
        return obj
    return obj


def build_safe_template_sql(fault_type: str, dt: str) -> str:
    """按故障类型生成确定性只读排查 SQL（全部为白名单表，调用方仍会过 sqlglot 门禁）。"""
    day = _dt.date.fromisoformat(str(dt))
    dt_str = day.isoformat()
    start7 = (day - _dt.timedelta(days=6)).isoformat()
    templates: dict[str, str] = {
        "dup_pk": (
            f"SELECT order_id, COUNT(*) AS dup_cnt FROM dwd_order_wide WHERE dt = '{dt_str}' "
            "GROUP BY order_id HAVING COUNT(*) > 1 ORDER BY dup_cnt DESC LIMIT 20"
        ),
        "null_col": (
            "SELECT COUNT(*) AS total_rows, "
            "SUM(CASE WHEN order_id IS NULL OR customer_id IS NULL OR payment_value IS NULL THEN 1 ELSE 0 END) AS null_rows "
            f"FROM dwd_order_wide WHERE dt = '{dt_str}' LIMIT 20"
        ),
        "amt_mismatch": (
            f"SELECT 'dwd' AS source_layer, SUM(payment_value) AS payment_total FROM dwd_order_wide WHERE dt = '{dt_str}' "
            "UNION ALL "
            f"SELECT 'ods' AS source_layer, SUM(payment_value) AS payment_total FROM ods_order_payments WHERE dt = '{dt_str}' "
            "LIMIT 20"
        ),
        "mongo_missing": (
            "SELECT COUNT(*) AS total_reviews, "
            "SUM(CASE WHEN review_score = -1 OR review_payload_parse_ok = false THEN 1 ELSE 0 END) AS fallback_reviews "
            f"FROM dwd_order_wide WHERE dt = '{dt_str}' LIMIT 20"
        ),
        "row_drop": (
            f"SELECT dt, COUNT(*) AS row_count FROM dwd_order_wide WHERE dt BETWEEN '{start7}' AND '{dt_str}' "
            "GROUP BY dt ORDER BY dt LIMIT 20"
        ),
        "delay_spike": (
            "SELECT COUNT(*) AS delivered_cnt, SUM(CASE WHEN is_delayed THEN 1 ELSE 0 END) AS delayed_cnt "
            f"FROM dwd_order_wide WHERE dt = '{dt_str}' LIMIT 20"
        ),
        "etl_slow": (
            "SELECT stage, run_id, status, row_count, duration_sec FROM gov_etl_runs "
            f"WHERE dt = '{dt_str}' ORDER BY created_at DESC LIMIT 20"
        ),
        "baseline_normal": (
            f"SELECT COUNT(*) AS row_count, MIN(dt) AS min_dt, MAX(dt) AS max_dt FROM dwd_order_wide WHERE dt = '{dt_str}' LIMIT 20"
        ),
    }
    return templates.get(fault_type, templates["baseline_normal"])


class RagPipeline:
    """T9 核心流水线：检索 + LLM 归因 + 护栏 + 降级（无状态，可直接被 FastAPI 多线程调用）。"""

    def __init__(
        self,
        docs_dir: Optional[str | Path] = None,
        persist_dir: Optional[str | Path] = None,
        logs_dir: Optional[str | Path] = None,
        warehouse_root: Optional[str | Path] = None,
        enable_live_evidence: bool = True,
        llm_config: Optional[LLMConfig] = None,
        llm_callable: Optional[Callable[[str, str], str]] = None,
        top_k: int = DEFAULT_TOP_K,
        min_similarity: float = DEFAULT_MIN_SIMILARITY,
        breaker: Optional[CircuitBreaker] = None,
        repository: Any = None,
        embedding_dim: int = EMBEDDING_DIM,
    ):
        self.docs_dir = Path(docs_dir) if docs_dir else default_docs_dir()
        self.persist_dir = Path(persist_dir) if persist_dir else default_persist_dir()
        self.logs_dir = Path(logs_dir) if logs_dir else _default_logs_dir()
        self.warehouse_root = Path(warehouse_root) if warehouse_root else _default_warehouse_root()
        self.top_k = max(1, int(top_k))
        self.min_similarity = float(min_similarity)
        self.llm_config = llm_config or LLMConfig.from_env()
        self._uses_default_llm = llm_callable is None
        self.llm_callable = llm_callable if llm_callable is not None else OpenAICompatibleLLM(self.llm_config)
        self.breaker = breaker or CircuitBreaker(failure_threshold=2, cooldown_sec=60.0)
        self.repository = repository
        self.store = KnowledgeStore(
            docs_dir=self.docs_dir, persist_dir=self.persist_dir, dim=embedding_dim, ensure=True,
        )
        self.evidence_builder = EvidenceBuilder(
            logs_dir=self.logs_dir, warehouse_root=self.warehouse_root, allow_live=enable_live_evidence,
        )
        self._demo_lock = threading.Lock()
        self._demo_fallback_until: float = 0.0

    # ---- knowledge base status ----------------------------------------------------
    @property
    def kb_stats(self) -> dict[str, Any]:
        return dict(self.store.build_stats)

    # ---- fallback demo switch -----------------------------------------------------
    def activate_fallback_demo(self, ttl_sec: float = 60.0) -> float:
        ttl = max(1.0, min(float(ttl_sec), 600.0))
        with self._demo_lock:
            self._demo_fallback_until = time.monotonic() + ttl
            return ttl

    def deactivate_fallback_demo(self) -> None:
        with self._demo_lock:
            self._demo_fallback_until = 0.0

    def is_fallback_demo_active(self) -> bool:
        with self._demo_lock:
            return time.monotonic() < self._demo_fallback_until

    # ---- retrieval -----------------------------------------------------------------
    def retrieve(self, query: str, top_k: Optional[int] = None, min_similarity: Optional[float] = None) -> list[dict[str, Any]]:
        k = max(1, int(top_k or self.top_k))
        threshold = self.min_similarity if min_similarity is None else float(min_similarity)
        raw = self.store.search(query, top_k=k, min_similarity=threshold)
        deduped: list[dict[str, Any]] = []
        seen: set[str] = set()
        for hit in raw:
            cit = str(hit.get("citation") or "")
            if not cit or cit in seen:
                continue
            seen.add(cit)
            deduped.append(hit)
            if len(deduped) >= k:
                break
        return deduped

    # ---- LLM prompt / parsing / timeout --------------------------------------------
    def _build_prompts(self, evidence: dict[str, Any], hits: list[dict[str, Any]], allowed_citations: list[str]) -> tuple[str, str]:
        compact_evidence = {
            k: v for k, v in evidence.items()
            if k not in ("retrieval_query", "guardrail_note")
        }
        hit_blocks = []
        for hit in hits:
            text = str(hit.get("text") or "")
            if len(text) > 1200:
                text = text[:1200] + "…"
            hit_blocks.append(
                f"[{hit['citation']}] title={hit['title']}; source={hit['source_file']}; "
                f"cosine_similarity={hit['similarity']}\n{text}"
            )
        user_prompt = (
            "【证据包】\n" + json.dumps(_json_safe(compact_evidence), ensure_ascii=False, indent=2) + "\n\n"
            "【检索片段】（仅可引用以下编号：" + ", ".join(f"[{c}]" for c in allowed_citations) + "）\n"
            + ("\n\n".join(hit_blocks) if hit_blocks else "（无：相似度均低于 0.72，不得引用任何编号）") + "\n\n"
            "【允许的只读表白名单】" + ", ".join(sorted(ALLOWED_TABLES)) + f"；单条 SELECT，LIMIT ≤ {MAX_LIMIT}。\n"
            "请严格按系统提示输出 JSON，不要输出 JSON 以外的内容。"
        )
        return SYSTEM_PROMPT, user_prompt

    def _call_llm_with_timeout(self, system_prompt: str, user_prompt: str) -> str:
        timeout = self.llm_config.timeout_sec
        result: dict[str, Any] = {}

        def _target() -> None:
            try:
                result["value"] = self.llm_callable(system_prompt, user_prompt)
            except BaseException as exc:  # noqa: BLE001 - 透传给主线程统一降级
                result["error"] = exc

        worker = threading.Thread(target=_target, name="t9-llm-call", daemon=True)
        started = time.perf_counter()
        worker.start()
        worker.join(timeout)
        if worker.is_alive():
            raise TimeoutError(f"llm_timeout_after_{timeout:.2f}s")
        elapsed = time.perf_counter() - started
        if "error" in result:
            raise result["error"]
        result["elapsed_sec"] = elapsed
        return str(result.get("value") or "")

    @staticmethod
    def _parse_llm_output(raw: str) -> dict[str, Any]:
        text = (raw or "").strip()
        if not text:
            raise ValueError("empty_llm_output")
        fence = re.match(r"^```(?:json)?\s*(.*?)\s*```$", text, flags=re.S | re.I)
        if fence:
            text = fence.group(1).strip()
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            start, end = text.find("{"), text.rfind("}")
            if start < 0 or end <= start:
                raise ValueError("invalid_json")
            payload = json.loads(text[start:end + 1])
        if not isinstance(payload, dict):
            raise ValueError("json_not_object")
        summary_md = payload.get("summary_md")
        if not isinstance(summary_md, str) or not summary_md.strip():
            raise ValueError("missing_summary_md")
        citations = payload.get("citations") or []
        if isinstance(citations, str):
            citations = [citations]
        if not isinstance(citations, list):
            raise ValueError("invalid_citations_field")
        clean_citations: list[str] = []
        for c in citations:
            s = str(c).strip().strip("[]").strip()
            if s:
                clean_citations.append(s)
        suggested_sql = payload.get("suggested_sql")
        if suggested_sql is None:
            suggested_sql = ""
        if not isinstance(suggested_sql, str):
            raise ValueError("invalid_suggested_sql_field")
        return {"summary_md": summary_md.strip(), "citations": clean_citations, "suggested_sql": suggested_sql.strip()}

    # ---- fallback summary ----------------------------------------------------------
    def _build_fallback_summary(
        self,
        evidence: dict[str, Any],
        hits: list[dict[str, Any]],
        fallback_reason: str,
        guardrail_status: str,
        safe_sql: str,
    ) -> str:
        lines: list[str] = []
        # 摘要只展示降级原因的高层原因码（如 numeric_guardrail_failed），冒号后的
        # 幻觉数值/编造引用明细仅保留在 evidence.guardrail.fallback_reason 供追溯，避免污染降级摘要。
        reason_label = str(fallback_reason or "llm_unavailable").split(":", 1)[0]
        lines.append("## 结论（规则模板降级）")
        lines.append(
            f"分区 {evidence.get('dt')} 的 `{evidence.get('table')}` 判定为「{evidence.get('fault_label')}」异动"
            f"（anomaly_type=`{evidence.get('anomaly_type')}`，overt={'是' if evidence.get('overt') else '否'}，"
            f"异常分 {evidence.get('anomaly_score')}，评分来源 `{evidence.get('anomaly_score_source')}`）。"
        )
        lines.append(
            f"本次为 `RULE_FALLBACK` 降级输出，降级原因 `{reason_label}`，护栏状态 `{guardrail_status}`；"
            f"证据来源：{evidence.get('evidence_source')}。"
        )
        if evidence.get("injection_description"):
            lines.append(f"注入事实：{evidence.get('injection_description')}")
        lines.append("")

        lines.append("## 归因证据（TreeSHAP Top3 / 证据包）")
        top3 = evidence.get("shap_top3") or []
        if top3:
            for idx, item in enumerate(top3, start=1):
                parts = [
                    f"`{item.get('feature')}`（业务维度 `{item.get('business_dimension')}`）",
                    f"贡献 {item.get('contribution')}",
                ]
                if item.get("shap_value") is not None:
                    parts.append(f"shap_value {item.get('shap_value')}")
                if item.get("feature_value") is not None:
                    parts.append(f"特征值 {item.get('feature_value')}")
                parts.append(f"方向 `{item.get('direction')}`")
                lines.append(f"{idx}. " + "，".join(parts))
        else:
            lines.append("- 当前日期无归因 Top3（嫌疑特征均位于历史包络内或证据包为空）。")
        dims = evidence.get("dimension_top3") or []
        if dims:
            dim_text = "；".join(f"`{d.get('business_dimension')}` {d.get('contribution')}" for d in dims)
            lines.append(f"- 业务维度贡献：{dim_text}")
        rule_hits = evidence.get("rule_hits") or []
        if rule_hits:
            hit_text = "；".join(f"{h.get('rule_id')}（{h.get('severity')}，{h.get('detail')}）" for h in rule_hits)
            lines.append(f"- 规则命中：{hit_text}")
        if evidence.get("injected_feature"):
            lines.append(
                f"- 注入指标：`{evidence.get('injected_feature')}` 由 {evidence.get('injection_before')} "
                f"变为 {evidence.get('injection_after')}"
            )
        lines.append("")

        lines.append("## 知识库引用（限源 RAG）")
        if hits:
            for hit in hits:
                lines.append(
                    f"- [{hit.get('citation')}] {hit.get('title')}（{hit.get('source_file')}，相似度 {hit.get('similarity')}）"
                )
        else:
            lines.append("- 未检索到相似度达到门槛的约定知识片段，不引用任何未溯源内容。")
        lines.append("")

        lines.append("## 建议排查 SQL（sqlglot 只读门禁已校验）")
        if safe_sql:
            lines.append("```sql")
            lines.append(safe_sql)
            lines.append("```")
        else:
            lines.append("- 未生成可用只读 SQL。")
        return "\n".join(lines).strip()

    def _safe_fallback_summary(
        self,
        evidence: dict[str, Any],
        hits: list[dict[str, Any]],
        fallback_reason: str,
        guardrail_status: str,
        safe_sql: str,
        allowed_numbers: list[float],
        allowed_citations: list[str],
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        summary = self._build_fallback_summary(evidence, hits, fallback_reason, guardrail_status, safe_sql)
        citations_out = [str(h.get("citation")) for h in hits if h.get("citation")]
        num_check = validate_numeric_claims(summary, allowed_numbers)
        cit_check = validate_citations(summary, allowed_citations, require_at_least_one=bool(citations_out))
        if num_check["passed"] and cit_check["passed"]:
            return summary, num_check, cit_check
        # 理论上不会走到这里；若模板里出现未入白名单的数值/引用，退回零数值极简模板确保永不输出幻觉
        reason_label = str(fallback_reason or "llm_unavailable").split(":", 1)[0]
        minimal = [
            "## 结论（规则模板降级）",
            f"分区 {evidence.get('dt')} 的 `{evidence.get('table')}` 命中「{evidence.get('fault_label')}」异动模式。",
            f"本次为 `RULE_FALLBACK` 降级输出，降级原因 `{reason_label}`，护栏状态 `{guardrail_status}`。",
            "",
            "## 知识库引用（限源 RAG）",
        ]
        if hits:
            for hit in hits:
                minimal.append(f"- [{hit.get('citation')}] {hit.get('title')}")
        else:
            minimal.append("- 未检索到相似度达到门槛的约定知识片段，不引用任何未溯源内容。")
        if safe_sql:
            minimal.extend(["", "## 建议排查 SQL（sqlglot 只读门禁已校验）", "```sql", safe_sql, "```"])
        summary = "\n".join(minimal).strip()
        num_check = validate_numeric_claims(summary, allowed_numbers)
        cit_check = validate_citations(summary, allowed_citations, require_at_least_one=bool(citations_out))
        return summary, num_check, cit_check

    # ---- main analyze --------------------------------------------------------------
    def analyze(
        self,
        table: str = "dwd_order_wide",
        dt: Optional[str] = None,
        force_fallback: bool = False,
        record_class: str = "PROD",
        run_id: Optional[str] = None,
    ) -> dict[str, Any]:
        started = time.perf_counter()
        evidence = self.evidence_builder.build(table, dt)
        retrieval_query = str(evidence.get("retrieval_query") or "")
        hits = self.retrieve(retrieval_query)
        allowed_citations = [str(h["citation"]) for h in hits]
        allowed_numbers = collect_allowed_numbers(
            evidence,
            [h.get("text") for h in hits],
            [h.get("similarity") for h in hits],
        )

        detail: dict[str, Any] = {
            "rag": {
                "query": retrieval_query,
                "top_k": self.top_k,
                "min_similarity": self.min_similarity,
                "hit_count": len(hits),
                "hits": [
                    {"citation": h["citation"], "title": h["title"], "source_file": h["source_file"],
                     "similarity": h["similarity"]}
                    for h in hits
                ],
            },
            "llm": {"configured": self.llm_config.is_configured, **self.llm_config.public_dict(), "called": False, "error": None},
            "sql": None,
            "numeric": None,
            "citations": None,
            "fallback_reason": None,
            "breaker": self.breaker.snapshot(),
        }

        mode = "RULE_FALLBACK"
        guardrail_status = "TIMEOUT_FALLBACK"
        summary_md = ""
        citations_out: list[str] = []
        suggested_sql = ""
        fallback_reason: Optional[str] = None
        llm_payload: Optional[dict[str, Any]] = None

        demo_active = self.is_fallback_demo_active()
        if force_fallback:
            fallback_reason = "demo_force_fallback"
        elif demo_active:
            fallback_reason = "demo_fallback_switch_active"
        elif self._uses_default_llm and not self.llm_config.is_configured:
            # 默认 LLM 未配置 Key：直接确定性降级（毫秒级），不发起任何外网请求
            fallback_reason = "llm_not_configured"
        elif not self.breaker.allow_request():
            fallback_reason = "circuit_breaker_open"
        else:
            system_prompt, user_prompt = self._build_prompts(evidence, hits, allowed_citations)
            detail["llm"]["called"] = True
            try:
                raw = self._call_llm_with_timeout(system_prompt, user_prompt)
                llm_payload = self._parse_llm_output(raw)
            except TimeoutError:
                fallback_reason = "llm_timeout"
                self.breaker.record_failure(fallback_reason)
            except Exception as exc:  # noqa: BLE001
                err_name = type(exc).__name__
                detail["llm"]["error"] = f"{err_name}: {str(exc)[:200]}"
                if isinstance(exc, ValueError):
                    fallback_reason = f"llm_bad_output:{exc}"
                else:
                    fallback_reason = f"llm_error:{err_name}"
                self.breaker.record_failure(fallback_reason)

            if llm_payload is not None:
                summary_candidate = llm_payload["summary_md"]
                combined_for_citations = summary_candidate + "\n" + " ".join(llm_payload["citations"])
                cit_check = validate_citations(combined_for_citations, allowed_citations, require_at_least_one=bool(allowed_citations))
                detail["citations"] = cit_check
                detail["llm_checks"] = {"citations": cit_check}
                if not cit_check["passed"]:
                    fallback_reason = "citation_guardrail_failed:" + cit_check["reason"]
                    guardrail_status = "BLOCKED_NUM"
                    self.breaker.record_failure(fallback_reason)
                    detail["llm"]["error"] = fallback_reason
                else:
                    num_check = validate_numeric_claims(summary_candidate, allowed_numbers)
                    detail["numeric"] = num_check
                    detail["llm_checks"]["numeric"] = num_check
                    if not num_check["passed"]:
                        fallback_reason = "numeric_guardrail_failed:" + num_check["reason"]
                        guardrail_status = "BLOCKED_NUM"
                        self.breaker.record_failure(fallback_reason)
                        detail["llm"]["error"] = fallback_reason
                    else:
                        sql_candidate = llm_payload.get("suggested_sql") or ""
                        if sql_candidate.strip():
                            sql_res = validate_sql(sql_candidate)
                            detail["sql"] = sql_res.to_dict()
                            detail["llm_checks"]["sql"] = sql_res.to_dict()
                            if not sql_res.passed:
                                fallback_reason = "sql_guardrail_blocked:" + sql_res.reason
                                guardrail_status = "BLOCKED_SQL"
                                self.breaker.record_failure(fallback_reason)
                                detail["llm"]["error"] = fallback_reason
                            else:
                                safe_sql = sql_res.sql or ""
                                mode = "AI_VERIFIED"
                                guardrail_status = "PASS"
                                summary_md = summary_candidate
                                used = cit_check["used"]
                                citations_out = list(used)
                                for c in llm_payload["citations"]:
                                    if c in allowed_citations and c not in citations_out:
                                        citations_out.append(c)
                                suggested_sql = safe_sql.rstrip(";") + ";"
                                self.breaker.record_success()
                        else:
                            detail["sql"] = {"passed": True, "status": "PASS", "reason": "no_sql_suggested", "sql": "", "checks": []}
                            mode = "AI_VERIFIED"
                            guardrail_status = "PASS"
                            summary_md = summary_candidate
                            used = cit_check["used"]
                            citations_out = list(used)
                            for c in llm_payload["citations"]:
                                if c in allowed_citations and c not in citations_out:
                                    citations_out.append(c)
                            suggested_sql = ""
                            self.breaker.record_success()

        if mode == "RULE_FALLBACK":
            if guardrail_status not in ("BLOCKED_SQL", "BLOCKED_NUM"):
                guardrail_status = "TIMEOUT_FALLBACK"
            if fallback_reason is None:
                fallback_reason = "llm_unavailable"
            detail["fallback_reason"] = fallback_reason
            template_sql = build_safe_template_sql(str(evidence.get("fault_type")), str(evidence.get("dt")))
            sql_res = validate_sql(template_sql)
            if detail.get("sql") is None or guardrail_status != "BLOCKED_SQL":
                detail["sql"] = sql_res.to_dict()
            safe_sql = (sql_res.sql or "") if sql_res.passed else ""
            suggested_sql = (safe_sql.rstrip(";") + ";") if safe_sql else ""
            summary_md, num_check, cit_check = self._safe_fallback_summary(
                evidence, hits, fallback_reason, guardrail_status, suggested_sql,
                allowed_numbers, allowed_citations,
            )
            detail["numeric"] = num_check
            detail["citations"] = cit_check
            citations_out = [str(h["citation"]) for h in hits if h.get("citation")]

        detail["breaker"] = self.breaker.snapshot()
        evidence_out = dict(evidence)
        evidence_out["guardrail"] = detail

        latency_ms = int(round((time.perf_counter() - started) * 1000))
        report_id: Optional[int] = None
        if self.repository is not None:
            try:
                report_id = self.repository.insert_report(
                    dt=str(evidence.get("dt")),
                    target_table=str(evidence.get("table")),
                    mode=mode,
                    anomaly_score=float(evidence.get("anomaly_score") or 0.0),
                    evidence=evidence_out,
                    citations=citations_out,
                    summary_md=summary_md,
                    suggested_sql=suggested_sql,
                    guardrail_status=guardrail_status,
                    latency_ms=latency_ms,
                    run_id=run_id,
                    record_class=record_class or "PROD",
                )
            except Exception:
                report_id = None

        return {
            "report_id": report_id,
            "mode": mode,
            "guardrail_status": guardrail_status,
            "latency_ms": latency_ms,
            "evidence": evidence_out,
            "summary_md": summary_md,
            "citations": citations_out,
            "suggested_sql": suggested_sql,
        }