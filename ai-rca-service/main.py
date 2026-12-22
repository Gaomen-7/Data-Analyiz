"""T9 AI 异动归因与降级服务（FastAPI，端口 8000）。

接口契约（docs/hld.md §4 / docs/functional_design.md §4）：
  POST /api/rca/analyze            — 触发异动归因（AI_VERIFIED / RULE_FALLBACK 同 Schema）
  GET  /api/dashboard/overview     — 看板聚合（etl_runs / quality_scores / trend_series / spark_benchmark / latest_rca）
  POST /api/demo/simulate-fallback — 演示用降级开关（临时强制 RULE_FALLBACK，验证无损切换）
  GET  /health                     — 容器 healthcheck
"""
from __future__ import annotations

import datetime as _dt
import os
from typing import Any, Optional

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from dashboard import build_overview
from rag.guardrails import ALLOWED_TABLES
from rag.rag_pipeline import RagPipeline
from storage import PgConfig, ReportRepository

ANALYZABLE_TABLES: frozenset[str] = frozenset({
    "dwd_order_wide", "dws_seller_daily", "ads_order_daily", "ads_payment_daily", "gov_etl_runs",
})
RECORD_CLASSES: frozenset[str] = frozenset({"PROD", "DRILL", "VERIFY"})


class RcaAnalyzeRequest(BaseModel):
    table: str = Field(default="dwd_order_wide", max_length=64)
    dt: Optional[str] = Field(default=None, max_length=10, description="业务分区日期 YYYY-MM-DD，缺省取最新可用分区")
    force_fallback: bool = Field(default=False, description="强制走确定性规则降级")


class SimulateFallbackRequest(BaseModel):
    table: str = Field(default="dwd_order_wide", max_length=64)
    dt: Optional[str] = Field(default=None, max_length=10)
    enabled: bool = Field(default=True, description="true=打开临时降级开关；false=关闭并恢复正常模式")
    ttl_sec: int = Field(default=60, ge=1, le=600, description="降级开关持续秒数（1~600）")


def _validate_dt(dt: Optional[str]) -> Optional[str]:
    if dt is None or str(dt).strip() == "":
        return None
    text = str(dt).strip()
    try:
        _dt.date.fromisoformat(text)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"dt 格式非法（需 YYYY-MM-DD）：{dt}") from exc
    return text


def _validate_table(table: str) -> str:
    t = (table or "dwd_order_wide").strip()
    if t not in ANALYZABLE_TABLES or t not in ALLOWED_TABLES:
        raise HTTPException(status_code=400, detail=f"table 不在可分析表白名单：{t}")
    return t


def create_app(
    pipeline: Optional[RagPipeline] = None,
    repository: Any = None,
    enable_live_evidence: Optional[bool] = None,
) -> FastAPI:
    app = FastAPI(
        title="BigData Governance AI-RCA Service (T9)",
        description="限源 RAG 异动归因 + sqlglot 安全门禁 + LLM 熔断自动降级",
        version="0.1.0",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    pg_disabled = os.getenv("RCA_DISABLE_PG", "0").strip().lower() in ("1", "true", "yes")
    if repository is None:
        repository = ReportRepository(PgConfig.from_env(), enabled=not pg_disabled)
    if pipeline is None:
        if enable_live_evidence is None:
            enable_live_evidence = os.getenv("RCA_ENABLE_LIVE_EVIDENCE", "1").strip().lower() not in ("0", "false", "no")
        pipeline = RagPipeline(repository=repository, enable_live_evidence=bool(enable_live_evidence))
    elif getattr(pipeline, "repository", None) is None:
        pipeline.repository = repository
    app.state.pipeline = pipeline
    app.state.repository = repository

    @app.get("/health")
    def health() -> dict[str, Any]:
        stats = pipeline.kb_stats
        return {
            "status": "ok",
            "service": "ai-rca",
            "kb": {
                "collection": stats.get("collection"),
                "chunk_count": stats.get("chunk_count"),
                "chunks_by_doc": stats.get("chunks_by_doc"),
                "embedding_method": stats.get("embedding_method"),
                "embedding_dim": stats.get("embedding_dim"),
                "corpus_fingerprint": stats.get("corpus_fingerprint"),
            },
            "llm": pipeline.llm_config.public_dict(),
            "breaker": pipeline.breaker.snapshot(),
            "demo_fallback_active": pipeline.is_fallback_demo_active(),
            "pg": {
                "enabled": bool(getattr(repository, "enabled", False)),
                **getattr(repository, "config", PgConfig()).public_dict(),
            },
        }

    @app.post("/api/rca/analyze")
    def analyze(
        req: RcaAnalyzeRequest,
        x_record_class: str = Header(default="", alias="X-Record-Class"),
        x_run_id: str = Header(default="", alias="X-Run-Id"),
    ) -> dict[str, Any]:
        table = _validate_table(req.table)
        dt = _validate_dt(req.dt)
        record_class = (x_record_class or os.getenv("RCA_RECORD_CLASS", "PROD")).strip().upper()
        if record_class not in RECORD_CLASSES:
            record_class = "PROD"
        run_id = (x_run_id or os.getenv("RCA_RUN_ID", "")).strip() or None
        try:
            return pipeline.analyze(
                table=table, dt=dt, force_fallback=bool(req.force_fallback),
                record_class=record_class, run_id=run_id,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/dashboard/overview")
    def overview(dt: Optional[str] = Query(default=None, description="业务分区日期 YYYY-MM-DD")) -> dict[str, Any]:
        target_dt = _validate_dt(dt)
        return build_overview(
            repository=pipeline.repository,
            evidence_builder=pipeline.evidence_builder,
            logs_dir=pipeline.logs_dir,
            warehouse_root=pipeline.warehouse_root,
            dt=target_dt,
        )

    @app.post("/api/demo/simulate-fallback")
    def simulate_fallback(
        req: SimulateFallbackRequest,
        x_record_class: str = Header(default="", alias="X-Record-Class"),
        x_run_id: str = Header(default="", alias="X-Run-Id"),
    ) -> dict[str, Any]:
        table = _validate_table(req.table)
        dt = _validate_dt(req.dt)
        if req.enabled:
            ttl = pipeline.activate_fallback_demo(req.ttl_sec)
        else:
            pipeline.deactivate_fallback_demo()
            ttl = 0
        run_id = (x_run_id or os.getenv("RCA_RUN_ID", "")).strip() or None
        result = pipeline.analyze(
            table=table, dt=dt, force_fallback=False,
            record_class="DRILL" if req.enabled else ((x_record_class or "PROD").strip().upper() or "PROD"),
            run_id=run_id,
        )
        result["demo_fallback_active"] = pipeline.is_fallback_demo_active()
        result["demo_ttl_sec"] = ttl
        return result

    return app


app = create_app()