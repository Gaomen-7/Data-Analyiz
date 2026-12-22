"""T9 元数据访问层：PostgreSQL bigdata_gov（只读 T3/T4/T6/T7 历史表；仅写入 gov_rca_reports）。"""
from __future__ import annotations

import json
import os
from typing import Any, Optional

RCA_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS gov_rca_reports (
    report_id BIGSERIAL PRIMARY KEY,
    dt VARCHAR(10) NOT NULL,
    target_table VARCHAR(64) NOT NULL,
    mode VARCHAR(24) NOT NULL,
    anomaly_score NUMERIC(6,4),
    evidence_json JSONB,
    rag_citations JSONB,
    summary_md TEXT,
    suggested_sql TEXT,
    guardrail_status VARCHAR(32),
    latency_ms INTEGER,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    run_id VARCHAR(64),
    record_class VARCHAR(16) NOT NULL DEFAULT 'PROD'
);
"""

RCA_TABLE_EXTRAS: tuple[str, ...] = (
    "ALTER TABLE gov_rca_reports ADD COLUMN IF NOT EXISTS run_id VARCHAR(64)",
    "ALTER TABLE gov_rca_reports ADD COLUMN IF NOT EXISTS record_class VARCHAR(16) NOT NULL DEFAULT 'PROD'",
    "CREATE INDEX IF NOT EXISTS idx_gov_rca_reports_dt ON gov_rca_reports (dt, created_at DESC)",
)


class PgConfig:
    def __init__(
        self,
        host: str = "localhost",
        port: int = 5432,
        user: str = "dataops",
        password: str = "",
        dbname: str = "bigdata_gov",
        connect_timeout: int = 4,
    ):
        self.host = host
        self.port = int(port)
        self.user = user
        self.password = password
        self.dbname = dbname
        self.connect_timeout = int(connect_timeout)

    @classmethod
    def from_env(cls) -> "PgConfig":
        return cls(
            host=os.getenv("PG_HOST", "localhost"),
            port=int(os.getenv("PG_PORT", "5432")),
            user=os.getenv("PG_USER", "dataops"),
            password=os.getenv("PG_PASSWORD", ""),
            dbname=os.getenv("PG_DB", "bigdata_gov"),
            connect_timeout=int(os.getenv("PG_CONNECT_TIMEOUT", "4")),
        )

    def public_dict(self) -> dict[str, Any]:
        return {"host": self.host, "port": self.port, "dbname": self.dbname}


class ReportRepository:
    """gov_rca_reports 写入与只读查询封装；PG 不可用时优雅返回 None/[]，不阻塞归因主链路。"""

    def __init__(self, config: Optional[PgConfig] = None, enabled: bool = True):
        self.config = config or PgConfig.from_env()
        self.enabled = bool(enabled)
        self._schema_ready = False

    def connect(self):
        import psycopg2

        return psycopg2.connect(
            host=self.config.host,
            port=self.config.port,
            user=self.config.user,
            password=self.config.password,
            dbname=self.config.dbname,
            connect_timeout=self.config.connect_timeout,
        )

    def ensure_schema(self) -> bool:
        if not self.enabled:
            return False
        if self._schema_ready:
            return True
        conn = None
        try:
            conn = self.connect()
            with conn.cursor() as cur:
                cur.execute(RCA_TABLE_DDL)
                for ddl in RCA_TABLE_EXTRAS:
                    cur.execute(ddl)
            conn.commit()
            self._schema_ready = True
            return True
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            return False
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def insert_report(
        self,
        *,
        dt: str,
        target_table: str,
        mode: str,
        anomaly_score: float,
        evidence: dict[str, Any],
        citations: list[str],
        summary_md: str,
        suggested_sql: str,
        guardrail_status: str,
        latency_ms: int,
        run_id: Optional[str] = None,
        record_class: str = "PROD",
    ) -> Optional[int]:
        if not self.enabled or not self.ensure_schema():
            return None
        score = max(0.0, min(1.0, float(anomaly_score or 0.0)))
        conn = None
        try:
            conn = self.connect()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO gov_rca_reports
                        (dt, target_table, mode, anomaly_score, evidence_json, rag_citations,
                         summary_md, suggested_sql, guardrail_status, latency_ms, run_id, record_class)
                    VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s, %s, %s)
                    RETURNING report_id
                    """,
                    (
                        dt, target_table, mode, round(score, 4),
                        json.dumps(evidence, ensure_ascii=False, default=str),
                        json.dumps(citations, ensure_ascii=False, default=str),
                        summary_md, suggested_sql, guardrail_status, int(latency_ms),
                        run_id, (record_class or "PROD").upper(),
                    ),
                )
                report_id = int(cur.fetchone()[0])
            conn.commit()
            return report_id
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            return None
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    # ---- read-only queries -------------------------------------------------------
    def _query(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        if not self.enabled:
            return []
        conn = None
        try:
            conn = self.connect()
            from psycopg2.extras import RealDictCursor

            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
            return [dict(r) for r in rows]
        except Exception:
            return []
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    @staticmethod
    def _json_convert(obj: Any) -> Any:
        return json.loads(obj) if isinstance(obj, str) else obj

    def latest_dt(self) -> Optional[str]:
        rows = self._query("SELECT MAX(dt) AS max_dt FROM gov_etl_runs WHERE status = 'SUCCESS'")
        return str(rows[0]["max_dt"]) if rows and rows[0].get("max_dt") else None

    def fetch_etl_runs(self, dt: str, limit: int = 40) -> list[dict[str, Any]]:
        rows = self._query(
            """
            SELECT run_id, dt, stage, status, row_count, duration_sec, created_at
            FROM gov_etl_runs WHERE dt = %s
            ORDER BY created_at DESC, run_id DESC LIMIT %s
            """,
            (dt, int(limit)),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            created = r.get("created_at")
            out.append({
                "run_id": r.get("run_id"),
                "dt": str(r.get("dt")),
                "stage": r.get("stage"),
                "status": r.get("status"),
                "row_count": int(r["row_count"]) if r.get("row_count") is not None else None,
                "duration_sec": float(r["duration_sec"]) if r.get("duration_sec") is not None else None,
                "created_at": created.isoformat(timespec="seconds") if hasattr(created, "isoformat") else str(created),
            })
        return out

    def fetch_latest_quality_run_id(self, dt: str, prefer_prod: bool = True) -> Optional[str]:
        rows = self._query(
            """
            SELECT run_id FROM gov_quality_results WHERE dt = %s
            ORDER BY (CASE WHEN %s AND run_id LIKE 'prod-%%' THEN 0 ELSE 1 END),
                     (CASE WHEN run_id LIKE '%%drill%%' THEN 1 ELSE 0 END),
                     result_id DESC
            LIMIT 1
            """,
            (dt, bool(prefer_prod)),
        )
        return str(rows[0]["run_id"]) if rows and rows[0].get("run_id") else None

    def fetch_quality_rows(self, dt: str, run_id: Optional[str] = None) -> list[dict[str, Any]]:
        target_run = run_id or self.fetch_latest_quality_run_id(dt)
        if not target_run:
            return []
        rows = self._query(
            """
            SELECT result_id, dt, rule_id, dimension, target_table, metric_value, threshold_expr,
                   passed, severity, created_at, run_id, status, duration_ms
            FROM gov_quality_results WHERE dt = %s AND run_id = %s
            ORDER BY result_id
            """,
            (dt, target_run),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            created = r.get("created_at")
            out.append({
                "result_id": int(r["result_id"]),
                "rule_id": r.get("rule_id"),
                "dimension": r.get("dimension"),
                "target_table": r.get("target_table"),
                "metric_value": float(r["metric_value"]) if r.get("metric_value") is not None else None,
                "threshold_expr": r.get("threshold_expr"),
                "passed": bool(r.get("passed")),
                "severity": r.get("severity"),
                "status": r.get("status"),
                "duration_ms": float(r["duration_ms"]) if r.get("duration_ms") is not None else None,
                "created_at": created.isoformat(timespec="seconds") if hasattr(created, "isoformat") else str(created),
            })
        return out

    def fetch_latest_report(self, prefer_prod: bool = True) -> Optional[dict[str, Any]]:
        rows = self._query(
            """
            SELECT report_id, dt, target_table, mode, anomaly_score, evidence_json, rag_citations,
                   summary_md, suggested_sql, guardrail_status, latency_ms, run_id, record_class, created_at
            FROM gov_rca_reports
            ORDER BY (CASE WHEN %s AND record_class = 'PROD' THEN 0 ELSE 1 END), report_id DESC
            LIMIT 1
            """,
            (bool(prefer_prod),),
        )
        if not rows:
            return None
        r = rows[0]
        created = r.get("created_at")
        score = r.get("anomaly_score")
        return {
            "report_id": int(r["report_id"]),
            "dt": str(r.get("dt")),
            "target_table": r.get("target_table"),
            "mode": r.get("mode"),
            "anomaly_score": float(score) if score is not None else None,
            "evidence": self._json_convert(r.get("evidence_json")),
            "citations": self._json_convert(r.get("rag_citations")) or [],
            "summary_md": r.get("summary_md"),
            "suggested_sql": r.get("suggested_sql"),
            "guardrail_status": r.get("guardrail_status"),
            "latency_ms": int(r["latency_ms"]) if r.get("latency_ms") is not None else None,
            "run_id": r.get("run_id"),
            "record_class": r.get("record_class"),
            "created_at": created.isoformat(timespec="seconds") if hasattr(created, "isoformat") else str(created),
        }

    def report_counts(self) -> dict[str, Any]:
        rows = self._query(
            """
            SELECT record_class, mode, guardrail_status, COUNT(*) AS n
            FROM gov_rca_reports GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
            """
        )
        return {
            "by_class_mode_status": [
                {"record_class": r.get("record_class"), "mode": r.get("mode"),
                 "guardrail_status": r.get("guardrail_status"), "count": int(r.get("n", 0))}
                for r in rows
            ],
            "total": int(sum(int(r.get("n", 0)) for r in rows)),
        }