"""T6 数据质量门禁引擎（六维 36 条规则，YAML 驱动，PASS / WARN / BLOCK 分级）。

用法（容器内或宿主机 .venv 均可）：
  python -m etl.quality.quality_gate --mode full
  python -m etl.quality.quality_gate --mode dt --dt 2026-12-21
  python -m etl.quality.quality_gate --mode full --data-root /tmp/t6_sandbox --drill

退出码：0 = PASS/WARN（放行下游 ADS）；2 = BLOCK（阻断）；1 = 引擎/输入异常。
落库：gov_quality_results（规则级明细，含 run_id / status / duration_ms，兼容 HLD §3.2 字段）
      gov_etl_runs（stage=QUALITY_GATE，status=SUCCESS/BLOCKED；--drill 时 stage 加 _DRILL 后缀隔离）
轻量读取：仅用 pyarrow（不启动 Spark/Derby），mage-etl 内存峰值远低于 80% 红线。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Optional

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pyds
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RULES_FILE = Path(__file__).with_name("rules.yaml")
DIMENSIONS = ("COMPLETENESS", "UNIQUENESS", "CONSISTENCY", "ACCURACY", "TIMELINESS", "STABILITY")
DIMENSION_WEIGHTS = {"BLOCK": 2.0, "WARN": 1.0}
EXIT_OK = 0
EXIT_BLOCK = 2


class QualityGateBlockedError(RuntimeError):
    """BLOCK 决策异常：Mage 门禁块抛出后下游 ADS 发布 block 不会执行。"""

    exit_code = EXIT_BLOCK

    def __init__(self, message: str, summary: Optional[dict] = None):
        super().__init__(message)
        self.summary = summary or {}


# ---------------------------------------------------------------------------
# 环境与 PostgreSQL 元数据落库
# ---------------------------------------------------------------------------
def load_local_dotenv() -> None:
    """宿主机直跑时从仓库根 .env 补齐缺失环境变量（容器内 env 已注入，不受影响）。"""
    path = REPO_ROOT / ".env"
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def pg_config() -> dict:
    load_local_dotenv()
    return {
        "host": os.getenv("PG_HOST", "localhost"),
        "port": int(os.getenv("PG_PORT", "5432")),
        "user": os.getenv("PG_USER", "dataops"),
        "password": os.getenv("PG_PASSWORD", ""),
        "dbname": os.getenv("PG_DB", "bigdata_gov"),
    }


def pg_connect():
    import psycopg2

    return psycopg2.connect(connect_timeout=5, **pg_config())


QUALITY_RESULTS_DDL = (
    """
    CREATE TABLE IF NOT EXISTS gov_quality_results (
        result_id      BIGSERIAL PRIMARY KEY,
        dt             VARCHAR(10) NOT NULL,
        rule_id        VARCHAR(32) NOT NULL,
        dimension      VARCHAR(24) NOT NULL,
        target_table   VARCHAR(64) NOT NULL,
        metric_value   NUMERIC(12,4),
        threshold_expr VARCHAR(64) NOT NULL,
        passed         BOOLEAN NOT NULL,
        severity       VARCHAR(16) NOT NULL,
        created_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        run_id         VARCHAR(64),
        status         VARCHAR(16),
        duration_ms    NUMERIC(12,2)
    )
    """,
    "ALTER TABLE gov_quality_results ADD COLUMN IF NOT EXISTS run_id VARCHAR(64)",
    "ALTER TABLE gov_quality_results ADD COLUMN IF NOT EXISTS status VARCHAR(16)",
    "ALTER TABLE gov_quality_results ADD COLUMN IF NOT EXISTS duration_ms NUMERIC(12,2)",
    "CREATE INDEX IF NOT EXISTS idx_gov_quality_results_run_id ON gov_quality_results (run_id)",
    "CREATE INDEX IF NOT EXISTS idx_gov_quality_results_dt_rule ON gov_quality_results (dt, rule_id)",
)

INSERT_QUALITY_RESULT = """
INSERT INTO gov_quality_results
  (dt, rule_id, dimension, target_table, metric_value, threshold_expr,
   passed, severity, run_id, status, duration_ms)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

INSERT_ETL_RUN = """
INSERT INTO gov_etl_runs (dt, stage, status, row_count, duration_sec)
VALUES (%s, %s, %s, %s, %s) RETURNING run_id
"""


def ensure_quality_schema(conn) -> None:
    cur = conn.cursor()
    try:
        for stmt in QUALITY_RESULTS_DDL:
            cur.execute(stmt)
        conn.commit()
    finally:
        cur.close()


def write_quality_results(conn, rows: list[tuple]) -> int:
    """写入规则级明细并提交；rows 为 INSERT_QUALITY_RESULT 的参数元组列表。"""
    if not rows:
        return 0
    cur = conn.cursor()
    try:
        cur.executemany(INSERT_QUALITY_RESULT, rows)
        conn.commit()
    finally:
        cur.close()
    return len(rows)


def write_etl_run(conn, dt: str, stage: str, status: str, row_count: int, duration_sec: float) -> int:
    cur = conn.cursor()
    try:
        cur.execute(INSERT_ETL_RUN, (dt, stage, status, int(row_count), round(float(duration_sec), 2)))
        etl_run_id = int(cur.fetchone()[0])
        conn.commit()
    finally:
        cur.close()
    return etl_run_id


def fetch_latest_stage_durations(conn, dt: str, stages: list[str]) -> dict[str, float]:
    """取目标 dt 各阶段最新一次 SUCCESS 运行的耗时（秒）。"""
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT DISTINCT ON (stage) stage, duration_sec
            FROM gov_etl_runs
            WHERE dt = %s AND stage = ANY(%s) AND status = 'SUCCESS'
            ORDER BY stage, run_id DESC
            """,
            (dt, list(stages)),
        )
        return {stage: float(duration) for stage, duration in cur.fetchall()}
    finally:
        cur.close()


# ---------------------------------------------------------------------------
# 轻量 Parquet 读取（pyarrow，仅加载规则所需列）
# ---------------------------------------------------------------------------
TABLE_SPECS: dict[str, tuple[str, list[str]]] = {
    "ods_orders": ("ods/orders", ["dt", "order_id", "order_purchase_timestamp"]),
    "ods_order_items": (
        "ods/order_items",
        ["dt", "order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    ),
    "ods_order_payments": (
        "ods/order_payments",
        ["dt", "order_id", "payment_sequential", "payment_type", "payment_value"],
    ),
    "ods_order_reviews": ("ods/order_reviews", ["dt", "payload_parse_ok"]),
    "ods_customers": ("ods/customers", ["customer_id"]),
    "ods_sellers": ("ods/sellers", ["seller_id"]),
    "ods_products": ("ods/products", ["product_id"]),
    "dwd_order_wide": (
        "dwd/dwd_order_wide",
        [
            "dt", "order_id", "customer_id", "primary_seller_id", "primary_product_id",
            "order_status", "total_item_amount", "total_price", "total_freight_value",
            "payment_value", "order_purchase_timestamp", "order_approved_at",
            "order_delivered_customer_date", "order_estimated_delivery_date",
            "review_score", "review_score_valid", "product_weight_g",
        ],
    ),
    "dwd_order_quarantine": ("dwd/dwd_order_quarantine", ["dt"]),
    "dws_seller_daily": (
        "dws/dws_seller_daily",
        ["dt", "seller_id", "payment_type", "item_amount", "delivered_item_amount"],
    ),
    "ads_order_daily": (
        "ads/ads_order_daily",
        [
            "dt", "order_cnt", "valid_order_cnt", "paid_order_cnt", "approved_order_cnt",
            "shipped_order_cnt", "delivered_order_cnt", "gmv", "total_payment_value", "total_item_amount",
        ],
    ),
    "ads_payment_daily": ("ads/ads_payment_daily", ["dt", "payment_type", "gmv"]),
}


class DataStore:
    """按仓库根目录加载 Parquet 分区表；raw() 为全量缓存，view() 在 --mode dt 下按 dt 过滤。"""

    def __init__(self, data_root: str | Path, dt_filter: Optional[str] = None):
        self.root = Path(data_root)
        self.dt_filter = dt_filter
        self._cache: dict[str, pa.Table] = {}

    def raw(self, name: str) -> pa.Table:
        if name in self._cache:
            return self._cache[name]
        rel, columns = TABLE_SPECS[name]
        path = self.root / rel
        files = list(path.glob("dt=*/*.parquet")) if path.exists() else []
        if not files:
            if name != "dwd_order_quarantine":
                raise FileNotFoundError(f"表 {name} 在 {path} 下没有任何 Parquet 分区文件")
            table = pa.table({"dt": pa.array([], type=pa.string())})
        else:
            dataset = pyds.dataset(str(path), format="parquet", partitioning="hive")
            missing = [c for c in columns if c not in dataset.schema.names]
            if missing:
                raise ValueError(f"表 {name} 缺少列 {missing}（现有列：{sorted(dataset.schema.names)}）")
            table = dataset.to_table(columns=columns)
            if "dt" in table.schema.names and table.schema.field("dt").type != pa.string():
                table = table.set_column(
                    table.schema.get_field_index("dt"), "dt", pc.cast(table.column("dt"), pa.string())
                )
        self._cache[name] = table
        return table

    def view(self, name: str) -> pa.Table:
        table = self.raw(name)
        if self.dt_filter is not None and "dt" in table.schema.names:
            table = table.filter(pc.equal(table.column("dt"), self.dt_filter))
        return table

    def dts(self, name: str) -> list[str]:
        return sorted(set(self.raw(name).column("dt").to_pylist()))

    def max_dt(self, name: str) -> str:
        dts = self.dts(name)
        if not dts:
            raise ValueError(f"表 {name} 没有 dt 分区")
        return dts[-1]


# ---------------------------------------------------------------------------
# Arrow 轻量计算工具
# ---------------------------------------------------------------------------
def _sum_mask(mask) -> int:
    if len(mask) == 0:
        return 0
    value = pc.sum(pc.cast(pc.fill_null(mask, False), pa.int64())).as_py()
    return int(value or 0)


def _null_count(column) -> int:
    return int(pc.sum(pc.cast(pc.is_null(column), pa.int64())).as_py() or 0)


def _cents(column):
    """金额（decimal/float，元）转整数分，避免浮点累加误差。"""
    scaled = pc.multiply(pc.cast(column, pa.float64()), 100.0)
    return pc.cast(pc.round(scaled), pa.int64())


def _sum_cents(table: pa.Table, column: str, mask=None) -> int:
    cents = _cents(table.column(column))
    if mask is not None:
        cents = pc.if_else(pc.fill_null(mask, False), cents, pa.scalar(0, pa.int64()))
    return int(pc.sum(cents).as_py() or 0)


def _rate(numerator: float, denominator: float) -> float:
    return float(numerator) / float(denominator) if denominator else 0.0


def _day_diff(later: str, earlier: str) -> int:
    return (date.fromisoformat(later) - date.fromisoformat(earlier)).days


# ---------------------------------------------------------------------------
# 阈值表达式解析与比较
# ---------------------------------------------------------------------------
def parse_threshold(expr: str) -> tuple:
    text = str(expr).strip()
    if text.startswith("["):
        low, high = text[1:-1].split(",")
        return ("interval", float(low), float(high))
    for op in ("<=", ">=", "=", "<", ">"):
        if text.startswith(op):
            return (op, float(text[len(op):]))
    raise ValueError(f"无法解析阈值表达式: {expr!r}")


def compare_threshold(metric: float, parsed: tuple) -> bool:
    kind = parsed[0]
    if kind == "interval":
        return parsed[1] - 1e-12 <= metric <= parsed[2] + 1e-12
    value = parsed[1]
    if kind == "<=":
        return metric <= value + 1e-12
    if kind == ">=":
        return metric >= value - 1e-12
    if kind == "<":
        return metric < value
    if kind == ">":
        return metric > value
    if kind == "=":
        return abs(metric - value) <= 1e-6
    raise ValueError(f"未知阈值类型: {kind}")


# ---------------------------------------------------------------------------
# 外部数据源：SQL Server（跨源对账，可选回退 ODS）
# ---------------------------------------------------------------------------
def _mssql_env() -> dict:
    load_local_dotenv()
    return {
        "host": os.getenv("MSSQL_HOST", "localhost"),
        "port": int(os.getenv("MSSQL_PORT", "1433")),
        "user": os.getenv("MSSQL_USER", "sa"),
        "password": os.getenv("MSSQL_PASSWORD", ""),
        "database": os.getenv("MSSQL_DB", "bigdata_gov"),
    }


def _to_cents(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, Decimal):
        return int((value * 100).to_integral_value())
    return int(round(float(value) * 100))


def fetch_mssql_payment_sums(dt: Optional[str] = None) -> dict[str, int]:
    """从 SQL Server 源表按 dt 汇总 payment_value（分）。容器内用 pyodbc，宿主机用 pymssql。"""
    cfg = _mssql_env()
    sql = "SELECT dt, SUM(CAST(payment_value AS DECIMAL(18,2))) FROM dbo.order_payments"
    params: tuple = ()
    if dt:
        sql += " WHERE dt = %s"
        params = (dt,)
    sql += " GROUP BY dt"
    rows = None
    try:
        import pyodbc  # 容器 mage-etl

        dsn = (
            f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={cfg['host']},{cfg['port']};"
            f"DATABASE={cfg['database']};UID={cfg['user']};PWD={cfg['password']};"
            "TrustServerCertificate=yes;Encrypt=no"
        )
        conn = pyodbc.connect(dsn, timeout=5)
        try:
            cur = conn.cursor()
            cur.execute(sql.replace("%s", "?"), params)
            rows = cur.fetchall()
        finally:
            conn.close()
    except ImportError:
        import pymssql  # 宿主机 .venv

        conn = pymssql.connect(
            server=cfg["host"], port=cfg["port"], user=cfg["user"], password=cfg["password"],
            database=cfg["database"], login_timeout=5,
        )
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            rows = cur.fetchall()
        finally:
            conn.close()
    return {str(row[0]): _to_cents(row[1]) for row in rows}


# ---------------------------------------------------------------------------
# 规则校验算子（CHECK_REGISTRY）
# ---------------------------------------------------------------------------
class RuleContext:
    def __init__(self, store: DataStore, mode: str, target_dt: str, source_provider: str,
                 pg_conn=None, etl_override: Optional[dict] = None):
        self.store = store
        self.mode = mode
        self.target_dt = target_dt
        self.source_provider = source_provider
        self.pg_conn = pg_conn
        self.etl_override = etl_override
        self._mssql_sums: Optional[dict[str, int]] = None
        self._durations: dict[str, dict[str, float]] = {}
        self.source_provider_used: Optional[str] = None

    def source_payment_cents(self) -> tuple[int, str, str]:
        """返回 (源库支付总额_分, provider_used, note)。"""
        if self.source_provider in ("auto", "mssql"):
            if self._mssql_sums is None:
                try:
                    self._mssql_sums = fetch_mssql_payment_sums(self.store.dt_filter)
                except Exception as exc:  # 连接失败/驱动缺失 → 自动回退 ODS
                    self._mssql_sums = {}
                    self._mssql_error = f"{type(exc).__name__}: {exc}"
            if self.source_provider == "mssql" and not self._mssql_sums:
                raise RuntimeError(f"SQL Server 源库对账不可用：{getattr(self, '_mssql_error', 'empty result')}")
            if self._mssql_sums:
                total = sum(self._mssql_sums.values())
                self.source_provider_used = "mssql_live"
                return total, "mssql_live", "SQL Server dbo.order_payments 实时汇总"
            if self.source_provider == "mssql":
                raise RuntimeError("SQL Server 源库对账结果为空")
        table = self.store.view("ods_order_payments")
        total = _sum_cents(table, "payment_value")
        self.source_provider_used = "ods_order_payments"
        return total, "ods_order_payments", "回退：ODS order_payments 分区汇总（T3 已与 SQL Server 全量对账一致）"

    def etl_durations(self, stages: list[str]) -> dict[str, float]:
        if self.etl_override is not None:
            return {s: float(v) for s, v in self.etl_override.items() if s in stages}
        if self.pg_conn is None:
            return {}
        key = ",".join(stages)
        if key not in self._durations:
            self._durations[key] = fetch_latest_stage_durations(self.pg_conn, self.target_dt, stages)
        return self._durations[key]


def check_null_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    rows = table.num_rows
    nulls = _null_count(table.column(p["column"]))
    return _rate(nulls, rows), {"table": p["table"], "column": p["column"], "rows": rows, "null_count": nulls}


def check_true_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    rows = table.num_rows
    values = pc.fill_null(pc.cast(table.column(p["column"]).combine_chunks(), pa.bool_()), False)
    true_count = int(pc.sum(pc.cast(values, pa.int64())).as_py() or 0)
    return _rate(true_count, rows), {"table": p["table"], "column": p["column"], "rows": rows, "true_count": true_count}


def check_duplicate_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    keys = p["keys"]
    rows = table.num_rows
    distinct = table.select(keys).group_by(keys).aggregate([]).num_rows if rows else 0
    duplicates = rows - distinct
    return _rate(duplicates, rows), {"table": p["table"], "keys": keys, "rows": rows, "distinct_keys": distinct, "duplicate_rows": duplicates}


def check_row_conservation(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    source = ctx.store.view(p["source"]).num_rows
    detail = ctx.store.view(p["detail"]).num_rows
    quarantine = ctx.store.view(p["quarantine"]).num_rows
    deviation = abs(detail + quarantine - source)
    return float(deviation), {
        "source_rows": source, "dwd_rows": detail, "quarantine_rows": quarantine,
        "valid_plus_quarantine": detail + quarantine, "deviation_rows": deviation,
    }


def check_quarantine_ratio(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    source = ctx.store.view(p["source"]).num_rows
    quarantine = ctx.store.view(p["quarantine"]).num_rows
    return _rate(quarantine, source), {"source_rows": source, "quarantine_rows": quarantine}


def check_cross_source_payment_diff_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    dwd_cents = _sum_cents(table, p["column"])
    source_cents, provider, note = ctx.source_payment_cents()
    diff = abs(source_cents - dwd_cents)
    if source_cents:
        metric = diff / source_cents
    else:
        metric = 0.0 if dwd_cents == 0 else 1.0
    return metric, {
        "source_provider": provider, "source_note": note,
        "source_total": round(source_cents / 100.0, 2), "dwd_total": round(dwd_cents / 100.0, 2),
        "diff_amount": round(diff / 100.0, 2),
    }


def _payment_item_mismatch_mask(table: pa.Table, tolerance: float):
    pay = _cents(table.column("payment_value"))
    item = _cents(table.column("total_item_amount"))
    diff = pc.abs(pc.subtract(pay, item))
    return pc.fill_null(pc.greater(pc.cast(diff, pa.float64()), tolerance * 100.0), False)


def check_payment_item_mismatch_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    mask = _payment_item_mismatch_mask(table, float(p.get("tolerance", 0.005)))
    bad = _sum_mask(mask)
    return _rate(bad, table.num_rows), {"table": p["table"], "rows": table.num_rows, "mismatch_orders": bad, "tolerance": p.get("tolerance", 0.005)}


def check_payment_item_mismatch_count(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    bad = _sum_mask(_payment_item_mismatch_mask(table, float(p.get("tolerance", 0.005))))
    return float(bad), {"table": p["table"], "rows": table.num_rows, "mismatch_orders": bad, "tolerance": p.get("tolerance", 0.005)}


def check_orphan_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    refs = rule["params"]["refs"]
    details = []
    max_rate = 0.0
    total_orphans = 0
    total_rows = 0
    for ref in refs:
        child = ctx.store.view(ref["child"]).column(ref["column"]).combine_chunks()
        parent = ctx.store.raw(ref["parent"]).column(ref["parent_column"]).combine_chunks()
        rows = len(child)
        if rows == 0:
            orphans = 0
        elif len(parent) == 0:
            orphans = int(pc.sum(pc.cast(pc.is_valid(child), pa.int64())).as_py() or 0)
        else:
            in_parent = pc.fill_null(pc.is_in(child, value_set=parent), False)
            orphans = _sum_mask(pc.and_(pc.is_valid(child), pc.invert(in_parent)))
        rate = _rate(orphans, rows)
        max_rate = max(max_rate, rate)
        total_orphans += orphans
        total_rows += rows
        details.append({"ref": ref["label"], "child_rows": rows, "orphan_rows": orphans, "orphan_rate": round(rate, 6)})
    return max_rate, {"refs": details, "total_orphan_rows": total_orphans, "total_checked_rows": total_rows}


def check_rollup_consistency(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    dwd = ctx.store.view("dwd_order_wide")
    delivered_mask = pc.fill_null(pc.equal(dwd.column("order_status"), "delivered"), False)
    dwd_deliv = _sum_cents(dwd, "payment_value", delivered_mask)
    dwd_total_item = _sum_cents(dwd, "total_item_amount")
    dws = ctx.store.view("dws_seller_daily")
    dws_deliv = _sum_cents(dws, "delivered_item_amount")
    dws_item = _sum_cents(dws, "item_amount")
    ads = ctx.store.view("ads_order_daily")
    ads_gmv = _sum_cents(ads, "gmv")
    ads_item = _sum_cents(ads, "total_item_amount")
    ads_pay = ctx.store.view("ads_payment_daily")
    adsp_gmv = _sum_cents(ads_pay, "gmv")

    gmv_group = [dwd_deliv, dws_deliv, ads_gmv, adsp_gmv]
    item_group = [dwd_total_item, dws_item, ads_item]
    dev_cents = max(max(gmv_group) - min(gmv_group), max(item_group) - min(item_group))
    expected_cents = round(float(rule["params"]["expected_delivered_gmv_full"]) * 100)
    if ctx.mode == "full":
        dev_cents = max(dev_cents, abs(ads_gmv - expected_cents), abs(dwd_deliv - expected_cents))
    return dev_cents / 100.0, {
        "dwd_delivered_payment_value": round(dwd_deliv / 100.0, 2),
        "dws_delivered_item_amount": round(dws_deliv / 100.0, 2),
        "ads_order_daily_gmv": round(ads_gmv / 100.0, 2),
        "ads_payment_daily_gmv": round(adsp_gmv / 100.0, 2),
        "dwd_total_item_amount": round(dwd_total_item / 100.0, 2),
        "dws_item_amount": round(dws_item / 100.0, 2),
        "ads_total_item_amount": round(ads_item / 100.0, 2),
        "expected_delivered_gmv": rule["params"]["expected_delivered_gmv_full"] if ctx.mode == "full" else None,
        "max_deviation": round(dev_cents / 100.0, 2),
    }


def check_funnel_monotonic_violations(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    table = ctx.store.view(rule["params"]["table"])
    cols = ["dt", "order_cnt", "valid_order_cnt", "paid_order_cnt", "approved_order_cnt", "shipped_order_cnt", "delivered_order_cnt"]
    data = table.select(cols).to_pydict()
    violations = []
    for i, dt in enumerate(data["dt"]):
        order = data["order_cnt"][i]
        valid = data["valid_order_cnt"][i]
        paid = data["paid_order_cnt"][i]
        approved = data["approved_order_cnt"][i]
        shipped = data["shipped_order_cnt"][i]
        delivered = data["delivered_order_cnt"][i]
        ok = (
            order is not None and None not in (valid, paid, approved, shipped, delivered)
            and order >= valid >= 0 and order >= paid and order >= approved
            and approved >= shipped >= delivered >= 0
        )
        if not ok:
            violations.append({"dt": dt, "order_cnt": order, "valid_order_cnt": valid, "paid_order_cnt": paid,
                               "approved_order_cnt": approved, "shipped_order_cnt": shipped, "delivered_order_cnt": delivered})
    return float(len(violations)), {"rows_checked": table.num_rows, "violation_dts": len(violations), "sample": violations[:3]}


def check_negative_amount_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    mask = pa.array([False] * table.num_rows, type=pa.bool_())
    per_column = {}
    for column in p["columns"]:
        negative = pc.fill_null(pc.less(table.column(column), 0), False)
        per_column[column] = _sum_mask(negative)
        mask = pc.or_(mask, negative)
    bad = _sum_mask(mask)
    return _rate(bad, table.num_rows), {"table": p["table"], "rows": table.num_rows, "negative_rows": bad, "per_column": per_column}


def check_time_order_violation_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    table = ctx.store.view(rule["params"]["table"])
    purchase = table.column("order_purchase_timestamp")
    delivered = table.column("order_delivered_customer_date")
    approved = table.column("order_approved_at")
    deliv_early = pc.fill_null(pc.and_(pc.is_valid(delivered), pc.less(delivered, purchase)), False)
    approved_early = pc.fill_null(pc.and_(pc.is_valid(approved), pc.less(approved, purchase)), False)
    bad_deliv = _sum_mask(deliv_early)
    bad_approved = _sum_mask(approved_early)
    mask = pc.or_(deliv_early, approved_early)
    bad = _sum_mask(mask)
    return _rate(bad, table.num_rows), {"rows": table.num_rows, "delivered_before_purchase": bad_deliv, "approved_before_purchase": bad_approved, "violation_rows": bad}


def check_out_of_domain_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    values = table.column(p["column"]).combine_chunks()
    allowed = pa.array(p["allowed_values"])
    in_domain = pc.fill_null(pc.is_in(values, value_set=allowed), False)
    if p.get("null_is_violation", False):
        violation = pc.invert(in_domain)
    else:
        violation = pc.and_(pc.is_valid(values), pc.invert(in_domain))
    bad = _sum_mask(violation)
    return _rate(bad, table.num_rows), {"table": p["table"], "column": p["column"], "rows": table.num_rows, "violation_rows": bad, "allowed_values": p["allowed_values"]}


def check_out_of_range_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    values = table.column(p["column"]).combine_chunks()
    low_bad = pc.fill_null(pc.less_equal(values, p["min_exclusive"]), False) if p.get("min_exclusive") is not None else False
    high_bad = pc.fill_null(pc.greater(values, p["max_inclusive"]), False) if p.get("max_inclusive") is not None else False
    if isinstance(low_bad, bool):
        out = high_bad if not isinstance(high_bad, bool) else pa.array([False] * table.num_rows)
    elif isinstance(high_bad, bool):
        out = low_bad
    else:
        out = pc.or_(low_bad, high_bad)
    violation = out if p.get("null_is_violation", False) else pc.and_(pc.is_valid(values), out)
    bad = _sum_mask(violation)
    return _rate(bad, table.num_rows), {
        "table": p["table"], "column": p["column"], "rows": table.num_rows, "violation_rows": bad,
        "min_exclusive": p.get("min_exclusive"), "max_inclusive": p.get("max_inclusive"),
    }


def check_review_flag_consistency(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    score = table.column(p["score_column"]).combine_chunks()
    valid = table.column(p["valid_column"]).combine_chunks()
    in_range = pc.fill_null(pc.is_in(score, value_set=pa.array([1, 2, 3, 4, 5])), False)
    valid_true = pc.fill_null(pc.cast(valid, pa.bool_()), False)
    valid_false = pc.and_(pc.is_valid(valid), pc.invert(pc.fill_null(pc.cast(valid, pa.bool_()), True)))
    cond_valid_but_bad_score = pc.and_(valid_true, pc.invert(in_range))
    cond_invalid_but_other_score = pc.and_(valid_false, pc.and_(pc.is_valid(score), pc.invert(pc.fill_null(pc.equal(score, -1), False))))
    bad = _sum_mask(pc.or_(cond_valid_but_bad_score, cond_invalid_but_other_score))
    return _rate(bad, table.num_rows), {"rows": table.num_rows, "violation_rows": bad}


def check_sum_anchor(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    table = ctx.store.view(p["table"])
    actual = _sum_cents(table, p["column"])
    expected = round(float(p["expected"]) * 100)
    return actual / 100.0, {
        "table": p["table"], "column": p["column"], "rows": table.num_rows,
        "actual_total": round(actual / 100.0, 2), "expected_total": p["expected"],
        "diff_amount": round((actual - expected) / 100.0, 2),
    }


def check_etl_chain_duration(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    durations = ctx.etl_durations(rule["params"]["stages"])
    total = sum(durations.values())
    missing = [s for s in rule["params"]["stages"] if s not in durations]
    return float(total), {"dt": ctx.target_dt, "stage_durations_sec": durations, "stages_without_success_run": missing}


def check_etl_stage_max_duration(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    durations = ctx.etl_durations(rule["params"]["stages"])
    worst = max(durations.items(), key=lambda kv: kv[1]) if durations else (None, 0.0)
    return float(worst[1]), {"dt": ctx.target_dt, "stage_durations_sec": durations, "slowest_stage": worst[0]}


def check_delay_rate(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    table = ctx.store.view(rule["params"]["table"])
    delivered_mask = pc.fill_null(pc.equal(table.column("order_status"), "delivered"), False)
    delivered_date = pc.cast(table.column("order_delivered_customer_date"), pa.date32())
    estimated_date = pc.cast(table.column("order_estimated_delivery_date"), pa.date32())
    delayed_mask = pc.and_(delivered_mask, pc.fill_null(pc.greater(delivered_date, estimated_date), False))
    delivered = _sum_mask(delivered_mask)
    delayed = _sum_mask(delayed_mask)
    return _rate(delayed, delivered), {"delivered_orders": delivered, "delayed_orders": delayed}


def check_freshness_lag_days(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    source_max = ctx.store.max_dt(p["ods_source"])
    latest = {p["ods_source"]: source_max}
    max_lag = 0
    for layer in p["layers"]:
        dts = ctx.store.dts(layer)
        latest[layer] = dts[-1] if dts else None
        lag = 999 if not dts else _day_diff(source_max, dts[-1])
        max_lag = max(max_lag, lag)
    return float(max_lag), {"latest_dt": latest, "max_lag_days": max_lag}


def check_partition_continuity_gaps(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    dts = ctx.store.dts(p["table"])
    dates = sorted(date.fromisoformat(d) for d in dts)
    gaps = sum((dates[i + 1] - dates[i]).days - 1 for i in range(len(dates) - 1) if (dates[i + 1] - dates[i]).days > 1)
    expected = int(p["expected_days"])
    shortfall = max(0, expected - len(dates))
    base_set = set(dts)
    peer_mismatch = {}
    for peer in p.get("peer_tables", []):
        peer_set = set(ctx.store.dts(peer))
        peer_mismatch[peer] = len(peer_set ^ base_set)
    total = gaps + shortfall + sum(peer_mismatch.values())
    return float(total), {
        "partition_days": len(dates), "expected_days": expected,
        "min_dt": dts[0] if dts else None, "max_dt": dts[-1] if dts else None,
        "date_gaps": gaps, "count_shortfall": shortfall, "peer_partition_symmetric_diff": peer_mismatch,
    }


def _count_boundary_timestamps(column) -> tuple[int, int]:
    values = column.combine_chunks()
    hour, minute, second = pc.hour(values), pc.minute(values), pc.second(values)
    midnight = pc.and_(pc.and_(pc.equal(hour, 0), pc.equal(minute, 0)), pc.equal(second, 0))
    end_of_day = pc.and_(pc.and_(pc.equal(hour, 23), pc.equal(minute, 59)), pc.equal(second, 59))
    return _sum_mask(midnight), _sum_mask(end_of_day)


def check_boundary_timestamp_loss(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    p = rule["params"]
    ods_mid, ods_end = _count_boundary_timestamps(ctx.store.raw(p["ods_source"]).column("order_purchase_timestamp"))
    dwd_mid, dwd_end = _count_boundary_timestamps(ctx.store.raw(p["table"]).column("order_purchase_timestamp"))
    lost = abs(ods_mid - dwd_mid) + abs(ods_end - dwd_end)
    return float(lost), {"ods_00:00:00": ods_mid, "ods_23:59:59": ods_end, "dwd_00:00:00": dwd_mid, "dwd_23:59:59": dwd_end, "lost_rows": lost}


def _wobble_vs_prev7(series: dict[str, float], target_dt: str) -> tuple[float, dict]:
    dts = sorted(series)
    if not dts:
        return 0.0, {"note": "empty series"}
    target = target_dt if target_dt in series else dts[-1]
    prev = [d for d in dts if d < target][-7:]
    if not prev:
        return 0.0, {"target_dt": target, "target_value": series[target], "prev7_avg": None, "note": "no previous 7 days"}
    avg = sum(series[d] for d in prev) / len(prev)
    wobble = (series[target] - avg) / avg if avg else 0.0
    return float(wobble), {"target_dt": target, "target_value": round(series[target], 2), "prev7_dates": prev, "prev7_avg": round(avg, 2)}


def check_row_wobble_prev7(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    table = ctx.store.raw(rule["params"]["table"])
    grouped = table.group_by(["dt"]).aggregate([("dt", "count")])
    series = {str(dt): float(cnt) for dt, cnt in zip(grouped.column("dt").to_pylist(), grouped.column("dt_count").to_pylist())}
    return _wobble_vs_prev7(series, ctx.target_dt)


def check_gmv_wobble_prev7(ctx: RuleContext, rule: dict) -> tuple[float, dict]:
    table = ctx.store.raw(rule["params"]["table"])
    with_cents = table.select(["dt"]).append_column("_gmv_cents", _cents(table.column("gmv")))
    grouped = with_cents.group_by(["dt"]).aggregate([("_gmv_cents", "sum")])
    series = {str(dt): float(cents) / 100.0 for dt, cents in zip(grouped.column("dt").to_pylist(), grouped.column("_gmv_cents_sum").to_pylist())}
    return _wobble_vs_prev7(series, ctx.target_dt)


CHECK_REGISTRY: dict[str, Callable[[RuleContext, dict], tuple[float, dict]]] = {
    "null_rate": check_null_rate,
    "true_rate": check_true_rate,
    "duplicate_rate": check_duplicate_rate,
    "row_conservation": check_row_conservation,
    "quarantine_ratio": check_quarantine_ratio,
    "cross_source_payment_diff_rate": check_cross_source_payment_diff_rate,
    "payment_item_mismatch_rate": check_payment_item_mismatch_rate,
    "payment_item_mismatch_count": check_payment_item_mismatch_count,
    "orphan_rate": check_orphan_rate,
    "rollup_consistency": check_rollup_consistency,
    "funnel_monotonic_violations": check_funnel_monotonic_violations,
    "negative_amount_rate": check_negative_amount_rate,
    "time_order_violation_rate": check_time_order_violation_rate,
    "out_of_domain_rate": check_out_of_domain_rate,
    "out_of_range_rate": check_out_of_range_rate,
    "review_flag_consistency": check_review_flag_consistency,
    "sum_anchor": check_sum_anchor,
    "etl_chain_duration": check_etl_chain_duration,
    "etl_stage_max_duration": check_etl_stage_max_duration,
    "delay_rate": check_delay_rate,
    "freshness_lag_days": check_freshness_lag_days,
    "partition_continuity_gaps": check_partition_continuity_gaps,
    "boundary_timestamp_loss": check_boundary_timestamp_loss,
    "row_wobble_prev7": check_row_wobble_prev7,
    "gmv_wobble_prev7": check_gmv_wobble_prev7,
}


# ---------------------------------------------------------------------------
# 配置加载 / 校验 / 汇总
# ---------------------------------------------------------------------------
def load_rules(rules_file: str | Path = DEFAULT_RULES_FILE) -> dict:
    cfg = yaml.safe_load(Path(rules_file).read_text(encoding="utf-8"))
    rules = cfg["rules"]
    seen = set()
    for rule in rules:
        rid = rule["rule_id"]
        if rid in seen:
            raise ValueError(f"规则编号重复：{rid}")
        seen.add(rid)
        if rule["dimension"] not in DIMENSIONS:
            raise ValueError(f"{rid} dimension 非法：{rule['dimension']}")
        if rule["severity"] not in ("BLOCK", "WARN"):
            raise ValueError(f"{rid} severity 非法：{rule['severity']}")
        if rule["check"] not in CHECK_REGISTRY:
            raise ValueError(f"{rid} check 未注册：{rule['check']}")
        if len(str(rule["threshold_expr"])) > 64:
            raise ValueError(f"{rid} threshold_expr 超过 64 字符")
        parse_threshold(rule["threshold_expr"])
    return cfg


def compute_scores(results: list[dict]) -> tuple[dict[str, float], float]:
    dimension_scores: dict[str, float] = {}
    for dim in DIMENSIONS:
        dim_rules = [r for r in results if r["dimension"] == dim]
        if not dim_rules:
            continue
        total_weight = sum(DIMENSION_WEIGHTS[r["severity"]] for r in dim_rules)
        passed_weight = sum(DIMENSION_WEIGHTS[r["severity"]] for r in dim_rules if r["passed"])
        dimension_scores[dim] = round(100.0 * passed_weight / total_weight, 1) if total_weight else 100.0
    health = round(sum(dimension_scores.values()) / len(dimension_scores), 1) if dimension_scores else 100.0
    return dimension_scores, health


def make_run_id(mode: str, drill: bool) -> str:
    stamp = datetime.now().strftime("%Y%m%d%H%M%S")
    return f"{'drill' if drill else 'prod'}-{mode}-{stamp}-{uuid.uuid4().hex[:6]}"


def default_data_root() -> str:
    env_root = os.getenv("DQ_DATA_ROOT")
    if env_root:
        return env_root
    ods_root = os.getenv("ODS_ROOT")
    if ods_root:
        return str(Path(ods_root).parent)
    local = REPO_ROOT / "warehouse_hdfs"
    return str(local if local.exists() else Path("/data/hdfs_warehouse"))


@dataclass
class GateOptions:
    mode: str = "full"
    dt: Optional[str] = None
    data_root: str = field(default_factory=default_data_root)
    rules_file: str = str(DEFAULT_RULES_FILE)
    stats_file: Optional[str] = None
    record_pg: bool = True
    drill: bool = False
    run_id: Optional[str] = None
    source_provider: str = "auto"
    primary_stage: str = "QUALITY_GATE"
    pg_conn: Any = None
    etl_durations_override: Optional[dict] = None


def options_from_runtime_vars(runtime_vars: dict) -> GateOptions:
    rv = runtime_vars or {}
    mode = str(rv.get("mode", "full")).lower()
    if mode not in ("full", "dt"):
        raise ValueError(f"mode 仅支持 full|dt，收到 {mode!r}")
    dt = rv.get("dt")
    dt = str(dt) if dt not in (None, "") else None
    if mode == "dt" and not dt:
        raise ValueError("mode=dt 时必须提供 dt")
    record_pg = rv.get("record_pg", rv.get("record_etl_runs", True))
    if isinstance(record_pg, str):
        record_pg = record_pg.lower() not in ("0", "false", "no")
    drill = rv.get("drill", False)
    if isinstance(drill, str):
        drill = drill.lower() in ("1", "true", "yes")
    return GateOptions(
        mode=mode,
        dt=dt,
        data_root=str(rv.get("data_root") or default_data_root()),
        rules_file=str(rv.get("rules_file") or DEFAULT_RULES_FILE),
        stats_file=rv.get("stats_file"),
        record_pg=bool(record_pg),
        drill=bool(drill),
        run_id=rv.get("run_id"),
        source_provider=str(rv.get("source_provider", "auto")),
        primary_stage=str(rv.get("stage", "QUALITY_GATE")),
    )


def run_quality_gate(options: GateOptions) -> dict:
    started = time.time()
    cfg = load_rules(options.rules_file)
    rules = cfg["rules"]
    dt_filter = options.dt if options.mode == "dt" else None
    store = DataStore(options.data_root, dt_filter=dt_filter)

    if options.mode == "dt":
        if options.dt not in store.dts("dwd_order_wide"):
            raise ValueError(f"--mode dt 的目标分区 dt={options.dt} 不存在于 dwd_order_wide")
        target_dt = options.dt
    else:
        target_dt = store.max_dt("dwd_order_wide")

    run_id = options.run_id or make_run_id(options.mode, options.drill)
    own_conn = None
    conn = options.pg_conn
    if options.record_pg:
        if conn is None:
            conn = pg_connect()
            own_conn = conn
        ensure_quality_schema(conn)

    ctx = RuleContext(
        store=store, mode=options.mode, target_dt=target_dt,
        source_provider=options.source_provider, pg_conn=conn if options.record_pg else None,
        etl_override=options.etl_durations_override,
    )

    results: list[dict] = []
    skipped: list[dict] = []
    for rule in rules:
        modes = rule.get("modes") or ["full", "dt"]
        if options.mode not in modes:
            skipped.append({"rule_id": rule["rule_id"], "reason": f"not applicable in mode={options.mode}"})
            continue
        rule_started = time.time()
        metric, detail = CHECK_REGISTRY[rule["check"]](ctx, rule)
        elapsed_ms = round((time.time() - rule_started) * 1000.0, 2)
        if not math.isfinite(metric):
            raise ValueError(f"{rule['rule_id']} 产生非有限指标值：{metric!r}")
        passed = compare_threshold(float(metric), parse_threshold(rule["threshold_expr"]))
        status = "PASS" if passed else ("BLOCK" if rule["severity"] == "BLOCK" else "WARN")
        results.append({
            "rule_id": rule["rule_id"],
            "dimension": rule["dimension"],
            "target_table": rule["target_table"],
            "check": rule["check"],
            "metric_value": round(float(metric), 6),
            "threshold_expr": str(rule["threshold_expr"]),
            "severity": rule["severity"],
            "passed": bool(passed),
            "status": status,
            "duration_ms": elapsed_ms,
            "extension": bool(rule.get("extension", False)),
            "description": rule.get("description", ""),
            "detail": detail,
        })

    block_failed = [r for r in results if r["status"] == "BLOCK"]
    warn_failed = [r for r in results if r["status"] == "WARN"]
    decision = "BLOCK" if block_failed else ("WARN" if warn_failed else "PASS")
    exit_code = EXIT_BLOCK if decision == "BLOCK" else EXIT_OK
    dimension_scores, health_score = compute_scores(results)
    distribution = {dim: sum(1 for r in results if r["dimension"] == dim) for dim in DIMENSIONS}
    rows_checked = store.view("dwd_order_wide").num_rows
    total_duration = round(time.time() - started, 2)

    pg_info: dict[str, Any] = {"enabled": bool(options.record_pg)}
    if options.record_pg and conn is not None:
        stage = options.primary_stage + ("_DRILL" if options.drill else "")
        etl_status = "BLOCKED" if decision == "BLOCK" else "SUCCESS"
        result_rows = [
            (
                target_dt, r["rule_id"], r["dimension"], r["target_table"],
                round(r["metric_value"], 4), r["threshold_expr"], r["passed"], r["severity"],
                run_id, r["status"], round(r["duration_ms"], 2),
            )
            for r in results
        ]
        inserted = write_quality_results(conn, result_rows)
        etl_run_id = write_etl_run(conn, target_dt, stage, etl_status, rows_checked, total_duration)
        pg_info.update({
            "table": "gov_quality_results",
            "rows_inserted": inserted,
            "run_id": run_id,
            "etl_run": {
                "run_id": etl_run_id, "dt": target_dt, "stage": stage, "status": etl_status,
                "row_count": rows_checked, "duration_sec": total_duration,
            },
        })
    if own_conn is not None:
        own_conn.close()

    summary = {
        "total_rules_configured": len(rules),
        "evaluated_rules": len(results),
        "skipped_rules": len(skipped),
        "passed": sum(1 for r in results if r["status"] == "PASS"),
        "warn_failed": len(warn_failed),
        "block_failed": len(block_failed),
        "block_rules": sum(1 for r in results if r["severity"] == "BLOCK"),
        "warn_rules": sum(1 for r in results if r["severity"] == "WARN"),
        "dimension_distribution": distribution,
        "dimension_scores": dimension_scores,
        "health_score": health_score,
        "rows_checked": rows_checked,
        "failed_block_rule_ids": [r["rule_id"] for r in block_failed],
        "failed_warn_rule_ids": [r["rule_id"] for r in warn_failed],
    }
    stats = {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "node": "T6",
        "stage": "QUALITY_GATE",
        "script": "etl/quality/quality_gate.py",
        "data_source_tag": cfg.get("data_source_tag", "SYNTHETIC_OLIST_SCHEMA"),
        "data_source_note": cfg.get("data_source_note", ""),
        "run_id": run_id,
        "drill": bool(options.drill),
        "mode": options.mode,
        "dt": target_dt,
        "data_root": str(options.data_root),
        "rules_file": str(options.rules_file),
        "rules_version": cfg.get("version"),
        "source_provider_requested": options.source_provider,
        "source_provider_used": ctx.source_provider_used or "ods_order_payments",
        "decision": decision,
        "exit_code": exit_code,
        "duration_sec": total_duration,
        "summary": summary,
        "rules": results,
        "skipped_rules": skipped,
        "pg": pg_info,
    }
    warning_payload = {
        "alert": "DATA_QUALITY_GATE",
        "decision": decision,
        "exit_code": exit_code,
        "run_id": run_id,
        "dt": target_dt,
        "failed_block_rules": [
            {"rule_id": r["rule_id"], "metric_value": r["metric_value"], "threshold_expr": r["threshold_expr"], "detail": r["detail"]}
            for r in block_failed
        ],
        "failed_warn_rules": [r["rule_id"] for r in warn_failed],
    }
    stats["warning_payload"] = warning_payload
    if options.stats_file:
        stats_path = Path(options.stats_file)
        stats_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = stats_path.with_suffix(stats_path.suffix + ".tmp")
        tmp_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        os.replace(tmp_path, stats_path)
        stats["stats_file"] = str(stats_path)
    print("[T6][DQ] " + json.dumps({
        "run_id": run_id, "mode": options.mode, "dt": target_dt, "decision": decision,
        "exit_code": exit_code, "summary": summary, "pg": pg_info, "duration_sec": total_duration,
    }, ensure_ascii=False, default=str))
    if decision == "BLOCK":
        print("[T6][DQ][BLOCK_ALERT] " + json.dumps(warning_payload, ensure_ascii=False, default=str))
    return stats


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T6 六维数据质量门禁（Exit Code 0 放行 / 2 阻断）")
    parser.add_argument("--mode", choices=["full", "dt"], default="full")
    parser.add_argument("--dt", default=None, help="mode=dt 的目标分区日期 YYYY-MM-DD")
    parser.add_argument("--data-root", default=None, help="数仓根目录（含 ods/dwd/dws/ads）；默认取 DQ_DATA_ROOT 或 ODS_ROOT 父目录")
    parser.add_argument("--rules-file", default=str(DEFAULT_RULES_FILE))
    parser.add_argument("--stats-file", default=None, help="结构化证据 JSON 输出路径")
    parser.add_argument("--no-pg", action="store_true", help="不读写 PostgreSQL（仅本地调试）")
    parser.add_argument("--drill", action="store_true", help="演练模式：gov_etl_runs 使用 *_DRILL 阶段名隔离，避免污染主基线")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--source-provider", choices=["auto", "mssql", "ods"], default="auto")
    parser.add_argument("--stage", default="QUALITY_GATE")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        options = GateOptions(
            mode=args.mode,
            dt=args.dt,
            data_root=args.data_root or default_data_root(),
            rules_file=args.rules_file,
            stats_file=args.stats_file,
            record_pg=not args.no_pg,
            drill=args.drill,
            run_id=args.run_id,
            source_provider=args.source_provider,
            primary_stage=args.stage,
        )
        stats = run_quality_gate(options)
        return int(stats["exit_code"])
    except Exception as exc:  # 引擎/输入异常：退出码 1（区别于 BLOCK 的 2）
        print(f"[T6][DQ][ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())