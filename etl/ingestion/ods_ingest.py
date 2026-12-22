#!/usr/bin/env python3
"""BigData-Governance-AI-Ops — T3 多源异构数据抽取至 ODS Parquet（FR-01.3）

职责（M1 Mage Data Loader 的抽取内核，可被 Mage 管道 / CLI 直接调用）：
  * PostgreSQL : orders / order_items（按 dt 增量）+ customers / sellers / products（全量快照）
  * SQL Server : order_payments（按 dt 增量，闭开区间 [dt 00:00:00, dt+1 00:00:00)）
  * MongoDB    : order_reviews（按 dt 增量，索引 dt 游标分批）+ product_attributes / geolocation（快照）

约定：
  * 落盘路径：<ods_root>/<table>/dt=<dt>/part-00000.snappy.parquet（Parquet + Snappy）。
    分区列 dt 采用 Hive 风格只存在于目录路径、不重复写入 Parquet 文件，Spark 读取目录时自动补回 dt 分区列。
  * 维表快照：无 dt 列，按目标快照日 snapshot_dt 全量落一份 `dt=<snapshot_dt>`（默认取窗口最大 dt，
    与 product_attributes.snapshot_date 对齐），不做 180 份冗余复制；T4 读取各维表最新快照分区。
  * 幂等覆盖：每个分区先写隐藏 staging 目录，成功后删除旧分区并原子 rename，重跑同一 dt 不重不漏。
  * 流式写出：PG 命名游标 / SQL Server fetchmany / MongoDB Cursor.batch_size 分批拉取，
    每批直接写入 ParquetWriter，禁止整表读入内存；Mongo 查询不使用无索引 sort。
  * Schema 漂移：Mongo 文档保留原始 JSON（raw_doc_json + physical_json）并给出解析异常标志列，
    不丢弃任何文档、不在 ODS 做业务兜底（-1 兜底与阻断留给 T4 / T6）。
  * 水位线：处置完成一个分区即原子更新状态文件（默认 warehouse_hdfs/_state/ods_watermark.json，
    已被 .gitignore 忽略）；同时向 PostgreSQL 元数据表 gov_etl_runs 追加 stage='INGEST' 执行记录。
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
PARTITION_FILE_NAME = "part-00000.snappy.parquet"
PARQUET_COMPRESSION = "snappy"
DEFAULT_BATCH_SIZE = 2000  # 满足 Mongo 游标 2000~5000 分批要求
DATA_SOURCE_FALLBACK = "SYNTHETIC_OLIST_SCHEMA"

FACT_TABLES: tuple[str, ...] = ("orders", "order_items", "order_payments", "order_reviews")
DIM_TABLES: tuple[str, ...] = ("customers", "sellers", "products", "product_attributes", "geolocation")
ALL_TABLES: tuple[str, ...] = FACT_TABLES + DIM_TABLES
PG_FACT_TABLES = ("orders", "order_items")
PG_DIM_TABLES = ("customers", "sellers", "products")
MSSQL_FACT_TABLES = ("order_payments",)
MONGO_FACT_TABLES = ("order_reviews",)
MONGO_DIM_TABLES = ("product_attributes", "geolocation")

TABLE_SOURCE: dict[str, str] = {
    "orders": "postgresql",
    "order_items": "postgresql",
    "customers": "postgresql",
    "sellers": "postgresql",
    "products": "postgresql",
    "order_payments": "mssql",
    "order_reviews": "mongodb",
    "product_attributes": "mongodb",
    "geolocation": "mongodb",
}

PG_COLUMNS: dict[str, list[str]] = {
    # 注意：dt 为 Hive 风格分区列（路径 dt=<dt>），不写入 Parquet 文件，避免 Spark 读取目录时列名冲突
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_date", "price", "freight_value",
    ],
    "customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state",
    ],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "products": [
        "product_id", "product_category_name", "product_name_length",
        "product_description_length", "product_photos_qty", "product_weight_g",
        "product_length_cm", "product_height_cm", "product_width_cm",
    ],
}
PG_ORDER_BY: dict[str, str] = {
    "orders": "order_id",
    "order_items": "order_id, order_item_id",
    "customers": "customer_id",
    "sellers": "seller_id",
    "products": "product_id",
}

MSSQL_COLUMNS: list[str] = [
    "order_id", "payment_sequential", "payment_type", "payment_installments",
    "payment_value", "payment_status", "payment_timestamp",
]

# ---------------------------------------------------------------------------
# ODS Parquet 显式 Schema（避免多批次自动推断类型不一致；与 metrics_dictionary §2 对齐）
# ---------------------------------------------------------------------------
def _schema(*fields: tuple[str, Any]) -> pa.Schema:
    return pa.schema([pa.field(name, dtype) for name, dtype in fields])


_TS = pa.timestamp("us")
_MONEY = pa.decimal128(10, 2)
_STR_LIST = pa.list_(pa.string())

ODS_SCHEMAS: dict[str, pa.Schema] = {
    "orders": _schema(
        ("order_id", pa.string()), ("customer_id", pa.string()), ("order_status", pa.string()),
        ("order_purchase_timestamp", _TS), ("order_approved_at", _TS),
        ("order_delivered_carrier_date", _TS), ("order_delivered_customer_date", _TS),
        ("order_estimated_delivery_date", _TS),
    ),
    "order_items": _schema(
        ("order_id", pa.string()), ("order_item_id", pa.int32()), ("product_id", pa.string()),
        ("seller_id", pa.string()), ("shipping_limit_date", _TS),
        ("price", _MONEY), ("freight_value", _MONEY),
    ),
    "order_payments": _schema(
        ("order_id", pa.string()), ("payment_sequential", pa.int32()), ("payment_type", pa.string()),
        ("payment_installments", pa.int32()), ("payment_value", _MONEY),
        ("payment_status", pa.string()), ("payment_timestamp", _TS),
    ),
    "customers": _schema(
        ("customer_id", pa.string()), ("customer_unique_id", pa.string()),
        ("customer_zip_code_prefix", pa.string()), ("customer_city", pa.string()),
        ("customer_state", pa.string()),
    ),
    "sellers": _schema(
        ("seller_id", pa.string()), ("seller_zip_code_prefix", pa.string()),
        ("seller_city", pa.string()), ("seller_state", pa.string()),
    ),
    "products": _schema(
        ("product_id", pa.string()), ("product_category_name", pa.string()),
        ("product_name_length", pa.int32()), ("product_description_length", pa.int32()),
        ("product_photos_qty", pa.int32()), ("product_weight_g", pa.int32()),
        ("product_length_cm", pa.int32()), ("product_height_cm", pa.int32()),
        ("product_width_cm", pa.int32()),
    ),
    # ---- MongoDB：保留原始 JSON 兜底 + 显式漂移/解析异常标志 ----
    "order_reviews": _schema(
        ("_id", pa.string()), ("review_id", pa.string()), ("order_id", pa.string()),
        ("customer_id", pa.string()), ("order_status", pa.string()),
        ("review_creation_date", pa.string()), ("review_answer_timestamp", pa.string()),
        ("payload_json", pa.string()), ("schema_version", pa.string()), ("source_mode", pa.string()),
        ("legacy_channel", pa.string()), ("legacy_flags", _STR_LIST),
        ("payload_parse_ok", pa.bool_()), ("is_payload_missing", pa.bool_()),
        ("is_payload_malformed", pa.bool_()), ("review_score_is_numeric", pa.bool_()),
        ("review_score_is_string", pa.bool_()), ("is_tags_missing", pa.bool_()),
        ("has_legacy_fields", pa.bool_()), ("schema_drift_flag", pa.string()),
        ("raw_doc_json", pa.string()),
    ),
    "product_attributes": _schema(
        ("_id", pa.string()), ("product_id", pa.string()), ("snapshot_date", pa.string()),
        ("source_mode", pa.string()),
        ("category_name_pt", pa.string()), ("category_name_en", pa.string()), ("category_segment", pa.string()),
        ("physical_weight_g", pa.int64()), ("physical_length_cm", pa.int64()),
        ("physical_height_cm", pa.int64()), ("physical_width_cm", pa.int64()),
        ("physical_volume_cm3", pa.int64()),
        ("media_photos_qty", pa.int64()), ("media_has_video", pa.bool_()), ("media_cover_url", pa.string()),
        ("tags", _STR_LIST),
        ("warranty_months", pa.int64()), ("warranty_type", pa.string()),
        ("physical_json", pa.string()), ("raw_doc_json", pa.string()),
        ("is_physical_missing", pa.bool_()), ("is_tags_missing", pa.bool_()),
        ("is_weight_g_string", pa.bool_()), ("schema_drift_flag", pa.string()),
    ),
    "geolocation": _schema(
        ("_id", pa.string()), ("zip_code_prefix", pa.string()), ("city", pa.string()),
        ("state", pa.string()), ("region", pa.string()), ("lat", pa.float64()),
        ("lng", pa.float64()), ("precision", pa.string()), ("source_mode", pa.string()),
        ("raw_doc_json", pa.string()),
    ),
}


# ---------------------------------------------------------------------------
# 时间 / 分区 / 类型小工具（纯函数，便于单测）
# ---------------------------------------------------------------------------
def validate_dt(dt: str) -> str:
    try:
        parsed = date.fromisoformat(dt)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"非法 dt: {dt!r}，要求 YYYY-MM-DD") from exc
    if parsed.isoformat() != dt:
        raise ValueError(f"非法 dt: {dt!r}，要求 YYYY-MM-DD")
    return dt


def dt_bounds(dt: str) -> tuple[datetime, datetime]:
    """业务日 dt 的闭开区间 [dt 00:00:00, dt+1 00:00:00)。"""
    validate_dt(dt)
    start = datetime.combine(date.fromisoformat(dt), dtime.min)
    return start, start + timedelta(days=1)


def next_dt_after(dt: str) -> str:
    validate_dt(dt)
    return (date.fromisoformat(dt) + timedelta(days=1)).isoformat()


def partition_dir(ods_root: Path | str, table: str, dt: str) -> Path:
    validate_dt(dt)
    return Path(ods_root) / table / f"dt={dt}"


def _json_default(obj: Any) -> Any:
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return str(obj)
    return str(obj)


def _dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=_json_default)


def _to_int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            try:
                num = float(text)
            except ValueError:
                return None
            return int(num) if num.is_integer() else None
    return None


def _to_float_or_none(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _str_or_none(value: Any) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else str(value)


def _as_str_list(value: Any) -> list[str] | None:
    if value is None:
        return None
    if isinstance(value, (list, tuple, set)):
        return [str(v) for v in value]
    return None


# ---------------------------------------------------------------------------
# MongoDB Schema 漂移防御：原始字段保留 + 显式解析异常标志（纯函数）
# ---------------------------------------------------------------------------
def classify_review_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """对 order_reviews 文档做只读诊断，不修改原始字段、不丢弃文档。"""
    payload_present = "payload_json" in doc and doc.get("payload_json") is not None
    payload_raw = doc.get("payload_json")
    parsed: dict[str, Any] | None = None
    parse_ok = False
    malformed = False
    if payload_present:
        if isinstance(payload_raw, str):
            try:
                obj = json.loads(payload_raw)
                if isinstance(obj, dict):
                    parsed = obj
                    parse_ok = True
                else:
                    malformed = True
            except (ValueError, TypeError):
                malformed = True
        else:
            malformed = True  # 非字符串 payload 属于类型漂移
    missing = not payload_present
    score = parsed.get("review_score") if parsed is not None else None
    score_numeric = bool(parse_ok and isinstance(score, (int, float)) and not isinstance(score, bool))
    score_string = bool(parse_ok and isinstance(score, str))
    tags_missing = bool(parse_ok and "tags" not in parsed)
    has_legacy = ("legacy_channel" in doc) or ("legacy_flags" in doc)

    flags: list[str] = []
    if missing:
        flags.append("MISSING_PAYLOAD_JSON")
    if malformed:
        flags.append("MALFORMED_PAYLOAD_JSON")
    if score_string:
        flags.append("REVIEW_SCORE_AS_STRING")
    if tags_missing:
        flags.append("MISSING_TAGS")
    if has_legacy:
        flags.append("LEGACY_EXTRA_FIELDS")
    return {
        "payload_parse_ok": parse_ok,
        "is_payload_missing": missing,
        "is_payload_malformed": malformed,
        "review_score_is_numeric": score_numeric,
        "review_score_is_string": score_string,
        "is_tags_missing": tags_missing,
        "has_legacy_fields": has_legacy,
        "schema_drift_flag": ",".join(flags) if flags else "OK",
    }


def classify_product_attribute_doc(doc: dict[str, Any]) -> dict[str, Any]:
    physical = doc.get("physical")
    physical_missing = not isinstance(physical, dict)
    weight_raw = physical.get("weight_g") if isinstance(physical, dict) else None
    weight_is_string = bool(not physical_missing and isinstance(weight_raw, str))
    tags_missing = ("tags" not in doc) or (doc.get("tags") is None)

    flags: list[str] = []
    if physical_missing:
        flags.append("PHYSICAL_MISSING")
    if tags_missing:
        flags.append("TAGS_MISSING")
    if weight_is_string:
        flags.append("WEIGHT_G_AS_STRING")
    return {
        "is_physical_missing": physical_missing,
        "is_tags_missing": tags_missing,
        "is_weight_g_string": weight_is_string,
        "schema_drift_flag": ",".join(flags) if flags else "OK",
    }


def build_review_row(doc: dict[str, Any]) -> dict[str, Any]:
    diag = classify_review_doc(doc)
    return {
        "_id": _str_or_none(doc.get("_id")),
        "review_id": _str_or_none(doc.get("review_id")),
        "order_id": _str_or_none(doc.get("order_id")),
        "customer_id": _str_or_none(doc.get("customer_id")),
        "order_status": _str_or_none(doc.get("order_status")),
        "review_creation_date": _str_or_none(doc.get("review_creation_date")),
        "review_answer_timestamp": _str_or_none(doc.get("review_answer_timestamp")),
        "payload_json": _str_or_none(doc.get("payload_json")),
        "schema_version": _str_or_none(doc.get("schema_version")),
        "source_mode": _str_or_none(doc.get("source_mode")),
        "legacy_channel": _str_or_none(doc.get("legacy_channel")),
        "legacy_flags": _as_str_list(doc.get("legacy_flags")),
        **diag,
        "raw_doc_json": _dumps(doc),
    }


def build_product_attribute_row(doc: dict[str, Any]) -> dict[str, Any]:
    diag = classify_product_attribute_doc(doc)
    physical = doc.get("physical") if isinstance(doc.get("physical"), dict) else {}
    category = doc.get("category") if isinstance(doc.get("category"), dict) else {}
    media = doc.get("media") if isinstance(doc.get("media"), dict) else {}
    warranty = doc.get("warranty") if isinstance(doc.get("warranty"), dict) else {}
    tags_raw = doc.get("tags")
    return {
        "_id": _str_or_none(doc.get("_id")),
        "product_id": _str_or_none(doc.get("product_id")),
        "snapshot_date": _str_or_none(doc.get("snapshot_date")),
        "source_mode": _str_or_none(doc.get("source_mode")),
        "category_name_pt": _str_or_none(category.get("name_pt")),
        "category_name_en": _str_or_none(category.get("name_en")),
        "category_segment": _str_or_none(category.get("segment")),
        "physical_weight_g": _to_int_or_none(physical.get("weight_g")),
        "physical_length_cm": _to_int_or_none(physical.get("length_cm")),
        "physical_height_cm": _to_int_or_none(physical.get("height_cm")),
        "physical_width_cm": _to_int_or_none(physical.get("width_cm")),
        "physical_volume_cm3": _to_int_or_none(physical.get("volume_cm3")),
        "media_photos_qty": _to_int_or_none(media.get("photos_qty")),
        "media_has_video": media.get("has_video") if isinstance(media.get("has_video"), bool) else None,
        "media_cover_url": _str_or_none(media.get("cover_url")),
        "tags": _as_str_list(tags_raw) if isinstance(tags_raw, list) else None,
        "warranty_months": _to_int_or_none(warranty.get("months")),
        "warranty_type": _str_or_none(warranty.get("type")),
        "physical_json": _dumps(physical) if isinstance(doc.get("physical"), dict) else None,
        "raw_doc_json": _dumps(doc),
        **diag,
    }


def build_geolocation_row(doc: dict[str, Any]) -> dict[str, Any]:
    return {
        "_id": _str_or_none(doc.get("_id")),
        "zip_code_prefix": _str_or_none(doc.get("zip_code_prefix")),
        "city": _str_or_none(doc.get("city")),
        "state": _str_or_none(doc.get("state")),
        "region": _str_or_none(doc.get("region")),
        "lat": _to_float_or_none(doc.get("lat")),
        "lng": _to_float_or_none(doc.get("lng")),
        "precision": _str_or_none(doc.get("precision")),
        "source_mode": _str_or_none(doc.get("source_mode")),
        "raw_doc_json": _dumps(doc),
    }


# ---------------------------------------------------------------------------
# 批次转换与流式分区写入
# ---------------------------------------------------------------------------
def tuples_to_table(rows: Sequence[Sequence[Any]], schema: pa.Schema) -> pa.Table:
    data = {name: [row[i] for row in rows] for i, name in enumerate(schema.names)}
    return pa.Table.from_pydict(data, schema=schema)


def dict_rows_to_table(rows: Sequence[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    data = {name: [row.get(name) for row in rows] for name in schema.names}
    return pa.Table.from_pydict(data, schema=schema)


def write_partition(
    ods_root: Path | str,
    table: str,
    dt: str,
    schema: pa.Schema,
    batches: Iterable[pa.Table],
) -> int:
    """流式写单个 dt 分区：staging 写完后替换旧分区，保证重跑幂等且失败不破坏旧数据。"""
    validate_dt(dt)
    table_dir = Path(ods_root) / table
    table_dir.mkdir(parents=True, exist_ok=True)
    staging = table_dir / f".staging_dt={dt}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    target = table_dir / f"dt={dt}"
    staging.mkdir(parents=False, exist_ok=False)
    rows = 0
    try:
        writer = pq.ParquetWriter(staging / PARTITION_FILE_NAME, schema, compression=PARQUET_COMPRESSION)
        try:
            for batch in batches:
                if batch.num_rows == 0:
                    continue
                if batch.schema != schema:
                    batch = batch.cast(schema)
                writer.write_table(batch)
                rows += batch.num_rows
        finally:
            writer.close()
        if target.exists():
            shutil.rmtree(target)
        os.replace(staging, target)
        return rows
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise


# ---------------------------------------------------------------------------
# 源库连接
# ---------------------------------------------------------------------------
def connect_mssql(cfg: dict[str, Any]) -> tuple[Any, str]:
    """容器内优先 pyodbc + ODBC Driver 18；宿主机 .venv 无 pyodbc 时回退 pymssql。"""
    try:
        import pyodbc
    except ImportError:
        pyodbc = None  # type: ignore[assignment]
    if pyodbc is not None:
        drivers = [d for d in pyodbc.drivers() if "SQL Server" in d]
        if drivers:
            driver = next((d for d in drivers if "ODBC Driver 18" in d), drivers[0])
            conn_str = (
                f"DRIVER={{{driver}}};SERVER={cfg['host']},{cfg['port']};DATABASE={cfg['dbname']};"
                f"UID={cfg['user']};PWD={cfg['password']};TrustServerCertificate=yes;Encrypt=yes"
            )
            return pyodbc.connect(conn_str, timeout=15, autocommit=False), "?"
    import pymssql

    conn = pymssql.connect(
        server=cfg["host"], port=int(cfg["port"]), user=cfg["user"], password=cfg["password"],
        database=cfg["dbname"], autocommit=False, login_timeout=15, timeout=300,
    )
    return conn, "%s"


class SourceHub:
    """按需建立并复用三源库连接。"""

    def __init__(self, cfg: dict[str, Any], batch_size: int = DEFAULT_BATCH_SIZE):
        self.cfg = cfg
        self.batch_size = batch_size
        self._pg = None
        self._mssql = None
        self._mssql_ph = "?"
        self._mongo_client = None
        self._mongo_db = None

    def pg(self):
        import psycopg2

        if self._pg is None or self._pg.closed:
            self._pg = psycopg2.connect(**self.cfg["pg"])
        return self._pg

    def mssql(self):
        if self._mssql is None:
            self._mssql, self._mssql_ph = connect_mssql(self.cfg["mssql"])
        return self._mssql

    @property
    def mssql_ph(self) -> str:
        self.mssql()
        return self._mssql_ph

    def mongo(self):
        import pymongo

        if self._mongo_client is None:
            m = self.cfg["mongo"]
            self._mongo_client = pymongo.MongoClient(
                host=m["host"], port=int(m["port"]), username=m["user"], password=m["password"],
                authSource="admin", serverSelectionTimeoutMS=8000, maxPoolSize=5,
            )
        if self._mongo_db is None:
            self._mongo_client.admin.command("ping")
            self._mongo_db = self._mongo_client[self.cfg["mongo"]["dbname"]]
        return self._mongo_db

    def close(self) -> None:
        for conn in (self._pg, self._mssql):
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        if self._mongo_client is not None:
            try:
                self._mongo_client.close()
            except Exception:
                pass


def load_source_config() -> dict[str, Any]:
    from etl.ingestion.init_sources import load_config

    return load_config()


# ---------------------------------------------------------------------------
# 各源抽取查询与流式批次迭代器
# ---------------------------------------------------------------------------
def pg_query_for(table: str, dt: str | None = None) -> tuple[str, tuple[Any, ...]]:
    cols = ", ".join(PG_COLUMNS[table])
    if table == "orders":
        assert dt is not None
        start, end = dt_bounds(dt)
        sql = (
            f"SELECT {cols} FROM orders WHERE dt = %s "
            "AND order_purchase_timestamp >= %s AND order_purchase_timestamp < %s "
            "ORDER BY order_id"
        )
        return sql, (dt, start, end)
    if table == "order_items":
        assert dt is not None
        sql = f"SELECT {cols} FROM order_items WHERE dt = %s ORDER BY order_id, order_item_id"
        return sql, (dt,)
    sql = f"SELECT {cols} FROM {table} ORDER BY {PG_ORDER_BY[table]}"
    return sql, ()


def mssql_query_for(dt: str, ph: str) -> tuple[str, tuple[Any, ...]]:
    cols = ", ".join(MSSQL_COLUMNS)
    start, end = dt_bounds(dt)
    sql = (
        f"SELECT {cols} FROM dbo.order_payments WHERE dt = {ph} "
        f"AND payment_timestamp >= {ph} AND payment_timestamp < {ph} "
        "ORDER BY order_id, payment_sequential"
    )
    return sql, (dt, start, end)


def iter_pg_batches(conn, sql: str, params: Sequence[Any], schema: pa.Schema, batch_size: int) -> Iterator[pa.Table]:
    """PostgreSQL 服务端命名游标分批拉取，避免客户端整表缓存。"""
    cur = conn.cursor(name=f"ods_{uuid.uuid4().hex[:12]}")
    cur.itersize = batch_size
    cur.execute(sql, params)
    try:
        while True:
            rows = cur.fetchmany(batch_size)
            if not rows:
                break
            yield tuples_to_table(rows, schema)
    finally:
        cur.close()


def iter_mssql_batches(conn, sql: str, params: Sequence[Any], schema: pa.Schema, batch_size: int) -> Iterator[pa.Table]:
    cur = conn.cursor()
    cur.execute(sql, params)
    try:
        while True:
            rows = cur.fetchmany(batch_size)
            if not rows:
                break
            yield tuples_to_table(rows, schema)
    finally:
        cur.close()


def iter_mongo_docs(
    coll,
    query: dict[str, Any],
    row_builder: Callable[[dict[str, Any]], dict[str, Any]],
    schema: pa.Schema,
    batch_size: int,
) -> Iterator[pa.Table]:
    """MongoDB 游标分批拉取 + 流式组批写出；不执行任何 sort（避免内存排序）。"""
    cursor = coll.find(query).batch_size(batch_size)
    batch: list[dict[str, Any]] = []
    try:
        for doc in cursor:
            batch.append(row_builder(doc))
            if len(batch) >= batch_size:
                yield dict_rows_to_table(batch, schema)
                batch = []
        if batch:
            yield dict_rows_to_table(batch, schema)
    finally:
        cursor.close()


def extract_partition(hub: SourceHub, table: str, dt: str, ods_root: Path, batch_size: int) -> int:
    """把单表单个 dt 分区抽取为 ODS Parquet（覆盖写），返回写入行数。"""
    schema = ODS_SCHEMAS[table]
    if table in PG_FACT_TABLES or table in PG_DIM_TABLES:
        conn = hub.pg()
        sql, params = pg_query_for(table, dt if table in PG_FACT_TABLES else None)
        try:
            rows = write_partition(ods_root, table, dt, schema, iter_pg_batches(conn, sql, params, schema, batch_size))
            conn.commit()
            return rows
        except Exception:
            conn.rollback()
            raise
    if table in MSSQL_FACT_TABLES:
        conn = hub.mssql()
        sql, params = mssql_query_for(dt, hub.mssql_ph)
        try:
            rows = write_partition(ods_root, table, dt, schema, iter_mssql_batches(conn, sql, params, schema, batch_size))
            conn.commit()
            return rows
        except Exception:
            conn.rollback()
            raise
    db = hub.mongo()
    if table == "order_reviews":
        batches = iter_mongo_docs(db["order_reviews"], {"dt": dt}, build_review_row, schema, batch_size)
    elif table == "product_attributes":
        batches = iter_mongo_docs(db["product_attributes"], {}, build_product_attribute_row, schema, batch_size)
    elif table == "geolocation":
        batches = iter_mongo_docs(db["geolocation"], {}, build_geolocation_row, schema, batch_size)
    else:  # pragma: no cover - 防御性分支
        raise ValueError(f"未知表: {table}")
    return write_partition(ods_root, table, dt, schema, batches)


# ---------------------------------------------------------------------------
# 水位线状态文件
# ---------------------------------------------------------------------------
def load_state(path: Path | str) -> dict[str, Any]:
    p = Path(path)
    if not p.exists():
        return {"version": 1, "updated_at": None, "tables": {}}
    data = json.loads(p.read_text(encoding="utf-8"))
    data.setdefault("version", 1)
    data.setdefault("tables", {})
    return data


def save_state(path: Path | str, state: dict[str, Any]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    state["updated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    tmp = p.with_name(p.name + f".tmp-{os.getpid()}")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, p)


def record_partition_in_state(state: dict[str, Any], table: str, dt: str, rows: int, *, is_dim: bool) -> None:
    entry = state.setdefault("tables", {}).setdefault(table, {})
    entry["last_run_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    entry["last_rows"] = rows
    if is_dim:
        entry["snapshot_dt"] = dt
    else:
        prev = entry.get("last_dt")
        if prev is None or dt > prev:
            entry["last_dt"] = dt


def compute_fact_dts(
    mode: str,
    available_dts: Sequence[str],
    *,
    last_dt: str | None = None,
    dt: str | None = None,
    start_dt: str | None = None,
    end_dt: str | None = None,
) -> list[str]:
    """计算事实表本次需要抽取的 dt 列表（闭开区间语义按每个 dt 分区应用）。"""
    if mode == "dt":
        if not dt:
            raise ValueError("mode=dt 必须提供 --dt")
        return [validate_dt(dt)]
    avail = sorted(available_dts)
    if not avail:
        return []
    if mode == "full":
        lo = validate_dt(start_dt) if start_dt else avail[0]
        hi = validate_dt(end_dt) if end_dt else avail[-1]
        return [d for d in avail if lo <= d <= hi]
    if mode == "incremental":
        if start_dt:
            lo = validate_dt(start_dt)
        elif last_dt:
            lo = next_dt_after(last_dt)
        else:
            lo = avail[0]
        hi = validate_dt(end_dt) if end_dt else avail[-1]
        return [d for d in avail if lo <= d <= hi]
    raise ValueError(f"未知 mode: {mode}")


def dim_snapshot_dt(mode: str, available_dts: Sequence[str], *, dt: str | None, end_dt: str | None, snapshot_dt: str | None) -> str:
    if snapshot_dt:
        return validate_dt(snapshot_dt)
    if mode == "dt":
        if not dt:
            raise ValueError("mode=dt 必须提供 --dt")
        return validate_dt(dt)
    if end_dt:
        return validate_dt(end_dt)
    if available_dts:
        return max(available_dts)
    return date.today().isoformat()


# ---------------------------------------------------------------------------
# ODS 产物读取 / 对账 / 漂移统计
# ---------------------------------------------------------------------------
def list_ods_partitions(ods_root: Path | str, table: str) -> dict[str, list[Path]]:
    table_dir = Path(ods_root) / table
    result: dict[str, list[Path]] = {}
    if not table_dir.exists():
        return result
    for d in sorted(table_dir.glob("dt=*")):
        if d.is_dir():
            files = sorted(d.glob("*.parquet"))
            if files:
                result[d.name[3:]] = files
    return result


def count_parquet_rows(files: Sequence[Path]) -> int:
    return sum(int(pq.ParquetFile(f).metadata.num_rows) for f in files)


def count_ods_rows(ods_root: Path | str, table: str, dts: Sequence[str] | None = None) -> int:
    parts = list_ods_partitions(ods_root, table)
    keys = list(parts) if dts is None else [d for d in dts if d in parts]
    return sum(count_parquet_rows(parts[d]) for d in keys)


def source_row_counts(hub: SourceHub, table: str, dts: Sequence[str] | None) -> tuple[int, int]:
    """返回 (源库全表总行数, 本次范围 dts 内行数)；dts=None 视为全表。"""
    if table in PG_FACT_TABLES or table in PG_DIM_TABLES:
        conn = hub.pg()
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        total = int(cur.fetchone()[0])
        if dts is None or table in PG_DIM_TABLES:
            scoped = total
        elif not dts:
            scoped = 0
        else:
            lo, hi = min(dts), max(dts)
            if table == "orders":
                start, _ = dt_bounds(lo)
                _, end = dt_bounds(hi)
                cur.execute(
                    "SELECT COUNT(*) FROM orders WHERE dt BETWEEN %s AND %s "
                    "AND order_purchase_timestamp >= %s AND order_purchase_timestamp < %s",
                    (lo, hi, start, end),
                )
            else:  # order_items 仅有 dt 列
                cur.execute("SELECT COUNT(*) FROM order_items WHERE dt BETWEEN %s AND %s", (lo, hi))
            scoped = int(cur.fetchone()[0])
        cur.close()
        conn.commit()
        return total, scoped

    if table in MSSQL_FACT_TABLES:
        conn = hub.mssql()
        ph = hub.mssql_ph
        cur = conn.cursor()
        cur.execute("SELECT COUNT_BIG(*) FROM dbo.order_payments")
        total = int(cur.fetchone()[0])
        if dts is None:
            scoped = total
        elif not dts:
            scoped = 0
        else:
            lo, hi = min(dts), max(dts)
            start, _ = dt_bounds(lo)
            _, end = dt_bounds(hi)
            cur.execute(
                f"SELECT COUNT_BIG(*) FROM dbo.order_payments WHERE dt BETWEEN {ph} AND {ph} "
                f"AND payment_timestamp >= {ph} AND payment_timestamp < {ph}",
                (lo, hi, start, end),
            )
            scoped = int(cur.fetchone()[0])
        cur.close()
        conn.commit()
        return total, scoped

    db = hub.mongo()
    coll = db[table]
    total = int(coll.count_documents({}))
    if dts is None or table in MONGO_DIM_TABLES:
        scoped = total
    elif not dts:
        scoped = 0
    elif len(dts) == 1:
        scoped = int(coll.count_documents({"dt": dts[0]}))
    else:
        scoped = int(coll.count_documents({"dt": {"$gte": min(dts), "$lte": max(dts)}}))
    return total, scoped


def boundary_counts_from_parquet(ods_root: Path | str, table: str, ts_col: str, dts: Sequence[str] | None) -> dict[str, int]:
    """统计 ODS 分区中落在业务日 00:00:00 与 23:59:59 的行数（仅 orders / order_payments）。"""
    parts = list_ods_partitions(ods_root, table)
    keys = list(parts) if dts is None else [d for d in dts if d in parts]
    at_start = 0
    at_end = 0
    for d in keys:
        for f in parts[d]:
            # 用 ParquetFile 直接读单文件，绕过 pyarrow dataset 对 dt= 目录的 hive 分区推断
            series = pq.ParquetFile(f).read(columns=[ts_col])[ts_col].to_pylist()
            for ts_val in series:
                if ts_val is None or ts_val.date().isoformat() != d:
                    continue
                tm = ts_val.time()
                if tm == dtime(0, 0, 0):
                    at_start += 1
                elif tm == dtime(23, 59, 59):
                    at_end += 1
    return {"at_00:00:00": at_start, "at_23:59:59": at_end}


def source_boundary_counts(hub: SourceHub, table: str, dts: Sequence[str] | None) -> dict[str, int]:
    if table == "orders":
        conn = hub.pg()
        cur = conn.cursor()
        if dts is None:
            cur.execute(
                "SELECT COUNT(*) FILTER (WHERE order_purchase_timestamp = (dt::date)::timestamp), "
                "COUNT(*) FILTER (WHERE order_purchase_timestamp = (dt::date) + TIME '23:59:59') FROM orders"
            )
        elif not dts:
            return {"at_00:00:00": 0, "at_23:59:59": 0}
        else:
            cur.execute(
                "SELECT COUNT(*) FILTER (WHERE order_purchase_timestamp = (dt::date)::timestamp), "
                "COUNT(*) FILTER (WHERE order_purchase_timestamp = (dt::date) + TIME '23:59:59') "
                "FROM orders WHERE dt BETWEEN %s AND %s",
                (min(dts), max(dts)),
            )
        row = cur.fetchone()
        cur.close()
        conn.commit()
        return {"at_00:00:00": int(row[0] or 0), "at_23:59:59": int(row[1] or 0)}

    if table == "order_payments":
        conn = hub.mssql()
        ph = hub.mssql_ph
        cur = conn.cursor()
        sql = (
            "SELECT "
            "SUM(CASE WHEN payment_timestamp = CAST(CAST(dt AS DATE) AS DATETIME2(0)) THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN payment_timestamp = DATEADD(second, 86399, CAST(CAST(dt AS DATE) AS DATETIME2(0))) "
            "THEN 1 ELSE 0 END) FROM dbo.order_payments"
        )
        params: tuple[Any, ...] = ()
        if dts is not None:
            if not dts:
                cur.close()
                return {"at_00:00:00": 0, "at_23:59:59": 0}
            sql += f" WHERE dt BETWEEN {ph} AND {ph}"
            params = (min(dts), max(dts))
        cur.execute(sql, params)
        row = cur.fetchone()
        cur.close()
        conn.commit()
        return {"at_00:00:00": int(row[0] or 0), "at_23:59:59": int(row[1] or 0)}
    raise ValueError(f"表 {table} 无边界时间戳列")


def count_flag_true(ods_root: Path | str, table: str, flag_col: str, dts: Sequence[str] | None = None) -> int:
    parts = list_ods_partitions(ods_root, table)
    keys = list(parts) if dts is None else [d for d in dts if d in parts]
    total = 0
    for d in keys:
        for f in parts[d]:
            values = pq.ParquetFile(f).read(columns=[flag_col])[flag_col].to_pylist()
            total += sum(1 for v in values if v is True)
    return total


def drift_flag_distribution(ods_root: Path | str, table: str) -> dict[str, int]:
    parts = list_ods_partitions(ods_root, table)
    counter: Counter[str] = Counter()
    for files in parts.values():
        for f in files:
            counter.update(pq.ParquetFile(f).read(columns=["schema_drift_flag"])["schema_drift_flag"].to_pylist())
    return dict(sorted(counter.items(), key=lambda kv: (-kv[1], str(kv[0]))))


def scan_bool_flags(ods_root: Path | str, table: str, flag_cols: Sequence[str]) -> tuple[int, dict[str, int], dict[str, int]]:
    """单趟扫描 ODS 分区：一次打开文件即汇总总行数、各布尔标志 True 数量与漂移标签分布。"""
    parts = list_ods_partitions(ods_root, table)
    columns = list(flag_cols) + ["schema_drift_flag"]
    total_rows = 0
    counts = {col: 0 for col in flag_cols}
    dist: Counter[str] = Counter()
    for files in parts.values():
        for f in files:
            tbl = pq.ParquetFile(f).read(columns=columns)
            total_rows += tbl.num_rows
            for col in flag_cols:
                counts[col] += sum(1 for v in tbl[col].to_pylist() if v is True)
            dist.update(tbl["schema_drift_flag"].to_pylist())
    return total_rows, counts, dict(sorted(dist.items(), key=lambda kv: (-kv[1], str(kv[0]))))


def load_json_file(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def verify_schema_drift(ods_root: Path, t2_stats: dict[str, Any]) -> dict[str, Any]:
    ref = t2_stats.get("schema_drift_injected", {}) or {}
    pa_ref = ref.get("product_attributes", {}) or {}

    reviews: dict[str, Any] = {}
    rev_flags = [
        "payload_parse_ok", "is_payload_missing", "is_payload_malformed",
        "review_score_is_numeric", "review_score_is_string", "is_tags_missing", "has_legacy_fields",
    ]
    if list_ods_partitions(ods_root, "order_reviews"):
        total, cnt, dist = scan_bool_flags(ods_root, "order_reviews", rev_flags)
        reviews = {
            "total_docs": total,
            "payload_parse_ok": cnt["payload_parse_ok"],
            "parse_rate_pct": round(100.0 * cnt["payload_parse_ok"] / total, 4) if total else 0.0,
            "missing_payload_json": cnt["is_payload_missing"],
            "malformed_payload_json": cnt["is_payload_malformed"],
            "review_score_as_string": cnt["review_score_is_string"],
            "review_score_is_numeric": cnt["review_score_is_numeric"],
            "missing_tags": cnt["is_tags_missing"],
            "legacy_extra_fields": cnt["has_legacy_fields"],
            "flag_distribution": dist,
        }
        reviews["matches_t2_injected"] = {
            "missing_payload_json": reviews["missing_payload_json"] == ref.get("missing_payload_json"),
            "malformed_payload_json": reviews["malformed_payload_json"] == ref.get("malformed_payload_json"),
            "review_score_as_string": reviews["review_score_as_string"] == ref.get("review_score_as_string"),
            "missing_tags": reviews["missing_tags"] == ref.get("missing_tags"),
            "legacy_extra_fields": reviews["legacy_extra_fields"] == ref.get("legacy_extra_fields"),
        }

    attrs: dict[str, Any] = {}
    if list_ods_partitions(ods_root, "product_attributes"):
        total, cnt, dist = scan_bool_flags(
            ods_root, "product_attributes", ["is_physical_missing", "is_tags_missing", "is_weight_g_string"],
        )
        attrs = {
            "total_docs": total,
            "missing_physical": cnt["is_physical_missing"],
            "missing_tags": cnt["is_tags_missing"],
            "weight_g_as_string": cnt["is_weight_g_string"],
            "flag_distribution": dist,
        }
        attrs["matches_t2_injected"] = {
            "missing_physical": attrs["missing_physical"] == pa_ref.get("missing_physical"),
            "missing_tags": attrs["missing_tags"] == pa_ref.get("missing_tags"),
            "weight_g_as_string": attrs["weight_g_as_string"] == pa_ref.get("weight_g_as_string"),
        }

    return {"order_reviews": reviews, "product_attributes": attrs}


# ---------------------------------------------------------------------------
# 元数据表 gov_etl_runs（HLD §3.1）
# ---------------------------------------------------------------------------
GOV_ETL_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS gov_etl_runs (
    run_id BIGSERIAL PRIMARY KEY,
    dt VARCHAR(10) NOT NULL,
    stage VARCHAR(32) NOT NULL,
    status VARCHAR(16) NOT NULL,
    row_count BIGINT NOT NULL DEFAULT 0,
    duration_sec NUMERIC(10,2) NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""


def record_gov_etl_runs(conn, dt_rows: dict[str, int], dt_durations: dict[str, float]) -> int:
    if not dt_rows:
        return 0
    cur = conn.cursor()
    try:
        cur.execute(GOV_ETL_RUNS_DDL)
        for dt in sorted(dt_rows):
            cur.execute(
                "INSERT INTO gov_etl_runs (dt, stage, status, row_count, duration_sec) VALUES (%s, %s, %s, %s, %s)",
                (dt, "INGEST", "SUCCESS", int(dt_rows[dt]), round(float(dt_durations.get(dt, 0.0)), 2)),
            )
        conn.commit()
        return len(dt_rows)
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


# ---------------------------------------------------------------------------
# 运行选项与主流程
# ---------------------------------------------------------------------------
@dataclass
class IngestOptions:
    mode: str = "full"  # full | incremental | dt
    dt: str | None = None
    start_dt: str | None = None
    end_dt: str | None = None
    snapshot_dt: str | None = None
    tables: list[str] | None = None
    include_dims: bool = False
    batch_size: int = DEFAULT_BATCH_SIZE
    ods_root: str = field(default_factory=lambda: os.getenv("ODS_ROOT", str(REPO_ROOT / "warehouse_hdfs" / "ods")))
    state_file: str = field(default_factory=lambda: os.getenv("ODS_STATE_FILE", str(REPO_ROOT / "warehouse_hdfs" / "_state" / "ods_watermark.json")))
    stats_file: str | None = field(default_factory=lambda: os.getenv("ODS_STATS_FILE", str(REPO_ROOT / "logs" / "t3_ods_stats.json")))
    record_etl_runs: bool = True


def _parse_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on")


def options_from_runtime_vars(kv: dict[str, Any]) -> IngestOptions:
    """把 Mage runtime-vars / 环境变量映射为抽取选项（供管道块复用）。"""

    def pick(*names: str) -> Any:
        for name in names:
            value = kv.get(name)
            if value not in (None, ""):
                return value
        for name in names:
            value = os.getenv(name.upper())
            if value not in (None, ""):
                return value
        return None

    tables_raw = pick("tables")
    if isinstance(tables_raw, str):
        tables = [t.strip() for t in tables_raw.split(",") if t.strip()]
    elif isinstance(tables_raw, (list, tuple)):
        tables = [str(t).strip() for t in tables_raw if str(t).strip()]
    else:
        tables = None
    batch_raw = pick("batch_size")
    options = IngestOptions(
        mode=str(pick("mode") or "full").lower(),
        dt=pick("dt"),
        start_dt=pick("start_dt"),
        end_dt=pick("end_dt"),
        snapshot_dt=pick("snapshot_dt"),
        tables=tables,
        include_dims=_parse_bool(pick("include_dims"), default=False),
        batch_size=int(batch_raw) if batch_raw else DEFAULT_BATCH_SIZE,
    )
    for key in ("ods_root", "state_file", "stats_file"):
        if kv.get(key):
            setattr(options, key, str(kv[key]))
    return options


def _resolve_tables(options: IngestOptions) -> tuple[list[str], list[str]]:
    if options.tables:
        unknown = [t for t in options.tables if t not in ALL_TABLES]
        if unknown:
            raise ValueError(f"未知表: {unknown}；可选: {list(ALL_TABLES)}")
        requested = set(options.tables)
    elif options.mode == "dt" and not options.include_dims:
        requested = set(FACT_TABLES)
    else:
        requested = set(ALL_TABLES)
    facts = [t for t in FACT_TABLES if t in requested]
    dims = [t for t in DIM_TABLES if t in requested]
    return facts, dims


def run_ingest(options: IngestOptions) -> dict[str, Any]:
    """执行一次多源抽取并返回统计摘要（同时写 stats 文件）。"""
    validate_dt(options.dt) if options.dt else None
    validate_dt(options.start_dt) if options.start_dt else None
    validate_dt(options.end_dt) if options.end_dt else None
    if options.mode not in ("full", "incremental", "dt"):
        raise ValueError(f"未知 mode: {options.mode}")
    if options.mode == "dt" and not options.dt:
        raise ValueError("mode=dt 必须提供 dt")
    if not (500 <= options.batch_size <= 10000):
        raise ValueError("batch_size 需在 500~10000 之间（Mongo 建议 2000~5000）")

    t_run = time.perf_counter()
    cfg = load_source_config()
    hub = SourceHub(cfg, batch_size=options.batch_size)
    ods_root = Path(options.ods_root)
    state_path = Path(options.state_file)
    state = load_state(state_path)
    t2_stats_path = REPO_ROOT / "logs" / "t2_source_stats.json"
    t2_stats = load_json_file(t2_stats_path)

    fact_tables, dim_tables = _resolve_tables(options)
    requested_order = [t for t in ALL_TABLES if t in set(fact_tables) | set(dim_tables)]

    try:
        pg = hub.pg()
        cur = pg.cursor()
        cur.execute("SELECT DISTINCT dt FROM orders ORDER BY dt")
        available_dts = [str(r[0]).strip() for r in cur.fetchall()]
        cur.close()
        pg.commit()

        table_stats: dict[str, dict[str, Any]] = {}
        dt_rows: dict[str, int] = {}
        dt_durations: dict[str, float] = {}

        # ---- 事实表：按 dt 分区抽取 ----
        for table in fact_tables:
            t_table = time.perf_counter()
            last_dt = (state.get("tables", {}).get(table) or {}).get("last_dt")
            dts = compute_fact_dts(
                options.mode, available_dts, last_dt=last_dt,
                dt=options.dt, start_dt=options.start_dt, end_dt=options.end_dt,
            )
            rows_by_dt: dict[str, int] = {}
            for dt in dts:
                t0 = time.perf_counter()
                n = extract_partition(hub, table, dt, ods_root, options.batch_size)
                elapsed = time.perf_counter() - t0
                dt_durations[dt] = dt_durations.get(dt, 0.0) + elapsed
                dt_rows[dt] = dt_rows.get(dt, 0) + n
                rows_by_dt[dt] = n
                record_partition_in_state(state, table, dt, n, is_dim=False)
                save_state(state_path, state)
            table_stats[table] = {
                "source": TABLE_SOURCE[table],
                "kind": "fact",
                "target_dts": dts,
                "partitions_processed": len(dts),
                "rows_written_this_run": sum(rows_by_dt.values()),
                "rows_by_dt": rows_by_dt,
                "duration_sec": round(time.perf_counter() - t_table, 3),
            }

        # ---- 维表：按快照日全量快照 ----
        snapshot_dt = dim_snapshot_dt(
            options.mode, available_dts, dt=options.dt, end_dt=options.end_dt, snapshot_dt=options.snapshot_dt,
        ) if dim_tables else None
        for table in dim_tables:
            assert snapshot_dt is not None
            t_table = time.perf_counter()
            skipped = False
            rows = 0
            if options.mode == "incremental":
                entry = state.get("tables", {}).get(table) or {}
                existing = list_ods_partitions(ods_root, table)
                if entry.get("snapshot_dt") == snapshot_dt and snapshot_dt in existing:
                    skipped = True
                    rows = count_parquet_rows(existing[snapshot_dt])
            if not skipped:
                rows = extract_partition(hub, table, snapshot_dt, ods_root, options.batch_size)
                record_partition_in_state(state, table, snapshot_dt, rows, is_dim=True)
                save_state(state_path, state)
            table_stats[table] = {
                "source": TABLE_SOURCE[table],
                "kind": "dim",
                "snapshot_dt": snapshot_dt,
                "partitions_processed": 0 if skipped else 1,
                "skipped_up_to_date": skipped,
                "rows_written_this_run": 0 if skipped else rows,
                "snapshot_rows": rows,
                "duration_sec": round(time.perf_counter() - t_table, 3),
            }

        # ---- 对账：源库行数 vs ODS Parquet 行数 ----
        all_match = True
        mismatches: list[str] = []
        for table in requested_order:
            st = table_stats[table]
            scope_dts = [st["snapshot_dt"]] if st["kind"] == "dim" else st["target_dts"]
            total_src, scoped_src = source_row_counts(
                hub, table, None if st["kind"] == "dim" else scope_dts,
            )
            ods_total = count_ods_rows(ods_root, table)
            ods_scoped = count_ods_rows(ods_root, table, scope_dts)
            rows_match = scoped_src == ods_scoped
            st.update({
                "source_rows_total": total_src,
                "ods_rows_total": ods_total,
                "source_rows_scoped": scoped_src,
                "ods_rows_scoped": ods_scoped,
                "rows_match": rows_match,
                "full_total_match": total_src == ods_total,
                "ods_partitions_on_disk": len(list_ods_partitions(ods_root, table)),
            })
            if not rows_match:
                all_match = False
                mismatches.append(table)
        basis = "full_total" if options.mode == "full" and not options.start_dt and not options.end_dt else "scoped_dts"
        if basis == "full_total":
            all_match = all(table_stats[t]["full_total_match"] for t in requested_order) and all_match

        # ---- 边界时间点核验（00:00:00 / 23:59:59） ----
        boundary_checks: dict[str, Any] = {}
        for table, ts_col in (("orders", "order_purchase_timestamp"), ("order_payments", "payment_timestamp")):
            if table not in table_stats:
                continue
            scope_dts = table_stats[table]["target_dts"]
            src_b = source_boundary_counts(hub, table, scope_dts if basis == "scoped_dts" else None)
            ods_b = boundary_counts_from_parquet(ods_root, table, ts_col, scope_dts)
            boundary_checks[table] = {"scope": "scoped_dts" if basis == "scoped_dts" else "all", "source": src_b, "ods": ods_b, "match": src_b == ods_b}

        # ---- Mongo Schema 漂移容错核验 ----
        drift = verify_schema_drift(ods_root, t2_stats)

        # ---- 元数据表 gov_etl_runs（每个处理过的 dt 一条 INGEST 记录） ----
        inserted_runs = 0
        if options.record_etl_runs and dt_rows:
            inserted_runs = record_gov_etl_runs(hub.pg(), dt_rows, dt_durations)

        total_elapsed = time.perf_counter() - t_run
        stats: dict[str, Any] = {
            "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "data_source_tag": t2_stats.get("data_source_tag", DATA_SOURCE_FALLBACK),
            "engine": "mage_project/pipelines/multi_source_ods_loader + etl.ingestion.ods_ingest",
            "mode": options.mode,
            "scope": {
                "dt": options.dt,
                "start_dt": options.start_dt,
                "end_dt": options.end_dt,
                "snapshot_dt": snapshot_dt,
                "include_dims": options.include_dims,
                "tables_requested": requested_order,
                "available_dt_range": [available_dts[0], available_dts[-1]] if available_dts else [],
                "available_dt_count": len(available_dts),
            },
            "storage": {
                "ods_root": str(ods_root),
                "partition_layout": "ods/<table>/dt=<dt>/" + PARTITION_FILE_NAME,
                "compression": PARQUET_COMPRESSION,
            },
            "streaming": {
                "batch_size": options.batch_size,
                "mongo_cursor_batch_size": options.batch_size,
                "pg_cursor_itersize": options.batch_size,
                "mssql_fetchmany": options.batch_size,
                "mongo_sort_used": False,
            },
            "durations_sec": {
                "total": round(total_elapsed, 3),
                "extract_only": round(sum(st["duration_sec"] for st in table_stats.values()), 3),
                "per_table": {t: table_stats[t]["duration_sec"] for t in requested_order},
            },
            "tables": table_stats,
            "reconciliation": {
                "basis": basis,
                "all_match": all_match,
                "mismatches": mismatches,
                "summary": {
                    t: {
                        "source_rows": table_stats[t]["source_rows_total"],
                        "ods_rows": table_stats[t]["ods_rows_total"],
                        "scope_rows_match": table_stats[t]["rows_match"],
                        "full_total_match": table_stats[t]["full_total_match"],
                    }
                    for t in requested_order
                },
            },
            "boundary_checks": boundary_checks,
            "schema_drift_ods": drift,
            "watermark_state": state,
            "gov_etl_runs_inserted": inserted_runs,
        }

        if options.stats_file:
            stats_path = Path(options.stats_file)
            stats_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = stats_path.with_name(stats_path.name + ".tmp")
            tmp.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, stats_path)
        return stats
    finally:
        hub.close()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T3 多源异构数据抽取至 ODS Parquet")
    parser.add_argument("--mode", choices=["full", "incremental", "dt"], default="full")
    parser.add_argument("--dt", help="mode=dt 时的目标业务日 YYYY-MM-DD")
    parser.add_argument("--start-dt", help="范围起点（含）")
    parser.add_argument("--end-dt", help="范围终点（含）")
    parser.add_argument("--snapshot-dt", help="维表快照分区日（默认：dt 模式取 dt，否则取 end_dt/窗口最大 dt）")
    parser.add_argument("--tables", help="逗号分隔的表名子集；mode=dt 缺省仅事实表")
    parser.add_argument("--include-dims", action="store_true", help="mode=dt 时同时刷新 5 张维表快照到 dt 分区")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--ods-root", default=os.getenv("ODS_ROOT", str(REPO_ROOT / "warehouse_hdfs" / "ods")))
    parser.add_argument("--state-file", default=os.getenv("ODS_STATE_FILE", str(REPO_ROOT / "warehouse_hdfs" / "_state" / "ods_watermark.json")))
    parser.add_argument("--stats-file", default=os.getenv("ODS_STATS_FILE", str(REPO_ROOT / "logs" / "t3_ods_stats.json")))
    parser.add_argument("--no-record-etl-runs", action="store_true", help="不向 gov_etl_runs 写入 INGEST 记录")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    options = IngestOptions(
        mode=args.mode,
        dt=args.dt,
        start_dt=args.start_dt,
        end_dt=args.end_dt,
        snapshot_dt=args.snapshot_dt,
        tables=[t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else None,
        include_dims=args.include_dims,
        batch_size=args.batch_size,
        ods_root=args.ods_root,
        state_file=args.state_file,
        stats_file=args.stats_file,
        record_etl_runs=not args.no_record_etl_runs,
    )
    stats = run_ingest(options)
    print(json.dumps({
        "mode": stats["mode"],
        "tables": stats["reconciliation"]["summary"],
        "all_match": stats["reconciliation"]["all_match"],
        "boundary_checks": stats["boundary_checks"],
        "durations_sec": stats["durations_sec"],
        "stats_file": args.stats_file,
    }, ensure_ascii=False, indent=2))
    return 0 if stats["reconciliation"]["all_match"] else 2


if __name__ == "__main__":
    sys.exit(main())