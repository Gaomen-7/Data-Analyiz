#!/usr/bin/env python3
"""BigData-Governance-AI-Ops — T4 PySpark ODS → DWD / DWS / ADS 清洗建模（FR-02.1）

职责（M2 数仓分层建模核心，可被 Mage 管道 / CLI 直接调用）：
  * 读取 T3 落盘的 9 张 ODS 表（4 张事实表按 dt 分区 + 5 张维表最新快照分区）。
  * DWD `dwd_order_wide`：1 行/订单 的明细宽表（按 dt 分区）
      - `ROW_NUMBER()` 按 order_id 去重（重复主键进入 `dwd_order_quarantine` 隔离区，不静默丢行）
      - `LAG(order_purchase_timestamp)` 按 customer_unique_id 计算复购间隔
      - `get_json_object` / `from_json` 安全解析 MongoDB 评论 payload，解析失败兜底 -1
      - order_items / order_payments 先按 order_id 预聚合再关联，杜绝 1:N 多对多 Fan-out
      - product_attributes 的字符串化 weight_g 安全强转 + 合法值域校验，缺 physical / tags 显式打标
  * DWS `dws_seller_daily`：按 dt × 卖家 × 卖家大区（state/region）× 首笔支付方式 的卖家日汇总
  * ADS `ads_order_daily`：1 行/dt，GMV、有效订单量、支付转化漏斗、履约延迟率、30 日留存基线
  * ADS `ads_payment_daily`：dt × 支付方式 的拆分汇总（按首笔 payment_type 归属，金额不重复计入）
  * 输出 Parquet（Snappy，`warehouse_hdfs/{dwd,dws,ads}/`，已被 .gitignore 忽略）+ Hive 外部表
    （metastore 与 derby.log 指向 `<hdfs_root>/_state/`，不在仓库根目录残留）
  * 向 PostgreSQL 元数据表 `gov_etl_runs` 追加 `stage='ODS_TO_DWD'` 执行记录
  * 统计证据写入 `logs/t4_dwd_stats.json`（行数守恒 / 金额对账 / 漂移归一化 / 耗时 / 分布）

资源红线（mage-etl 容器 mem_limit=4.5GiB，Mage 常驻 ~0.6~0.8GiB）：
  master=local[2]、spark.driver.memory=1536m、spark.sql.shuffle.partitions=8、
  开启 AQE，`spark.sql.sources.partitionOverwriteMode=dynamic` 保证按 dt 覆盖写幂等。

模式：
  mode=full  : 处理 ODS 全部 dt 分区（默认）
  mode=dt    : 单日重跑/回补（`dt=YYYY-MM-DD`），或窗口回补（`start_dt` + `end_dt`）
               始终基于全量 ODS 计算 LAG / 留存等全历史口径，只重写目标 dt 分区，保证结果与全量一致。

CLI：
  python -m etl.spark.spark_dwd_build --mode full
  python -m etl.spark.spark_dwd_build --mode dt --dt 2026-12-01 --stats-file logs/t4_rerun_stats.json
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_SOURCE_TAG_DEFAULT = "SYNTHETIC_OLIST_SCHEMA"
BASELINE_TOTAL_AMOUNT = Decimal("15081711.48")
MISMATCH_TOLERANCE = Decimal("0.005")
WEIGHT_G_MIN, WEIGHT_G_MAX = 1, 1_000_000  # 合法克重区间：1g ~ 1000kg
REVIEW_TIMEZONE = "Asia/Shanghai"

FACT_TABLES: tuple[str, ...] = ("orders", "order_items", "order_payments", "order_reviews")
DIM_TABLES: tuple[str, ...] = ("customers", "sellers", "products", "product_attributes", "geolocation")

# (hive_db, table_name, layer_dir)
HIVE_TABLES: tuple[tuple[str, str, str], ...] = (
    ("dwd", "dwd_order_wide", "dwd"),
    ("dwd", "dwd_order_quarantine", "dwd"),
    ("dws", "dws_seller_daily", "dws"),
    ("ads", "ads_order_daily", "ads"),
    ("ads", "ads_payment_daily", "ads"),
)

REVIEW_PAYLOAD_SCHEMA = (
    "review_comment_title string, review_comment_message string, tags array<string>, "
    "helpful_votes int, verified_purchase boolean, device string"
)
PHYSICAL_PAYLOAD_SCHEMA = "weight_g string, length_cm int, height_cm int, width_cm int, volume_cm3 int"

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


# ---------------------------------------------------------------------------
# 运行布局 / 选项（纯 Python，宿主机可单测）
# ---------------------------------------------------------------------------
@dataclass
class Layout:
    hdfs_root: Path
    ods_root: Path
    dwd_root: Path
    dws_root: Path
    ads_root: Path
    state_dir: Path
    stats_file: Path

    def table_path(self, layer: str, table: str) -> Path:
        return {"dwd": self.dwd_root, "dws": self.dws_root, "ads": self.ads_root}[layer] / table

    def ensure_dirs(self) -> None:
        for p in (self.dwd_root, self.dws_root, self.ads_root, self.state_dir):
            p.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_settings(
        cls,
        *,
        ods_root: str | None = None,
        hdfs_root: str | None = None,
        stats_file: str | None = None,
    ) -> "Layout":
        env_ods = ods_root or os.getenv("ODS_ROOT")
        if hdfs_root:
            hdfs = Path(hdfs_root)
            ods = Path(env_ods) if env_ods else hdfs / "ods"
        elif env_ods:
            ods = Path(env_ods)
            hdfs = ods.parent
        else:
            hdfs = REPO_ROOT / "warehouse_hdfs"
            ods = hdfs / "ods"
        if stats_file:
            stats = Path(stats_file)
        elif os.getenv("T4_STATS_FILE"):
            stats = Path(os.environ["T4_STATS_FILE"])
        elif os.getenv("ODS_STATS_FILE"):
            stats = Path(os.environ["ODS_STATS_FILE"]).parent / "t4_dwd_stats.json"
        else:
            stats = REPO_ROOT / "logs" / "t4_dwd_stats.json"
        return cls(
            hdfs_root=hdfs,
            ods_root=ods,
            dwd_root=hdfs / "dwd",
            dws_root=hdfs / "dws",
            ads_root=hdfs / "ads",
            state_dir=hdfs / "_state",
            stats_file=stats,
        )


@dataclass
class BuildOptions:
    mode: str = "full"  # full | dt
    dt: str | None = None
    start_dt: str | None = None
    end_dt: str | None = None
    ods_root: str | None = None
    hdfs_root: str | None = None
    stats_file: str | None = None
    data_source_tag: str = DATA_SOURCE_TAG_DEFAULT
    record_etl_runs: bool = True
    hive: bool = True
    master: str = "local[2]"
    driver_memory: str = "1536m"
    shuffle_partitions: int = 8

    def layout(self) -> Layout:
        return Layout.from_settings(
            ods_root=self.ods_root, hdfs_root=self.hdfs_root, stats_file=self.stats_file
        )


def _parse_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on")


def options_from_runtime_vars(kv: dict[str, Any]) -> BuildOptions:
    """把 Mage runtime-vars / 环境变量映射为构建选项（供管道块复用）。"""
    mode = str(kv.get("mode") or "full").strip().lower()
    if mode not in ("full", "dt"):
        raise ValueError(f"未知 mode: {mode}（可选 full / dt）")
    options = BuildOptions(
        mode=mode,
        dt=kv.get("dt") or None,
        start_dt=kv.get("start_dt") or None,
        end_dt=kv.get("end_dt") or None,
        ods_root=kv.get("ods_root") or None,
        hdfs_root=kv.get("hdfs_root") or None,
        stats_file=kv.get("stats_file") or None,
        record_etl_runs=_parse_bool(kv.get("record_etl_runs"), default=True),
        hive=_parse_bool(kv.get("hive"), default=True),
    )
    if kv.get("data_source_tag"):
        options.data_source_tag = str(kv["data_source_tag"])
    return options


# ---------------------------------------------------------------------------
# 纯 Python 工具函数（可在无 PySpark 的宿主机直接单测）
# ---------------------------------------------------------------------------
def validate_dt(dt: str) -> str:
    import re

    if not isinstance(dt, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", dt):
        raise ValueError(f"非法 dt: {dt!r}（要求 YYYY-MM-DD）")
    try:
        datetime.strptime(dt, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(f"非法 dt: {dt!r}（要求 YYYY-MM-DD）") from exc
    return dt


def list_dt_partitions(base: Path | str) -> list[str]:
    """列出目录下含 Parquet 文件的 `dt=YYYY-MM-DD` 分区，升序返回。"""
    base_path = Path(base)
    if not base_path.is_dir():
        return []
    out: list[str] = []
    for child in base_path.iterdir():
        if not child.is_dir() or not child.name.startswith("dt="):
            continue
        dt = child.name[3:]
        try:
            validate_dt(dt)
        except ValueError:
            continue
        if any(child.rglob("*.parquet")):
            out.append(dt)
    return sorted(out)


def resolve_target_dts(
    mode: str,
    available: Sequence[str],
    *,
    dt: str | None = None,
    start_dt: str | None = None,
    end_dt: str | None = None,
) -> list[str]:
    """根据 mode 与 ODS 可用分区解析本次要写入的目标 dt 列表（升序）。"""
    avail = sorted(set(available))
    if not avail:
        raise ValueError("ODS 中没有任何可用 dt 分区")
    if mode == "full":
        return avail
    if mode != "dt":
        raise ValueError(f"未知 mode: {mode}（可选 full / dt）")
    if dt:
        validate_dt(dt)
        if dt not in avail:
            raise ValueError(f"dt={dt} 在 ODS 中不存在（可用范围 {avail[0]} ~ {avail[-1]}）")
        return [dt]
    if start_dt and end_dt:
        validate_dt(start_dt)
        validate_dt(end_dt)
        picked = [d for d in avail if start_dt <= d <= end_dt]
        if not picked:
            raise ValueError(f"窗口 [{start_dt}, {end_dt}] 内没有 ODS 分区")
        return picked
    raise ValueError("mode=dt 需提供 dt，或同时提供 start_dt 与 end_dt")


def parse_review_score_py(payload_json: str | None) -> tuple[int | None, str]:
    """与 Spark 端 `get_json_object` / `from_json` 语义对齐的评论评分解析（返回 (有效分或 None, 状态)）。

    状态：
      MISSING_PAYLOAD_JSON  缺失或空串
      MALFORMED_PAYLOAD_JSON 非合法 JSON（如截断）
      MISSING_REVIEW_SCORE  合法 JSON 但无 review_score 字段
      INVALID_REVIEW_SCORE  review_score 无法转为 1~5 整数
      REVIEW_SCORE_AS_STRING 合法但原值为字符串（安全强转成功）
      OK                     数值型 1~5
    """
    import json as _json

    if payload_json is None or str(payload_json).strip() == "":
        return None, "MISSING_PAYLOAD_JSON"
    text = str(payload_json)
    try:
        doc = _json.loads(text)
    except Exception:
        return None, "MALFORMED_PAYLOAD_JSON"
    if not isinstance(doc, dict):
        return None, "MALFORMED_PAYLOAD_JSON"
    if "review_score" not in doc or doc["review_score"] is None:
        return None, "MISSING_REVIEW_SCORE"
    raw = doc["review_score"]
    if isinstance(raw, bool):
        return None, "INVALID_REVIEW_SCORE"
    score: int | None = None
    if isinstance(raw, int):
        score = raw
    elif isinstance(raw, float):
        if raw.is_integer():
            score = int(raw)
    elif isinstance(raw, str):
        s = raw.strip()
        if s.isdigit():
            score = int(s)
        else:
            try:
                f = float(s)
                if f.is_integer():
                    score = int(f)
            except ValueError:
                score = None
    if score is None or not (1 <= score <= 5):
        return None, "INVALID_REVIEW_SCORE"
    if isinstance(raw, str):
        return score, "REVIEW_SCORE_AS_STRING"
    return score, "OK"


def normalize_weight_g_py(weight_col: Any, physical_json: str | None) -> int | None:
    """weight_g 安全强转 + 合法值域校验：优先数值列，缺失时从 physical_json 解析字符串。"""
    import json as _json

    def _valid(v: Any) -> int | None:
        if v is None or isinstance(v, bool):
            return None
        try:
            iv = int(str(v).strip())
        except (TypeError, ValueError):
            return None
        return iv if WEIGHT_G_MIN <= iv <= WEIGHT_G_MAX else None

    hit = _valid(weight_col)
    if hit is not None:
        return hit
    if not physical_json:
        return None
    try:
        doc = _json.loads(physical_json)
    except Exception:
        return None
    if not isinstance(doc, dict):
        return None
    return _valid(doc.get("weight_g"))


def rate_pct(numerator: float | int | None, denominator: float | int | None, digits: int = 4) -> float:
    """百分比数值（0~100），分母为 0 / None 时返回 0.0。"""
    if not denominator:
        return 0.0
    return round(float(numerator or 0) * 100.0 / float(denominator), digits)


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, (datetime,)):
        return obj.isoformat()
    if isinstance(obj, Path):
        return str(obj)
    raise TypeError(f"not JSON serializable: {type(obj)!r}")


def write_json_atomic(path: Path | str, payload: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8")
    os.replace(tmp, target)


def remove_partition_dir(table_path: Path | str, dt: str) -> bool:
    """删除某个 dt 分区目录（例如隔离区重跑后该分区已无隔离行）。"""
    validate_dt(dt)
    p = Path(table_path) / f"dt={dt}"
    if p.exists():
        shutil.rmtree(p)
        return True
    return False


# ---------------------------------------------------------------------------
# Spark 会话
# ---------------------------------------------------------------------------
def build_spark_session(options: BuildOptions, layout: Layout):
    from pyspark.sql import SparkSession

    layout.state_dir.mkdir(parents=True, exist_ok=True)
    state = layout.state_dir.resolve()
    warehouse_dir = state / "spark-warehouse"
    metastore_db = state / "metastore_db"
    builder = (
        SparkSession.builder.appName("bigdata-gov-t4-dwd-build")
        .master(options.master)
        .config("spark.driver.memory", options.driver_memory)
        .config("spark.driver.maxResultSize", "512m")
        .config("spark.sql.shuffle.partitions", str(options.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", REVIEW_TIMEZONE)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore_db};create=true",
        )
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={state}")
    )
    if options.hive:
        builder = builder.enableHiveSupport()
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# ODS 读取
# ---------------------------------------------------------------------------
def read_ods_frames(spark, layout: Layout) -> tuple[dict[str, Any], dict[str, str]]:
    facts: dict[str, Any] = {}
    for table in FACT_TABLES:
        path = layout.ods_root / table
        if not path.is_dir():
            raise FileNotFoundError(f"ODS 事实表目录不存在: {path}")
        facts[table] = spark.read.parquet(str(path))
    dims: dict[str, Any] = {}
    snapshots: dict[str, str] = {}
    for table in DIM_TABLES:
        dts = list_dt_partitions(layout.ods_root / table)
        if not dts:
            raise FileNotFoundError(f"ODS 维表 {table} 无快照分区: {layout.ods_root / table}")
        snap = dts[-1]
        snapshots[table] = snap
        dim_df = spark.read.parquet(str(layout.ods_root / table / f"dt={snap}"))
        if "dt" in dim_df.columns:
            dim_df = dim_df.drop("dt")
        dims[table] = dim_df
    return {"facts": facts, "dims": dims}, snapshots


# ---------------------------------------------------------------------------
# 维表准备（去重防 Fan-out + 漂移归一化）
# ---------------------------------------------------------------------------
def prepare_customers(customers_raw):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("customer_id").orderBy(
        F.col("customer_zip_code_prefix").asc_nulls_last(), F.col("customer_unique_id").asc_nulls_last()
    )
    return (
        customers_raw.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state")
    )


def prepare_geo(geo_raw):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("zip_code_prefix").orderBy(F.col("_id").asc_nulls_last())
    return (
        geo_raw.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            F.col("zip_code_prefix").alias("_geo_zip"),
            F.col("region").alias("_geo_region"),
        )
    )


def prepare_sellers(sellers_raw, geo_df):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("seller_id").orderBy(F.col("seller_zip_code_prefix").asc_nulls_last())
    s = (
        sellers_raw.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state")
    )
    return (
        s.join(geo_df, F.col("seller_zip_code_prefix") == F.col("_geo_zip"), "left")
        .select(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
            F.coalesce(F.col("_geo_region"), F.lit("UNKNOWN")).alias("seller_region"),
        )
    )


def prepare_products(products_raw, attrs_raw):
    """商品维：products + product_attributes 去重、weight_g 强转与值域校验、缺 physical/tags 兜底打标。"""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    wp = Window.partitionBy("product_id").orderBy(F.col("product_category_name").asc_nulls_last())
    p = (
        products_raw.withColumn("_rn", F.row_number().over(wp))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("product_id", "product_category_name")
    )
    wa = Window.partitionBy("product_id").orderBy(
        F.col("snapshot_date").desc_nulls_last(), F.col("physical_weight_g").desc_nulls_last()
    )
    a = attrs_raw.withColumn("_rn", F.row_number().over(wa)).filter(F.col("_rn") == 1).drop("_rn")

    phys = F.from_json(F.col("physical_json"), PHYSICAL_PAYLOAD_SCHEMA)
    weight_from_json = F.when(
        F.trim(phys.getField("weight_g")).rlike(r"^[0-9]+$"), F.trim(phys.getField("weight_g")).cast("long")
    )
    raw_weight = F.coalesce(F.col("physical_weight_g").cast("long"), weight_from_json)
    valid_weight = (
        F.when((raw_weight >= F.lit(WEIGHT_G_MIN)) & (raw_weight <= F.lit(WEIGHT_G_MAX)), raw_weight)
        .otherwise(F.lit(None).cast("long"))
    )
    a = a.withColumn("_weight_g", valid_weight).withColumn(
        "_weight_was_string", F.coalesce(F.col("physical_json").rlike(r'"weight_g"\s*:\s*"'), F.lit(False))
    ).withColumn(
        "_physical_missing",
        F.col("physical_json").isNull() | (F.trim(F.col("physical_json")) == ""),
    ).withColumn("_tags_missing_raw", F.col("tags").isNull()).select(
        "product_id",
        F.col("category_name_en").alias("product_category_name_en"),
        F.col("category_segment").alias("product_category_segment"),
        "tags",
        "_weight_g",
        "_weight_was_string",
        "_physical_missing",
        "_tags_missing_raw",
        "media_photos_qty",
        "media_has_video",
        "warranty_months",
        "warranty_type",
    )
    out = p.join(a, "product_id", "left")
    out = (
        out.withColumn("product_tags", F.coalesce(F.col("tags"), F.array().cast("array<string>")))
        .withColumn("product_tags_missing", F.coalesce(F.col("_tags_missing_raw"), F.lit(True)))
        .withColumn("product_physical_missing", F.coalesce(F.col("_physical_missing"), F.lit(True)))
        .withColumn("product_weight_was_string", F.coalesce(F.col("_weight_was_string"), F.lit(False)))
        .withColumn("product_weight_g", F.col("_weight_g"))
        .drop("tags", "_tags_missing_raw", "_physical_missing", "_weight_was_string", "_weight_g")
    )
    return out


# ---------------------------------------------------------------------------
# 事实预聚合 / 清洗（防 Fan-out）
# ---------------------------------------------------------------------------
def prepare_items_agg(items):
    """order_items 1:N 明细按 order_id 预聚合为 1 行/订单，避免直接 Join 造成金额翻倍。"""
    from pyspark.sql import functions as F

    money = lambda c: F.col(c).cast("decimal(18,2)")  # noqa: E731
    amt = (money("price") + money("freight_value")).cast("decimal(18,2)")
    out = items.groupBy("order_id").agg(
        F.count(F.lit(1)).cast("int").alias("item_count"),
        F.countDistinct("seller_id").cast("int").alias("distinct_seller_count"),
        F.countDistinct("product_id").cast("int").alias("distinct_product_count"),
        F.sum(money("price")).cast("decimal(18,2)").alias("total_price"),
        F.sum(money("freight_value")).cast("decimal(18,2)").alias("total_freight_value"),
        F.sum(amt).cast("decimal(18,2)").alias("total_item_amount"),
        F.max(F.struct(amt.alias("amt"), F.col("seller_id").alias("sid"))).alias("_top_seller"),
        F.max(F.struct(amt.alias("amt"), F.col("product_id").alias("pid"))).alias("_top_product"),
    )
    return (
        out.withColumn("primary_seller_id", F.col("_top_seller.sid"))
        .withColumn("primary_product_id", F.col("_top_product.pid"))
        .drop("_top_seller", "_top_product")
    )


def prepare_payments(payments):
    """order_payments 1:N 按 order_id 预聚合（金额求和）+ 首笔支付（最小 payment_sequential）属性。"""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pv = F.col("payment_value").cast("decimal(18,2)")
    agg = payments.groupBy("order_id").agg(
        F.count(F.lit(1)).cast("int").alias("payment_count"),
        F.sum(pv).cast("decimal(18,2)").alias("payment_value"),
        F.max(F.col("payment_installments").cast("int")).alias("payment_installments_max"),
        F.max(F.when(F.col("payment_status") == "PAID", F.lit(1)).otherwise(F.lit(0))).cast("boolean").alias("paid_order_flag"),
        F.max(F.when(F.col("payment_status") == "REFUNDED", F.lit(1)).otherwise(F.lit(0))).cast("boolean").alias("refunded_order_flag"),
        F.max(F.when(F.col("payment_status") == "PENDING", F.lit(1)).otherwise(F.lit(0))).cast("boolean").alias("pending_order_flag"),
    )
    w = Window.partitionBy("order_id").orderBy(
        F.col("payment_sequential").asc(), F.col("payment_type").asc_nulls_last()
    )
    first = (
        payments.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            F.col("payment_type").alias("payment_type"),
            F.col("payment_status").alias("payment_status"),
            F.col("payment_value").cast("decimal(18,2)").alias("first_payment_value"),
            F.col("payment_sequential").cast("int").alias("first_payment_sequential"),
        )
    )
    return agg.join(first, "order_id", "left").drop("first_payment_sequential")


def annotate_reviews(reviews):
    """Mongo 评论 payload 安全解析 + 漂移归一化（评分兜底 -1、tags 兜底空数组）+ 按 order_id 去重窗口。"""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    payload = F.col("payload_json")
    parsed = F.from_json(payload, REVIEW_PAYLOAD_SCHEMA)
    score_str = F.get_json_object(payload, "$.review_score")
    score_trim = F.trim(score_str)
    score_int = (
        F.when(score_trim.rlike(r"^[1-5]$"), score_trim.cast("int"))
        .when(score_trim.rlike(r"^[1-5]\.0+$"), score_trim.cast("double").cast("int"))
        .otherwise(F.lit(None).cast("int"))
    )
    payload_present = payload.isNotNull() & (F.trim(payload) != "")
    root_valid = F.get_json_object(payload, "$").isNotNull()
    parse_reason = (
        F.when(~payload_present, F.lit("MISSING_PAYLOAD_JSON"))
        .when(~root_valid, F.lit("MALFORMED_PAYLOAD_JSON"))
        .when(score_str.isNull(), F.lit("MISSING_REVIEW_SCORE"))
        .when(score_int.isNull(), F.lit("INVALID_REVIEW_SCORE"))
        .when(payload.rlike(r'"review_score"\s*:\s*"'), F.lit("REVIEW_SCORE_AS_STRING"))
        .otherwise(F.lit("OK"))
    )
    w = Window.partitionBy("order_id").orderBy(
        F.col("review_creation_date").desc_nulls_last(),
        F.col("review_id").desc_nulls_last(),
        F.col("_id").desc_nulls_last(),
    )
    return (
        reviews.withColumn("_score_valid", score_int)
        .withColumn("_parse_reason", parse_reason)
        .withColumn("_payload_present", payload_present)
        .withColumn("_root_valid", root_valid)
        .withColumn("_parsed", parsed)
        .withColumn("_review_rows", F.count(F.lit(1)).over(Window.partitionBy("order_id")))
        .withColumn("_rn", F.row_number().over(w))
    )


def prepare_reviews_from_annotated(annotated):
    """保留每单最新一条评价（多评价订单去重），输出订单级评论字段。"""
    from pyspark.sql import functions as F

    kept = annotated.filter((F.col("_rn") == 1) & F.col("order_id").isNotNull())
    return kept.select(
        "order_id",
        F.col("review_id").alias("review_id"),
        F.coalesce(F.col("_score_valid"), F.lit(-1)).cast("int").alias("review_score"),
        F.coalesce(F.col("_score_valid").isNotNull(), F.lit(False)).alias("review_score_valid"),
        F.col("_parse_reason").alias("review_payload_status"),
        F.coalesce(F.col("_root_valid"), F.lit(False)).alias("review_payload_parse_ok"),
        F.col("_parsed").getField("review_comment_title").alias("review_comment_title"),
        F.col("_parsed").getField("review_comment_message").alias("review_comment_message"),
        F.coalesce(F.col("_parsed").getField("tags"), F.array().cast("array<string>")).alias("review_tags"),
        F.coalesce(
            F.col("_root_valid") & F.col("_parsed").getField("tags").isNull(), F.lit(False)
        ).alias("review_tags_missing"),
        F.col("review_creation_date").cast("timestamp").alias("review_creation_date"),
        F.col("review_answer_timestamp").cast("timestamp").alias("review_answer_timestamp"),
        F.col("schema_drift_flag").alias("review_schema_drift_flag"),
        F.col("_review_rows").cast("int").alias("review_count"),
        F.col("_parse_reason").alias("_review_parse_reason"),
    )


# ---------------------------------------------------------------------------
# DWD 宽表
# ---------------------------------------------------------------------------
def build_dwd_order_wide(orders_raw, customers, sellers, products, items_agg, payments, reviews, data_source_tag: str):
    """组装 dwd_order_wide（1 行/订单）。返回 (dwd_df, quarantine_df)。"""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # 1) 订单主键去重：ROW_NUMBER() 按 order_purchase_timestamp 倒序保留最新一条；
    #    NULL/空 order_id 与重复主键的落选行进入隔离区（不静默丢行）。
    pk_order = [
        F.col("order_purchase_timestamp").desc_nulls_last(),
        F.col("dt").desc(),
        F.col("customer_id").asc_nulls_last(),
        F.col("order_status").asc_nulls_last(),
    ]
    orders_prep = orders_raw.withColumn("_rn", F.row_number().over(Window.partitionBy("order_id").orderBy(*pk_order)))
    null_pk = F.col("order_id").isNull() | (F.trim(F.col("order_id")) == "")
    quarantine = (
        orders_prep.filter(null_pk | (F.col("_rn") > 1))
        .withColumn("quarantine_reason", F.when(null_pk, F.lit("NULL_ORDER_ID")).otherwise(F.lit("DUPLICATE_ORDER_ID")))
        .withColumn("duplicate_rank", F.col("_rn").cast("int"))
        .withColumn("data_source_tag", F.lit(data_source_tag))
        .select(
            "order_id", "customer_id", "order_status", "order_purchase_timestamp",
            "duplicate_rank", "quarantine_reason", "data_source_tag", "dt",
        )
    )
    valid_orders = orders_prep.filter(~null_pk & (F.col("_rn") == 1)).drop("_rn")

    # 2) 关联维表与预聚合事实（全部为 1:1 键，不会放大行数）
    dwd = (
        valid_orders.join(customers, "customer_id", "left")
        .join(items_agg, "order_id", "left")
        .join(payments, "order_id", "left")
        .join(reviews.drop("_review_parse_reason"), "order_id", "left")
        .join(
            sellers.withColumnRenamed("seller_id", "_dim_seller_id"),
            F.col("primary_seller_id") == F.col("_dim_seller_id"),
            "left",
        )
        .drop("_dim_seller_id")
        .join(
            products.withColumnRenamed("product_id", "_dim_product_id"),
            F.col("primary_product_id") == F.col("_dim_product_id"),
            "left",
        )
        .drop("_dim_product_id")
    )

    # 3) 衍生指标：复购间隔（LAG）、履约延迟、时间/金额/评分质量标记
    person_w = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_timestamp").asc(), F.col("order_id").asc()
    )
    prev_ts = F.lag("order_purchase_timestamp").over(person_w)
    dwd = (
        dwd.withColumn("paid_order_flag", F.coalesce(F.col("paid_order_flag"), F.lit(False)))
        .withColumn("refunded_order_flag", F.coalesce(F.col("refunded_order_flag"), F.lit(False)))
        .withColumn("pending_order_flag", F.coalesce(F.col("pending_order_flag"), F.lit(False)))
        .withColumn("review_score_valid", F.coalesce(F.col("review_score_valid"), F.lit(False)))
        .withColumn("review_payload_parse_ok", F.coalesce(F.col("review_payload_parse_ok"), F.lit(False)))
        .withColumn("review_tags_missing", F.coalesce(F.col("review_tags_missing"), F.lit(False)))
        .withColumn("prev_order_purchase_timestamp", F.when(F.col("customer_unique_id").isNotNull(), prev_ts))
        .withColumn(
            "repurchase_interval_days",
            F.datediff(F.col("order_purchase_timestamp"), F.col("prev_order_purchase_timestamp")),
        )
        .withColumn("is_repeat_order", F.col("prev_order_purchase_timestamp").isNotNull())
        .withColumn(
            "is_first_order",
            F.col("customer_unique_id").isNotNull() & F.col("prev_order_purchase_timestamp").isNull(),
        )
        .withColumn("order_approved_flag", F.col("order_approved_at").isNotNull())
        .withColumn("order_shipped_flag", F.col("order_delivered_carrier_date").isNotNull())
        .withColumn("order_delivered_flag", F.col("order_status") == "delivered")
        .withColumn(
            "is_delayed",
            F.coalesce(
                (F.col("order_status") == "delivered")
                & F.col("order_delivered_customer_date").isNotNull()
                & (
                    F.to_date(F.col("order_delivered_customer_date"))
                    > F.to_date(F.col("order_estimated_delivery_date"))
                ),
                F.lit(False),
            ),
        )
        .withColumn(
            "delivery_days",
            F.when(
                F.col("order_delivered_customer_date").isNotNull(),
                F.datediff(F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp")),
            ),
        )
        .withColumn("review_invalid_flag", F.col("review_score").isNotNull() & ~F.col("review_score_valid"))
        .withColumn(
            "amount_negative_flag",
            F.coalesce(F.col("payment_value") < F.lit(0), F.lit(False))
            | F.coalesce(F.col("total_price") < F.lit(0), F.lit(False))
            | F.coalesce(F.col("total_freight_value") < F.lit(0), F.lit(False)),
        )
        .withColumn(
            "time_order_invalid_flag",
            F.coalesce(
                F.col("order_delivered_customer_date").isNotNull()
                & (F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp")),
                F.lit(False),
            )
            | F.coalesce(
                F.col("order_approved_at").isNotNull()
                & (F.col("order_approved_at") < F.col("order_purchase_timestamp")),
                F.lit(False),
            ),
        )
        .withColumn("orphan_customer_flag", F.col("customer_unique_id").isNull())
        .withColumn("no_items_flag", F.col("item_count").isNull() | (F.col("item_count") == 0))
        .withColumn("no_payments_flag", F.col("payment_value").isNull())
    )
    dq_join = F.concat_ws(
        ",",
        F.when(F.col("orphan_customer_flag"), F.lit("ORPHAN_CUSTOMER")),
        F.when(F.col("no_items_flag"), F.lit("NO_ITEMS")),
        F.when(F.col("no_payments_flag"), F.lit("NO_PAYMENTS")),
        F.when(F.col("amount_negative_flag"), F.lit("NEGATIVE_AMOUNT")),
        F.when(F.col("time_order_invalid_flag"), F.lit("TIME_ORDER_INVALID")),
        F.when(F.col("review_invalid_flag"), F.lit("REVIEW_SCORE_FALLBACK")),
    )
    dwd = dwd.withColumn("dq_flag", F.when(dq_join == "", F.lit("OK")).otherwise(dq_join)).withColumn(
        "data_source_tag", F.lit(data_source_tag)
    )

    final_cols = [
        "order_id", "customer_id", "customer_unique_id", "customer_city", "customer_state",
        "customer_zip_code_prefix", "order_status", "order_purchase_timestamp", "order_approved_at",
        "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date",
        "item_count", "distinct_seller_count", "distinct_product_count", "total_price",
        "total_freight_value", "total_item_amount", "primary_seller_id", "seller_state", "seller_city",
        "seller_region", "primary_product_id", "product_category_name", "product_category_name_en",
        "product_category_segment", "product_tags", "product_weight_g", "product_tags_missing",
        "product_physical_missing", "product_weight_was_string", "payment_count", "payment_value",
        "payment_type", "payment_status", "first_payment_value", "payment_installments_max",
        "paid_order_flag", "refunded_order_flag", "pending_order_flag", "review_id", "review_score",
        "review_score_valid", "review_payload_status", "review_payload_parse_ok", "review_comment_title",
        "review_comment_message", "review_tags", "review_tags_missing", "review_creation_date",
        "review_answer_timestamp", "review_schema_drift_flag", "review_count", "order_approved_flag",
        "order_shipped_flag", "order_delivered_flag", "is_delayed", "delivery_days",
        "prev_order_purchase_timestamp", "repurchase_interval_days", "is_first_order", "is_repeat_order",
        "review_invalid_flag", "amount_negative_flag", "time_order_invalid_flag", "orphan_customer_flag",
        "no_items_flag", "no_payments_flag", "dq_flag", "data_source_tag", "dt",
    ]
    return dwd.select(*final_cols), quarantine


# ---------------------------------------------------------------------------
# DWS / ADS 汇总
# ---------------------------------------------------------------------------
def build_dws_seller_daily(dwd, items, sellers, data_source_tag: str):
    """卖家日汇总：dt × seller_id × 卖家州/大区 × 首笔支付方式；明细行粒度，金额可加总不重复。"""
    from pyspark.sql import functions as F

    ctx = dwd.select(
        "order_id", "order_status", "payment_type", "paid_order_flag", "is_delayed"
    )
    seller_geo = sellers.select("seller_id", "seller_state", "seller_region")
    joined = (
        items.select("order_id", "seller_id", "price", "freight_value", "dt")
        .join(ctx, "order_id", "inner")
        .join(seller_geo, "seller_id", "left")
    )
    money = lambda c: F.col(c).cast("decimal(18,2)")  # noqa: E731
    amt = (money("price") + money("freight_value")).cast("decimal(18,2)")
    delivered = F.col("order_status") == "delivered"
    out = (
        joined.withColumn("payment_type", F.coalesce(F.col("payment_type"), F.lit("UNKNOWN")))
        .withColumn("seller_state", F.coalesce(F.col("seller_state"), F.lit("UNKNOWN")))
        .withColumn("seller_region", F.coalesce(F.col("seller_region"), F.lit("UNKNOWN")))
        .groupBy("dt", "seller_id", "seller_state", "seller_region", "payment_type")
        .agg(
            F.countDistinct("order_id").cast("long").alias("order_cnt"),
            F.count(F.lit(1)).cast("long").alias("item_cnt"),
            F.sum(amt).cast("decimal(18,2)").alias("item_amount"),
            F.countDistinct(F.when(delivered, F.col("order_id"))).cast("long").alias("delivered_order_cnt"),
            F.sum(F.when(delivered, amt).otherwise(F.lit(0).cast("decimal(18,2)"))).cast("decimal(18,2)").alias("delivered_item_amount"),
            F.countDistinct(F.when(F.col("is_delayed"), F.col("order_id"))).cast("long").alias("delayed_order_cnt"),
            F.countDistinct(F.when(F.col("paid_order_flag"), F.col("order_id"))).cast("long").alias("paid_order_cnt"),
        )
        .withColumn(
            "delay_rate",
            F.when(F.col("delivered_order_cnt") > 0, F.col("delayed_order_cnt") * 100.0 / F.col("delivered_order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn(
            "pay_success_rate",
            F.when(F.col("order_cnt") > 0, F.col("paid_order_cnt") * 100.0 / F.col("order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn("data_source_tag", F.lit(data_source_tag))
        .select(
            "dt", "seller_id", "seller_state", "seller_region", "payment_type", "order_cnt", "item_cnt",
            "item_amount", "delivered_order_cnt", "delivered_item_amount", "delayed_order_cnt",
            "delay_rate", "paid_order_cnt", "pay_success_rate", "data_source_tag",
        )
    )
    return out


def build_ads_tables(dwd, data_source_tag: str):
    """ADS 日汇总：ads_order_daily（1 行/dt）+ ads_payment_daily（dt × 首笔支付方式）。"""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    delivered = F.col("order_status") == "delivered"

    # ---- 30 日留存基线（DOC-METRIC-06）：首购后 30 日内再次下单 / 当期首购人数 ----
    buyers = dwd.filter(F.col("customer_unique_id").isNotNull())
    w = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_timestamp").asc(), F.col("order_id").asc()
    )
    bw = buyers.withColumn("_buyer_rn", F.row_number().over(w))
    first = bw.filter(F.col("_buyer_rn") == 1).select(
        F.col("customer_unique_id").alias("_fb_person"),
        F.col("dt").alias("_first_dt"),
        F.col("order_purchase_timestamp").alias("_first_ts"),
    )
    later = bw.filter(F.col("_buyer_rn") > 1).select(
        F.col("customer_unique_id").alias("_lb_person"),
        F.col("order_purchase_timestamp").alias("_later_ts"),
    )
    repeat = (
        later.join(first, later._lb_person == first._fb_person, "inner")
        .filter(F.datediff(F.col("_later_ts"), F.col("_first_ts")) <= 30)
        .select(F.col("_fb_person").alias("_ret_person"))
        .distinct()
    )
    cohort = first.select(F.col("_fb_person").alias("_c_person"), F.col("_first_dt").alias("_c_first_dt"))
    cohort_marked = cohort.join(repeat, cohort._c_person == repeat._ret_person, "left").withColumn(
        "_retained", F.col("_ret_person").isNotNull()
    )
    retention = cohort_marked.groupBy(F.col("_c_first_dt").alias("_ret_dt")).agg(
        F.count(F.lit(1)).cast("long").alias("new_buyer_cnt"),
        F.sum(F.when(F.col("_retained"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("retained_30d_cnt"),
    )

    daily = dwd.groupBy("dt").agg(
        F.count(F.lit(1)).cast("long").alias("order_cnt"),
        F.sum(F.when(delivered, F.lit(1)).otherwise(F.lit(0))).cast("long").alias("valid_order_cnt"),
        F.sum(F.when(delivered, F.col("payment_value")).otherwise(F.lit(0).cast("decimal(18,2)")))
        .cast("decimal(18,2)").alias("gmv"),
        F.sum(F.col("payment_value")).cast("decimal(18,2)").alias("total_payment_value"),
        F.sum(F.col("total_item_amount")).cast("decimal(18,2)").alias("total_item_amount"),
        F.sum(F.when(F.col("paid_order_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("paid_order_cnt"),
        F.sum(F.when(F.col("order_approved_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("approved_order_cnt"),
        F.sum(F.when(F.col("order_shipped_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("shipped_order_cnt"),
        F.sum(F.when(delivered, F.lit(1)).otherwise(F.lit(0))).cast("long").alias("delivered_order_cnt"),
        F.sum(F.when(F.col("is_delayed"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("delayed_order_cnt"),
        F.count(F.when(F.col("review_score").isNotNull(), F.lit(1))).cast("long").alias("review_cnt"),
        F.sum(F.when(F.col("review_invalid_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_invalid_cnt"),
        F.round(F.avg(F.when(F.col("review_score_valid"), F.col("review_score"))), 4).cast("double").alias("avg_review_score"),
        F.countDistinct("customer_unique_id").cast("long").alias("buyer_cnt"),
    )
    ads_daily = (
        daily.join(retention, daily.dt == retention._ret_dt, "left")
        .withColumn("new_buyer_cnt", F.coalesce(F.col("new_buyer_cnt"), F.lit(0)).cast("long"))
        .withColumn("retained_30d_cnt", F.coalesce(F.col("retained_30d_cnt"), F.lit(0)).cast("long"))
        .withColumn(
            "pay_item_diff_amount",
            (F.col("total_payment_value") - F.col("total_item_amount")).cast("decimal(18,2)"),
        )
        .withColumn(
            "gmv_per_valid_order",
            F.when(F.col("valid_order_cnt") > 0, F.col("gmv") / F.col("valid_order_cnt"))
            .otherwise(F.lit(0).cast("decimal(18,2)"))
            .cast("decimal(18,2)"),
        )
        .withColumn(
            "pay_success_rate",
            F.when(F.col("order_cnt") > 0, F.col("paid_order_cnt") * 100.0 / F.col("order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn(
            "delay_rate",
            F.when(F.col("valid_order_cnt") > 0, F.col("delayed_order_cnt") * 100.0 / F.col("valid_order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn(
            "review_invalid_rate",
            F.when(F.col("order_cnt") > 0, F.col("review_invalid_cnt") * 100.0 / F.col("order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn(
            "retention_30d_rate",
            F.when(F.col("new_buyer_cnt") > 0, F.col("retained_30d_cnt") * 100.0 / F.col("new_buyer_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn("data_source_tag", F.lit(data_source_tag))
        .select(
            "dt", "order_cnt", "valid_order_cnt", "gmv", "total_payment_value", "total_item_amount",
            "pay_item_diff_amount", "gmv_per_valid_order", "paid_order_cnt", "approved_order_cnt",
            "shipped_order_cnt", "delivered_order_cnt", "pay_success_rate", "delayed_order_cnt",
            "delay_rate", "review_cnt", "review_invalid_cnt", "review_invalid_rate", "avg_review_score",
            "buyer_cnt", "new_buyer_cnt", "retained_30d_cnt", "retention_30d_rate", "data_source_tag",
        )
    )

    pay_daily = (
        dwd.withColumn("payment_type", F.coalesce(F.col("payment_type"), F.lit("UNKNOWN")))
        .groupBy("dt", "payment_type")
        .agg(
            F.count(F.lit(1)).cast("long").alias("order_cnt"),
            F.sum(F.when(delivered, F.lit(1)).otherwise(F.lit(0))).cast("long").alias("valid_order_cnt"),
            F.sum(F.when(delivered, F.col("payment_value")).otherwise(F.lit(0).cast("decimal(18,2)")))
            .cast("decimal(18,2)").alias("gmv"),
            F.sum(F.col("payment_value")).cast("decimal(18,2)").alias("total_payment_value"),
            F.sum(F.when(F.col("paid_order_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("paid_order_cnt"),
            F.sum(F.when(F.col("order_approved_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("approved_order_cnt"),
            F.sum(F.when(F.col("order_shipped_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("shipped_order_cnt"),
            F.sum(F.when(delivered, F.lit(1)).otherwise(F.lit(0))).cast("long").alias("delivered_order_cnt"),
            F.sum(F.when(F.col("is_delayed"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("delayed_order_cnt"),
            F.round(F.avg(F.when(F.col("review_score_valid"), F.col("review_score"))), 4).cast("double").alias("avg_review_score"),
        )
        .withColumn(
            "pay_success_rate",
            F.when(F.col("order_cnt") > 0, F.col("paid_order_cnt") * 100.0 / F.col("order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn(
            "delay_rate",
            F.when(F.col("valid_order_cnt") > 0, F.col("delayed_order_cnt") * 100.0 / F.col("valid_order_cnt"))
            .otherwise(F.lit(0.0)).cast("double"),
        )
        .withColumn("data_source_tag", F.lit(data_source_tag))
        .select(
            "dt", "payment_type", "order_cnt", "valid_order_cnt", "gmv", "total_payment_value",
            "paid_order_cnt", "approved_order_cnt", "shipped_order_cnt", "delivered_order_cnt",
            "pay_success_rate", "delayed_order_cnt", "delay_rate", "avg_review_score", "data_source_tag",
        )
    )
    return ads_daily, pay_daily


# ---------------------------------------------------------------------------
# 写入 / Hive 注册
# ---------------------------------------------------------------------------
def write_partitioned(df, path: Path | str, target_dts: Sequence[str] | None) -> int:
    """按 dt 动态覆盖写入 Parquet（Snappy）；coalesce(1) 保证每个 dt 分区仅 1 个文件，避免小文件风暴。"""
    from pyspark.sql import functions as F

    out = df
    if target_dts is not None:
        out = out.filter(F.col("dt").isin(list(target_dts)))
    out.coalesce(1).write.mode("overwrite").partitionBy("dt").option("compression", "snappy").parquet(str(path))
    return len(target_dts) if target_dts is not None else -1


def spark_type_to_ddl(dtype) -> str:
    from pyspark.sql import types as T

    if isinstance(dtype, T.StringType):
        return "STRING"
    if isinstance(dtype, T.BooleanType):
        return "BOOLEAN"
    if isinstance(dtype, T.ByteType):
        return "TINYINT"
    if isinstance(dtype, T.ShortType):
        return "SMALLINT"
    if isinstance(dtype, T.IntegerType):
        return "INT"
    if isinstance(dtype, T.LongType):
        return "BIGINT"
    if isinstance(dtype, T.FloatType):
        return "FLOAT"
    if isinstance(dtype, T.DoubleType):
        return "DOUBLE"
    if isinstance(dtype, T.DecimalType):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    if isinstance(dtype, T.DateType):
        return "DATE"
    if isinstance(dtype, (T.TimestampType, getattr(T, "TimestampNTZType", T.TimestampType))):
        # Hive 2.3 无 TIMESTAMP_NTZ；Parquet 内均为 INT64 微秒时间戳，统一登记为 TIMESTAMP
        return "TIMESTAMP"
    if isinstance(dtype, T.ArrayType):
        return f"ARRAY<{spark_type_to_ddl(dtype.elementType)}>"
    if isinstance(dtype, T.StructType):
        inner = ", ".join(f"`{f.name}`:{spark_type_to_ddl(f.dataType)}" for f in dtype.fields)
        return f"STRUCT<{inner}>"
    raise TypeError(f"不支持的 Hive 列类型: {dtype}")


def register_hive_tables(
    spark, layout: Layout, schemas: dict[str, Any], only_dts: Sequence[str] | None = None
) -> dict[str, dict[str, Any]]:
    """将 Parquet 目录注册为 Hive 外部表（库 dwd/dws/ads），并补齐 dt 分区元数据。

    only_dts: 仅对这些 dt 执行 ADD PARTITION（mode=dt 时只登记本次重写的分区，避免每次重跑都向
    Derby metastore 重放 180×5 条 ALTER）；None 表示扫描目录下全部 dt 分区（mode=full）。
    """
    results: dict[str, dict[str, Any]] = {}
    for db, table, layer in HIVE_TABLES:
        path = layout.table_path(layer, table)
        path.mkdir(parents=True, exist_ok=True)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
        full_name = f"{db}.{table}"
        if not spark.catalog.tableExists(full_name):
            schema = schemas[table]
            cols = ", ".join(
                f"`{f.name}` {spark_type_to_ddl(f.dataType)}" for f in schema.fields if f.name != "dt"
            )
            loc = path.as_posix().replace("'", "\\'")
            spark.sql(
                f"CREATE EXTERNAL TABLE IF NOT EXISTS {full_name} ({cols}) "
                f"PARTITIONED BY (`dt` STRING) STORED AS PARQUET LOCATION '{loc}'"
            )
        dts = list(only_dts) if only_dts is not None else list_dt_partitions(path)
        for dt in dts:
            if not (path / f"dt={dt}").is_dir():
                continue
            loc = (path / f"dt={dt}").as_posix().replace("'", "\\'")
            spark.sql(f"ALTER TABLE {full_name} ADD IF NOT EXISTS PARTITION (`dt`='{dt}') LOCATION '{loc}'")
        try:
            spark.catalog.refreshTable(full_name)
        except Exception:
            pass
        rows = int(spark.sql(f"SELECT COUNT(*) AS c FROM {full_name}").collect()[0]["c"])
        partitions = len(spark.sql(f"SHOW PARTITIONS {full_name}").collect())
        results[full_name] = {"rows": rows, "partitions": partitions}
    return results


def list_partition_files(table_path: Path | str) -> dict[str, int]:
    """统计每个 dt 分区下的 Parquet 文件数。"""
    base = Path(table_path)
    out: dict[str, int] = {}
    if not base.is_dir():
        return out
    for child in sorted(base.iterdir()):
        if child.is_dir() and child.name.startswith("dt="):
            out[child.name[3:]] = len(list(child.rglob("*.parquet")))
    return out


# ---------------------------------------------------------------------------
# gov_etl_runs 元数据
# ---------------------------------------------------------------------------
def load_pg_config() -> dict[str, Any]:
    if not os.getenv("PG_PASSWORD"):
        try:
            from dotenv import load_dotenv

            load_dotenv(REPO_ROOT / ".env")
        except ImportError:
            pass
    password = os.getenv("PG_PASSWORD")
    if not password:
        raise RuntimeError("PG_PASSWORD 未配置（请通过容器环境变量或项目根 .env 提供）")
    return {
        "host": os.getenv("PG_HOST", "localhost"),
        "port": int(os.getenv("PG_PORT", "5432")),
        "user": os.getenv("PG_USER", "dataops"),
        "password": password,
        "dbname": os.getenv("PG_DB", "bigdata_gov"),
    }


def record_gov_etl_runs(
    dt_rows: dict[str, int], dt_durations: dict[str, float], *, stage: str = "ODS_TO_DWD", status: str = "SUCCESS"
) -> int:
    """向 gov_etl_runs 追加每个 dt 的阶段记录（HLD §3.1）。"""
    if not dt_rows:
        return 0
    import psycopg2

    conn = psycopg2.connect(**load_pg_config())
    try:
        cur = conn.cursor()
        cur.execute(GOV_ETL_RUNS_DDL)
        for dt in sorted(dt_rows):
            cur.execute(
                "INSERT INTO gov_etl_runs (dt, stage, status, row_count, duration_sec) VALUES (%s, %s, %s, %s, %s)",
                (dt, stage, status, int(dt_rows[dt]), round(float(dt_durations.get(dt, 0.0)), 2)),
            )
        conn.commit()
        cur.close()
        return len(dt_rows)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def _to_py(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, list):
        return [_to_py(v) for v in value]
    return value


def run_build(options: BuildOptions) -> dict[str, Any]:
    """执行一次 ODS → DWD/DWS/ADS 构建，写统计文件并返回统计字典。"""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    t_wall = time.perf_counter()
    layout = options.layout()
    if not layout.ods_root.is_dir():
        raise FileNotFoundError(f"ODS 根目录不存在: {layout.ods_root}")
    layout.ensure_dirs()

    avail_dts = list_dt_partitions(layout.ods_root / "orders")
    target_dts = resolve_target_dts(
        options.mode, avail_dts, dt=options.dt, start_dt=options.start_dt, end_dt=options.end_dt
    )
    timings: dict[str, float] = {}
    stats: dict[str, Any] = {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "node": "T4",
        "stage": "ODS_TO_DWD",
        "mode": options.mode,
        "data_source_tag": options.data_source_tag,
        "scope": {
            "available_dts": len(avail_dts),
            "available_dt_min": avail_dts[0] if avail_dts else None,
            "available_dt_max": avail_dts[-1] if avail_dts else None,
            "target_dts": len(target_dts),
            "target_dt_min": target_dts[0],
            "target_dt_max": target_dts[-1],
            "target_dt_sample": target_dts if len(target_dts) <= 5 else [target_dts[0], target_dts[-1]],
        },
        "spark_config": {
            "master": options.master,
            "driver_memory": options.driver_memory,
            "shuffle_partitions": options.shuffle_partitions,
            "adaptive_enabled": True,
            "partition_overwrite_mode": "dynamic",
            "warehouse_dir": str(layout.state_dir / "spark-warehouse"),
            "metastore_dir": str(layout.state_dir / "metastore_db"),
        },
        "paths": {
            "ods_root": str(layout.ods_root),
            "dwd_root": str(layout.dwd_root),
            "dws_root": str(layout.dws_root),
            "ads_root": str(layout.ads_root),
            "stats_file": str(layout.stats_file),
        },
    }

    spark = None
    persisted = []
    try:
        t0 = time.perf_counter()
        spark = build_spark_session(options, layout)
        timings["spark_session_start"] = round(time.perf_counter() - t0, 3)

        # ---------- 1. 读取 ODS ----------
        t0 = time.perf_counter()
        frames, dim_snapshots = read_ods_frames(spark, layout)
        strides: dict[str, int] = {
            "orders": frames["facts"]["orders"].count(),
            "order_items": frames["facts"]["order_items"].count(),
            "order_payments": frames["facts"]["order_payments"].count(),
            "order_reviews": frames["facts"]["order_reviews"].count(),
            "customers": frames["dims"]["customers"].count(),
            "sellers": frames["dims"]["sellers"].count(),
            "products": frames["dims"]["products"].count(),
            "product_attributes": frames["dims"]["product_attributes"].count(),
            "geolocation": frames["dims"]["geolocation"].count(),
        }
        timings["read_ods"] = round(time.perf_counter() - t0, 3)
        stats["ods_input_rows"] = strides
        stats["dim_snapshots"] = dim_snapshots

        # ---------- 2. 维表准备 ----------
        t0 = time.perf_counter()
        customers = prepare_customers(frames["dims"]["customers"]).persist(StorageLevel.MEMORY_AND_DISK)
        geo = prepare_geo(frames["dims"]["geolocation"])
        sellers = prepare_sellers(frames["dims"]["sellers"], geo).persist(StorageLevel.MEMORY_AND_DISK)
        products = prepare_products(frames["dims"]["products"], frames["dims"]["product_attributes"]).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        persisted += [customers, sellers, products]
        timings["prepare_dims"] = round(time.perf_counter() - t0, 3)

        # ---------- 3. 事实预聚合 / 清洗 ----------
        t0 = time.perf_counter()
        items_agg = prepare_items_agg(frames["facts"]["order_items"]).persist(StorageLevel.MEMORY_AND_DISK)
        payments = prepare_payments(frames["facts"]["order_payments"]).persist(StorageLevel.MEMORY_AND_DISK)
        annotated_reviews = annotate_reviews(frames["facts"]["order_reviews"]).persist(StorageLevel.MEMORY_AND_DISK)
        reviews_kept = prepare_reviews_from_annotated(annotated_reviews).persist(StorageLevel.MEMORY_AND_DISK)
        persisted += [items_agg, payments, annotated_reviews, reviews_kept]
        timings["prepare_facts"] = round(time.perf_counter() - t0, 3)

        # ---------- 4. DWD 宽表 ----------
        t0 = time.perf_counter()
        dwd, quarantine = build_dwd_order_wide(
            frames["facts"]["orders"], customers, sellers, products, items_agg, payments,
            reviews_kept, options.data_source_tag,
        )
        dwd = dwd.persist(StorageLevel.MEMORY_AND_DISK)
        quarantine = quarantine.persist(StorageLevel.MEMORY_AND_DISK)
        persisted += [dwd, quarantine]
        dwd_rows = dwd.count()
        quarantine_rows = quarantine.count()
        valid_orders = dwd.select("order_id").distinct().count()
        if dwd_rows != valid_orders:
            raise RuntimeError(f"[fan-out] dwd_order_wide 行数 {dwd_rows} != 唯一 order_id 数 {valid_orders}")
        if strides["orders"] != valid_orders + quarantine_rows:
            raise RuntimeError(
                f"[行数守恒] ODS orders {strides['orders']} != DWD 有效 {valid_orders} + 隔离 {quarantine_rows}"
            )
        timings["build_dwd"] = round(time.perf_counter() - t0, 3)

        # 预聚合守恒校验（1:N → 1 行/order_id）
        items_agg_rows = items_agg.count()
        payments_agg_rows = payments.count()
        reviews_kept_rows = reviews_kept.count()
        if items_agg_rows != frames["facts"]["order_items"].select("order_id").distinct().count():
            raise RuntimeError("[fan-out] order_items 预聚合后订单数不一致")
        if payments_agg_rows != frames["facts"]["order_payments"].select("order_id").distinct().count():
            raise RuntimeError("[fan-out] order_payments 预聚合后订单数不一致")
        if reviews_kept_rows != annotated_reviews.filter(F.col("order_id").isNotNull()).select("order_id").distinct().count():
            raise RuntimeError("[fan-out] order_reviews 去重后订单数不一致")

        # ---------- 5. DWS / ADS ----------
        t0 = time.perf_counter()
        dws = build_dws_seller_daily(dwd, frames["facts"]["order_items"], sellers, options.data_source_tag).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        ads_daily, ads_payment = build_ads_tables(dwd, options.data_source_tag)
        ads_daily = ads_daily.persist(StorageLevel.MEMORY_AND_DISK)
        ads_payment = ads_payment.persist(StorageLevel.MEMORY_AND_DISK)
        persisted += [dws, ads_daily, ads_payment]
        dws_rows = dws.count()
        ads_daily_rows = ads_daily.count()
        ads_payment_rows = ads_payment.count()
        timings["build_dws_ads"] = round(time.perf_counter() - t0, 3)

        # ---------- 6. 写入 Parquet（dt 动态覆盖） ----------
        t0 = time.perf_counter()
        dwd_path = layout.table_path("dwd", "dwd_order_wide")
        quarantine_path = layout.table_path("dwd", "dwd_order_quarantine")
        dws_path = layout.table_path("dws", "dws_seller_daily")
        ads_daily_path = layout.table_path("ads", "ads_order_daily")
        ads_payment_path = layout.table_path("ads", "ads_payment_daily")

        write_partitioned(dwd, dwd_path, target_dts)
        q_in_target = quarantine.filter(F.col("dt").isin(target_dts))
        q_in_target_rows = q_in_target.count()
        if q_in_target_rows > 0:
            write_partitioned(q_in_target, quarantine_path, target_dts)
        else:
            for dt in target_dts:
                remove_partition_dir(quarantine_path, dt)
            quarantine_path.mkdir(parents=True, exist_ok=True)
        write_partitioned(dws, dws_path, target_dts)
        write_partitioned(ads_daily, ads_daily_path, target_dts)
        write_partitioned(ads_payment, ads_payment_path, target_dts)
        timings["write_parquet"] = round(time.perf_counter() - t0, 3)

        # ---------- 7. 汇总统计（对账 / 守恒 / 漂移） ----------
        t0 = time.perf_counter()
        money_lit0 = F.lit(0).cast("decimal(18,2)")
        dwd_agg = dwd.agg(
            F.count(F.lit(1)).cast("long").alias("row_cnt"),
            F.countDistinct("order_id").cast("long").alias("distinct_order_id"),
            F.sum(F.when(F.col("order_id").isNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("order_id_null_cnt"),
            F.sum(F.when(F.col("customer_id").isNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("customer_id_null_cnt"),
            F.sum(F.when(F.col("payment_value").isNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("payment_value_null_cnt"),
            F.sum(F.when(F.col("total_item_amount").isNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("item_amount_null_cnt"),
            F.sum(F.col("total_price")).cast("decimal(18,2)").alias("total_price_sum"),
            F.sum(F.col("total_freight_value")).cast("decimal(18,2)").alias("total_freight_sum"),
            F.sum(F.col("total_item_amount")).cast("decimal(18,2)").alias("total_item_amount_sum"),
            F.sum(F.col("payment_value")).cast("decimal(18,2)").alias("payment_value_sum"),
            F.sum(F.when(F.col("order_status") == "delivered", F.col("payment_value")).otherwise(money_lit0))
            .cast("decimal(18,2)").alias("gmv_delivered"),
            F.sum(F.when(F.col("order_status") == "delivered", F.col("total_item_amount")).otherwise(money_lit0))
            .cast("decimal(18,2)").alias("delivered_item_amount_sum"),
            F.sum(
                F.when(
                    F.col("payment_value").isNotNull()
                    & F.col("total_item_amount").isNotNull()
                    & (F.abs(F.col("payment_value") - F.col("total_item_amount")) > F.lit(MISMATCH_TOLERANCE)),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).cast("long").alias("payment_item_mismatch_cnt"),
            F.sum(F.when(F.col("review_score") == -1, F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_fallback_cnt"),
            F.sum(F.when(F.col("review_score").isNotNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_present_cnt"),
            F.sum(F.when(F.col("review_score_valid"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_valid_cnt"),
            F.sum(F.when(F.col("review_invalid_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_invalid_cnt"),
            F.sum(F.when(F.col("is_delayed"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("delayed_cnt"),
            F.sum(F.when(F.col("order_status") == "delivered", F.lit(1)).otherwise(F.lit(0))).cast("long").alias("delivered_cnt"),
            F.sum(F.when(F.col("paid_order_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("paid_order_cnt"),
            F.sum(F.when(F.col("order_approved_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("approved_order_cnt"),
            F.sum(F.when(F.col("order_shipped_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("shipped_order_cnt"),
            F.sum(F.when(F.col("amount_negative_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("amount_negative_cnt"),
            F.sum(F.when(F.col("time_order_invalid_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("time_order_invalid_cnt"),
            F.sum(F.when(F.col("orphan_customer_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("orphan_customer_cnt"),
            F.sum(F.when(F.col("no_items_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("no_items_cnt"),
            F.sum(F.when(F.col("no_payments_flag"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("no_payments_cnt"),
            F.sum(F.when(F.col("is_repeat_order"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("repeat_order_cnt"),
            F.sum(F.when(F.col("is_first_order"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("first_order_cnt"),
            F.sum(F.when(F.col("product_physical_missing"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("product_physical_missing_cnt"),
            F.sum(F.when(F.col("product_tags_missing"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("product_tags_missing_cnt"),
            F.sum(F.when(F.col("product_weight_was_string"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("product_weight_was_string_cnt"),
            F.sum(F.when(F.col("review_tags_missing"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_tags_missing_cnt"),
            F.sum(F.when(F.col("review_payload_parse_ok"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("review_payload_parse_ok_cnt"),
        ).collect()[0].asDict()
        dwd_agg = {k: _to_py(v) for k, v in dwd_agg.items()}

        rows_by_dt = {
            str(r["dt"]): int(r["count"]) for r in dwd.groupBy("dt").count().collect()
        }
        status_dist = {str(r["order_status"]): int(r["count"]) for r in dwd.groupBy("order_status").count().collect()}
        review_dist_rows = dwd.groupBy("review_score").count().collect()
        review_score_dist = {"NULL(no_review)": 0}
        for r in review_dist_rows:
            key = "NULL(no_review)" if r["review_score"] is None else str(int(r["review_score"]))
            review_score_dist[key] = int(r["count"])
        dq_dist = {str(r["dq_flag"]): int(r["count"]) for r in dwd.groupBy("dq_flag").count().collect()}
        quarantine_reason_dist = {
            str(r["quarantine_reason"]): int(r["count"]) for r in quarantine.groupBy("quarantine_reason").count().collect()
        }

        # ODS 侧金额基线（用于验证预聚合无放大/缩小）
        ods_items_row = frames["facts"]["order_items"].agg(
            F.sum((F.col("price").cast("decimal(18,2)") + F.col("freight_value").cast("decimal(18,2)")).cast("decimal(18,2)"))
            .cast("decimal(18,2)").alias("amt"),
            F.sum(F.col("price").cast("decimal(18,2)")).cast("decimal(18,2)").alias("price_amt"),
            F.sum(F.col("freight_value").cast("decimal(18,2)")).cast("decimal(18,2)").alias("freight_amt"),
        ).collect()[0].asDict()
        ods_pay_row = frames["facts"]["order_payments"].agg(
            F.sum(F.col("payment_value").cast("decimal(18,2)")).cast("decimal(18,2)").alias("amt")
        ).collect()[0].asDict()

        # DWS / ADS 汇总对比
        dws_agg = dws.agg(
            F.count(F.lit(1)).cast("long").alias("row_cnt"),
            F.countDistinct("dt").cast("long").alias("dt_cnt"),
            F.sum("item_cnt").cast("long").alias("item_cnt_sum"),
            F.sum("item_amount").cast("decimal(18,2)").alias("item_amount_sum"),
            F.sum("delivered_item_amount").cast("decimal(18,2)").alias("delivered_item_amount_sum"),
        ).collect()[0].asDict()
        ads_daily_agg = ads_daily.agg(
            F.count(F.lit(1)).cast("long").alias("row_cnt"),
            F.countDistinct("dt").cast("long").alias("dt_cnt"),
            F.sum("order_cnt").cast("long").alias("order_cnt_sum"),
            F.sum("valid_order_cnt").cast("long").alias("valid_order_cnt_sum"),
            F.sum("gmv").cast("decimal(18,2)").alias("gmv_sum"),
            F.sum("total_payment_value").cast("decimal(18,2)").alias("total_payment_value_sum"),
            F.sum("total_item_amount").cast("decimal(18,2)").alias("total_item_amount_sum"),
            F.sum("paid_order_cnt").cast("long").alias("paid_order_cnt_sum"),
            F.sum("delayed_order_cnt").cast("long").alias("delayed_order_cnt_sum"),
            F.sum("review_invalid_cnt").cast("long").alias("review_invalid_cnt_sum"),
            F.sum("new_buyer_cnt").cast("long").alias("new_buyer_cnt_sum"),
            F.sum("retained_30d_cnt").cast("long").alias("retained_30d_cnt_sum"),
        ).collect()[0].asDict()
        ads_payment_agg = ads_payment.agg(
            F.count(F.lit(1)).cast("long").alias("row_cnt"),
            F.sum("order_cnt").cast("long").alias("order_cnt_sum"),
            F.sum("gmv").cast("decimal(18,2)").alias("gmv_sum"),
            F.sum("total_payment_value").cast("decimal(18,2)").alias("total_payment_value_sum"),
        ).collect()[0].asDict()
        pay_type_dist = {
            str(r["payment_type"]): {"order_cnt": int(r["order_cnt"]), "gmv": _to_py(r["gmv"])}
            for r in ads_payment.filter(F.col("dt") == F.lit(avail_dts[0])).select("payment_type", "order_cnt", "gmv").collect()
        }
        ads_payment_type_totals = {
            str(r["payment_type"]): {"order_cnt": int(r["order_cnt"]), "gmv": _to_py(r["gmv"])}
            for r in ads_payment.groupBy("payment_type").agg(
                F.sum("order_cnt").cast("long").alias("order_cnt"),
                F.sum("gmv").cast("decimal(18,2)").alias("gmv"),
            ).collect()
        }
        timings["collect_stats"] = round(time.perf_counter() - t0, 3)

        # ---------- 8. Hive 外部表注册 ----------
        hive_summary: dict[str, dict[str, Any]] = {}
        if options.hive:
            t0 = time.perf_counter()
            schemas = {
                "dwd_order_wide": dwd.schema,
                "dwd_order_quarantine": quarantine.schema,
                "dws_seller_daily": dws.schema,
                "ads_order_daily": ads_daily.schema,
                "ads_payment_daily": ads_payment.schema,
            }
            hive_summary = register_hive_tables(
                spark, layout, schemas, only_dts=target_dts if options.mode == "dt" else None
            )
            timings["register_hive"] = round(time.perf_counter() - t0, 3)

        # ---------- 9. 漂移归一化统计（ODS 原始输入口径） ----------
        t0 = time.perf_counter()
        review_reason_input = {
            str(r["_parse_reason"]): int(r["count"])
            for r in annotated_reviews.groupBy("_parse_reason").count().collect()
        }
        review_reason_kept = {
            str(r["_parse_reason"]): int(r["count"])
            for r in annotated_reviews.filter(F.col("_rn") == 1).groupBy("_parse_reason").count().collect()
        }
        review_ods_flags = {
            str(r["schema_drift_flag"]): int(r["count"])
            for r in frames["facts"]["order_reviews"].groupBy("schema_drift_flag").count().collect()
        }
        review_stats = {
            "input_rows": strides["order_reviews"],
            "distinct_orders": reviews_kept_rows,
            "duplicate_order_reviews_dropped": strides["order_reviews"] - reviews_kept_rows,
            "parse_reason_input": review_reason_input,
            "parse_reason_kept": review_reason_kept,
            "score_fallback_minus1_input": int(review_reason_input.get("MISSING_PAYLOAD_JSON", 0))
            + int(review_reason_input.get("MALFORMED_PAYLOAD_JSON", 0))
            + int(review_reason_input.get("MISSING_REVIEW_SCORE", 0))
            + int(review_reason_input.get("INVALID_REVIEW_SCORE", 0)),
            "string_score_cast_ok_input": int(review_reason_input.get("REVIEW_SCORE_AS_STRING", 0)),
            "ods_payload_parse_ok_true": int(
                frames["facts"]["order_reviews"].filter(F.col("payload_parse_ok") == True).count()  # noqa: E712
            ),
            "ods_flag_distribution": review_ods_flags,
            "derived_tags_missing_kept": int(
                annotated_reviews.filter((F.col("_rn") == 1) & F.col("_root_valid") & F.col("_parsed").getField("tags").isNull()).count()
            ),
            "legacy_extra_fields_ignored": int(
                frames["facts"]["order_reviews"].filter(F.col("has_legacy_fields") == True).count()  # noqa: E712
            ),
            "dwd_review_score_distribution": review_score_dist,
        }

        attrs_raw = frames["dims"]["product_attributes"]
        attrs_ods_flags = {
            str(r["schema_drift_flag"]): int(r["count"]) for r in attrs_raw.groupBy("schema_drift_flag").count().collect()
        }
        prod_agg = products.agg(
            F.count(F.lit(1)).cast("long").alias("product_rows"),
            F.sum(F.when(F.col("product_physical_missing"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("physical_missing"),
            F.sum(F.when(F.col("product_tags_missing"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("tags_missing"),
            F.sum(F.when(F.col("product_weight_was_string"), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("weight_was_string"),
            F.sum(F.when(F.col("product_weight_g").isNull(), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("weight_null"),
            F.min("product_weight_g").alias("weight_min"),
            F.max("product_weight_g").alias("weight_max"),
        ).collect()[0].asDict()
        product_stats = {
            "products_rows": strides["products"],
            "product_attributes_rows": strides["product_attributes"],
            "ods_flag_distribution": attrs_ods_flags,
            "ods_is_physical_missing_true": int(
                attrs_raw.filter(F.col("is_physical_missing") == True).count()  # noqa: E712
            ),
            "ods_is_tags_missing_true": int(attrs_raw.filter(F.col("is_tags_missing") == True).count()),  # noqa: E712
            "ods_is_weight_g_string_true": int(
                attrs_raw.filter(F.col("is_weight_g_string") == True).count()  # noqa: E712
            ),
            "normalized_physical_missing": int(prod_agg["physical_missing"]),
            "normalized_tags_missing": int(prod_agg["tags_missing"]),
            "normalized_weight_was_string": int(prod_agg["weight_was_string"]),
            "normalized_weight_null": int(prod_agg["weight_null"]),
            "normalized_weight_min": int(prod_agg["weight_min"]) if prod_agg["weight_min"] is not None else None,
            "normalized_weight_max": int(prod_agg["weight_max"]) if prod_agg["weight_max"] is not None else None,
        }
        product_stats["drift_matches_ods_flags"] = (
            product_stats["normalized_physical_missing"] == product_stats["ods_is_physical_missing_true"]
            and product_stats["normalized_tags_missing"] == product_stats["ods_is_tags_missing_true"]
            and product_stats["normalized_weight_was_string"] == product_stats["ods_is_weight_g_string_true"]
        )
        review_stats["drift_matches_ods_flags"] = (
            review_stats["score_fallback_minus1_input"]
            == int(review_ods_flags.get("MISSING_PAYLOAD_JSON", 0)) + int(review_ods_flags.get("MALFORMED_PAYLOAD_JSON", 0))
            and review_stats["string_score_cast_ok_input"] == int(review_ods_flags.get("REVIEW_SCORE_AS_STRING", 0))
            and review_stats["derived_tags_missing_kept"] == int(review_ods_flags.get("MISSING_TAGS", 0))
        )
        timings["collect_drift_stats"] = round(time.perf_counter() - t0, 3)

        # ---------- 10. 对账 & 守恒 ----------
        dwd_item_total = Decimal(str(dwd_agg["total_item_amount_sum"]))
        dwd_pay_total = Decimal(str(dwd_agg["payment_value_sum"]))
        ods_item_total = Decimal(str(ods_items_row["amt"]))
        ods_pay_total = Decimal(str(ods_pay_row["amt"]))
        diff_item_dwd_vs_ods = ods_item_total - dwd_item_total
        diff_pay_dwd_vs_ods = ods_pay_total - dwd_pay_total
        diff_item_vs_pay_dwd = dwd_item_total - dwd_pay_total
        diff_pay_vs_baseline = dwd_pay_total - BASELINE_TOTAL_AMOUNT
        diff_item_vs_baseline = dwd_item_total - BASELINE_TOTAL_AMOUNT

        reconciliation = {
            "baseline_total_amount": str(BASELINE_TOTAL_AMOUNT),
            "ods_items_total_amount": str(ods_item_total),
            "ods_items_price_total": str(Decimal(str(ods_items_row["price_amt"]))),
            "ods_items_freight_total": str(Decimal(str(ods_items_row["freight_amt"]))),
            "ods_payments_total_amount": str(ods_pay_total),
            "dwd_total_item_amount": str(dwd_item_total),
            "dwd_total_price": str(dwd_agg["total_price_sum"]),
            "dwd_total_freight_value": str(dwd_agg["total_freight_sum"]),
            "dwd_total_payment_value": str(dwd_pay_total),
            "dwd_gmv_delivered": str(dwd_agg["gmv_delivered"]),
            "diff_ods_items_vs_dwd_items": str(diff_item_dwd_vs_ods),
            "diff_ods_payments_vs_dwd_payments": str(diff_pay_dwd_vs_ods),
            "diff_dwd_items_vs_dwd_payments": str(diff_item_vs_pay_dwd),
            "diff_dwd_payments_vs_baseline": str(diff_pay_vs_baseline),
            "diff_dwd_items_vs_baseline": str(diff_item_vs_baseline),
            "payment_item_mismatch_orders": int(dwd_agg["payment_item_mismatch_cnt"]),
            "all_match": bool(
                diff_item_dwd_vs_ods == 0
                and diff_pay_dwd_vs_ods == 0
                and diff_item_vs_pay_dwd == 0
                and diff_item_vs_baseline == 0
                and diff_pay_vs_baseline == 0
                and dwd_agg["payment_item_mismatch_cnt"] == 0
            ),
            "dws_item_amount_sum": str(dws_agg["item_amount_sum"]),
            "dws_delivered_item_amount_sum": str(dws_agg["delivered_item_amount_sum"]),
            "ads_daily_gmv_sum": str(ads_daily_agg["gmv_sum"]),
            "ads_daily_total_payment_value_sum": str(ads_daily_agg["total_payment_value_sum"]),
            "ads_payment_gmv_sum": str(ads_payment_agg["gmv_sum"]),
            "ads_payment_total_payment_value_sum": str(ads_payment_agg["total_payment_value_sum"]),
            "rollup_consistent": {
                "dws_item_amount_eq_dwd": Decimal(str(dws_agg["item_amount_sum"])) == dwd_item_total,
                "dws_delivered_item_amount_eq_dwd": Decimal(str(dws_agg["delivered_item_amount_sum"]))
                == Decimal(str(dwd_agg["delivered_item_amount_sum"])),
                "ads_daily_gmv_eq_dwd_delivered": Decimal(str(ads_daily_agg["gmv_sum"]))
                == Decimal(str(dwd_agg["gmv_delivered"])),
                "ads_daily_payment_eq_dwd_total": Decimal(str(ads_daily_agg["total_payment_value_sum"])) == dwd_pay_total,
                "ads_payment_gmv_eq_dwd_delivered": Decimal(str(ads_payment_agg["gmv_sum"]))
                == Decimal(str(dwd_agg["gmv_delivered"])),
                "ads_payment_payment_eq_dwd_total": Decimal(str(ads_payment_agg["total_payment_value_sum"])) == dwd_pay_total,
                "ads_daily_order_cnt_eq_dwd_rows": int(ads_daily_agg["order_cnt_sum"]) == dwd_rows,
                "ads_payment_order_cnt_eq_dwd_rows": int(ads_payment_agg["order_cnt_sum"]) == dwd_rows,
                "dws_item_cnt_eq_ods_items": int(dws_agg["item_cnt_sum"]) == strides["order_items"],
            },
        }

        row_conservation = {
            "dwd_order_wide": {
                "ods_orders_input": strides["orders"],
                "valid": dwd_rows,
                "quarantined": quarantine_rows,
                "quarantine_reasons": quarantine_reason_dist,
                "conserved": strides["orders"] == dwd_rows + quarantine_rows,
                "valid_pk_unique": dwd_rows == valid_orders,
            },
            "pre_aggregation": {
                "order_items_input_rows": strides["order_items"],
                "order_items_to_order_agg_rows": items_agg_rows,
                "order_payments_input_rows": strides["order_payments"],
                "order_payments_to_order_agg_rows": payments_agg_rows,
                "order_reviews_input_rows": strides["order_reviews"],
                "order_reviews_dedup_rows": reviews_kept_rows,
                "order_reviews_duplicates_dropped": strides["order_reviews"] - reviews_kept_rows,
                "dwd_rows_equals_valid_orders": dwd_rows == valid_orders,
                "conserved": strides["order_items"] >= items_agg_rows and strides["order_payments"] >= payments_agg_rows,
                "dedup_rule": "order_reviews 每单保留 review_creation_date/review_id/_id 最新一条；落选 273 条为同单历史重复评价",
            },
            "dws_seller_daily": {
                "rows": dws_rows,
                "item_cnt_sum": int(dws_agg["item_cnt_sum"]),
                "source_items_rows": strides["order_items"],
                "conserved": int(dws_agg["item_cnt_sum"]) == strides["order_items"],
            },
            "ads_order_daily": {
                "rows": ads_daily_rows,
                "order_cnt_sum": int(ads_daily_agg["order_cnt_sum"]),
                "dwd_rows": dwd_rows,
                "conserved": int(ads_daily_agg["order_cnt_sum"]) == dwd_rows,
            },
            "ads_payment_daily": {
                "rows": ads_payment_rows,
                "order_cnt_sum": int(ads_payment_agg["order_cnt_sum"]),
                "dwd_rows": dwd_rows,
                "conserved": int(ads_payment_agg["order_cnt_sum"]) == dwd_rows,
            },
        }

        total_rows = dwd_rows
        quality_summary = {
            "dwd_rows": dwd_rows,
            "order_id_null_rate_pct": rate_pct(dwd_agg["order_id_null_cnt"], total_rows),
            "order_id_dup_rate_pct": rate_pct(total_rows - int(dwd_agg["distinct_order_id"]), total_rows),
            "customer_id_null_rate_pct": rate_pct(dwd_agg["customer_id_null_cnt"], total_rows),
            "payment_value_null_rate_pct": rate_pct(dwd_agg["payment_value_null_cnt"], total_rows),
            "review_present_cnt": int(dwd_agg["review_present_cnt"]),
            "review_valid_cnt": int(dwd_agg["review_valid_cnt"]),
            "review_fallback_cnt": int(dwd_agg["review_fallback_cnt"]),
            "review_invalid_cnt": int(dwd_agg["review_invalid_cnt"]),
            "review_invalid_rate_pct": rate_pct(dwd_agg["review_invalid_cnt"], total_rows),
            "review_tags_missing_cnt": int(dwd_agg["review_tags_missing_cnt"]),
            "review_payload_parse_ok_cnt": int(dwd_agg["review_payload_parse_ok_cnt"]),
            "delivered_cnt": int(dwd_agg["delivered_cnt"]),
            "delayed_cnt": int(dwd_agg["delayed_cnt"]),
            "delay_rate_pct": rate_pct(dwd_agg["delayed_cnt"], dwd_agg["delivered_cnt"]),
            "paid_order_cnt": int(dwd_agg["paid_order_cnt"]),
            "pay_success_rate_pct": rate_pct(dwd_agg["paid_order_cnt"], total_rows),
            "approved_order_cnt": int(dwd_agg["approved_order_cnt"]),
            "shipped_order_cnt": int(dwd_agg["shipped_order_cnt"]),
            "amount_negative_cnt": int(dwd_agg["amount_negative_cnt"]),
            "time_order_invalid_cnt": int(dwd_agg["time_order_invalid_cnt"]),
            "orphan_customer_cnt": int(dwd_agg["orphan_customer_cnt"]),
            "no_items_cnt": int(dwd_agg["no_items_cnt"]),
            "no_payments_cnt": int(dwd_agg["no_payments_cnt"]),
            "repeat_order_cnt": int(dwd_agg["repeat_order_cnt"]),
            "first_order_cnt": int(dwd_agg["first_order_cnt"]),
            "order_status_distribution": status_dist,
            "dq_flag_distribution": dq_dist,
            "ads_new_buyer_cnt_sum": int(ads_daily_agg["new_buyer_cnt_sum"]),
            "ads_retained_30d_cnt_sum": int(ads_daily_agg["retained_30d_cnt_sum"]),
            "ads_retention_30d_rate_pct": rate_pct(ads_daily_agg["retained_30d_cnt_sum"], ads_daily_agg["new_buyer_cnt_sum"]),
            "ads_payment_type_totals": ads_payment_type_totals,
        }

        # ---------- 11. 落盘统计 ----------
        files_summary = {
            "dwd_order_wide": list_partition_files(dwd_path),
            "dwd_order_quarantine": list_partition_files(quarantine_path),
            "dws_seller_daily": list_partition_files(dws_path),
            "ads_order_daily": list_partition_files(ads_daily_path),
            "ads_payment_daily": list_partition_files(ads_payment_path),
        }
        stats.update(
            {
                "spark_actual": {"version": spark.version, "master": spark.sparkContext.master},
                "row_conservation": row_conservation,
                "reconciliation": reconciliation,
                "quality_summary": quality_summary,
                "schema_drift_normalization": {"order_reviews": review_stats, "product_attributes": product_stats},
                "dwd_rows_total": dwd_rows,
                "dwd_rows_by_dt": rows_by_dt,
                "rows_by_dt_in_target": {dt: rows_by_dt.get(dt, 0) for dt in target_dts},
                "tables": {
                    "dwd_order_wide": {"rows": dwd_rows, "partitions": len(rows_by_dt), "target_partitions": len(target_dts)},
                    "dwd_order_quarantine": {"rows": quarantine_rows, "partitions": len(list_partition_files(quarantine_path))},
                    "dws_seller_daily": {"rows": dws_rows, "partitions_on_disk": len(list_partition_files(dws_path))},
                    "ads_order_daily": {"rows": ads_daily_rows, "partitions_on_disk": len(list_partition_files(ads_daily_path))},
                    "ads_payment_daily": {"rows": ads_payment_rows, "partitions_on_disk": len(list_partition_files(ads_payment_path))},
                },
                "parquet_files_by_dt": {
                    "dwd_order_wide": files_summary["dwd_order_wide"],
                    "dws_seller_daily": files_summary["dws_seller_daily"],
                    "ads_order_daily": files_summary["ads_order_daily"],
                    "ads_payment_daily": files_summary["ads_payment_daily"],
                },
                "hive_tables": hive_summary,
            }
        )

        # ---------- 12. gov_etl_runs ----------
        elapsed_sec = round(time.perf_counter() - t_wall, 2)
        per_dt_duration = round(elapsed_sec / max(len(target_dts), 1), 2)
        dt_durations = {dt: per_dt_duration for dt in target_dts}
        dt_row_counts = {dt: rows_by_dt.get(dt, 0) for dt in target_dts}
        stats["etl_runs"] = {
            "stage": "ODS_TO_DWD",
            "status": "SUCCESS",
            "recorded": False,
            "rows_on_target_dts": int(sum(dt_row_counts.values())),
            "duration_sec_per_dt": per_dt_duration,
            "duration_note": "full 模式按总耗时均摊到各 dt；mode=dt 为实际耗时",
        }
        try:
            if options.record_etl_runs:
                n = record_gov_etl_runs(dt_row_counts, dt_durations, stage="ODS_TO_DWD", status="SUCCESS")
                stats["etl_runs"]["recorded"] = True
                stats["etl_runs"]["rows_inserted"] = n
        except Exception as exc:  # 元数据写入失败不回滚已落盘数仓产物，但明确记录失败
            stats["etl_runs"]["recorded"] = False
            stats["etl_runs"]["error"] = f"{type(exc).__name__}: {exc}"

        elapsed_sec = round(time.perf_counter() - t_wall, 2)
        timings["total"] = elapsed_sec
        stats["durations_sec"] = timings
        stats["wall_clock_sec"] = elapsed_sec
        write_json_atomic(layout.stats_file, stats)
        return stats
    finally:
        for df in persisted:
            try:
                df.unpersist()
            except Exception:
                pass
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T4 ODS → DWD/DWS/ADS PySpark 构建")
    parser.add_argument("--mode", choices=["full", "dt"], default="full")
    parser.add_argument("--dt", help="mode=dt 的单日分区，如 2026-12-01")
    parser.add_argument("--start-dt", help="mode=dt 窗口回补起始 dt")
    parser.add_argument("--end-dt", help="mode=dt 窗口回补结束 dt")
    parser.add_argument("--ods-root", help="ODS 根目录（默认 $ODS_ROOT 或 warehouse_hdfs/ods）")
    parser.add_argument("--hdfs-root", help="数仓根目录（默认 ODS 的上级目录）")
    parser.add_argument("--stats-file", help="统计 JSON 输出路径")
    parser.add_argument("--data-source-tag", default=DATA_SOURCE_TAG_DEFAULT)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--driver-memory", default="1536m")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--no-record-etl-runs", action="store_true", help="不写 PostgreSQL gov_etl_runs")
    parser.add_argument("--no-hive", action="store_true", help="不注册 Hive 外部表")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    options = BuildOptions(
        mode=args.mode,
        dt=args.dt,
        start_dt=args.start_dt,
        end_dt=args.end_dt,
        ods_root=args.ods_root,
        hdfs_root=args.hdfs_root,
        stats_file=args.stats_file,
        data_source_tag=args.data_source_tag,
        record_etl_runs=not args.no_record_etl_runs,
        hive=not args.no_hive,
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
    )
    stats = run_build(options)
    summary = {
        "mode": stats["mode"],
        "scope": stats["scope"],
        "tables": stats["tables"],
        "row_conservation": {
            k: (v.get("conserved", v.get("valid_pk_unique")) if isinstance(v, dict) else v)
            for k, v in stats["row_conservation"].items()
        },
        "reconciliation": {
            "dwd_total_payment_value": stats["reconciliation"]["dwd_total_payment_value"],
            "dwd_total_item_amount": stats["reconciliation"]["dwd_total_item_amount"],
            "diff_vs_baseline": stats["reconciliation"]["diff_dwd_payments_vs_baseline"],
            "all_match": stats["reconciliation"]["all_match"],
            "rollup_consistent": stats["reconciliation"]["rollup_consistent"],
        },
        "hive_tables": stats.get("hive_tables", {}),
        "etl_runs": stats.get("etl_runs", {}),
        "durations_sec": stats.get("durations_sec", {}),
        "stats_written": str(options.layout().stats_file),
    }
    print("[T4][DWD] " + json.dumps(summary, ensure_ascii=False, default=_json_default))
    return 0


if __name__ == "__main__":
    sys.exit(main())