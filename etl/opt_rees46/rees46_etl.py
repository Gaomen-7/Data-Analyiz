#!/usr/bin/env python3
"""OPT-REAL-1 — REES46 2019-Dec 真实电商事件流 ODS→DWD→DIM/DWS/ADS 清洗建模（PySpark）。

零破坏隔离（红线）：
  * 只读写 `warehouse_hdfs/_opt_rees46/`（容器 `/data/hdfs_warehouse/_opt_rees46`），不碰 P0 主线数仓与 PG 元数据表；
  * Spark `local[2]` / `driver.memory=1536m` / `maxResultSize=512m`，不启用 Hive、不触碰 Derby metastore；
  * 显式 CSV schema（不 inferSchema 多扫一遍 415MB CSV），所有落盘 Snappy Parquet。

真实脏数据清洗（严禁静默丢行，valid + quarantine == 输入总行数）：
  * `price < 0`（18 行，全部 purchase）→ 隔离至 `dwd_events_quarantine`（`quarantine_reason='NEGATIVE_PRICE'`），不计入正向 GMV；
  * `user_session` 缺失（779 行）→ 保留并打标 `session_missing=true`；
  * `brand` / `category_code` 缺失 → 归一化为 `'UNKNOWN'` 作为 `brand_key` / `category_key`，并保留 `brand_missing` / `category_missing` 标志；
  * 金额用 `decimal(12,2)` + `price_cents`（整数分）落盘，避免浮点误差。

CLI（容器内，仓库根目录 /home/src）：
  python -m etl.opt_rees46.rees46_etl \
      --input /home/src/data/external/2019-Dec.csv \
      --root /data/hdfs_warehouse/_opt_rees46 \
      --stats-file /home/src/logs/opt_rees46_etl_stats.json
"""
from __future__ import annotations

import argparse
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

from etl.opt_rees46.rees46_common import (
    ANCHORS,
    DATA_SOURCE_TAG,
    INPUT_ZIP_SHA256,
    NODE,
    QUARANTINE_REASON_NEGATIVE_PRICE,
    SOURCE_NAME,
    UNKNOWN_KEY,
    Rees46Layout,
    build_gmv_reconciliation,
    collect_warehouse_snapshot,
    public_snapshot,
    run_quality_checks,
    sha256_file,
    summarize_checks,
    write_json_atomic,
)

DEFAULT_INPUT = "/home/src/data/external/2019-Dec.csv"
DEFAULT_ROOT = "/data/hdfs_warehouse/_opt_rees46"
DEFAULT_STATS_FILE = "/home/src/logs/opt_rees46_etl_stats.json"

CSV_COLUMNS: tuple[str, ...] = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)
ODS_COLUMNS: tuple[str, ...] = CSV_COLUMNS + ("dt",)

# 内存红线：mage-etl mem_limit=4.5GiB，QPS 与并行度与 T5 压测同口径
ETL_MASTER = "local[2]"
ETL_DRIVER_MEMORY = "1536m"
ETL_MAX_RESULT_SIZE = "512m"
ETL_SHUFFLE_PARTITIONS = 16


def etl_session_config() -> dict[str, str]:
    """ETL 用 Spark 配置（纯 Python，可单测）：不开 Hive/Derby，不启用 Spark UI。"""
    return {
        "spark.master": ETL_MASTER,
        "spark.driver.memory": ETL_DRIVER_MEMORY,
        "spark.driver.maxResultSize": ETL_MAX_RESULT_SIZE,
        "spark.sql.shuffle.partitions": str(ETL_SHUFFLE_PARTITIONS),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.parquet.compression.codec": "snappy",
        "spark.sql.sources.partitionOverwriteMode": "static",
        "spark.ui.enabled": "false",
    }


def build_etl_session(app_name: str = "opt-rees46-etl"):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    for key, value in etl_session_config().items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ---------------------------------------------------------------------------
# 清洗转换（Spark DataFrame → DataFrame；纯函数便于容器内小夹具单测）
# ---------------------------------------------------------------------------
def build_ods(spark, input_path: str | Path):
    """读 CSV（显式 schema）→ 类型化 + 空串归一化 null + 从 UTC event_time 切出 `dt`。"""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("event_time", T.StringType()),
            T.StructField("event_type", T.StringType()),
            T.StructField("product_id", T.LongType()),
            T.StructField("category_id", T.LongType()),
            T.StructField("category_code", T.StringType()),
            T.StructField("brand", T.StringType()),
            T.StructField("price", T.StringType()),  # 先读字符串再 cast decimal，保证金额精确
            T.StructField("user_id", T.LongType()),
            T.StructField("user_session", T.StringType()),
        ]
    )
    raw = (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .option("multiLine", False)
        .option("escape", '"')
        .schema(schema)
        .csv(str(input_path))
    )
    return raw.select(
        F.col("event_time"),
        F.col("event_type"),
        F.col("product_id"),
        F.col("category_id"),
        F.nullif(F.trim(F.col("category_code")), F.lit("")).alias("category_code"),
        F.nullif(F.trim(F.col("brand")), F.lit("")).alias("brand"),
        F.nullif(F.trim(F.col("price")), F.lit("")).cast(T.DecimalType(12, 2)).alias("price"),
        F.col("user_id"),
        F.nullif(F.trim(F.col("user_session")), F.lit("")).alias("user_session"),
        F.substring(F.col("event_time"), 1, 10).alias("dt"),
    )


def split_dwd(ods):
    """ODS → (valid_dwd, quarantine)。

    互补过滤保证行数守恒：`price >= 0` 进有效表；`price < 0`（NEGATIVE_PRICE）或 price 为空（INVALID_PRICE）
    进隔离表，绝不静默丢行。
    """
    from pyspark.sql import functions as F

    price = F.col("price")
    quarantine_condition = price.isNull() | (price < F.lit(0))
    quarantine = ods.filter(quarantine_condition).select(
        *[F.col(c) for c in ODS_COLUMNS],
        F.when(price < F.lit(0), F.lit(QUARANTINE_REASON_NEGATIVE_PRICE))
        .otherwise(F.lit("INVALID_PRICE"))
        .alias("quarantine_reason"),
    )
    valid = ods.filter(price >= F.lit(0)).select(
        F.col("event_time"),
        F.col("event_type"),
        F.col("product_id"),
        F.col("category_id"),
        F.col("category_code"),
        F.coalesce(F.col("category_code"), F.lit(UNKNOWN_KEY)).alias("category_key"),
        F.col("category_code").isNull().alias("category_missing"),
        F.col("brand"),
        F.coalesce(F.col("brand"), F.lit(UNKNOWN_KEY)).alias("brand_key"),
        F.col("brand").isNull().alias("brand_missing"),
        F.col("user_id"),
        F.col("user_session"),
        F.col("user_session").isNull().alias("session_missing"),
        price.alias("price"),
        (price * F.lit(100)).cast("bigint").alias("price_cents"),
        F.col("dt"),
    )
    return valid, quarantine


def build_dws_brand_daily(dwd):
    """DWD → `dws_rees46_brand_daily`（dt × brand_key 日级品牌汇总，全部可加指标）。"""
    from pyspark.sql import functions as F

    def _cnt(event: str):
        return F.sum(F.when(F.col("event_type") == F.lit(event), F.lit(1)).otherwise(F.lit(0))).cast("long")

    dws = dwd.groupBy("dt", "brand_key").agg(
        F.count(F.lit(1)).cast("long").alias("total_events"),
        _cnt("view").alias("view_cnt"),
        _cnt("cart").alias("cart_cnt"),
        _cnt("remove_from_cart").alias("remove_from_cart_cnt"),
        _cnt("purchase").alias("purchase_cnt"),
        F.sum(F.when(F.col("event_type") == F.lit("purchase"), F.col("price")).otherwise(F.lit(0).cast("decimal(12,2)")))
        .cast("decimal(18,2)")
        .alias("purchase_gmv"),
        F.sum(F.when(F.col("price") == F.lit(0), F.lit(1)).otherwise(F.lit(0))).cast("long").alias("zero_price_events"),
    )
    return dws.withColumn("brand_missing", F.col("brand_key") == F.lit(UNKNOWN_KEY)).select(
        "dt",
        "brand_key",
        "brand_missing",
        "total_events",
        "view_cnt",
        "cart_cnt",
        "remove_from_cart_cnt",
        "purchase_cnt",
        "purchase_gmv",
        "zero_price_events",
    )


def build_dim_brand(dwd):
    """DWD → `dim_brand`（每品牌 1 行：是否 UNKNOWN、覆盖品类数、首末出现日期）。"""
    from pyspark.sql import functions as F

    return (
        dwd.groupBy("brand_key")
        .agg(
            F.countDistinct("category_key").cast("long").alias("category_cnt"),
            F.min("dt").alias("first_seen_dt"),
            F.max("dt").alias("last_seen_dt"),
        )
        .withColumn("is_unknown", F.col("brand_key") == F.lit(UNKNOWN_KEY))
        .select("brand_key", "is_unknown", "category_cnt", "first_seen_dt", "last_seen_dt")
    )


def build_ads_daily_funnel(dws, quarantine):
    """DWS + 隔离表 → `ads_rees46_daily_funnel`（31 行：每日漏斗计数、转化率、正向 GMV、隔离行数）。"""
    from pyspark.sql import functions as F

    quar_by_dt = quarantine.groupBy("dt").agg(
        F.count(F.lit(1)).cast("long").alias("quarantined_negative_price_rows")
    )
    daily = dws.groupBy("dt").agg(
        F.sum("total_events").cast("long").alias("valid_events"),
        F.sum("view_cnt").cast("long").alias("view_cnt"),
        F.sum("cart_cnt").cast("long").alias("cart_cnt"),
        F.sum("remove_from_cart_cnt").cast("long").alias("remove_from_cart_cnt"),
        F.sum("purchase_cnt").cast("long").alias("purchase_cnt"),
        F.sum("purchase_gmv").cast("decimal(18,2)").alias("positive_purchase_gmv"),
        F.sum("zero_price_events").cast("long").alias("zero_price_events"),
    )
    joined = daily.join(quar_by_dt, "dt", "left_outer").fillna({"quarantined_negative_price_rows": 0})

    def _rate(num: str, den: str):
        return F.when(F.col(den) > 0, F.round(F.col(num) / F.col(den), 6)).otherwise(F.lit(None).cast("double"))

    return joined.select(
        F.col("dt"),
        (F.col("valid_events") + F.col("quarantined_negative_price_rows")).cast("long").alias("raw_events"),
        "valid_events",
        "view_cnt",
        "cart_cnt",
        "remove_from_cart_cnt",
        "purchase_cnt",
        "positive_purchase_gmv",
        "zero_price_events",
        "quarantined_negative_price_rows",
        _rate("cart_cnt", "view_cnt").alias("view_to_cart_rate"),
        _rate("purchase_cnt", "cart_cnt").alias("cart_to_purchase_rate"),
        _rate("purchase_cnt", "view_cnt").alias("view_to_purchase_rate"),
    )


# ---------------------------------------------------------------------------
# 管道执行与证据
# ---------------------------------------------------------------------------
def _write_partitioned(df, path: Path) -> None:
    """按 dt 分区写 Snappy Parquet；先 `repartition("dt")` 保证每个 dt 落 1 个文件（31 个小文件而非数百个）。"""
    df.repartition("dt").write.mode("overwrite").partitionBy("dt").option("compression", "snappy").parquet(str(path))


def _write_single(df, path: Path) -> None:
    df.coalesce(1).write.mode("overwrite").option("compression", "snappy").parquet(str(path))


def _table_file_stats(path: Path) -> dict[str, Any]:
    files = list(path.rglob("*.parquet"))
    dirs = sorted(p.name for p in path.glob("dt=*"))
    return {
        "path": str(path),
        "parquet_files": len(files),
        "size_bytes": sum(f.stat().st_size for f in files),
        "partitions": len(dirs),
        "partition_names": dirs if dirs else None,
    }


def run_pipeline(spark, input_path: str | Path, layout: Rees46Layout) -> dict[str, float]:
    """执行 ODS → DWD → DIM/DWS → ADS 全链路落盘，返回各阶段耗时（秒）。"""
    timings: dict[str, float] = {}
    from pyspark.sql import functions as F

    def _read(path: Path):
        # Spark 会把 dt=2019-12-01 目录自动推断成 date 类型，这里统一 cast 回 string，保证与 pyarrow 扫描口径一致
        return spark.read.parquet(str(path)).withColumn("dt", F.col("dt").cast("string"))

    t_all = time.perf_counter()

    t0 = time.perf_counter()
    ods = build_ods(spark, input_path)
    _write_partitioned(ods, layout.ods_events)
    timings["ods_write_sec"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    ods_df = _read(layout.ods_events)
    valid, quarantine = split_dwd(ods_df)
    _write_partitioned(valid, layout.dwd_events)
    _write_partitioned(quarantine, layout.dwd_quarantine)
    timings["dwd_split_write_sec"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    dwd = _read(layout.dwd_events)
    _write_single(build_dim_brand(dwd), layout.dim_brand)
    timings["dim_build_write_sec"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    _write_partitioned(build_dws_brand_daily(dwd), layout.dws_brand_daily)
    timings["dws_build_write_sec"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    dws_df = _read(layout.dws_brand_daily)
    quarantine_df = _read(layout.dwd_quarantine)
    _write_single(build_ads_daily_funnel(dws_df, quarantine_df).orderBy("dt"), layout.ads_daily_funnel)
    timings["ads_build_write_sec"] = round(time.perf_counter() - t0, 3)

    timings["pipeline_total_sec"] = round(time.perf_counter() - t_all, 3)
    return timings


def build_etl_stats(
    *,
    input_path: Path,
    input_sha256: str,
    layout: Rees46Layout,
    timings: dict[str, float],
    spark_config: dict[str, str],
    spark_version: str,
) -> dict[str, Any]:
    snapshot = collect_warehouse_snapshot(layout)
    checks = run_quality_checks(snapshot, anchors=ANCHORS)
    check_summary = summarize_checks(checks)
    ods_rows = snapshot["ods"]["rows"]
    dwd_rows = snapshot["dwd"]["rows"]
    quar_rows = snapshot["quarantine"]["rows"]
    recon = build_gmv_reconciliation(snapshot, anchors=ANCHORS)
    conservation_passed = (dwd_rows + quar_rows == ods_rows) and (ods_rows == ANCHORS["input_rows"])
    tables = {name: _table_file_stats(path) for name, path in layout.table_map().items()}
    table_rows = {
        "ods_rees46_events": ods_rows,
        "dwd_events": dwd_rows,
        "dwd_events_quarantine": quar_rows,
        "dim_brand": snapshot["dim"]["rows"],
        "dws_rees46_brand_daily": snapshot["dws"]["rows"],
        "ads_rees46_daily_funnel": snapshot["ads"]["rows"],
    }
    for name, rows in table_rows.items():
        tables[name]["rows"] = rows
    return {
        "task": "OPT-REAL-1",
        "stage": "REES46_ETL",
        "node": NODE,
        "title": "OPT-REAL-1 REES46 2019-Dec 真实电商事件流（3,533,286 行）ODS→DWD→DWS/ADS 清洗建模",
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "data_source_tag": DATA_SOURCE_TAG,
        "data_source": SOURCE_NAME,
        "isolation_note": "独立目录 warehouse_hdfs/_opt_rees46/；不触碰 P0 主线 warehouse_hdfs/{ods,dwd,dws,ads} 与 PG 元数据表；不新增/重建容器",
        "source_file": {
            "path": str(input_path),
            "size_bytes": input_path.stat().st_size,
            "sha256": input_sha256,
            "zip_sha256_reference": INPUT_ZIP_SHA256,
        },
        "warehouse_root": str(layout.root),
        "spark_config": spark_config,
        "spark_version": spark_version,
        "timings_sec": timings,
        "tables": tables,
        "conservation": {
            "ods_rows": ods_rows,
            "dwd_valid_rows": dwd_rows,
            "quarantine_rows": quar_rows,
            "valid_plus_quarantine": dwd_rows + quar_rows,
            "equation": f"{dwd_rows:,} + {quar_rows:,} = {dwd_rows + quar_rows:,}",
            "expected_ods_rows": ANCHORS["input_rows"],
            "passed": conservation_passed,
        },
        "gmv_reconciliation": recon,
        "metrics": public_snapshot(snapshot),
        "quality_checks": check_summary,
        "failed_checks": [c for c in checks if not c["passed"]],
        "passed": bool(conservation_passed and recon["zero_diff"] and check_summary["passed"]),
        "errors": [],
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="OPT-REAL-1 REES46 2019-Dec 真实事件流 ODS→DWD→DWS/ADS 清洗建模")
    parser.add_argument("--input", default=os.getenv("OPT_REES46_INPUT", DEFAULT_INPUT), help="2019-Dec.csv 路径")
    parser.add_argument("--root", default=os.getenv("OPT_REES46_ROOT", DEFAULT_ROOT), help="独立数仓根目录")
    parser.add_argument("--stats-file", default=os.getenv("OPT_REES46_ETL_STATS", DEFAULT_STATS_FILE), help="ETL 证据 JSON")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    input_path = Path(args.input)
    layout = Rees46Layout.from_root(args.root)
    stats_file = Path(args.stats_file)
    if not input_path.is_file():
        raise SystemExit(f"[OPT-REAL-1] 输入文件不存在: {input_path}")

    t0 = time.perf_counter()
    t_hash = time.perf_counter()
    input_sha256 = sha256_file(input_path)
    sha256_sec = round(time.perf_counter() - t_hash, 3)
    spark = build_etl_session()
    try:
        spark_version = spark.version
        effective_conf = {k: v for k, v in spark.sparkContext.getConf().getAll() if k in etl_session_config()}
        timings = run_pipeline(spark, input_path, layout)
    finally:
        spark.stop()
    timings["input_sha256_sec"] = sha256_sec
    timings["etl_process_total_sec"] = round(time.perf_counter() - t0, 3)

    stats = build_etl_stats(
        input_path=input_path,
        input_sha256=input_sha256,
        layout=layout,
        timings=timings,
        spark_config=effective_conf,
        spark_version=spark_version,
    )
    write_json_atomic(stats_file, stats)
    c = stats["conservation"]
    g = stats["gmv_reconciliation"]
    q = stats["quality_checks"]
    print(
        f"[OPT-REAL-1 ETL] rows: ods={c['ods_rows']:,} valid={c['dwd_valid_rows']:,} quarantine={c['quarantine_rows']:,} "
        f"| gmv={g['layers']['dwd_purchase_gmv']} zero_diff={g['zero_diff']} | checks {q['passed_count']}/{q['total']} "
        f"| passed={stats['passed']} | total={timings['pipeline_total_sec']}s"
    )
    if stats["failed_checks"]:
        for item in stats["failed_checks"]:
            print(f"  FAILED {item['id']}: expected={item['expected']!r} actual={item['actual']!r}")
    return 0 if stats["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())