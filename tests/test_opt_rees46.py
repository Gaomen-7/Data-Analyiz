"""OPT-REAL-1 单元测试：REES46 2019-Dec 真实事件流清洗规则、负价隔离、质量门禁与 Salting 等价性。

两层：
  1) 纯 Python / pyarrow 层（宿主机、ai-rca、mage-etl 均可跑）：用 8 行小型合成夹具构造 Parquet，
     验证质量门禁的行数守恒 / 负价隔离 / 脏数据标志 / GMV 对账 / 逐品牌等价性比较逻辑；
  2) PySpark 层（容器内跑，宿主机无 pyspark 自动 skip）：小型合成 CSV 走完整 ODS→DWD→DIM/DWS/ADS 管道，
     以及 Baseline vs Optimized 两阶段 Salting 逐品牌 100% 数值等价。
不依赖 396MB 的 `data/external/2019-Dec.csv`。
"""
from __future__ import annotations

import csv
import json
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl.opt_rees46 import rees46_common as common
from etl.opt_rees46 import rees46_etl as etl
from etl.opt_rees46 import rees46_skew_benchmark as bench
from etl.opt_rees46 import verify_opt_rees46 as verify

DEC12 = pa.decimal128(12, 2)
DEC18 = pa.decimal128(18, 2)

RAW_HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
# 8 行原始事件（与 Spark 测试的 CSV 夹具同源）：
#   day1: view/cart/remove/purchase(0.00)/purchase(12.34)   day2: view/purchase(-9.99 负价)/purchase(20.00)
#   缺失：brand 3 行、category_code 4 行、user_session 2 行；负价 1 行（全在 purchase）；0 价 1 行
RAW_ROWS: list[tuple] = [
    ("2019-12-01 00:00:00 UTC", "view", 1001, 1487580005268456287, "cat.a", "brandA", "10.00", 11, "s1"),
    ("2019-12-01 01:00:00 UTC", "cart", 1001, 1487580005268456287, "", "brandA", "10.00", 11, "s1"),
    ("2019-12-01 02:00:00 UTC", "remove_from_cart", 1002, 1487580005268456288, "cat.b", "", "10.00", 12, ""),
    ("2019-12-01 03:00:00 UTC", "purchase", 1001, 1487580005268456287, "cat.a", "brandA", "0.00", 13, "s2"),
    ("2019-12-01 04:00:00 UTC", "purchase", 1003, 1487580005268456287, "cat.b", "brandB", "12.34", 14, "s3"),
    ("2019-12-02 05:00:00 UTC", "view", 1004, 1487580005268456289, "", "", "5.50", 15, "s4"),
    ("2019-12-02 06:00:00 UTC", "purchase", 1004, 1487580005268456289, "", "", "-9.99", 15, "s4"),
    ("2019-12-02 07:00:00 UTC", "purchase", 1002, 1487580005268456287, "", "brandB", "20.00", 16, ""),
]

TINY_ANCHORS: dict = {
    "input_rows": 8,
    "days": 2,
    "first_dt": "2019-12-01",
    "last_dt": "2019-12-02",
    "event_counts": {"view": 2, "cart": 1, "remove_from_cart": 1, "purchase": 4},
    "dirty": {"brand_missing": 3, "category_missing": 4, "session_missing": 2, "negative_price": 1, "zero_price": 1},
    "negative_price_events": {"purchase": 1},
    "valid_rows": 7,
    "quarantine_rows": 1,
    "valid_event_counts": {"view": 2, "cart": 1, "remove_from_cart": 1, "purchase": 3},
    "brand_keys": 3,  # brandA / brandB / UNKNOWN
    "positive_purchase_gmv_cents": 3234,  # 0.00 + 12.34 + 20.00
}
TINY_BENCH_ANCHORS: dict = {
    "brand_cnt": 3,
    "total_events": 7,
    "view_cnt": 2,
    "cart_cnt": 1,
    "remove_from_cart_cnt": 1,
    "purchase_cnt": 3,
    "purchase_gmv_cents": 3234,
}

ODS_SCHEMA = pa.schema(
    [
        ("event_time", pa.string()),
        ("event_type", pa.string()),
        ("product_id", pa.int64()),
        ("category_id", pa.int64()),
        ("category_code", pa.string()),
        ("brand", pa.string()),
        ("price", DEC12),
        ("user_id", pa.int64()),
        ("user_session", pa.string()),
        ("dt", pa.string()),
    ]
)
DWD_SCHEMA = pa.schema(
    [
        ("event_time", pa.string()),
        ("event_type", pa.string()),
        ("product_id", pa.int64()),
        ("category_id", pa.int64()),
        ("category_code", pa.string()),
        ("category_key", pa.string()),
        ("category_missing", pa.bool_()),
        ("brand", pa.string()),
        ("brand_key", pa.string()),
        ("brand_missing", pa.bool_()),
        ("user_session", pa.string()),
        ("session_missing", pa.bool_()),
        ("price", DEC12),
        ("price_cents", pa.int64()),
        ("dt", pa.string()),
    ]
)
QUARANTINE_SCHEMA = pa.schema(list(ODS_SCHEMA) + [("quarantine_reason", pa.string())])
DIM_SCHEMA = pa.schema(
    [
        ("brand_key", pa.string()),
        ("is_unknown", pa.bool_()),
        ("category_cnt", pa.int64()),
        ("first_seen_dt", pa.string()),
        ("last_seen_dt", pa.string()),
    ]
)
DWS_SCHEMA = pa.schema(
    [
        ("dt", pa.string()),
        ("brand_key", pa.string()),
        ("brand_missing", pa.bool_()),
        ("total_events", pa.int64()),
        ("view_cnt", pa.int64()),
        ("cart_cnt", pa.int64()),
        ("remove_from_cart_cnt", pa.int64()),
        ("purchase_cnt", pa.int64()),
        ("purchase_gmv", DEC18),
        ("zero_price_events", pa.int64()),
    ]
)
ADS_SCHEMA = pa.schema(
    [
        ("dt", pa.string()),
        ("raw_events", pa.int64()),
        ("valid_events", pa.int64()),
        ("view_cnt", pa.int64()),
        ("cart_cnt", pa.int64()),
        ("remove_from_cart_cnt", pa.int64()),
        ("purchase_cnt", pa.int64()),
        ("positive_purchase_gmv", DEC18),
        ("zero_price_events", pa.int64()),
        ("quarantined_negative_price_rows", pa.int64()),
        ("view_to_cart_rate", pa.float64()),
        ("cart_to_purchase_rate", pa.float64()),
        ("view_to_purchase_rate", pa.float64()),
    ]
)


# ---------------------------------------------------------------------------
# 小型合成夹具（纯 Python 参考实现，模拟 Spark 清洗口径）
# ---------------------------------------------------------------------------
def _blank(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    return value or None


def _write_hive(table: pa.Table, path: Path, partition_col: str | None = "dt") -> None:
    if partition_col is None:
        path.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, path / "part-00000.parquet", compression="snappy")
        return
    values = table.column(partition_col).to_pylist()
    for dt in sorted(set(values)):
        sub = table.filter(pa.array([v == dt for v in values])).drop([partition_col])
        target = path / f"{partition_col}={dt}"
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(sub, target / "part-00000.parquet", compression="snappy")


def build_parquet_fixture(root: Path) -> common.Rees46Layout:
    layout = common.Rees46Layout.from_root(root)
    ods_rows, dwd_rows, quarantine_rows = [], [], []
    for event_time, event_type, product_id, category_id, code, brand, price, user_id, session in RAW_ROWS:
        code, brand, session = _blank(code), _blank(brand), _blank(session)
        price_dec = Decimal(price)
        ods_rows.append(
            {
                "event_time": event_time, "event_type": event_type, "product_id": product_id, "category_id": category_id,
                "category_code": code, "brand": brand, "price": price_dec, "user_id": user_id, "user_session": session,
                "dt": event_time[:10],
            }
        )
        if price_dec < 0:
            quarantine_rows.append({**ods_rows[-1], "quarantine_reason": common.QUARANTINE_REASON_NEGATIVE_PRICE})
            continue
        dwd_rows.append(
            {
                "event_time": event_time, "event_type": event_type, "product_id": product_id, "category_id": category_id,
                "category_code": code, "category_key": code or common.UNKNOWN_KEY, "category_missing": code is None,
                "brand": brand, "brand_key": brand or common.UNKNOWN_KEY, "brand_missing": brand is None,
                "user_session": session, "session_missing": session is None,
                "price": price_dec, "price_cents": int(price_dec * 100), "dt": event_time[:10],
            }
        )
    _write_hive(pa.Table.from_pylist(ods_rows, schema=ODS_SCHEMA), layout.ods_events)
    _write_hive(pa.Table.from_pylist(dwd_rows, schema=DWD_SCHEMA), layout.dwd_events)
    _write_hive(pa.Table.from_pylist(quarantine_rows, schema=QUARANTINE_SCHEMA), layout.dwd_quarantine)

    dws_rows: list[dict] = []
    brands = sorted({r["brand_key"] for r in dwd_rows})
    for brand_key in brands:
        rows = [r for r in dwd_rows if r["brand_key"] == brand_key]
        dws_rows.append(
            {
                "brand_key": brand_key,
                "category_cnt": len({r["category_key"] for r in rows}),
                "first_seen_dt": min(r["dt"] for r in rows),
                "last_seen_dt": max(r["dt"] for r in rows),
            }
        )
    dim_rows = [
        {"brand_key": d["brand_key"], "is_unknown": d["brand_key"] == common.UNKNOWN_KEY, **{k: d[k] for k in ("category_cnt", "first_seen_dt", "last_seen_dt")}}
        for d in dws_rows
    ]
    _write_hive(pa.Table.from_pylist(dim_rows, schema=DIM_SCHEMA), layout.dim_brand, partition_col=None)

    daily_rows: list[dict] = []
    for dt in sorted({r["dt"] for r in dwd_rows}):
        for brand_key in brands:
            rows = [r for r in dwd_rows if r["dt"] == dt and r["brand_key"] == brand_key]
            if not rows:
                continue
            daily_rows.append(
                {
                    "dt": dt, "brand_key": brand_key, "brand_missing": brand_key == common.UNKNOWN_KEY,
                    "total_events": len(rows),
                    "view_cnt": sum(1 for r in rows if r["event_type"] == "view"),
                    "cart_cnt": sum(1 for r in rows if r["event_type"] == "cart"),
                    "remove_from_cart_cnt": sum(1 for r in rows if r["event_type"] == "remove_from_cart"),
                    "purchase_cnt": sum(1 for r in rows if r["event_type"] == "purchase"),
                    "purchase_gmv": sum((r["price"] for r in rows if r["event_type"] == "purchase"), Decimal("0.00")),
                    "zero_price_events": sum(1 for r in rows if r["price"] == 0),
                }
            )
    _write_hive(pa.Table.from_pylist(daily_rows, schema=DWS_SCHEMA), layout.dws_brand_daily)

    ads_rows = []
    for dt in sorted({r["dt"] for r in dwd_rows}):
        valid = [r for r in dwd_rows if r["dt"] == dt]
        quar = [r for r in quarantine_rows if r["dt"] == dt]
        view = sum(1 for r in valid if r["event_type"] == "view")
        cart = sum(1 for r in valid if r["event_type"] == "cart")
        purchase = sum(1 for r in valid if r["event_type"] == "purchase")
        ads_rows.append(
            {
                "dt": dt, "raw_events": len(valid) + len(quar), "valid_events": len(valid), "view_cnt": view,
                "cart_cnt": cart,
                "remove_from_cart_cnt": sum(1 for r in valid if r["event_type"] == "remove_from_cart"),
                "purchase_cnt": purchase,
                "positive_purchase_gmv": sum((r["price"] for r in valid if r["event_type"] == "purchase"), Decimal("0.00")),
                "zero_price_events": sum(1 for r in valid if r["price"] == 0),
                "quarantined_negative_price_rows": len(quar),
                "view_to_cart_rate": round(cart / view, 6) if view else None,
                "cart_to_purchase_rate": round(purchase / cart, 6) if cart else None,
                "view_to_purchase_rate": round(purchase / view, 6) if view else None,
            }
        )
    _write_hive(pa.Table.from_pylist(ads_rows, schema=ADS_SCHEMA), layout.ads_daily_funnel, partition_col=None)
    return layout


# ---------------------------------------------------------------------------
# 1) 纯 Python 层测试
# ---------------------------------------------------------------------------
def test_decimal_cents_and_format():
    assert common.decimal_to_cents(Decimal("1078164.53")) == 107816453
    assert common.decimal_to_cents("12.34") == 1234
    assert common.decimal_to_cents(None) == 0
    assert common.format_cents(107816453) == "1078164.53"
    assert common.format_cents(-53968) == "-539.68"
    with pytest.raises(ValueError):
        common.decimal_to_cents(Decimal("1.005"))


def test_expected_days_anchor_is_31_continuous_days():
    days = common.expected_days()
    assert len(days) == 31
    assert days[0] == "2019-12-01" and days[-1] == "2019-12-31"
    assert len(set(days)) == 31


def test_session_config_redlines():
    cfg = etl.etl_session_config()
    assert cfg["spark.master"] == "local[2]"
    assert cfg["spark.driver.memory"] == "1536m"
    assert cfg["spark.driver.maxResultSize"] == "512m"
    assert cfg["spark.ui.enabled"] == "false"
    assert "enableHiveSupport" not in json.dumps(cfg)


def test_quality_gate_passes_on_synthetic_fixture(tmp_path):
    layout = build_parquet_fixture(tmp_path / "wh")
    report = verify.build_quality_report(layout, anchors=TINY_ANCHORS)
    failed = [c["id"] for c in report["checks"] if not c["passed"]]
    assert failed == [], f"unexpected failed checks: {failed}"
    assert report["passed"] is True
    assert report["summary"]["total"] >= 40
    # 行数守恒与 GMV 对账
    m = report["metrics_summary"]
    assert m["ods_rows"] == 8 and m["dwd_valid_rows"] == 7 and m["quarantine_rows"] == 1
    assert m["dwd_event_counts"] == {"view": 2, "cart": 1, "remove_from_cart": 1, "purchase": 3}
    assert m["brand_keys"] == 3
    assert m["dirty"]["ods_brand_missing"] == 3 and m["dirty"]["dwd_brand_missing_flag"] == 2
    assert m["dirty"]["ods_category_missing"] == 4 and m["dirty"]["dwd_category_missing_flag"] == 3
    assert m["dirty"]["ods_session_missing"] == 2 and m["dirty"]["dwd_session_missing_flag"] == 2
    recon = report["gmv_reconciliation"]
    assert recon["zero_diff"] is True
    assert recon["layers"]["dwd_purchase_gmv"] == "32.34"
    assert recon["max_abs_diff_cents"] == 0
    # 负价隔离
    quar = report["metrics"]["quarantine"]
    assert quar["reason_counts"] == {"NEGATIVE_PRICE": 1}
    assert report["metrics"]["dwd"]["price_negative"] == 0


def test_quality_gate_detects_gmv_tamper_and_row_loss(tmp_path):
    layout = build_parquet_fixture(tmp_path / "wh")
    # 篡改 ADS GMV：32.34 -> 30.00
    ads_dir = layout.ads_daily_funnel
    table = pq.read_table(ads_dir / "part-00000.parquet")
    gmv = table.column("positive_purchase_gmv").to_pylist()
    tampered = pa.Table.from_pylist(
        [{**row, "positive_purchase_gmv": Decimal("30.00") if row["dt"] == "2019-12-01" and row["positive_purchase_gmv"] == Decimal("12.34") else row["positive_purchase_gmv"]} for row in table.to_pylist()],
        schema=ADS_SCHEMA,
    )
    pq.write_table(tampered, ads_dir / "part-00000.parquet")
    report = verify.build_quality_report(layout, anchors=TINY_ANCHORS)
    failed = {c["id"] for c in report["checks"] if not c["passed"]}
    assert {"gmv_ads_daily_funnel", "gmv_layers_diff_zero"} <= failed
    assert report["passed"] is False and report["errors"]

    # 删除 DWD 一行 → 行数守恒失败
    layout2 = build_parquet_fixture(tmp_path / "wh2")
    dwd_dir = layout2.dwd_events / "dt=2019-12-02"
    dwd_table = pq.read_table(dwd_dir / "part-00000.parquet")
    pq.write_table(dwd_table.slice(0, dwd_table.num_rows - 1), dwd_dir / "part-00000.parquet")
    report2 = verify.build_quality_report(layout2, anchors=TINY_ANCHORS)
    failed2 = {c["id"] for c in report2["checks"] if not c["passed"]}
    assert {"row_conservation", "valid_rows"} <= failed2
    assert report2["passed"] is False


def _brand_rows(**overrides):
    rows = {
        "UNKNOWN": {"brand_key": "UNKNOWN", "is_unknown": True, "category_cnt": 2, "total_events": 2, "view_cnt": 1, "cart_cnt": 0, "remove_from_cart_cnt": 1, "purchase_cnt": 0, "purchase_gmv_cents": 0},
        "brandA": {"brand_key": "brandA", "is_unknown": False, "category_cnt": 1, "total_events": 3, "view_cnt": 1, "cart_cnt": 1, "remove_from_cart_cnt": 0, "purchase_cnt": 1, "purchase_gmv_cents": 0},
        "brandB": {"brand_key": "brandB", "is_unknown": False, "category_cnt": 2, "total_events": 2, "view_cnt": 0, "cart_cnt": 0, "remove_from_cart_cnt": 0, "purchase_cnt": 2, "purchase_gmv_cents": 3234},
    }
    for key, patch in overrides.items():
        rows[key] = {**rows[key], **patch}
    return list(rows.values())


def test_compare_brand_summaries_exact_match_and_mismatch():
    rows = _brand_rows()
    cmp_ = bench.compare_brand_summaries(rows, list(reversed(rows)))  # 行顺序不同不应影响结果
    assert cmp_["exact_match"] is True and cmp_["diff_zero"] is True
    assert cmp_["rows_compared"] == 3 and cmp_["mismatched_rows"] == 0
    assert cmp_["totals_baseline"]["total_events"] == 7
    assert cmp_["totals_baseline"]["purchase_gmv"] == "32.34"

    tampered = _brand_rows(brandB={"purchase_gmv_cents": 3233})
    bad = bench.compare_brand_summaries(rows, tampered)
    assert bad["exact_match"] is False and bad["diff_zero"] is False
    assert bad["field_mismatches"]["purchase_gmv_cents"] == 1
    assert bad["mismatched_rows"] == 1
    assert bad["diff"]["purchase_gmv"] == "0.01"


def test_brand_anchor_check():
    totals = bench.brand_totals_cents(_brand_rows())
    assert bench.check_brand_anchors(totals, TINY_BENCH_ANCHORS)["passed"] is True
    totals["total_events"] += 1
    res = bench.check_brand_anchors(totals, TINY_BENCH_ANCHORS)
    assert res["passed"] is False and res["failed_metrics"] == ["total_events"]


def test_layout_table_names():
    layout = common.Rees46Layout.from_root("/tmp/wh")
    names = {k: v.name for k, v in layout.table_map().items()}
    assert names == {
        "ods_rees46_events": "ods_rees46_events",
        "dwd_events": "dwd_events",
        "dwd_events_quarantine": "dwd_events_quarantine",
        "dim_brand": "dim_brand",
        "dws_rees46_brand_daily": "dws_rees46_brand_daily",
        "ads_rees46_daily_funnel": "ads_rees46_daily_funnel",
    }


# ---------------------------------------------------------------------------
# 2) PySpark 层测试（容器内执行；宿主机无 pyspark 自动 skip）
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark_session(tmp_path_factory):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    state = tmp_path_factory.mktemp("opt_rees46_spark_state")
    session = (
        SparkSession.builder.appName("opt-rees46-unit-test")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(state / "spark-warehouse"))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def spark_pipeline_root(spark_session, tmp_path_factory):
    base = tmp_path_factory.mktemp("opt_rees46_pipeline")
    csv_path = base / "2019-Dec-tiny.csv"
    with open(csv_path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(RAW_HEADER.split(","))
        writer.writerows(RAW_ROWS)
    layout = common.Rees46Layout.from_root(base / "wh")
    etl.run_pipeline(spark_session, csv_path, layout)
    return layout


def test_spark_etl_cleaning_rules_and_gate(spark_pipeline_root):
    """小型合成 CSV 走完整 Spark 管道：清洗规则 / 负价隔离 / 行数守恒 / GMV 对账全部对齐。"""
    layout = spark_pipeline_root
    snapshot = common.collect_warehouse_snapshot(layout)
    checks = common.run_quality_checks(snapshot, anchors=TINY_ANCHORS)
    failed = [c["id"] for c in checks if not c["passed"]]
    assert failed == [], f"unexpected failed checks: {failed}"

    ods, dwd, quar = snapshot["ods"], snapshot["dwd"], snapshot["quarantine"]
    assert ods["rows"] == 8 and dwd["rows"] == 7 and quar["rows"] == 1
    assert dwd["rows"] + quar["rows"] == ods["rows"]
    assert quar["reason_counts"] == {"NEGATIVE_PRICE": 1}
    assert quar["event_counts"]["purchase"] == 1 and quar["price_negative"] == 1
    assert dwd["price_negative"] == 0

    # 脏数据标志：brand 缺失归一化 UNKNOWN 并保留标志；session 缺失保留行；category 缺失归一化
    assert dwd["brand_missing"] == 2 and dwd["brand_key_counts"][common.UNKNOWN_KEY] == 2
    assert dwd["category_missing"] == 3 and dwd["session_missing"] == 2
    assert dwd["brand_keys_count"] == 3  # brandA / brandB / UNKNOWN

    # 金额精确（整数分），负价不计入正向 GMV
    assert dwd["purchase_positive_gmv_cents"] == 3234
    assert dwd["price_cents_purchase_sum"] == 3234
    assert snapshot["dws"]["purchase_gmv_cents"] == 3234
    assert snapshot["ads"]["positive_purchase_gmv_cents"] == 3234
    assert snapshot["dws"]["rows"] == 5 and snapshot["ads"]["rows"] == 2
    assert snapshot["dim"]["rows"] == 3
    reports = verify.build_quality_report(layout, anchors=TINY_ANCHORS)
    assert reports["passed"] is True


def test_spark_salted_brand_aggregate_equivalence(spark_session, spark_pipeline_root, tmp_path):
    """Baseline（SortMerge Join + 单相聚合）vs Optimized（Broadcast + 两阶段 Salting）逐品牌 100% 等价。"""
    layout = spark_pipeline_root
    events, dim = bench.load_benchmark_inputs(spark_session, layout)
    base_df = bench.build_brand_aggregate(events, dim, "baseline", salt_buckets=4)
    opt_df = bench.build_brand_aggregate(events, dim, "optimized", salt_buckets=4)

    base_dir, opt_dir = tmp_path / "baseline", tmp_path / "optimized"
    base_df.write.mode("overwrite").parquet(str(base_dir))
    opt_df.write.mode("overwrite").parquet(str(opt_dir))

    base_rows = bench.read_brand_summary(base_dir)
    opt_rows = bench.read_brand_summary(opt_dir)
    comparison = bench.compare_brand_summaries(base_rows, opt_rows)
    assert comparison["exact_match"] is True and comparison["diff_zero"] is True
    assert comparison["rows_compared"] == 3

    totals = bench.brand_totals_cents(base_rows)
    assert totals["total_events"] == 7 and totals["purchase_gmv_cents"] == 3234
    assert totals["purchase_cnt"] == 3 and totals["view_cnt"] == 2
    assert bench.check_brand_anchors(totals, TINY_BENCH_ANCHORS)["passed"] is True

    # 热点键 UNKNOWN（brand 缺失归一化）被保留在品牌汇总中，未被静默丢弃
    unknown = next(r for r in base_rows if r["brand_key"] == common.UNKNOWN_KEY)
    assert unknown["is_unknown"] is True and unknown["total_events"] == 2 and unknown["remove_from_cart_cnt"] == 1
    # 盐桶数非法时拒绝执行（1 桶等价于不加盐）
    with pytest.raises(ValueError):
        bench.build_brand_aggregate(events, dim, "optimized", salt_buckets=1)
    with pytest.raises(ValueError):
        bench.build_brand_aggregate(events, dim, "unknown")