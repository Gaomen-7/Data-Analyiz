"""T4 Spark integration tests: DWD 清洗 / 防 Fan-out / 漂移归一化 / 落盘幂等 / DWS-ADS 汇总。

需要 PySpark + Java（mage-etl 容器内执行：python -m pytest tests -q）；宿主机无 pyspark 时整文件 skip，
纯 Python 逻辑测试见 tests/test_spark_dwd_build.py。
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from etl.spark import spark_dwd_build as m  # noqa: E402


# ---------------------------------------------------------------------------
# Spark 会话 / 测试数据
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    state = tmp_path_factory.mktemp("spark_state")
    session = (
        SparkSession.builder.appName("t4-dwd-unit-test")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(state / "spark-warehouse"))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={state}")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _ts(y, mo, d, h=0, mi=0, s=0) -> datetime:
    return datetime(y, mo, d, h, mi, s)


ORDERS_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("order_status", T.StringType()),
        T.StructField("order_purchase_timestamp", T.TimestampType()),
        T.StructField("order_approved_at", T.TimestampType()),
        T.StructField("order_delivered_carrier_date", T.TimestampType()),
        T.StructField("order_delivered_customer_date", T.TimestampType()),
        T.StructField("order_estimated_delivery_date", T.TimestampType()),
        T.StructField("dt", T.StringType()),
    ]
)
ITEMS_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("order_item_id", T.IntegerType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("seller_id", T.StringType()),
        T.StructField("price", T.DecimalType(18, 2)),
        T.StructField("freight_value", T.DecimalType(18, 2)),
        T.StructField("dt", T.StringType()),
    ]
)
PAYMENTS_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("payment_sequential", T.IntegerType()),
        T.StructField("payment_type", T.StringType()),
        T.StructField("payment_installments", T.IntegerType()),
        T.StructField("payment_value", T.DecimalType(18, 2)),
        T.StructField("payment_status", T.StringType()),
    ]
)
REVIEWS_SCHEMA = T.StructType(
    [
        T.StructField("_id", T.StringType()),
        T.StructField("review_id", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("review_creation_date", T.StringType()),
        T.StructField("review_answer_timestamp", T.StringType()),
        T.StructField("payload_json", T.StringType()),
        T.StructField("schema_drift_flag", T.StringType()),
    ]
)
CUSTOMERS_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.StringType()),
        T.StructField("customer_unique_id", T.StringType()),
        T.StructField("customer_zip_code_prefix", T.StringType()),
        T.StructField("customer_city", T.StringType()),
        T.StructField("customer_state", T.StringType()),
    ]
)
GEO_SCHEMA = T.StructType(
    [
        T.StructField("_id", T.StringType()),
        T.StructField("zip_code_prefix", T.StringType()),
        T.StructField("region", T.StringType()),
    ]
)
SELLERS_SCHEMA = T.StructType(
    [
        T.StructField("seller_id", T.StringType()),
        T.StructField("seller_zip_code_prefix", T.StringType()),
        T.StructField("seller_city", T.StringType()),
        T.StructField("seller_state", T.StringType()),
    ]
)
PRODUCTS_SCHEMA = T.StructType(
    [
        T.StructField("product_id", T.StringType()),
        T.StructField("product_category_name", T.StringType()),
    ]
)
ATTRS_SCHEMA = T.StructType(
    [
        T.StructField("product_id", T.StringType()),
        T.StructField("snapshot_date", T.StringType()),
        T.StructField("category_name_en", T.StringType()),
        T.StructField("category_segment", T.StringType()),
        T.StructField("physical_weight_g", T.LongType()),
        T.StructField("physical_json", T.StringType()),
        T.StructField("tags", T.ArrayType(T.StringType())),
        T.StructField("media_photos_qty", T.IntegerType()),
        T.StructField("media_has_video", T.BooleanType()),
        T.StructField("warranty_months", T.IntegerType()),
        T.StructField("warranty_type", T.StringType()),
    ]
)

OK_PAYLOAD = (
    '{"review_score": 5, "review_comment_title": "ok", "review_comment_message": "good", '
    '"tags": ["fast"], "helpful_votes": 1, "verified_purchase": true, "device": "app"}'
)


def _mini_world(spark) -> dict:
    """3 位买家 / 5 个有效订单 + 1 条重复主键 + 1 条空主键，覆盖边界时刻、延迟、多明细、多支付与评论漂移。"""
    D = lambda s: Decimal(s)  # noqa: E731
    orders = spark.createDataFrame(
        [
            # O1：dt=2026-12-01 的 00:00:00 边界行；delivered 且延迟（12-06 > est 12-05）；有 2 条明细 / 2 笔支付
            ("O1", "C1", "delivered", _ts(2026, 12, 1, 0, 0, 0), _ts(2026, 12, 1, 1, 0, 0),
             _ts(2026, 12, 2, 9, 0, 0), _ts(2026, 12, 6, 10, 0, 0), _ts(2026, 12, 5, 0, 0, 0), "2026-12-01"),
            # O1 旧版本重复行（更早的下单时间）：应进入隔离区 DUPLICATE_ORDER_ID
            ("O1", "C1", "processing", _ts(2026, 11, 30, 23, 59, 59), None, None, None,
             _ts(2026, 12, 8, 0, 0, 0), "2026-12-01"),
            # O2：dt=2026-12-01 的 23:59:59 边界行；shipped 且无承运/签收时间；支付 PENDING
            ("O2", "C2", "shipped", _ts(2026, 12, 1, 23, 59, 59), _ts(2026, 12, 2, 0, 10, 0),
             None, None, _ts(2026, 12, 10, 0, 0, 0), "2026-12-01"),
            # O3：新买家 C3，准时 delivered，评论 payload 缺失 → 兜底 -1
            ("O3", "C3", "delivered", _ts(2026, 12, 10, 12, 0, 0), _ts(2026, 12, 10, 13, 0, 0),
             _ts(2026, 12, 11, 9, 0, 0), _ts(2026, 12, 15, 10, 0, 0), _ts(2026, 12, 20, 0, 0, 0), "2026-12-10"),
            # O4：C1 复购（距首购 19 天），delivered 且延迟（12-25 > 12-24），评论无 tags
            ("O4", "C1", "delivered", _ts(2026, 12, 20, 8, 0, 0), _ts(2026, 12, 20, 9, 0, 0),
             _ts(2026, 12, 21, 9, 0, 0), _ts(2026, 12, 25, 10, 0, 0), _ts(2026, 12, 24, 0, 0, 0), "2026-12-20"),
            # O5：C1 第三次下单（距首购 35 天，超出 30 日留存窗口）
            ("O5", "C1", "delivered", _ts(2027, 1, 5, 8, 0, 0), _ts(2027, 1, 5, 9, 0, 0),
             _ts(2027, 1, 6, 9, 0, 0), _ts(2027, 1, 9, 10, 0, 0), _ts(2027, 1, 12, 0, 0, 0), "2027-01-05"),
            # 空主键行：应进入隔离区 NULL_ORDER_ID
            (None, "C1", "processing", _ts(2026, 12, 1, 5, 0, 0), None, None, None,
             _ts(2026, 12, 9, 0, 0, 0), "2026-12-01"),
        ],
        ORDERS_SCHEMA,
    )
    items = spark.createDataFrame(
        [
            ("O1", 1, "P1", "S1", D("60.00"), D("10.00"), "2026-12-01"),
            ("O1", 2, "P2", "S1", D("40.00"), D("0.00"), "2026-12-01"),
            ("O2", 1, "P1", "S2", D("50.00"), D("5.00"), "2026-12-01"),
            ("O3", 1, "P2", "S2", D("70.00"), D("0.00"), "2026-12-10"),
            ("O4", 1, "P1", "S1", D("30.00"), D("0.00"), "2026-12-20"),
            ("O5", 1, "P1", "S1", D("20.00"), D("0.00"), "2027-01-05"),
        ],
        ITEMS_SCHEMA,
    )
    payments = spark.createDataFrame(
        [
            ("O1", 1, "credit_card", 2, D("100.00"), "PAID"),
            ("O1", 2, "voucher", 1, D("10.00"), "PAID"),
            ("O2", 1, "boleto", 1, D("55.00"), "PENDING"),
            ("O3", 1, "debit_card", 1, D("70.00"), "PAID"),
            ("O4", 1, "credit_card", 1, D("30.00"), "PAID"),
            ("O5", 1, "boleto", 1, D("20.00"), "PAID"),
        ],
        PAYMENTS_SCHEMA,
    )
    reviews = spark.createDataFrame(
        [
            # O1 两条评价：保留最新（12-07 的 OK 5 分），旧 MALFORMED 一条被去重
            ("r2", "R2", "O1", "2026-12-06 08:00:00", "2026-12-07 08:00:00", '{"review_score": 1, "tags": [', "MALFORMED_PAYLOAD_JSON"),
            ("r1", "R1", "O1", "2026-12-07 09:00:00", "2026-12-08 09:00:00", OK_PAYLOAD, "OK"),
            # O2 字符串化评分 → 安全强转 4
            ("r3", "R3", "O2", "2026-12-02 10:00:00", "2026-12-03 10:00:00", '{"review_score": "4", "tags": ["a"]}', "REVIEW_SCORE_AS_STRING"),
            # O3 payload 缺失 → 兜底 -1
            ("r4", "R4", "O3", "2026-12-16 10:00:00", "2026-12-17 10:00:00", None, "MISSING_PAYLOAD_JSON"),
            # O4 无 tags 字段 → 空数组 + review_tags_missing
            ("r5", "R5", "O4", "2026-12-26 10:00:00", "2026-12-27 10:00:00", '{"review_score": 4, "legacy_channel": "web"}', "MISSING_TAGS"),
        ],
        REVIEWS_SCHEMA,
    )
    customers = spark.createDataFrame(
        [("C1", "PA", "1000", "sao paulo", "SP"), ("C2", "PB", "1000", "sao paulo", "SP"),
         ("C3", "PC", "2000", "rio", "RJ")],
        CUSTOMERS_SCHEMA,
    )
    geo = spark.createDataFrame([("g1", "1000", "SE"), ("g2", "1000", "SE"), ("g3", "2000", "SE")], GEO_SCHEMA)
    sellers = spark.createDataFrame(
        [("S1", "1000", "sao paulo", "SP"), ("S2", "2000", "rio", "RJ")], SELLERS_SCHEMA
    )
    products = spark.createDataFrame([("P1", "cat_p1"), ("P2", "cat_p2")], PRODUCTS_SCHEMA)
    attrs = spark.createDataFrame(
        [
            # P1：正常数值权重 + tags
            ("P1", "2026-12-21", "Cat P1", "seg_a", 500, '{"weight_g": 500, "length_cm": 20}', ["t1"], 3, True, 12, "seller"),
            # P2：数值权重缺失，physical_json 中为字符串 "1533" → 强转 1533 并打标
            ("P2", "2026-12-21", "Cat P2", "seg_b", None, '{"weight_g": "1533", "length_cm": 30}', ["t2"], 2, False, 6, "seller"),
            # P1 旧快照：应被 snapshot_date 最新一条覆盖
            ("P1", "2026-06-01", "Old Cat", "seg_old", None, None, None, 0, False, 0, None),
        ],
        ATTRS_SCHEMA,
    )
    return {
        "orders": orders, "items": items, "payments": payments, "reviews": reviews, "customers": customers,
        "geo": geo, "sellers": sellers, "products": products, "attrs": attrs,
    }


def _prepared(world: dict) -> dict:
    customers = m.prepare_customers(world["customers"])
    geo = m.prepare_geo(world["geo"])
    sellers = m.prepare_sellers(world["sellers"], geo)
    products = m.prepare_products(world["products"], world["attrs"])
    items_agg = m.prepare_items_agg(world["items"])
    payments = m.prepare_payments(world["payments"])
    annotated = m.annotate_reviews(world["reviews"])
    reviews_kept = m.prepare_reviews_from_annotated(annotated)
    return {
        "customers": customers, "geo": geo, "sellers": sellers, "products": products, "items_agg": items_agg,
        "payments": payments, "annotated": annotated, "reviews_kept": reviews_kept,
    }


@pytest.fixture(scope="module")
def built(spark):
    world = _mini_world(spark)
    prep = _prepared(world)
    dwd, quarantine = m.build_dwd_order_wide(
        world["orders"], prep["customers"], prep["sellers"], prep["products"], prep["items_agg"],
        prep["payments"], prep["reviews_kept"], m.DATA_SOURCE_TAG_DEFAULT,
    )
    return {"world": world, "prep": prep, "dwd": dwd, "quarantine": quarantine}


# ---------------------------------------------------------------------------
# 1. DWD 行数守恒 / 主键去重 / 隔离区
# ---------------------------------------------------------------------------
def test_dwd_conservation_and_quarantine(built):
    dwd, quarantine, orders = built["dwd"], built["quarantine"], built["world"]["orders"]
    assert dwd.count() == 5
    assert orders.count() == 7
    assert quarantine.count() == 2
    assert dwd.select("order_id").distinct().count() == dwd.count()  # 主键唯一
    q = {r["order_id"]: (r["quarantine_reason"], r["duplicate_rank"]) for r in quarantine.collect()}
    assert q["O1"] == ("DUPLICATE_ORDER_ID", 2)
    assert q[None][0] == "NULL_ORDER_ID" and q[None][1] == 1
    # 重复主键保留最新版本（delivered / 下单时间 12-01 00:00:00）
    o1 = dwd.filter(F.col("order_id") == "O1").collect()[0]
    assert o1["order_status"] == "delivered"
    assert o1["order_purchase_timestamp"] == _ts(2026, 12, 1, 0, 0, 0)
    # 隔离表不得混入 DWD
    assert dwd.filter(F.col("order_id").isNull()).count() == 0


def test_clean_orders_produce_empty_quarantine(spark, built):
    clean_orders = built["world"]["orders"].filter(F.col("order_id") == "O3")
    world = built["world"]
    dwd, quarantine = m.build_dwd_order_wide(
        clean_orders, built["prep"]["customers"], built["prep"]["sellers"], built["prep"]["products"],
        built["prep"]["items_agg"], built["prep"]["payments"], built["prep"]["reviews_kept"],
        m.DATA_SOURCE_TAG_DEFAULT,
    )
    assert dwd.count() == 1 and quarantine.count() == 0


# ---------------------------------------------------------------------------
# 2. 防 Fan-out：1:N 预聚合 + 跨表金额零误差
# ---------------------------------------------------------------------------
def test_no_fanout_and_amounts(built):
    dwd = built["dwd"]
    by_id = {r["order_id"]: r for r in dwd.collect()}
    o1 = by_id["O1"]
    assert o1["item_count"] == 2 and o1["distinct_seller_count"] == 1 and o1["distinct_product_count"] == 2
    assert o1["total_price"] == Decimal("100.00")
    assert o1["total_freight_value"] == Decimal("10.00")
    assert o1["total_item_amount"] == Decimal("110.00")
    assert o1["payment_count"] == 2
    assert o1["payment_value"] == Decimal("110.00")
    # 首笔支付（min payment_sequential）作为支付方式归属
    assert o1["payment_type"] == "credit_card" and o1["payment_status"] == "PAID"
    assert o1["first_payment_value"] == Decimal("100.00")
    assert o1["payment_installments_max"] == 2
    assert o1["paid_order_flag"] is True and o1["refunded_order_flag"] is False
    # 主商品/主卖家 = 金额最大明细（70.00 的 P1/S1），并列时取 id 最大（确定性）
    assert o1["primary_product_id"] == "P1" and o1["primary_seller_id"] == "S1"
    o2 = by_id["O2"]
    assert o2["payment_type"] == "boleto" and o2["paid_order_flag"] is False
    assert o2["payment_value"] == Decimal("55.00") and o2["total_item_amount"] == Decimal("55.00")

    agg = dwd.agg(
        F.sum("total_item_amount").alias("item_amt"),
        F.sum("payment_value").alias("pay_amt"),
        F.sum(F.when(F.col("order_status") == "delivered", F.col("payment_value")).otherwise(F.lit(0))).alias("gmv"),
        F.sum(F.when(F.abs(F.col("payment_value") - F.col("total_item_amount")) > F.lit(m.MISMATCH_TOLERANCE), F.lit(1)).otherwise(F.lit(0))).alias("mismatch"),
    ).collect()[0]
    # 若直接 orders ⋈ items ⋈ payments 多对多，O1 会被放大到 2×2=4 行、金额翻倍；预聚合后零膨胀
    assert agg["item_amt"] == Decimal("285.00")
    assert agg["pay_amt"] == Decimal("285.00")
    assert agg["item_amt"] == built["world"]["items"].agg(F.sum(F.col("price") + F.col("freight_value"))).collect()[0][0]
    assert agg["gmv"] == Decimal("230.00")  # delivered：O1 110 + O3 70 + O4 30 + O5 20（O2 为 shipped 不计）
    assert agg["mismatch"] == 0


# ---------------------------------------------------------------------------
# 3. 评论 JSON 漂移归一化（评分兜底 -1 / 字符串强转 / tags 兜底 / 同单去重）
# ---------------------------------------------------------------------------
def test_review_normalization(built):
    dwd, kept, annotated = built["dwd"], built["prep"]["reviews_kept"], built["prep"]["annotated"]
    assert built["world"]["reviews"].count() == 5
    assert kept.count() == 4  # O1 两条评价保留最新 1 条
    by_id = {r["order_id"]: r for r in dwd.collect()}

    o1 = by_id["O1"]
    assert o1["review_id"] == "R1" and o1["review_score"] == 5 and o1["review_score_valid"] is True
    assert o1["review_payload_status"] == "OK" and o1["review_payload_parse_ok"] is True
    assert o1["review_comment_title"] == "ok" and o1["review_comment_message"] == "good"
    assert list(o1["review_tags"]) == ["fast"] and o1["review_tags_missing"] is False
    assert o1["review_count"] == 2 and o1["review_creation_date"] == _ts(2026, 12, 7, 9, 0, 0)
    assert o1["review_schema_drift_flag"] == "OK"

    o2 = by_id["O2"]
    assert o2["review_score"] == 4 and o2["review_score_valid"] is True
    assert o2["review_payload_status"] == "REVIEW_SCORE_AS_STRING" and o2["review_invalid_flag"] is False

    o3 = by_id["O3"]
    assert o3["review_score"] == -1 and o3["review_score_valid"] is False
    assert o3["review_payload_status"] == "MISSING_PAYLOAD_JSON" and o3["review_payload_parse_ok"] is False
    assert o3["review_invalid_flag"] is True
    assert list(o3["review_tags"]) == [] and o3["review_tags_missing"] is False
    assert "REVIEW_SCORE_FALLBACK" in o3["dq_flag"]

    o4 = by_id["O4"]
    assert o4["review_score"] == 4 and o4["review_score_valid"] is True
    assert list(o4["review_tags"]) == [] and o4["review_tags_missing"] is True
    assert o4["review_schema_drift_flag"] == "MISSING_TAGS" and o4["review_payload_parse_ok"] is True

    o5 = by_id["O5"]  # 无评价订单：LEFT JOIN 保留，评分 NULL、不计入无效
    assert o5["review_id"] is None and o5["review_score"] is None and o5["review_invalid_flag"] is False
    assert o5["review_payload_parse_ok"] is False and o5["review_payload_status"] is None

    reasons = {r["_parse_reason"]: r["count"] for r in annotated.groupBy("_parse_reason").count().collect()}
    assert reasons == {"OK": 2, "MALFORMED_PAYLOAD_JSON": 1, "REVIEW_SCORE_AS_STRING": 1, "MISSING_PAYLOAD_JSON": 1}


def test_review_parse_edge_cases_spark(built):
    """Spark 端解析与纯 Python parse_review_score_py 口径一致：非法分/越界分 → INVALID 兜底。"""
    spark = built["dwd"].sparkSession
    rows = [
        ("e1", "E1", "OE1", "2026-12-01 10:00:00", None, '{"review_score": 9}', "OK"),
        ("e2", "E2", "OE2", "2026-12-01 10:00:00", None, '{"review_comment_title": "x"}', "OK"),
        ("e3", "E3", "OE3", "2026-12-01 10:00:00", None, "not-json", "OK"),
        ("e4", "E4", "OE4", "2026-12-01 10:00:00", None, '{"review_score": "5"}', "OK"),
    ]
    df = spark.createDataFrame(rows, REVIEWS_SCHEMA)
    out = {r["order_id"]: r for r in m.prepare_reviews_from_annotated(m.annotate_reviews(df)).collect()}
    assert out["OE1"]["review_score"] == -1 and out["OE1"]["review_payload_status"] == "INVALID_REVIEW_SCORE"
    assert out["OE2"]["review_score"] == -1 and out["OE2"]["review_payload_status"] == "MISSING_REVIEW_SCORE"
    assert out["OE3"]["review_score"] == -1 and out["OE3"]["review_payload_status"] == "MALFORMED_PAYLOAD_JSON"
    assert out["OE4"]["review_score"] == 5 and out["OE4"]["review_payload_status"] == "REVIEW_SCORE_AS_STRING"


# ---------------------------------------------------------------------------
# 4. product_attributes 权重漂移（字符串化 weight_g / 缺 physical / 缺 tags）
# ---------------------------------------------------------------------------
def test_product_weight_normalization_and_drift_flags(built):
    prods = {r["product_id"]: r for r in built["prep"]["products"].collect()}
    p1 = prods["P1"]
    assert p1["product_weight_g"] == 500 and p1["product_weight_was_string"] is False
    assert p1["product_physical_missing"] is False and p1["product_tags_missing"] is False
    assert p1["product_category_name"] == "cat_p1" and p1["product_category_name_en"] == "Cat P1"
    assert p1["product_category_segment"] == "seg_a" and list(p1["product_tags"]) == ["t1"]
    assert p1["warranty_months"] == 12 and p1["warranty_type"] == "seller"
    p2 = prods["P2"]
    assert p2["product_weight_g"] == 1533 and p2["product_weight_was_string"] is True
    assert list(p2["product_tags"]) == ["t2"]
    # 维表去重：P1 两条快照只保留最新一条（不放大 DWD 行数）
    assert built["prep"]["products"].count() == 2
    assert built["dwd"].filter(F.col("order_id") == "O1").collect()[0]["product_category_name_en"] == "Cat P1"


def test_product_weight_invalid_range_becomes_null(spark):
    from pyspark.sql import functions as F

    attrs = spark.createDataFrame(
        [
            ("X1", "2026-12-21", None, None, 0, '{"weight_g": "0"}', None, None, None, None, None),
            ("X2", "2026-12-21", None, None, None, '{"weight_g": "2000000"}', None, None, None, None, None),
            ("X3", "2026-12-21", None, None, None, None, ["t"], None, None, None, None),
            ("X4", "2026-12-21", None, None, None, "broken-json", None, None, None, None, None),
        ],
        ATTRS_SCHEMA,
    )
    prods = spark.createDataFrame([("X1", "c"), ("X2", "c"), ("X3", "c"), ("X4", "c")], PRODUCTS_SCHEMA)
    out = {r["product_id"]: r for r in m.prepare_products(prods, attrs).collect()}
    assert out["X1"]["product_weight_g"] is None and out["X1"]["product_physical_missing"] is False
    assert out["X1"]["product_weight_was_string"] is True
    assert out["X2"]["product_weight_g"] is None and out["X2"]["product_weight_was_string"] is True
    assert out["X3"]["product_weight_g"] is None and out["X3"]["product_physical_missing"] is True
    assert out["X3"]["product_tags_missing"] is False and list(out["X3"]["product_tags"]) == ["t"]
    assert out["X4"]["product_weight_g"] is None and out["X4"]["product_physical_missing"] is False
    # 缺维度信息的商品订单：LEFT JOIN 保留并打标（不丢行）
    assert built_has_no_row_loss(spark, out) is True


def built_has_no_row_loss(spark, out) -> bool:
    """通过 left join 语义校验：维表缺失（X5 不在 products 中）时事实行仍然保留。"""
    attrs = spark.createDataFrame(
        [("X6", "2026-12-21", None, None, 10, None, None, None, None, None, None)], ATTRS_SCHEMA
    )
    prods = spark.createDataFrame([("X6", "c")], PRODUCTS_SCHEMA)
    dim = m.prepare_products(prods, attrs)
    facts = spark.createDataFrame([("X5", "p1"), ("X6", "p2")], ["product_id", "v"])
    joined = facts.join(dim, "product_id", "left")
    assert joined.count() == 2
    return joined.filter(F.col("product_weight_g").isNull()).count() == 1


# ---------------------------------------------------------------------------
# 5. 派生指标 + DWS / ADS 汇总
# ---------------------------------------------------------------------------
def test_dwd_derived_metrics(built):
    dwd = built["dwd"]
    by_id = {r["order_id"]: r for r in dwd.collect()}
    o1, o3, o4, o5 = by_id["O1"], by_id["O3"], by_id["O4"], by_id["O5"]
    # 履约
    assert o1["order_delivered_flag"] is True and o1["is_delayed"] is True and o1["delivery_days"] == 5
    assert o3["is_delayed"] is False and o3["delivery_days"] == 5
    assert o4["is_delayed"] is True
    # 漏斗标志
    assert (o1["paid_order_flag"], o1["order_approved_flag"], o1["order_shipped_flag"], o1["order_delivered_flag"]) == (True, True, True, True)
    assert (by_id["O2"]["paid_order_flag"], by_id["O2"]["order_shipped_flag"], by_id["O2"]["order_delivered_flag"]) == (False, False, False)
    # 复购 LAG 口径（按 customer_unique_id）
    assert o1["is_first_order"] is True and o1["is_repeat_order"] is False and o1["repurchase_interval_days"] is None
    assert o4["is_first_order"] is False and o4["is_repeat_order"] is True and o4["repurchase_interval_days"] == 19
    assert o5["is_repeat_order"] is True and o5["repurchase_interval_days"] == 16  # 距上一单 O4（12-20）16 天
    # 质量标记：正常订单 dq_flag=OK；金额/时间/孤儿引用均无违规
    for o in (o1, o3, o4, o5):
        assert o["amount_negative_flag"] is False and o["time_order_invalid_flag"] is False
        assert o["orphan_customer_flag"] is False and o["no_items_flag"] is False and o["no_payments_flag"] is False
    assert o1["dq_flag"] == "OK"
    # 维表与地域富化
    assert o1["customer_unique_id"] == "PA" and o1["seller_state"] == "SP" and o1["seller_region"] == "SE"
    assert o1["data_source_tag"] == m.DATA_SOURCE_TAG_DEFAULT
    assert set(r["dt"] for r in dwd.collect()) == {"2026-12-01", "2026-12-10", "2026-12-20", "2027-01-05"}
    # DWD 列契约
    for col in (
        "order_id", "customer_unique_id", "item_count", "total_item_amount", "primary_seller_id", "payment_type",
        "payment_value", "paid_order_flag", "review_score", "review_score_valid", "review_payload_status",
        "prev_order_purchase_timestamp", "repurchase_interval_days", "is_delayed", "dq_flag", "data_source_tag", "dt",
    ):
        assert col in dwd.columns


def test_dws_seller_daily(built):
    dws = m.build_dws_seller_daily(
        built["dwd"], built["world"]["items"], built["prep"]["sellers"], m.DATA_SOURCE_TAG_DEFAULT
    )
    rows = {(r["dt"], r["seller_id"], r["payment_type"]): r for r in dws.collect()}
    s1 = rows[("2026-12-01", "S1", "credit_card")]
    assert s1["order_cnt"] == 1 and s1["item_cnt"] == 2
    assert s1["item_amount"] == Decimal("110.00") and s1["delivered_item_amount"] == Decimal("110.00")
    assert s1["delivered_order_cnt"] == 1 and s1["delayed_order_cnt"] == 1 and s1["paid_order_cnt"] == 1
    assert s1["delay_rate"] == 100.0 and s1["pay_success_rate"] == 100.0
    assert s1["seller_state"] == "SP" and s1["seller_region"] == "SE"
    s2 = rows[("2026-12-01", "S2", "boleto")]
    assert s2["order_cnt"] == 1 and s2["item_cnt"] == 1 and s2["item_amount"] == Decimal("55.00")
    assert s2["delivered_order_cnt"] == 0 and s2["delay_rate"] == 0.0 and s2["pay_success_rate"] == 0.0
    # 明细级粒度不允许金额重复：DWS item_amount 合计 == DWD total_item_amount 合计 == 285.00
    totals = dws.agg(F.sum("item_amount").alias("a"), F.sum("item_cnt").alias("c")).collect()[0]
    assert totals["a"] == Decimal("285.00") and totals["c"] == 6
    assert totals["a"] == built["dwd"].agg(F.sum("total_item_amount")).collect()[0][0]


def test_ads_tables(built):
    dwd = built["dwd"]
    daily, pay = m.build_ads_tables(dwd, m.DATA_SOURCE_TAG_DEFAULT)
    d = {r["dt"]: r for r in daily.collect()}

    d1 = d["2026-12-01"]
    assert d1["order_cnt"] == 2 and d1["valid_order_cnt"] == 1 and d1["delivered_order_cnt"] == 1
    assert d1["gmv"] == Decimal("110.00")  # 仅 delivered 计入 GMV（O2 shipped 的 55.00 不计）
    assert d1["total_payment_value"] == Decimal("165.00") and d1["total_item_amount"] == Decimal("165.00")
    assert d1["pay_item_diff_amount"] == Decimal("0.00") and d1["gmv_per_valid_order"] == Decimal("110.00")
    assert d1["paid_order_cnt"] == 1 and d1["approved_order_cnt"] == 2 and d1["shipped_order_cnt"] == 1
    assert d1["pay_success_rate"] == 50.0
    assert d1["delayed_order_cnt"] == 1 and d1["delay_rate"] == 100.0
    assert d1["review_cnt"] == 2 and d1["review_invalid_cnt"] == 0 and d1["avg_review_score"] == 4.5
    assert d1["buyer_cnt"] == 2 and d1["new_buyer_cnt"] == 2 and d1["retained_30d_cnt"] == 1
    assert d1["retention_30d_rate"] == 50.0

    d2 = d["2026-12-10"]  # O3：新买家 C3，评论兜底 -1 计入无效但均值只用有效分
    assert d2["order_cnt"] == 1 and d2["gmv"] == Decimal("70.00")
    assert d2["review_cnt"] == 1 and d2["review_invalid_cnt"] == 1 and d2["avg_review_score"] is None
    assert d2["new_buyer_cnt"] == 1 and d2["retained_30d_cnt"] == 0 and d2["retention_30d_rate"] == 0.0

    d4 = d["2026-12-20"]  # O4：C1 复购（19 天内），属于 dt=12-01 首购队列的留存
    assert d4["new_buyer_cnt"] == 0 and d4["valid_order_cnt"] == 1 and d4["delay_rate"] == 100.0
    d5 = d["2027-01-05"]  # O5：距首购 35 天 > 30，不计入 30 日留存
    assert d5["new_buyer_cnt"] == 0 and d5["order_cnt"] == 1

    totals = daily.agg(
        F.sum("order_cnt").alias("o"), F.sum("gmv").alias("g"), F.sum("total_payment_value").alias("p")
    ).collect()[0]
    assert totals["o"] == 5 and totals["g"] == Decimal("230.00") and totals["p"] == Decimal("285.00")

    p = {(r["dt"], r["payment_type"]): r for r in pay.collect()}
    c1 = p[("2026-12-01", "credit_card")]
    b1 = p[("2026-12-01", "boleto")]
    assert c1["order_cnt"] == 1 and c1["gmv"] == Decimal("110.00") and c1["total_payment_value"] == Decimal("110.00")
    assert c1["pay_success_rate"] == 100.0 and c1["delay_rate"] == 100.0
    assert b1["order_cnt"] == 1 and b1["gmv"] == Decimal("0.00") and b1["total_payment_value"] == Decimal("55.00")
    assert b1["pay_success_rate"] == 0.0
    assert p[("2026-12-10", "debit_card")]["avg_review_score"] is None
    # 支付方式拆分不重复计入：各日 order_cnt/gmv/total_payment_value 合计与日表一致
    pay_tot = pay.agg(F.sum("order_cnt").alias("o"), F.sum("gmv").alias("g"), F.sum("total_payment_value").alias("p")).collect()[0]
    assert pay_tot["o"] == 5 and pay_tot["g"] == Decimal("230.00") and pay_tot["p"] == Decimal("285.00")


# ---------------------------------------------------------------------------
# 6. 按 dt 动态覆盖写入：小文件收敛 + 重跑幂等
# ---------------------------------------------------------------------------
def test_write_partitioned_idempotent(built, tmp_path: Path):
    dwd = built["dwd"]
    out = tmp_path / "dwd_order_wide"
    m.write_partitioned(dwd, out, ["2026-12-01", "2026-12-10", "2026-12-20", "2027-01-05"])
    files = m.list_partition_files(out)
    assert files == {"2026-12-01": 1, "2026-12-10": 1, "2026-12-20": 1, "2027-01-05": 1}  # 每 dt 仅 1 个文件
    read1 = dwd.sparkSession.read.parquet(str(out))
    assert read1.count() == 5 and read1.select("order_id").distinct().count() == 5

    # 仅重写 2026-12-01 分区（模拟 mode=dt 回补）：其他分区保留、无重复主键、行数不变
    m.write_partitioned(dwd, out, ["2026-12-01"])
    files2 = m.list_partition_files(out)
    assert files2 == {"2026-12-01": 1, "2026-12-10": 1, "2026-12-20": 1, "2027-01-05": 1}
    read2 = dwd.sparkSession.read.parquet(str(out))
    assert read2.count() == 5 and read2.select("order_id").distinct().count() == 5
    boundary = read2.filter(F.col("dt") == "2026-12-01").filter(
        (F.col("order_purchase_timestamp") == F.lit("2026-12-01 00:00:00").cast("timestamp"))
        | (F.col("order_purchase_timestamp") == F.lit("2026-12-01 23:59:59").cast("timestamp"))
    )
    assert sorted(r["order_id"] for r in boundary.select("order_id").collect()) == ["O1", "O2"]


def test_spark_type_to_ddl_mapping():
    assert m.spark_type_to_ddl(T.StringType()) == "STRING"
    assert m.spark_type_to_ddl(T.IntegerType()) == "INT"
    assert m.spark_type_to_ddl(T.LongType()) == "BIGINT"
    assert m.spark_type_to_ddl(T.DecimalType(18, 2)) == "DECIMAL(18,2)"
    assert m.spark_type_to_ddl(T.TimestampType()) == "TIMESTAMP"
    assert m.spark_type_to_ddl(T.TimestampNTZType()) == "TIMESTAMP"
    assert m.spark_type_to_ddl(T.ArrayType(T.StringType())) == "ARRAY<STRING>"
    with pytest.raises(TypeError):
        m.spark_type_to_ddl(T.MapType(T.StringType(), T.StringType()))