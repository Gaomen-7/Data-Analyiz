"""T5 Spark integration tests: 盐桶拆散热点 / 两阶段 Salting 聚合数值等价 / A/B 管道等价 / 放大复制。

需要 PySpark + Java（mage-etl 容器内执行：python -m pytest tests -q）；宿主机无 pyspark 时整文件 skip，
纯 Python 逻辑测试见 tests/test_spark_skew_benchmark.py。
"""
from __future__ import annotations

from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from etl.spark import skew_ops  # noqa: E402
from etl.spark import spark_skew_benchmark as b  # noqa: E402


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    state = tmp_path_factory.mktemp("t5_spark_state")
    session = (
        SparkSession.builder.appName("t5-skew-ops-unit-test")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(state / "spark-warehouse"))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


ITEMS_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("seller_id", T.StringType()),
        T.StructField("price", T.DecimalType(10, 2)),
        T.StructField("freight_value", T.DecimalType(10, 2)),
    ]
)
ORDERS_SCHEMA = T.StructType(
    [T.StructField("order_id", T.StringType()), T.StructField("order_status", T.StringType())]
)
SELLERS_SCHEMA = T.StructType(
    [T.StructField("seller_id", T.StringType()), T.StructField("seller_state", T.StringType())]
)


def _make_frames(spark, n_hot: int = 40, n_other_sellers: int = 4, per_other: int = 5):
    """构造带热点卖家的小数据：hot 卖家 40 行，其余 4 个卖家各 5 行；订单状态含 delivered / shipped / canceled。"""
    sellers = [("s-hot", "SP"), ("s-2", "RJ"), ("s-3", "MG"), ("s-4", "RS"), ("s-5", "BA")]
    raw_items = []
    raw_orders = []
    idx = 0
    for i in range(n_hot):
        oid = f"o-{idx:04d}"
        raw_orders.append((oid, "delivered" if i % 4 != 3 else "shipped"))
        raw_items.append((oid, "s-hot", Decimal("10.00") + Decimal(i % 7), Decimal("2.50")))
        idx += 1
    for s in range(2, 2 + n_other_sellers):
        for j in range(per_other):
            oid = f"o-{idx:04d}"
            raw_orders.append((oid, "delivered" if j % 2 == 0 else ("canceled" if j == 1 else "shipped")))
            raw_items.append((oid, f"s-{s}", Decimal("20.00") + Decimal(j), Decimal("3.25")))
            idx += 1
    items = spark.createDataFrame(raw_items, schema=ITEMS_SCHEMA)
    orders = spark.createDataFrame(raw_orders, schema=ORDERS_SCHEMA)
    seller_df = spark.createDataFrame(sellers, schema=SELLERS_SCHEMA)
    return items, orders, seller_df, raw_items, raw_orders


def _sorted_rows(df, cols):
    return sorted(tuple(r[c] for c in cols) for r in df.collect())


# ---------------------------------------------------------------------------
# add_salt_column
# ---------------------------------------------------------------------------
def test_add_salt_column_bounded_deterministic_and_splits_hot_seller(spark):
    items, *_ = _make_frames(spark)
    salted = skew_ops.add_salt_column(items, ["order_id", "seller_id"], buckets=8)
    rows = salted.collect()
    salts = [r["_salt"] for r in rows]
    assert all(isinstance(s, int) and 0 <= s < 8 for s in salts)
    hot_salts = {r["_salt"] for r in rows if r["seller_id"] == "s-hot"}
    assert len(hot_salts) >= 4, f"热点卖家应被拆散到多个盐桶，实际 {sorted(hot_salts)}"
    # 同一输入重复计算盐值完全一致（确定性，跨运行可复现）
    again = skew_ops.add_salt_column(items, ["order_id", "seller_id"], buckets=8).collect()
    assert [(r["order_id"], r["_salt"]) for r in rows] == [(r["order_id"], r["_salt"]) for r in again]

    one_bucket = skew_ops.add_salt_column(items, ["order_id", "seller_id"], buckets=1).collect()
    assert {r["_salt"] for r in one_bucket} == {0}

    with pytest.raises(ValueError):
        skew_ops.add_salt_column(items, ["order_id"], buckets=0)
    with pytest.raises(ValueError):
        skew_ops.add_salt_column(items, ["missing_col"], buckets=4)
    with pytest.raises(ValueError):
        skew_ops.add_salt_column(salted, ["order_id"], buckets=4, salt_col="_salt")
    with pytest.raises(ValueError):
        skew_ops.add_salt_column(items, [], buckets=4)


def test_key_only_salt_source_is_rejected(spark):
    items, *_ = _make_frames(spark)
    spec = [skew_ops.SaltedAgg("cnt", "count", None)]
    with pytest.raises(ValueError):
        skew_ops.two_phase_salted_aggregate(items, ["seller_id"], spec, salt_source_cols=["seller_id"], salt_buckets=8)
    with pytest.raises(ValueError):
        skew_ops.two_phase_salted_aggregate(items, [], spec, salt_source_cols=["order_id"], salt_buckets=8)
    with pytest.raises(ValueError):
        skew_ops.two_phase_salted_aggregate(items, ["missing"], spec, salt_source_cols=["order_id"], salt_buckets=8)


# ---------------------------------------------------------------------------
# two_phase_salted_aggregate 数值等价性
# ---------------------------------------------------------------------------
def _prepared_values(spark, items):
    """seller_id + amount decimal(18,2) + seq 用于 min/max，按行复用压测管道口径。"""
    rows = items.select(
        "order_id",
        "seller_id",
        (F.col("price").cast("decimal(18,2)") + F.col("freight_value").cast("decimal(18,2)")).cast("decimal(18,2)").alias("amount"),
    ).collect()
    data = [(r["order_id"], r["seller_id"], r["amount"], int(r["order_id"].split("-")[1])) for r in rows]
    schema = T.StructType(
        [
            T.StructField("order_id", T.StringType()),
            T.StructField("seller_id", T.StringType()),
            T.StructField("amount", T.DecimalType(18, 2)),
            T.StructField("seq", T.LongType()),
        ]
    )
    return spark.createDataFrame(data, schema=schema)


@pytest.mark.parametrize("buckets", [1, 4, 8, 10])
def test_two_phase_salted_matches_single_phase(spark, buckets):
    items, *_ = _make_frames(spark)
    df = _prepared_values(spark, items)
    aggs = [
        skew_ops.SaltedAgg("row_cnt", "count", None),
        skew_ops.SaltedAgg("amount_sum", "sum", "amount"),
        skew_ops.SaltedAgg("seq_min", "min", "seq"),
        skew_ops.SaltedAgg("seq_max", "max", "seq"),
    ]
    single = df.groupBy("seller_id").agg(*[skew_ops.agg_column(a) for a in aggs])
    salted = skew_ops.two_phase_salted_aggregate(
        df, ["seller_id"], aggs, salt_source_cols=["order_id", "seller_id"], salt_buckets=buckets
    )
    cols = ["seller_id", "row_cnt", "amount_sum", "seq_min", "seq_max"]
    single_rows = sorted(tuple(r[c] for c in cols) for r in single.collect())
    salted_rows = sorted(tuple(r[c] for c in cols) for r in salted.collect())
    assert salted_rows == single_rows

    by_seller = {r[0]: r for r in single_rows}
    assert by_seller["s-hot"][1] == 40
    # 盐桶 10 时热点卖家应被拆成多个 (seller_id, _salt) 局部组
    if buckets == 10:
        partial = skew_ops.add_salt_column(df, ["order_id", "seller_id"], buckets=buckets).filter("seller_id = 's-hot'")
        assert partial.select("_salt").distinct().count() >= 2


# ---------------------------------------------------------------------------
# build_seller_aggregate：Baseline vs Optimized 全字段逐卖家等价
# ---------------------------------------------------------------------------
def test_build_seller_aggregate_baseline_vs_optimized_equal(spark):
    items, orders, sellers, raw_items, raw_orders = _make_frames(spark)
    base = b.build_seller_aggregate(items, orders, sellers, "baseline")
    opt = b.build_seller_aggregate(items, orders, sellers, "optimized", salt_buckets=10)
    opt_one = b.build_seller_aggregate(items, orders, sellers, "optimized", salt_buckets=1)

    assert base.columns == list(b.SUMMARY_COLUMNS)
    assert opt.columns == list(b.SUMMARY_COLUMNS)
    cols = list(b.SUMMARY_COLUMNS)
    base_rows = _sorted_rows(base, cols)
    assert _sorted_rows(opt, cols) == base_rows
    assert _sorted_rows(opt_one, cols) == base_rows
    assert len(base_rows) == 5

    by_seller = {r[0]: dict(zip(cols, r)) for r in base_rows}
    hot = by_seller["s-hot"]
    assert hot["item_cnt"] == 40
    assert hot["seller_state"] == "SP"

    # 与纯 Python 直接计算的金额/计数逐项核对
    status = dict(raw_orders)
    expected_amount = sum((p + fr for _, _, p, fr in raw_items), Decimal("0.00"))
    expected_delivered = sum(
        (p + fr for oid, _, p, fr in raw_items if status[oid] == "delivered"), Decimal("0.00")
    )
    assert sum(r["item_cnt"] for r in by_seller.values()) == len(raw_items)
    assert sum((r["item_amount"] for r in by_seller.values()), Decimal("0.00")) == expected_amount
    assert sum((r["delivered_item_amount"] for r in by_seller.values()), Decimal("0.00")) == expected_delivered
    assert sum(r["price_sum"] for r in by_seller.values()) == sum((p for _, _, p, _ in raw_items), Decimal("0.00"))
    assert sum(r["freight_sum"] for r in by_seller.values()) == sum((fr for _, _, _, fr in raw_items), Decimal("0.00"))

    hot_items = [x for x in raw_items if x[1] == "s-hot"]
    assert hot["item_amount"] == sum((p + fr for _, _, p, fr in hot_items), Decimal("0.00"))
    assert hot["delivered_item_cnt"] == sum(1 for oid, *_ in hot_items if status[oid] == "delivered")

    with pytest.raises(ValueError):
        b.build_seller_aggregate(items, orders, sellers, "unknown")


def test_build_seller_aggregate_optimized_uses_broadcast_and_two_phase(spark):
    items, orders, sellers, *_ = _make_frames(spark)
    opt = b.build_seller_aggregate(items, orders, sellers, "optimized", salt_buckets=10)
    plan_text = opt._jdf.queryExecution().executedPlan().toString()
    summary = b.summarize_physical_plan(plan_text)
    assert summary["broadcast_join_count"] >= 2
    assert summary["sort_merge_join_count"] == 0
    assert summary["exchange_count"] >= 2  # 两阶段加盐各一次 Exchange
    assert any("hashpartitioning" in line and "_salt" in line for line in summary["plan_outline"])

    base = b.build_seller_aggregate(items, orders, sellers, "baseline")
    base_plan = b.summarize_physical_plan(base._jdf.queryExecution().executedPlan().toString())
    assert base_plan["sort_merge_join_count"] >= 2
    assert base_plan["broadcast_join_count"] == 0


# ---------------------------------------------------------------------------
# amplify_items（受控放大复制）
# ---------------------------------------------------------------------------
def test_amplify_items_multiplies_rows_and_keeps_result_equivalence(spark):
    items, orders, sellers, *_ = _make_frames(spark)
    amp3 = b.amplify_items(items, 3)
    assert amp3.columns == items.columns
    assert amp3.count() == items.count() * 3
    assert amp3.filter("seller_id = 's-hot'").count() == items.filter("seller_id = 's-hot'").count() * 3
    assert b.amplify_items(items, 1).count() == items.count()

    base = b.build_seller_aggregate(amp3, orders, sellers, "baseline")
    opt = b.build_seller_aggregate(amp3, orders, sellers, "optimized", salt_buckets=10)
    cols = list(b.SUMMARY_COLUMNS)
    base_rows = _sorted_rows(base, cols)
    assert _sorted_rows(opt, cols) == base_rows
    hot = next(r for r in base_rows if r[0] == "s-hot")
    assert hot[2] == 120  # item_cnt 40 * 3

    with pytest.raises(ValueError):
        b.amplify_items(items, 0)
    with pytest.raises(ValueError):
        b.amplify_items(items, True)