#!/usr/bin/env python3
"""BigData-Governance-AI-Ops — T5 Spark 数据倾斜治理辅助组件（FR-02.2）

沉淀可复用的倾斜治理原语，供 `spark_skew_benchmark.py` 与后续 Spark 作业复用：

  * `add_salt_column`：按行级确定性哈希生成 `0..buckets-1` 盐桶后缀（xxhash64，跨次运行可复现），
    把热点 Key（如 top1 占比 19.03% 的 seller_id）的行打散到多个盐桶。
    注意：盐必须由「非分组键」的行级列（如 order_id）参与计算；若只用热点 Key 本身哈希，
    同一热点 Key 的所有行仍落在同一盐桶，无法拆散倾斜（`two_phase_salted_aggregate` 会显式拒绝）。
  * `two_phase_salted_aggregate`：两阶段 Salting 聚合（局部加盐聚合 → 去盐全局汇总），
    支持可分解聚合函数 count / sum / min / max。
    限制：countDistinct / collect_set 等非可分解聚合不在本 helper 范围内（需先精确去重再汇总）。
  * `benchmark_session_config` / `build_benchmark_session`：T5 A/B 压测的 Spark 会话配置
      - Baseline ：关闭 AQE / 自动广播 / 倾斜拆分（`autoBroadcastJoinThreshold=-1`）
      - Optimized：开启 AQE（coalescePartitions + skewJoin）+ 自动广播阈值 10MB
    会话不启用 `enableHiveSupport()`，不触碰 Derby 嵌入式 metastore（避免与 T4 状态目录锁竞争）。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

SALT_COLUMN = "_salt"
DEFAULT_SALT_BUCKETS = 10  # 与 docs/functional_design.md「0~9 后缀」一致
SUPPORTED_AGG_FUNCS: tuple[str, ...] = ("count", "sum", "min", "max")

# T5 压测会话红线（mage-etl mem_limit=4.5GiB，T4 峰值 3.633GiB，余量约 0.87GiB）
BENCHMARK_MASTER = "local[2]"
BENCHMARK_DRIVER_MEMORY = "1536m"
BENCHMARK_MAX_RESULT_SIZE = "512m"
BENCHMARK_SHUFFLE_PARTITIONS = 32
BENCHMARK_UI_PORT = 4055
BENCHMARK_AUTO_BROADCAST_BYTES = 10 * 1024 * 1024
# 11.4 万行小数据量下默认 64MB advisory size 会把 shuffle 合并成 1 个分区，
# 压测显式调小为 1MB，保证 AQE coalesce 后仍有足够并行度，倾斜对比才有意义。
BENCHMARK_ADVISORY_PARTITION_SIZE = "1m"


@dataclass(frozen=True)
class SaltedAgg:
    """两阶段 Salting 聚合的一条指标定义：`func(column) AS alias`（count 的 column 为空表示 count(*)）。"""

    alias: str
    func: str
    column: str | None = None

    def validate(self) -> None:
        if not self.alias or not isinstance(self.alias, str):
            raise ValueError(f"聚合别名不能为空: {self.alias!r}")
        if self.func not in SUPPORTED_AGG_FUNCS:
            raise ValueError(f"不支持的聚合函数 {self.func!r}（仅支持 {SUPPORTED_AGG_FUNCS}）")
        if self.func in ("sum", "min", "max") and not self.column:
            raise ValueError(f"聚合 {self.alias!r}（{self.func}）必须指定 column")
        if self.func == "count" and self.column == "*":
            raise ValueError(f"聚合 {self.alias!r}: count(*) 请使用 column=None")


def validate_agg_specs(aggs: Sequence[SaltedAgg]) -> tuple[SaltedAgg, ...]:
    specs = tuple(aggs)
    if not specs:
        raise ValueError("aggs 不能为空")
    seen: set[str] = set()
    for spec in specs:
        if not isinstance(spec, SaltedAgg):
            raise TypeError(f"aggs 元素必须为 SaltedAgg: {spec!r}")
        spec.validate()
        if spec.alias in seen:
            raise ValueError(f"聚合别名重复: {spec.alias!r}")
        seen.add(spec.alias)
    return specs


def agg_column(spec: SaltedAgg):
    """单相聚合表达式（Baseline 与 Salting 第一阶段共用，保证两套方案同口径）。"""
    from pyspark.sql import functions as F

    spec.validate()
    if spec.func == "count":
        expr = F.count(F.col(spec.column)) if spec.column else F.count(F.lit(1))
    elif spec.func == "sum":
        expr = F.sum(F.col(spec.column))
    elif spec.func == "min":
        expr = F.min(F.col(spec.column))
    else:  # max
        expr = F.max(F.col(spec.column))
    return expr.alias(spec.alias)


def add_salt_column(
    df: Any,
    salt_source_cols: Sequence[str],
    buckets: int = DEFAULT_SALT_BUCKETS,
    salt_col: str = SALT_COLUMN,
):
    """按行级确定性哈希追加盐桶列（`pmod(xxhash64(cols...), buckets)`，取值 0..buckets-1）。"""
    from pyspark.sql import functions as F

    if isinstance(buckets, bool) or not isinstance(buckets, int) or buckets < 1:
        raise ValueError(f"salt buckets 必须为正整数: {buckets!r}")
    cols = list(salt_source_cols)
    if not cols:
        raise ValueError("salt_source_cols 不能为空")
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"加盐列不存在: {missing}")
    if salt_col in df.columns:
        raise ValueError(f"盐列 {salt_col!r} 已存在，避免覆盖原有列")
    if buckets == 1:
        return df.withColumn(salt_col, F.lit(0))
    expr = F.pmod(F.xxhash64(*[F.col(c) for c in cols]), F.lit(buckets)).cast("int")
    return df.withColumn(salt_col, expr)


def two_phase_salted_aggregate(
    df: Any,
    group_cols: Sequence[str],
    aggs: Sequence[SaltedAgg],
    salt_source_cols: Sequence[str],
    salt_buckets: int = DEFAULT_SALT_BUCKETS,
    salt_col: str = SALT_COLUMN,
):
    """两阶段 Salting 聚合：加盐局部聚合（group by 维度 + salt）→ 去盐全局汇总（group by 维度）。

    数值等价性：count 局部计数再求和；sum 局部求和再求和；min/max 局部取极值再取极值，
    对可分解聚合与单相聚合结果完全一致；第二轮 group by 去掉 salt 后每个分组只保留一行。
    """
    from pyspark.sql import functions as F

    validate_agg_specs(aggs)
    keys = list(group_cols)
    if not keys:
        raise ValueError("group_cols 不能为空")
    missing = [c for c in keys if c not in df.columns]
    if missing:
        raise ValueError(f"分组列不存在: {missing}")
    sources = list(salt_source_cols)
    if any(c in keys for c in sources) and all(c in keys for c in sources):
        raise ValueError(
            "salt_source_cols 至少需包含一个非分组键的行级列（如 order_id），"
            "否则同一分组键的所有行落入同一盐桶，无法打散倾斜"
        )

    salted = add_salt_column(df, sources, salt_buckets, salt_col)

    phase1_exprs, phase2_exprs = [], []
    for spec in aggs:
        phase1_exprs.append(agg_column(spec))
        if spec.func in ("count", "sum"):
            phase2_exprs.append(F.sum(F.col(spec.alias)).alias(spec.alias))
        elif spec.func == "min":
            phase2_exprs.append(F.min(F.col(spec.alias)).alias(spec.alias))
        else:  # max
            phase2_exprs.append(F.max(F.col(spec.alias)).alias(spec.alias))

    partial = salted.groupBy(*keys, salt_col).agg(*phase1_exprs)
    return partial.groupBy(*keys).agg(*phase2_exprs)


def benchmark_session_config(
    scenario: str,
    *,
    shuffle_partitions: int = BENCHMARK_SHUFFLE_PARTITIONS,
    ui_port: int = BENCHMARK_UI_PORT,
) -> dict[str, str]:
    """返回 T5 某个压测场景的 Spark 配置字典（纯 Python，可宿主机单测）。"""
    name = str(scenario).strip().lower()
    if name not in ("baseline", "optimized"):
        raise ValueError(f"未知压测场景: {scenario!r}（可选 baseline / optimized）")
    if int(shuffle_partitions) < 1:
        raise ValueError("shuffle_partitions 必须 >= 1")
    common: dict[str, str] = {
        "spark.driver.memory": BENCHMARK_DRIVER_MEMORY,
        "spark.driver.maxResultSize": BENCHMARK_MAX_RESULT_SIZE,
        "spark.sql.shuffle.partitions": str(int(shuffle_partitions)),
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": BENCHMARK_ADVISORY_PARTITION_SIZE,
        "spark.sql.session.timeZone": "Asia/Shanghai",
        "spark.sql.parquet.compression.codec": "snappy",
        "spark.ui.enabled": "true",
        "spark.ui.port": str(int(ui_port)),
        "spark.ui.bindAddress": "127.0.0.1",
    }
    if name == "baseline":
        specific = {
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.adaptive.coalescePartitions.enabled": "false",
            "spark.sql.adaptive.skewJoin.enabled": "false",
            "spark.sql.autoBroadcastJoinThreshold": "-1",
        }
    else:
        specific = {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.autoBroadcastJoinThreshold": str(BENCHMARK_AUTO_BROADCAST_BYTES),
        }
    return {**common, **specific}


def build_benchmark_session(
    scenario: str,
    *,
    app_name: str | None = None,
    shuffle_partitions: int = BENCHMARK_SHUFFLE_PARTITIONS,
    ui_port: int = BENCHMARK_UI_PORT,
):
    """创建压测用 SparkSession（local[2]、driver 1536m；不启用 Hive，不触碰 Derby）。"""
    from pyspark.sql import SparkSession

    conf = benchmark_session_config(scenario, shuffle_partitions=shuffle_partitions, ui_port=ui_port)
    builder = SparkSession.builder.appName(app_name or f"bigdata-gov-t5-{scenario}").master(BENCHMARK_MASTER)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark