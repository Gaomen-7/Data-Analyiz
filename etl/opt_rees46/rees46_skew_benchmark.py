#!/usr/bin/env python3
"""OPT-REAL-1 — 353 万行真实 NULL/brand 倾斜 PySpark A/B 压测（Baseline vs Optimized）。

真实倾斜特征：REES46 2019-Dec 的 `brand` 缺失 1,510,289 行（42.74%），清洗时归一化为 `brand_key='UNKNOWN'`，
天然形成占比 ~42.74% 的超热点分组键（其余 252 个真实品牌合计 ~57%）。

同口径 A/B（输入均为 OPT DWD 有效表 `warehouse_hdfs/_opt_rees46/dwd/dwd_events`，3,533,268 行）：
  * baseline ：关 AQE / 关自动广播（`autoBroadcastJoinThreshold=-1`），events 与 dim_brand 按 brand_key 做
               SortMerge Join（3.53M 行宽依赖 Shuffle，UNKNOWN 热点全落同一 reduce 分区）+ 单相分组聚合。
  * optimized：开 AQE + 显式 `broadcast(dim_brand)`（events 零 Shuffle Join）+ 对 brand_key 聚合做两阶段 Salting
               （行级哈希 `xxhash64(user_id, product_id, event_time)` 加盐 0..N-1 → 局部聚合 → 去盐全局汇总，
               见 `etl/spark/skew_ops.py::two_phase_salted_aggregate`）。

硬指标（100% 数值等价）：
  * Baseline 与 Optimized 逐品牌 8 字段完全一致（brand_key / is_unknown / category_cnt / 四类事件计数 / purchase_gmv）；
  * 品牌数 253（252 真实品牌 + UNKNOWN）、总事件 3,533,268、正向购买 GMV 1,078,164.53（分整数 107,816,453）逐品牌 0 差异。

指标采集：复用 T5 同一套 Spark UI REST（AppStatusStore）+ `time.perf_counter`：
端到端 wall、倾斜/最慢 Stage 耗时、Task 耗时 max/median/p95 与倾斜比、分区行数倾斜比、
Shuffle Read/Write 字节与记录数、Spill 字节、物理计划算子。

CLI（容器内，仓库根目录 /home/src）：
  python -m etl.opt_rees46.rees46_skew_benchmark --mode both \
      --root /data/hdfs_warehouse/_opt_rees46 \
      --output /home/src/logs/opt_rees46_skew_benchmark.json --work-dir /tmp/opt_rees46_bench
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import pyarrow.parquet as pq

from etl.opt_rees46.rees46_common import (
    ANCHORS,
    DATA_SOURCE_TAG,
    NODE,
    SOURCE_NAME,
    UNKNOWN_KEY,
    Rees46Layout,
    decimal_to_cents,
    format_cents,
    write_json_atomic,
)
from etl.spark.skew_ops import (
    BENCHMARK_SHUFFLE_PARTITIONS,
    BENCHMARK_UI_PORT,
    DEFAULT_SALT_BUCKETS,
    SaltedAgg,
    agg_column,
    benchmark_session_config,
    build_benchmark_session,
    two_phase_salted_aggregate,
)
from etl.spark.spark_skew_benchmark import (
    attach_action_window,
    collect_spark_metrics,
    summarize_physical_plan,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SCENARIOS: tuple[str, ...] = ("baseline", "optimized")
DEFAULT_ROOT = "/data/hdfs_warehouse/_opt_rees46"
DEFAULT_OUTPUT = "/home/src/logs/opt_rees46_skew_benchmark.json"
# 真实 353 万行建议盐桶数：UNKNOWN 热点 151 万行 / 16 桶 ≈ 9.4 万行/桶，分布贴近 32 个 shuffle 分区均值
DEFAULT_OPT_SALT_BUCKETS = 16

SUMMARY_COLUMNS: tuple[str, ...] = (
    "brand_key", "is_unknown", "category_cnt", "total_events",
    "view_cnt", "cart_cnt", "remove_from_cart_cnt", "purchase_cnt", "purchase_gmv",
)
INT_FIELDS: tuple[str, ...] = ("category_cnt", "total_events", "view_cnt", "cart_cnt", "remove_from_cart_cnt", "purchase_cnt")

BENCH_ANCHORS: dict[str, int] = {
    "brand_cnt": ANCHORS["brand_keys"],
    "total_events": ANCHORS["valid_rows"],
    "view_cnt": ANCHORS["valid_event_counts"]["view"],
    "cart_cnt": ANCHORS["valid_event_counts"]["cart"],
    "remove_from_cart_cnt": ANCHORS["valid_event_counts"]["remove_from_cart"],
    "purchase_cnt": ANCHORS["valid_event_counts"]["purchase"],
    "purchase_gmv_cents": ANCHORS["positive_purchase_gmv_cents"],
}


@dataclass
class BenchmarkOptions:
    mode: str = "both"
    salt_buckets: int = DEFAULT_OPT_SALT_BUCKETS
    shuffle_partitions: int = BENCHMARK_SHUFFLE_PARTITIONS
    ui_port: int = BENCHMARK_UI_PORT
    root: Path = field(default_factory=lambda: Path(DEFAULT_ROOT))
    output_file: Path = field(default_factory=lambda: Path(DEFAULT_OUTPUT))
    work_dir: Path = field(default_factory=lambda: Path(tempfile.gettempdir()) / "opt_rees46_bench")


# ---------------------------------------------------------------------------
# 纯 Python：品牌汇总读取、等价性比较、锚点核对、对比摘要
# ---------------------------------------------------------------------------
def read_brand_summary(path: str | Path) -> list[dict[str, Any]]:
    table = pq.read_table(str(path), columns=list(SUMMARY_COLUMNS))
    data = table.to_pydict()
    rows: list[dict[str, Any]] = []
    for i in range(table.num_rows):
        row: dict[str, Any] = {
            "brand_key": data["brand_key"][i],
            "is_unknown": bool(data["is_unknown"][i]),
        }
        for f in INT_FIELDS:
            row[f] = int(data[f][i] or 0)
        row["purchase_gmv_cents"] = decimal_to_cents(data["purchase_gmv"][i])
        rows.append(row)
    return rows


def brand_totals_cents(rows: Sequence[dict[str, Any]]) -> dict[str, int]:
    totals = {"brand_cnt": len(rows), **{f: 0 for f in INT_FIELDS}, "purchase_gmv_cents": 0}
    for row in rows:
        for f in INT_FIELDS:
            totals[f] += int(row[f])
        totals["purchase_gmv_cents"] += int(row["purchase_gmv_cents"])
    return totals


def format_totals(totals: dict[str, int]) -> dict[str, Any]:
    out: dict[str, Any] = {"brand_cnt": totals.get("brand_cnt", 0)}
    for f in INT_FIELDS:
        out[f] = totals.get(f, 0)
    out["purchase_gmv"] = format_cents(totals.get("purchase_gmv_cents", 0))
    return out


def check_brand_anchors(totals: dict[str, int], anchors: dict[str, int] | None = None) -> dict[str, Any]:
    a = anchors or BENCH_ANCHORS
    checks = []
    for metric, expected in a.items():
        actual = int(totals.get(metric, 0))
        is_money = metric.endswith("_cents")
        checks.append(
            {
                "metric": metric,
                "expected": format_cents(expected) if is_money else expected,
                "actual": format_cents(actual) if is_money else actual,
                "passed": actual == expected,
            }
        )
    failed = [c["metric"] for c in checks if not c["passed"]]
    return {"passed": not failed, "failed_metrics": failed, "checks": checks}


def compare_brand_summaries(
    base_rows: Sequence[dict[str, Any]],
    opt_rows: Sequence[dict[str, Any]],
    max_examples: int = 5,
) -> dict[str, Any]:
    """逐品牌行级数值等价性比较（键 = brand_key；字段含维度属性 + 四类事件计数 + GMV 分）。"""
    compare_fields = ("is_unknown", *INT_FIELDS, "purchase_gmv_cents")
    base_map = {r["brand_key"]: r for r in base_rows}
    opt_map = {r["brand_key"]: r for r in opt_rows}
    if len(base_map) != len(base_rows) or len(opt_map) != len(opt_rows):
        raise ValueError("品牌汇总存在重复 brand_key")
    keys_b, keys_o = set(base_map), set(opt_map)
    only_b = sorted(keys_b - keys_o)
    only_o = sorted(keys_o - keys_b)
    field_mismatches = {f: 0 for f in compare_fields}
    mismatched_rows = 0
    examples: list[dict[str, Any]] = []
    for key in sorted(keys_b & keys_o):
        row_bad = False
        for f in compare_fields:
            if base_map[key][f] != opt_map[key][f]:
                row_bad = True
                field_mismatches[f] += 1
                if len(examples) < max_examples:
                    examples.append({"brand_key": key, "field": f, "baseline": base_map[key][f], "optimized": opt_map[key][f]})
        if row_bad:
            mismatched_rows += 1

    base_tot = brand_totals_cents(base_rows)
    opt_tot = brand_totals_cents(opt_rows)
    diff = {k: base_tot[k] - opt_tot[k] for k in base_tot}
    diff_zero = all(v == 0 for v in diff.values())
    exact_match = not only_b and not only_o and mismatched_rows == 0 and diff_zero
    return {
        "rows_baseline": len(base_rows),
        "rows_optimized": len(opt_rows),
        "key_set_equal": not only_b and not only_o,
        "only_in_baseline_count": len(only_b),
        "only_in_baseline_sample": only_b[:10],
        "only_in_optimized_count": len(only_o),
        "only_in_optimized_sample": only_o[:10],
        "rows_compared": len(keys_b & keys_o),
        "mismatched_rows": mismatched_rows,
        "field_mismatches": field_mismatches,
        "mismatch_examples": examples,
        "totals_baseline": format_totals(base_tot),
        "totals_optimized": format_totals(opt_tot),
        "diff": {**{k: diff[k] for k in diff if k != "purchase_gmv_cents"}, "purchase_gmv": format_cents(diff["purchase_gmv_cents"]), "purchase_gmv_cents": diff["purchase_gmv_cents"]},
        "diff_zero": diff_zero,
        "exact_match": exact_match,
    }


def _stage_brief(stage: dict[str, Any] | None) -> dict[str, Any] | None:
    if not stage:
        return None
    keys = (
        "stage_id", "name", "num_tasks", "stage_duration_sec", "stage_exec_sec",
        "task_duration_ms", "records_basis", "records", "top_partitions",
        "shuffle_read_bytes", "shuffle_write_bytes", "memory_bytes_spilled", "disk_bytes_spilled",
    )
    return {k: stage.get(k) for k in keys}


def _speedup(base: float | None, opt: float | None) -> tuple[float | None, float | None]:
    if base is None or opt is None or opt <= 0:
        return None, None
    return round(base / opt, 2), round((base - opt) / base * 100.0, 2) if base > 0 else None


def build_comparison(base_worker: dict[str, Any], opt_worker: dict[str, Any]) -> dict[str, Any]:
    """Baseline vs Optimized 核心对比（端到端耗时 / 倾斜 Stage / Task 分布 / Shuffle / Spill / 物理计划）。"""
    bm = base_worker.get("spark_metrics") or {}
    om = opt_worker.get("spark_metrics") or {}
    b_slow, o_slow = bm.get("slowest_stage"), om.get("slowest_stage")
    b_skew_raw, o_skew_raw = bm.get("most_skewed_stage"), om.get("most_skewed_stage")
    # Baseline 存在明显倾斜 Stage；Optimized 打散后不再有 stage 触发倾斜阈值（most_skewed_stage 为空），
    # 此时回退到最慢 Stage 作为“聚合 Stage”参照，保证 A/B 两列都有可比的 Task/分区分布指标。
    b_skew = b_skew_raw or b_slow
    o_skew = o_skew_raw or o_slow
    b_tot, o_tot = bm.get("totals") or {}, om.get("totals") or {}
    b_elapsed = (base_worker.get("timings") or {}).get("pipeline_elapsed_sec")
    o_elapsed = (opt_worker.get("timings") or {}).get("pipeline_elapsed_sec")
    speedup, reduction_pct = _speedup(b_elapsed, o_elapsed)
    b_span = (bm.get("action_window") or {}).get("jobs_span_sec")
    o_span = (om.get("action_window") or {}).get("jobs_span_sec")
    span_speedup, span_reduction = _speedup(b_span, o_span)
    b_task = (b_skew or {}).get("task_duration_ms") or {}
    o_task = (o_skew or {}).get("task_duration_ms") or {}
    return {
        "pipeline_elapsed_sec": {"baseline": b_elapsed, "optimized": o_elapsed, "speedup": speedup, "reduction_pct": reduction_pct},
        "jobs_span_sec": {"baseline": b_span, "optimized": o_span, "speedup": span_speedup, "reduction_pct": span_reduction},
        "slowest_stage": {"baseline": _stage_brief(b_slow), "optimized": _stage_brief(o_slow)},
        "most_skewed_stage": {"baseline": _stage_brief(b_skew), "optimized": _stage_brief(o_skew)},
        "skewed_stage_source": {
            "baseline": "most_skewed_stage" if b_skew_raw else "slowest_stage_fallback",
            "optimized": "most_skewed_stage" if o_skew_raw else "slowest_stage_fallback",
        },
        "partition_records_basis": {
            "baseline": (b_skew or {}).get("records_basis"),
            "optimized": (o_skew or {}).get("records_basis"),
        },
        "skewed_stage_task_duration_ms": {
            "baseline": {"max": b_task.get("max"), "median": b_task.get("median"), "p95": b_task.get("p95"), "max_over_median": b_task.get("max_over_median")},
            "optimized": {"max": o_task.get("max"), "median": o_task.get("median"), "p95": o_task.get("p95"), "max_over_median": o_task.get("max_over_median")},
        },
        "task_duration_max_ms": {"baseline": b_task.get("max"), "optimized": o_task.get("max")},
        "task_duration_skew_max_over_median": {"baseline": b_task.get("max_over_median"), "optimized": o_task.get("max_over_median")},
        "partition_records_skew_max_over_median": {
            "baseline": ((b_skew or {}).get("records") or {}).get("max_over_median"),
            "optimized": ((o_skew or {}).get("records") or {}).get("max_over_median"),
        },
        "top_partition_records": {
            "baseline": ((b_skew or {}).get("records") or {}).get("max"),
            "optimized": ((o_skew or {}).get("records") or {}).get("max"),
        },
        "top1_partition_share_pct": {
            "baseline": _top1_share(b_skew),
            "optimized": _top1_share(o_skew),
        },
        "shuffle_read_bytes": {"baseline": b_tot.get("shuffle_read_bytes"), "optimized": o_tot.get("shuffle_read_bytes")},
        "shuffle_write_bytes": {"baseline": b_tot.get("shuffle_write_bytes"), "optimized": o_tot.get("shuffle_write_bytes")},
        "shuffle_read_records": {"baseline": b_tot.get("shuffle_read_records"), "optimized": o_tot.get("shuffle_read_records")},
        "shuffle_write_records": {"baseline": b_tot.get("shuffle_write_records"), "optimized": o_tot.get("shuffle_write_records")},
        "spill_bytes": {
            "baseline": int(b_tot.get("memory_bytes_spilled", 0)) + int(b_tot.get("disk_bytes_spilled", 0)),
            "optimized": int(o_tot.get("memory_bytes_spilled", 0)) + int(o_tot.get("disk_bytes_spilled", 0)),
            "memory_bytes_spilled": {"baseline": int(b_tot.get("memory_bytes_spilled", 0)), "optimized": int(o_tot.get("memory_bytes_spilled", 0))},
            "disk_bytes_spilled": {"baseline": int(b_tot.get("disk_bytes_spilled", 0)), "optimized": int(o_tot.get("disk_bytes_spilled", 0))},
        },
        "output_part_files": {"baseline": base_worker.get("output_part_files"), "optimized": opt_worker.get("output_part_files")},
        "physical_plan_operators": {
            "baseline": (base_worker.get("physical_plan") or {}).get("operator_counts"),
            "optimized": (opt_worker.get("physical_plan") or {}).get("operator_counts"),
        },
    }


def _top1_share(stage: dict[str, Any] | None) -> float | None:
    if not stage:
        return None
    rec = stage.get("records") or {}
    top = rec.get("max")
    total = stage.get("shuffle_read_records") or 0
    if not total:
        # Optimized 的聚合 Stage 是 map 侧局部聚合（无 Shuffle Read），用本 Stage Shuffle Write 记录均值推算总量
        mean, count = rec.get("mean"), rec.get("count")
        if mean is not None and count:
            total = float(mean) * float(count)
    if not total or top is None:
        return None
    return round(float(top) * 100.0 / float(total), 2)


# ---------------------------------------------------------------------------
# Spark 转换（容器内单测可直接调用）
# ---------------------------------------------------------------------------
def load_benchmark_inputs(spark, layout: Rees46Layout):
    events = spark.read.parquet(str(layout.dwd_events)).select(
        "event_time", "event_type", "product_id", "user_id", "brand_key", "price"
    )
    dim = spark.read.parquet(str(layout.dim_brand)).select("brand_key", "is_unknown", "category_cnt")
    return events, dim


def build_brand_aggregate(events, dim, scenario: str, *, salt_buckets: int = DEFAULT_OPT_SALT_BUCKETS):
    """按 brand_key 品牌粒度汇总（9 列）。

    baseline ：SortMerge Join（无广播）+ 单相 groupBy 聚合；
    optimized：Broadcast 维表 + 两阶段 Salting 聚合（行级盐源 user_id/product_id/event_time）。
    """
    from pyspark.sql import functions as F

    if scenario not in SCENARIOS:
        raise ValueError(f"未知压测场景: {scenario!r}（可选 {SCENARIOS}）")
    if salt_buckets < 2:
        raise ValueError("salt_buckets 至少为 2（1 桶等价于不加盐）")
    dim_small = dim.select("brand_key", "is_unknown", "category_cnt")
    if scenario == "baseline":
        joined = events.join(dim_small, "brand_key", "inner")
    else:
        joined = events.join(F.broadcast(dim_small), "brand_key", "inner")

    price_d = F.col("price").cast("decimal(18,2)")

    def _flag(event: str):
        return F.when(F.col("event_type") == F.lit(event), F.lit(1)).otherwise(F.lit(0)).cast("long")

    prepared = joined.select(
        "brand_key",
        "is_unknown",
        "category_cnt",
        # 行级盐源列原样透传；baseline 单相聚合不读取它们，optimized 两阶段 Salting 用它们决定盐桶（保持各品牌行均匀打散）
        "user_id",
        "product_id",
        "event_time",
        _flag("view").alias("_is_view"),
        _flag("cart").alias("_is_cart"),
        _flag("remove_from_cart").alias("_is_remove"),
        _flag("purchase").alias("_is_purchase"),
        F.when(F.col("event_type") == F.lit("purchase"), price_d)
        .otherwise(F.lit(0).cast("decimal(18,2)"))
        .alias("_purchase_gmv"),
    )
    aggs = [
        SaltedAgg("total_events", "count", None),
        SaltedAgg("view_cnt", "sum", "_is_view"),
        SaltedAgg("cart_cnt", "sum", "_is_cart"),
        SaltedAgg("remove_from_cart_cnt", "sum", "_is_remove"),
        SaltedAgg("purchase_cnt", "sum", "_is_purchase"),
        SaltedAgg("purchase_gmv", "sum", "_purchase_gmv"),
    ]
    group_cols = ["brand_key", "is_unknown", "category_cnt"]
    if scenario == "baseline":
        out = prepared.groupBy(*group_cols).agg(*[agg_column(a) for a in aggs])
    else:
        out = two_phase_salted_aggregate(
            prepared,
            group_cols,
            aggs,
            salt_source_cols=["user_id", "product_id", "event_time"],
            salt_buckets=salt_buckets,
        )
    return out.select(
        F.col("brand_key"),
        F.col("is_unknown"),
        F.col("category_cnt").cast("long").alias("category_cnt"),
        F.col("total_events").cast("long").alias("total_events"),
        F.col("view_cnt").cast("long").alias("view_cnt"),
        F.col("cart_cnt").cast("long").alias("cart_cnt"),
        F.col("remove_from_cart_cnt").cast("long").alias("remove_from_cart_cnt"),
        F.col("purchase_cnt").cast("long").alias("purchase_cnt"),
        F.col("purchase_gmv").cast("decimal(18,2)").alias("purchase_gmv"),
    )


# ---------------------------------------------------------------------------
# Worker：单场景独立子进程 + 独立 SparkSession
# ---------------------------------------------------------------------------
def run_worker(
    *,
    scenario: str,
    salt_buckets: int,
    shuffle_partitions: int,
    ui_port: int,
    root: Path | str,
    work_dir: Path | str,
    result_file: Path | str,
) -> dict[str, Any]:
    layout = Rees46Layout.from_root(root)
    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    worker_started_epoch = time.time()
    t_start = time.perf_counter()

    t0 = time.perf_counter()
    spark = build_benchmark_session(
        scenario,
        app_name=f"opt-rees46-{scenario}",
        shuffle_partitions=shuffle_partitions,
        ui_port=ui_port,
    )
    session_boot_sec = time.perf_counter() - t0
    sc = spark.sparkContext
    app_id = sc.applicationId
    ui_web_url = sc.uiWebUrl
    conf_all = dict(sc.getConf().getAll())
    effective_conf = {k: v for k, v in conf_all.items() if k.startswith(("spark.sql.adaptive", "spark.sql.autoBroadcast", "spark.driver", "spark.master", "spark.sql.shuffle"))}
    result: dict[str, Any] = {
        "scenario": scenario,
        "app_id": app_id,
        "spark_version": spark.version,
        "spark_config": effective_conf,
        "timings": {},
        "physical_plan": {},
        "spark_metrics": {},
    }
    try:
        events, dim = load_benchmark_inputs(spark, layout)
        out = build_brand_aggregate(events, dim, scenario, salt_buckets=salt_buckets)
        out_dir = work_dir / f"{scenario}_out"
        if out_dir.exists():
            shutil.rmtree(out_dir)

        t1 = time.perf_counter()
        action_start_epoch = time.time()
        out.write.mode("overwrite").parquet(str(out_dir))  # 唯一 Action：品牌汇总写 /tmp 临时目录
        action_end_epoch = time.time()
        pipeline_elapsed_sec = time.perf_counter() - t1

        try:
            plan_summary = summarize_physical_plan(out._jdf.queryExecution().executedPlan().toString())
        except Exception as exc:  # noqa: BLE001
            plan_summary = {"error": f"{type(exc).__name__}: {exc}"}
        try:
            spark_metrics = collect_spark_metrics(ui_web_url, app_id)
            attach_action_window(spark_metrics, action_start_epoch, action_end_epoch)
        except Exception as exc:  # noqa: BLE001
            spark_metrics = {"error": f"{type(exc).__name__}: {exc}"}

        result.update(
            {
                "output_path": str(out_dir),
                "output_part_files": len(list(out_dir.glob("part-*.parquet"))),
                "physical_plan": plan_summary,
                "spark_metrics": spark_metrics,
                "timings": {
                    "session_boot_sec": round(session_boot_sec, 3),
                    "pipeline_elapsed_sec": round(pipeline_elapsed_sec, 3),
                    "session_boot_plus_pipeline_sec": round(session_boot_sec + pipeline_elapsed_sec, 3),
                },
            }
        )
    finally:
        t_stop = time.perf_counter()
        try:
            spark.stop()
        finally:
            spark_stop_sec = time.perf_counter() - t_stop

    result["timings"].update(
        {
            "spark_stop_sec": round(spark_stop_sec, 3),
            "worker_total_sec": round(time.perf_counter() - t_start, 3),
        }
    )
    result["worker_started_epoch"] = round(worker_started_epoch, 3)
    result["worker_finished_epoch"] = round(time.time(), 3)
    write_json_atomic(result_file, result)
    return result


def _run_worker_subprocess(
    *,
    scenario: str,
    salt_buckets: int,
    shuffle_partitions: int,
    ui_port: int,
    root: Path,
    work_dir: Path,
) -> tuple[dict[str, Any], dict[str, float]]:
    result_file = work_dir / f"{scenario}.json"
    log_file = work_dir / f"{scenario}.log"
    if result_file.exists():
        result_file.unlink()
    cmd = [
        sys.executable, "-m", "etl.opt_rees46.rees46_skew_benchmark",
        "--worker-scenario", scenario,
        "--salt-buckets", str(salt_buckets),
        "--shuffle-partitions", str(shuffle_partitions),
        "--ui-port", str(ui_port),
        "--root", str(root),
        "--work-dir", str(work_dir),
        "--result-file", str(result_file),
    ]
    start_epoch = time.time()
    with open(log_file, "w", encoding="utf-8") as handle:
        proc = subprocess.run(cmd, cwd=str(REPO_ROOT), stdout=handle, stderr=subprocess.STDOUT, check=False)
    end_epoch = time.time()
    if proc.returncode != 0 or not result_file.is_file():
        tail = "\n".join(log_file.read_text(encoding="utf-8", errors="replace").splitlines()[-40:])
        raise RuntimeError(f"OPT-REAL-1 worker 失败 scenario={scenario} rc={proc.returncode}；日志尾部：\n{tail}")
    return json.loads(result_file.read_text(encoding="utf-8")), {
        "start_epoch": round(start_epoch, 3),
        "end_epoch": round(end_epoch, 3),
    }


def run_benchmark(options: BenchmarkOptions) -> dict[str, Any]:
    root = Path(options.root)
    layout = Rees46Layout.from_root(root)
    if not layout.dwd_events.exists():
        raise FileNotFoundError(f"DWD 表不存在，请先运行 rees46_etl: {layout.dwd_events}")
    if int(options.salt_buckets) < 2:
        raise ValueError("salt_buckets 至少为 2（1 桶等价于不加盐，无法打散倾斜）")
    options.work_dir.mkdir(parents=True, exist_ok=True)
    scenario_list = SCENARIOS if options.mode == "both" else (options.mode,)

    worker_results: dict[str, dict[str, Any]] = {}
    windows: dict[str, dict[str, float]] = {}
    for idx, scenario in enumerate(scenario_list):
        worker_results[scenario], windows[scenario] = _run_worker_subprocess(
            scenario=scenario,
            salt_buckets=options.salt_buckets,
            shuffle_partitions=options.shuffle_partitions,
            ui_port=options.ui_port + idx,
            root=root,
            work_dir=options.work_dir,
        )

    run_record: dict[str, Any] = {
        "label": "real_1x_rees46_2019_dec",
        "data_scope": "真实数据 REES46 2019-Dec：DWD 有效表 3,533,268 行 × dim_brand 253 行（brand 缺失归一化 UNKNOWN 为天然热点键）",
        "worker_windows": windows,
        "scenarios": {},
    }
    rows_by_scenario: dict[str, list[dict[str, Any]]] = {}
    totals_by_scenario: dict[str, dict[str, int]] = {}
    for scenario in scenario_list:
        worker = worker_results[scenario]
        rows = read_brand_summary(worker["output_path"])
        totals = brand_totals_cents(rows)
        rows_by_scenario[scenario] = rows
        totals_by_scenario[scenario] = totals
        unknown_row = next((r for r in rows if r["brand_key"] == UNKNOWN_KEY), None)
        worker["brand_summary"] = {
            "totals": format_totals(totals),
            "hot_key": {
                "brand_key": UNKNOWN_KEY,
                "total_events": int(unknown_row["total_events"]) if unknown_row else 0,
                "share_pct": round(unknown_row["total_events"] * 100.0 / totals["total_events"], 4) if unknown_row and totals["total_events"] else None,
                "purchase_gmv": format_cents(int(unknown_row["purchase_gmv_cents"])) if unknown_row else None,
            },
        }
        worker["anchor_check"] = check_brand_anchors(totals)
        run_record["scenarios"][scenario] = worker

    if options.mode == "both":
        equivalence = compare_brand_summaries(rows_by_scenario["baseline"], rows_by_scenario["optimized"])
        anchors_b = check_brand_anchors(totals_by_scenario["baseline"])
        anchors_o = check_brand_anchors(totals_by_scenario["optimized"])
        equivalence["anchor_check_baseline"] = anchors_b
        equivalence["anchor_check_optimized"] = anchors_o
        equivalence["passed"] = bool(equivalence["exact_match"] and anchors_b["passed"] and anchors_o["passed"])
        run_record["equivalence"] = equivalence
        run_record["comparison"] = build_comparison(worker_results["baseline"], worker_results["optimized"])
    else:
        run_record["equivalence"] = {"skipped": True, "reason": "仅运行单一场景（--mode 非 both）"}

    baseline_cfg = benchmark_session_config("baseline", shuffle_partitions=options.shuffle_partitions, ui_port=options.ui_port)
    optimized_cfg = benchmark_session_config("optimized", shuffle_partitions=options.shuffle_partitions, ui_port=options.ui_port)
    passed = options.mode != "both" or bool(run_record["equivalence"]["passed"])
    payload: dict[str, Any] = {
        "task": "OPT-REAL-1",
        "stage": "REES46_SKEW_BENCHMARK",
        "node": NODE,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "script": "etl/opt_rees46/rees46_skew_benchmark.py",
        "data_source_tag": DATA_SOURCE_TAG,
        "data_source": SOURCE_NAME,
        "data_source_note": "真实公开电商事件流（REES46 2019-12），非仿真数据；输入为 OPT 独立 DWD 有效表 3,533,268 行（原始 3,533,286 行中 18 行负价已隔离）",
        "description": (
            "同口径 A/B：Baseline（AQE/广播关闭，按 brand_key SortMerge Join 维表 + 单相分组聚合）vs "
            "Optimized（AQE + 显式 Broadcast 维表 + brand_key 两阶段 Salting 聚合，行级盐源 user_id/product_id/event_time）"
        ),
        "environment": {
            "spark_master": "local[2]",
            "spark_version": worker_results[scenario_list[0]].get("spark_version"),
            "driver_memory": "1536m",
            "driver_max_result_size": "512m",
            "shuffle_partitions": options.shuffle_partitions,
            "salt_buckets": options.salt_buckets,
            "hive_enabled": False,
            "execution_model": "每个场景独立子进程 + 独立 SparkSession 顺序执行；Action 写 /tmp 临时 Parquet；每轮 spark.stop() 且子进程退出释放 JVM；mage-etl mem_limit=4.5GiB 未调整",
            "metrics_source": "Spark UI REST API（AppStatusStore，与 SparkListener 同源）+ time.perf_counter 精确计时",
            "baseline_config": {k: baseline_cfg[k] for k in sorted(baseline_cfg) if k.startswith(("spark.sql.adaptive", "spark.sql.autoBroadcast", "spark.driver", "spark.sql.shuffle"))},
            "optimized_config": {k: optimized_cfg[k] for k in sorted(optimized_cfg) if k.startswith(("spark.sql.adaptive", "spark.sql.autoBroadcast", "spark.driver", "spark.sql.shuffle"))},
        },
        "reference_anchors": {k: (format_cents(v) if k.endswith("_cents") else v) for k, v in BENCH_ANCHORS.items()},
        "runs": [run_record],
        "passed": passed,
        "errors": [] if passed else ["Baseline 与 Optimized 等价性/锚点核对未通过"],
    }
    if options.mode == "both":
        eq = run_record["equivalence"]
        cmp_ = run_record["comparison"]
        payload["headline"] = {
            "equivalence_passed": eq["passed"],
            "exact_match": eq["exact_match"],
            "diff_zero": eq["diff_zero"],
            "brand_cnt": eq["totals_baseline"]["brand_cnt"],
            "total_events": eq["totals_baseline"]["total_events"],
            "purchase_gmv": eq["totals_baseline"]["purchase_gmv"],
            "hot_key": run_record["scenarios"]["baseline"]["brand_summary"]["hot_key"],
            "pipeline_elapsed_sec": cmp_["pipeline_elapsed_sec"],
            "jobs_span_sec": cmp_["jobs_span_sec"],
            "task_duration_max_ms": cmp_["task_duration_max_ms"],
            "task_duration_skew_max_over_median": cmp_["task_duration_skew_max_over_median"],
            "partition_records_skew_max_over_median": cmp_["partition_records_skew_max_over_median"],
            "top_partition_records": cmp_["top_partition_records"],
            "shuffle_read_bytes": cmp_["shuffle_read_bytes"],
            "shuffle_write_bytes": cmp_["shuffle_write_bytes"],
            "spill_bytes": cmp_["spill_bytes"],
            "output_part_files": cmp_["output_part_files"],
        }
    return payload


def print_brief(payload: dict[str, Any], output_file: Path | str) -> None:
    print(f"[OPT-REAL-1 BENCH] 写入 {output_file}")
    for run in payload.get("runs", []):
        for scenario, worker in run["scenarios"].items():
            totals = worker["brand_summary"]["totals"]
            skew = (worker.get("spark_metrics") or {}).get("most_skewed_stage") or {}
            task_d = skew.get("task_duration_ms") or {}
            recs = skew.get("records") or {}
            print(
                f"  - {scenario}: pipeline={worker['timings']['pipeline_elapsed_sec']}s "
                f"most_skewed_stage={skew.get('stage_id')} stage_span={skew.get('stage_duration_sec')}s "
                f"task_max={task_d.get('max')}ms task_skew={task_d.get('max_over_median')}x "
                f"partition_skew={recs.get('max_over_median')}x top_partition={recs.get('max')} "
                f"brands={totals['brand_cnt']} events={totals['total_events']} gmv={totals['purchase_gmv']} "
                f"shuffle_w={worker['spark_metrics']['totals']['shuffle_write_bytes']}B "
                f"spill={worker['spark_metrics']['totals']['memory_bytes_spilled'] + worker['spark_metrics']['totals']['disk_bytes_spilled']}B "
                f"out_files={worker['output_part_files']}"
            )
        eq = run.get("equivalence") or {}
        if "exact_match" in eq:
            print(
                f"  - equivalence: passed={eq['passed']} exact_match={eq['exact_match']} rows_compared={eq['rows_compared']} "
                f"mismatched_rows={eq['mismatched_rows']} diff={eq['diff']}"
            )
            cmp_ = run.get("comparison") or {}
            pe = cmp_.get("pipeline_elapsed_sec", {})
            print(f"  - speedup: pipeline {pe.get('baseline')}s -> {pe.get('optimized')}s speedup={pe.get('speedup')}x reduction={pe.get('reduction_pct')}%")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="OPT-REAL-1 353 万行 REES46 真实倾斜 PySpark A/B 压测")
    parser.add_argument("--mode", choices=("both", "baseline", "optimized"), default="both")
    parser.add_argument("--salt-buckets", type=int, default=DEFAULT_OPT_SALT_BUCKETS, help=f"Salting 盐桶数（默认 {DEFAULT_OPT_SALT_BUCKETS}）")
    parser.add_argument("--shuffle-partitions", type=int, default=BENCHMARK_SHUFFLE_PARTITIONS)
    parser.add_argument("--ui-port", type=int, default=BENCHMARK_UI_PORT)
    parser.add_argument("--root", default=os.getenv("OPT_REES46_ROOT", DEFAULT_ROOT), help="OPT 独立数仓根目录")
    parser.add_argument("--output", default=os.getenv("OPT_REES46_BENCH_FILE", DEFAULT_OUTPUT), help="压测结果 JSON")
    parser.add_argument("--work-dir", default=None, help="临时工作目录（容器内 /tmp）")
    parser.add_argument("--worker-scenario", choices=SCENARIOS, help=argparse.SUPPRESS)
    parser.add_argument("--result-file", help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    work_dir = Path(args.work_dir) if args.work_dir else Path(tempfile.gettempdir()) / "opt_rees46_bench"

    if args.worker_scenario:
        if not args.result_file:
            raise SystemExit("worker 模式需要 --result-file")
        result = run_worker(
            scenario=args.worker_scenario,
            salt_buckets=args.salt_buckets,
            shuffle_partitions=args.shuffle_partitions,
            ui_port=args.ui_port,
            root=args.root,
            work_dir=work_dir,
            result_file=args.result_file,
        )
        print(
            f"[OPT-REAL-1 worker] scenario={result['scenario']} pipeline={result['timings'].get('pipeline_elapsed_sec')}s "
            f"worker_total={result['timings'].get('worker_total_sec')}s"
        )
        return 0

    options = BenchmarkOptions(
        mode=args.mode,
        salt_buckets=args.salt_buckets,
        shuffle_partitions=args.shuffle_partitions,
        ui_port=args.ui_port,
        root=Path(args.root),
        output_file=Path(args.output),
        work_dir=work_dir,
    )
    payload = run_benchmark(options)
    write_json_atomic(options.output_file, payload)
    print_brief(payload, options.output_file)
    return 0 if payload.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())