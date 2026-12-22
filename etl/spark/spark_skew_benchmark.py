#!/usr/bin/env python3
"""BigData-Governance-AI-Ops — T5 PySpark 数据倾斜治理与性能调优 A/B 压测（FR-02.2）

同口径对比同一份真实倾斜数据（ODS `order_items` 114,191 行 × `orders` × `sellers`，Top1 卖家占
19.03% 明细行，Zipf 1.15）上的两套方案：

  * baseline ：关闭 AQE / 自动广播 / 倾斜拆分（`autoBroadcastJoinThreshold=-1`），
               直接对 order_items / orders / sellers 做按 seller_id 的宽依赖 SortMerge Join + 分组聚合。
  * optimized：开启 AQE（coalescePartitions + skewJoin）+ 小维表显式 `broadcast(sellers)` / `broadcast(orders)`，
               热点 `seller_id` 采用两阶段 Salting 聚合（`pyspark.sql.functions.xxhash64` 行级确定性加盐
               0~9 → 局部聚合 → 去盐全局汇总，见 `etl/spark/skew_ops.py`）。

输出（卖家粒度，全部为可分解聚合，保证 Salting 无重复计数/漏算）：
  seller_id, seller_state, item_cnt, price_sum, freight_sum, item_amount,
  delivered_item_cnt, delivered_item_amount

硬指标（数值等价性）：
  * Baseline 与 Optimized 逐卖家行级完全一致；总量锚定 T2/T4 基线：
    卖家 3,000、明细 114,191、明细金额 15,081,711.48、已签收金额 14,576,143.85（diff = 0.00）。
  * 1x 真实数据额外与 T4 落盘的 `warehouse_hdfs/dws/dws_seller_daily` 做逐卖家对账（无损回灌等价验证）。

指标采集（不改 `spark_dwd_build.py`、不触碰 Hive/Derby）：
  * 每轮场景 = 独立子进程 + 独立 SparkSession（`local[2]` / `driver.memory=1536m` /
    `maxResultSize=512m`），顺序执行，Action 写 `/tmp` 临时目录，结束后 `spark.stop()` + 进程退出释放 JVM；
  * 通过 Spark UI REST API（AppStatusStore，与 SparkListener 同源）采集 Stage / Task 耗时分布、分区记录数、
    Shuffle Read/Write 字节与记录数；`time.perf_counter()` 精确计时；执行计划算子计数；
  * 受控放大压测：`--amplify 1,5` 表示 1x 真实数据 + 5x 内存复制（`explode(sequence(1, 5))` 复制明细行，
    卖家分布比例不变；仅作补充压测，与 1x 真实基线严格区分）。

CLI：
  python -m etl.spark.spark_skew_benchmark --mode both --amplify 1,5 --output logs/t5_skew_benchmark.json
  python -m etl.spark.spark_skew_benchmark --mode baseline --amplify 1   # 单场景（SRS FR-02.2 开关）
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Sequence

from etl.spark.skew_ops import (
    BENCHMARK_SHUFFLE_PARTITIONS,
    BENCHMARK_UI_PORT,
    DEFAULT_SALT_BUCKETS,
    build_benchmark_session,
    benchmark_session_config,
    SaltedAgg,
    agg_column,
    two_phase_salted_aggregate,
)
from etl.spark.spark_dwd_build import Layout, list_dt_partitions, write_json_atomic

REPO_ROOT = Path(__file__).resolve().parents[2]
NODE = "T5"
DATA_SOURCE_TAG_DEFAULT = "SYNTHETIC_OLIST_SCHEMA"
SCENARIOS: tuple[str, ...] = ("baseline", "optimized")
MAX_AMPLIFY = 10

SUMMARY_COLUMNS: tuple[str, ...] = (
    "seller_id",
    "seller_state",
    "item_cnt",
    "price_sum",
    "freight_sum",
    "item_amount",
    "delivered_item_cnt",
    "delivered_item_amount",
)
INT_FIELDS: tuple[str, ...] = ("item_cnt", "delivered_item_cnt")
DECIMAL_FIELDS: tuple[str, ...] = ("price_sum", "freight_sum", "item_amount", "delivered_item_amount")
TOTAL_INT_FIELDS: tuple[str, ...] = ("item_cnt", "delivered_item_cnt")
TOTAL_DECIMAL_FIELDS: tuple[str, ...] = ("price_sum", "freight_sum", "item_amount", "delivered_item_amount")

# 1x 真实数据锚点（T2/T4 实测基线，金额单位 BRL，内部以「分」整数比较避免浮点误差）
# seller_cnt = 有明细的活跃卖家 2,909（sellers 维表 3,000 行，其中 91 个卖家无 order_items 明细，
# inner join 后不出现在卖家粒度汇总中；与 T4 dws_seller_daily 的 distinct seller_id 一致）。
ANCHORS_1X: dict[str, int] = {
    "seller_cnt": 2909,
    "item_cnt": 114191,
    "price_sum_cents": 1148312841,          # 11,483,128.41
    "freight_sum_cents": 359858307,          # 3,598,583.07
    "item_amount_cents": 1508171148,         # 15,081,711.48
    "delivered_item_amount_cents": 1457614385,  # 14,576,143.85
}

CONFIG_KEYS_OF_INTEREST: tuple[str, ...] = (
    "spark.master",
    "spark.driver.memory",
    "spark.driver.maxResultSize",
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.session.timeZone",
    "spark.ui.enabled",
    "spark.ui.port",
)

PLAN_OPERATOR_PATTERN = re.compile(
    r"(?<![A-Za-z])(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|"
    r"HashAggregate|SortAggregate|ObjectHashAggregate|AQEShuffleRead|Exchange|Sort)(?![A-Za-z])"
)


# ---------------------------------------------------------------------------
# 选项与纯 Python 工具
# ---------------------------------------------------------------------------
@dataclass
class BenchmarkOptions:
    mode: str = "both"  # both | baseline | optimized
    amplifies: list[int] = field(default_factory=lambda: [1])
    salt_buckets: int = DEFAULT_SALT_BUCKETS
    shuffle_partitions: int = BENCHMARK_SHUFFLE_PARTITIONS
    ui_port: int = BENCHMARK_UI_PORT
    output_file: Path = field(default_factory=lambda: REPO_ROOT / "logs" / "t5_skew_benchmark.json")
    work_dir: Path = field(default_factory=lambda: Path(tempfile.gettempdir()) / "t5_skew_benchmark")


def default_output_file() -> Path:
    env = os.getenv("T5_BENCHMARK_FILE")
    if env:
        return Path(env)
    stats_env = os.getenv("ODS_STATS_FILE")
    if stats_env:
        return Path(stats_env).parent / "t5_skew_benchmark.json"
    return REPO_ROOT / "logs" / "t5_skew_benchmark.json"


def parse_amplify(spec: str | Sequence[int]) -> list[int]:
    """解析放大倍数列表：`"1"` / `"1,5"` / `[1, 5]`；每项为 1..10 的整数且不重复。"""
    if isinstance(spec, str):
        parts = [p.strip() for p in spec.split(",")]
        if not parts or any(not p or not p.isdigit() for p in parts):
            raise ValueError(f"非法 amplify: {spec!r}（示例：1 或 1,5）")
        raw = [int(p) for p in parts]
    else:
        raw = list(spec)
    if not raw:
        raise ValueError("amplify 不能为空")
    out: list[int] = []
    for value in raw:
        if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > MAX_AMPLIFY:
            raise ValueError(f"amplify 需为 1..{MAX_AMPLIFY} 的整数: {value!r}")
        if value in out:
            raise ValueError(f"amplify 重复: {value}")
        out.append(value)
    return out


def parse_spark_time(value: str | None) -> float | None:
    """解析 Spark REST 时间戳（如 `2026-12-22T11:47:58.383GMT`）为 UTC epoch 秒。"""
    if not value:
        return None
    text = value.strip()
    if text.endswith("GMT"):
        text = text[:-3] + "+00:00"
    elif text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Python 3.10 的 fromisoformat 只接受 3/6 位小数秒；统一补齐为 6 位以兼容 .0 / .383 等格式
    match = re.match(r"^(.*T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(.*)$", text)
    if match:
        frac = ((match.group(2) or "")[:6]).ljust(6, "0")
        text = f"{match.group(1)}.{frac}{match.group(3)}"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def percentile_nearest_rank(sorted_values: Sequence[float], pct: float) -> float | None:
    """最近秩法分位数（无需插值，结果必为样本中真实存在的值）。"""
    n = len(sorted_values)
    if n == 0:
        return None
    rank = max(1, math.ceil(pct / 100.0 * n))
    return float(sorted_values[min(rank, n) - 1])


def _round(value: Any, digits: int = 2) -> float | None:
    return None if value is None else round(float(value), digits)


def summarize_distribution(values: Sequence[float | int | None], digits: int = 2) -> dict[str, Any]:
    """描述统计：count / min / median(p50) / p95 / max / mean / max_over_median（倾斜比）。"""
    vals = sorted(float(v) for v in values if v is not None)
    n = len(vals)
    if n == 0:
        return {"count": 0, "min": None, "median": None, "p95": None, "max": None, "mean": None, "max_over_median": None}
    median = statistics.median(vals)
    maxv = vals[-1]
    return {
        "count": n,
        "min": _round(vals[0], digits),
        "median": _round(median, digits),
        "p95": _round(percentile_nearest_rank(vals, 95), digits),
        "max": _round(maxv, digits),
        "mean": _round(sum(vals) / n, digits),
        "max_over_median": round(maxv / median, 2) if median > 0 else None,
    }


def _task_records(task: dict[str, Any], basis: str | None) -> int:
    metrics = task.get("taskMetrics") or {}
    if basis == "shuffleReadRecords":
        return int((metrics.get("shuffleReadMetrics") or {}).get("recordsRead") or 0)
    if basis == "shuffleWriteRecords":
        return int((metrics.get("shuffleWriteMetrics") or {}).get("recordsWritten") or 0)
    if basis == "inputRecords":
        return int((metrics.get("inputMetrics") or {}).get("recordsRead") or 0)
    if basis == "outputRecords":
        return int((metrics.get("outputMetrics") or {}).get("recordsWritten") or 0)
    return 0


def _records_basis(stage: dict[str, Any], tasks: list[dict[str, Any]]) -> tuple[str | None, list[int]]:
    """决定该 Stage「分区记录数」的度量口径：优先 Shuffle Read（reduce 端分区大小）→ Write → Input → Output。"""
    for basis in ("shuffleReadRecords", "shuffleWriteRecords", "inputRecords", "outputRecords"):
        if int(stage.get(basis) or 0) > 0:
            return basis, [_task_records(t, basis) for t in tasks]
    return None, []


def summarize_spark_metrics(
    jobs: list[dict[str, Any]] | None,
    stages: list[dict[str, Any]] | None,
    stage_tasks: dict[str, list[dict[str, Any]]] | None,
) -> dict[str, Any]:
    """把 Spark REST API 返回的 jobs / stages / taskList 原始 JSON 归并为结构化压测指标（纯 Python）。"""
    job_rows: list[dict[str, Any]] = []
    for job in sorted(jobs or [], key=lambda j: j.get("jobId") or 0):
        sub = parse_spark_time(job.get("submissionTime"))
        comp = parse_spark_time(job.get("completionTime"))
        job_rows.append(
            {
                "job_id": job.get("jobId"),
                "status": job.get("status"),
                "name": job.get("name"),
                "num_tasks": job.get("numTasks"),
                "num_completed_tasks": job.get("numCompletedTasks"),
                "stage_ids": job.get("stageIds"),
                "submission_time": job.get("submissionTime"),
                "completion_time": job.get("completionTime"),
                "duration_sec": round(comp - sub, 3) if sub is not None and comp is not None else None,
            }
        )
    subs = [parse_spark_time(j.get("submissionTime")) for j in jobs or [] if j.get("submissionTime")]
    comps = [parse_spark_time(j.get("completionTime")) for j in jobs or [] if j.get("completionTime")]
    subs = [x for x in subs if x is not None]
    comps = [x for x in comps if x is not None]
    jobs_span_sec = round(max(comps) - min(subs), 3) if subs and comps else None
    jobs_sum_sec = round(sum(r["duration_sec"] for r in job_rows if r["duration_sec"] is not None), 3)

    entries: list[dict[str, Any]] = []
    for st in sorted(stages or [], key=lambda s: (s.get("stageId") or 0, s.get("attemptId") or 0)):
        sid, aid = st.get("stageId"), st.get("attemptId")
        tasks = list((stage_tasks or {}).get(f"{sid}:{aid}") or [])
        durations = [t.get("duration") for t in tasks if t.get("duration") is not None]
        basis, recs = _records_basis(st, tasks)
        sub = parse_spark_time(st.get("submissionTime"))
        comp = parse_spark_time(st.get("completionTime"))
        stage_duration = round(comp - sub, 3) if sub is not None and comp is not None else None
        exec_ms = st.get("executorRunTime")
        stage_exec = round(float(exec_ms) / 1000.0, 3) if exec_ms is not None else None
        top_partitions: list[dict[str, Any]] = []
        if basis and tasks:
            ranked = sorted(tasks, key=lambda t: _task_records(t, basis), reverse=True)[:3]
            top_partitions = [
                {
                    "partition": t.get("partitionId", t.get("index")),
                    "task_id": t.get("taskId"),
                    "duration_ms": t.get("duration"),
                    "records": _task_records(t, basis),
                }
                for t in ranked
            ]
        entries.append(
            {
                "stage_id": sid,
                "attempt_id": aid,
                "name": st.get("name"),
                "status": st.get("status"),
                "num_tasks": st.get("numTasks"),
                "stage_duration_sec": stage_duration,
                "stage_exec_sec": stage_exec,
                "executor_run_time_ms": exec_ms,
                "task_duration_ms": summarize_distribution(durations),
                "records_basis": basis,
                "records": summarize_distribution(recs),
                "top_partitions": top_partitions,
                "shuffle_read_bytes": int(st.get("shuffleReadBytes") or 0),
                "shuffle_write_bytes": int(st.get("shuffleWriteBytes") or 0),
                "shuffle_read_records": int(st.get("shuffleReadRecords") or 0),
                "shuffle_write_records": int(st.get("shuffleWriteRecords") or 0),
                "input_records": int(st.get("inputRecords") or 0),
                "output_records": int(st.get("outputRecords") or 0),
                "memory_bytes_spilled": int(st.get("memoryBytesSpilled") or 0),
                "disk_bytes_spilled": int(st.get("diskBytesSpilled") or 0),
            }
        )

    # 「最慢 Stage」按 executorRunTime（全部 Task 执行耗时之和，不含调度排队/并发重叠）排序，
    # 避免把提交早但被 2 核排队拖长 span 的 stage 误判为最慢；span（submission→completion）另行保留。
    timed = [e for e in entries if e.get("stage_exec_sec") is not None]
    slowest = max(timed, key=lambda e: e["stage_exec_sec"]) if timed else None
    reduce_stages = [
        e
        for e in entries
        if e.get("records_basis") == "shuffleReadRecords"
        and (e.get("num_tasks") or 0) >= 2
        and e.get("records", {}).get("max_over_median") is not None
    ]
    most_skewed = max(reduce_stages, key=lambda e: e["records"]["max_over_median"]) if reduce_stages else None

    totals = {
        key: sum(int(e[key]) for e in entries)
        for key in (
            "shuffle_read_bytes",
            "shuffle_write_bytes",
            "shuffle_read_records",
            "shuffle_write_records",
            "input_records",
            "output_records",
            "memory_bytes_spilled",
            "disk_bytes_spilled",
        )
    }
    totals["stage_count"] = len(entries)
    totals["task_count"] = sum(int(e.get("num_tasks") or 0) for e in entries)

    return {
        "jobs": job_rows,
        "jobs_span_sec": jobs_span_sec,
        "jobs_sum_sec": jobs_sum_sec,
        "stage_count": len(entries),
        "stages": entries,
        "slowest_stage_id": slowest["stage_id"] if slowest else None,
        "slowest_stage": slowest,
        "slowest_stage_rank_basis": "stage_exec_sec = executorRunTime/1000（全部 Task 执行耗时之和，不含调度排队）",
        "most_skewed_stage_id": most_skewed["stage_id"] if most_skewed else None,
        "most_skewed_stage": most_skewed,
        "totals": totals,
    }


def summarize_physical_plan(plan_text: str | None, max_outline_lines: int = 24) -> dict[str, Any]:
    """从 Spark 物理执行计划文本提取算子计数与关键算子大纲（证明 Broadcast / SortMergeJoin / 两阶段聚合确实生效）。"""
    text = plan_text or ""
    ops = PLAN_OPERATOR_PATTERN.findall(text)
    counts: dict[str, int] = {}
    for op in ops:
        counts[op] = counts.get(op, 0) + 1
    outline: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if any(
            token in stripped
            for token in (
                "Exchange",
                "Join",
                "Aggregate",
                "AQEShuffleRead",
                "AdaptiveSparkPlan",
                "Sort [",
                "HashPartitioning",
                "hashpartitioning",
            )
        ):
            outline.append(stripped[:220])
        if len(outline) >= max_outline_lines:
            break
    return {
        "operator_counts": dict(sorted(counts.items())),
        "exchange_count": counts.get("Exchange", 0),
        "broadcast_join_count": counts.get("BroadcastHashJoin", 0) + counts.get("BroadcastNestedLoopJoin", 0),
        "sort_merge_join_count": counts.get("SortMergeJoin", 0),
        "aggregate_count": counts.get("HashAggregate", 0) + counts.get("SortAggregate", 0) + counts.get("ObjectHashAggregate", 0),
        "plan_outline": outline,
    }


def decimal_to_cents(value: Any) -> int:
    """金额（Decimal / str / int）精确转换为「分」整数；超过两位小数直接报错，避免静默舍入。"""
    if value is None:
        return 0
    if isinstance(value, bool):
        raise TypeError(f"非法金额: {value!r}")
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, int):
        dec = Decimal(value)
    else:
        dec = Decimal(str(value))
    scaled = dec * 100
    cents = scaled.to_integral_value(rounding=ROUND_HALF_UP)
    if cents != scaled:
        raise ValueError(f"金额精度超过分: {value!r}")
    return int(cents)


def format_cents(cents: int | None) -> str:
    if cents is None:
        return "0.00"
    value = int(cents)
    sign = "-" if value < 0 else ""
    value = abs(value)
    return f"{sign}{value // 100}.{value % 100:02d}"


def seller_totals_cents(rows: Sequence[dict[str, Any]]) -> dict[str, int]:
    totals = {"seller_cnt": len(rows), **{f"{f}_cents": 0 for f in TOTAL_DECIMAL_FIELDS}, **{f: 0 for f in TOTAL_INT_FIELDS}}
    for row in rows:
        for f in TOTAL_INT_FIELDS:
            totals[f] += int(row[f])
        for f in TOTAL_DECIMAL_FIELDS:
            totals[f"{f}_cents"] += int(row[f"{f}_cents"])
    return totals


def format_totals_cents(totals: dict[str, int]) -> dict[str, Any]:
    out: dict[str, Any] = {"seller_cnt": totals.get("seller_cnt", 0)}
    for f in TOTAL_INT_FIELDS:
        out[f] = totals.get(f, 0)
    for f in TOTAL_DECIMAL_FIELDS:
        out[f] = format_cents(totals.get(f"{f}_cents", 0))
    return out


def seller_concentration(rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """卖家集中度画像（验证压测数据确实为 Top1≈19% 的真实倾斜分布）。"""
    counts = sorted((int(r["item_cnt"]) for r in rows), reverse=True)
    total = sum(counts)
    if not counts or total <= 0:
        return {"seller_cnt": len(counts), "total_items": total}
    return {
        "seller_cnt": len(counts),
        "total_items": total,
        "top1_items": counts[0],
        "top1_share_pct": round(counts[0] * 100.0 / total, 4),
        "top5_share_pct": round(sum(counts[:5]) * 100.0 / total, 4),
        "top10_share_pct": round(sum(counts[:10]) * 100.0 / total, 4),
        "max_over_avg": round(counts[0] / (total / len(counts)), 2),
        "max_over_median": round(counts[0] / statistics.median(counts), 2) if statistics.median(counts) > 0 else None,
    }


def compare_seller_summaries(
    base_rows: Sequence[dict[str, Any]],
    opt_rows: Sequence[dict[str, Any]],
    max_examples: int = 5,
) -> dict[str, Any]:
    """逐卖家行级数值等价性比较（键 = seller_id；字段含 seller_state 与全部可加指标）。"""
    compare_fields = (
        "seller_state",
        "item_cnt",
        "price_sum_cents",
        "freight_sum_cents",
        "item_amount_cents",
        "delivered_item_cnt",
        "delivered_item_amount_cents",
    )
    base_map = {r["seller_id"]: r for r in base_rows}
    opt_map = {r["seller_id"]: r for r in opt_rows}
    if len(base_map) != len(base_rows) or len(opt_map) != len(opt_rows):
        raise ValueError("卖家汇总存在重复 seller_id")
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
                    examples.append({"seller_id": key, "field": f, "baseline": base_map[key][f], "optimized": opt_map[key][f]})
        if row_bad:
            mismatched_rows += 1

    base_totals = seller_totals_cents(base_rows)
    opt_totals = seller_totals_cents(opt_rows)
    diff = {"seller_cnt": base_totals["seller_cnt"] - opt_totals["seller_cnt"]}
    for f in TOTAL_INT_FIELDS:
        diff[f] = base_totals[f] - opt_totals[f]
    for f in TOTAL_DECIMAL_FIELDS:
        diff[f] = format_cents(base_totals[f"{f}_cents"] - opt_totals[f"{f}_cents"])
    diff_all_zero = (
        diff["seller_cnt"] == 0
        and all(diff[f] == 0 for f in TOTAL_INT_FIELDS)
        and all(base_totals[f"{f}_cents"] == opt_totals[f"{f}_cents"] for f in TOTAL_DECIMAL_FIELDS)
    )
    exact_match = not only_b and not only_o and mismatched_rows == 0 and diff_all_zero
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
        "totals_baseline": format_totals_cents(base_totals),
        "totals_optimized": format_totals_cents(opt_totals),
        "diff": diff,
        "diff_zero": diff_all_zero,
        "exact_match": exact_match,
    }


def check_anchors(totals_cents: dict[str, int], amplify: int) -> dict[str, Any]:
    """把汇总值与 T2/T4 实测锚点（×放大倍数）逐项核对。"""
    checks: list[dict[str, Any]] = []
    for metric, anchor in ANCHORS_1X.items():
        expected = anchor if metric == "seller_cnt" else anchor * amplify
        actual = int(totals_cents.get(metric, 0))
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
    return {"amplify": amplify, "passed": not failed, "failed_metrics": failed, "checks": checks}


def _stage_brief(stage: dict[str, Any] | None) -> dict[str, Any] | None:
    if not stage:
        return None
    return {
        "stage_id": stage.get("stage_id"),
        "num_tasks": stage.get("num_tasks"),
        "stage_duration_sec": stage.get("stage_duration_sec"),
        "stage_exec_sec": stage.get("stage_exec_sec"),
        "task_duration_ms": stage.get("task_duration_ms"),
        "records_basis": stage.get("records_basis"),
        "records": stage.get("records"),
        "top_partitions": stage.get("top_partitions"),
        "shuffle_read_bytes": stage.get("shuffle_read_bytes"),
        "shuffle_write_bytes": stage.get("shuffle_write_bytes"),
    }


def _speedup(base: float | None, opt: float | None) -> tuple[float | None, float | None]:
    if base is None or opt is None or opt <= 0:
        return None, None
    return round(base / opt, 2), round((base - opt) / base * 100.0, 2) if base > 0 else None


def build_comparison(base_worker: dict[str, Any], opt_worker: dict[str, Any]) -> dict[str, Any]:
    """Baseline vs Optimized 核心对比（耗时 / 慢 Stage Task 分布 / 分区倾斜 / Shuffle / 输出小文件）。"""
    bm = base_worker.get("spark_metrics") or {}
    om = opt_worker.get("spark_metrics") or {}
    b_slow, o_slow = bm.get("slowest_stage"), om.get("slowest_stage")
    b_skew, o_skew = bm.get("most_skewed_stage"), om.get("most_skewed_stage")
    b_tot, o_tot = bm.get("totals") or {}, om.get("totals") or {}
    b_elapsed = (base_worker.get("timings") or {}).get("pipeline_elapsed_sec")
    o_elapsed = (opt_worker.get("timings") or {}).get("pipeline_elapsed_sec")
    speedup, reduction_pct = _speedup(b_elapsed, o_elapsed)
    # 公平口径的 Spark Job 耗时：仅统计 write Action 窗口内提交的 Job（不含读取阶段的 schema 推断 Job）
    b_jobs_span = (bm.get("action_window") or {}).get("jobs_span_sec", bm.get("jobs_span_sec"))
    o_jobs_span = (om.get("action_window") or {}).get("jobs_span_sec", om.get("jobs_span_sec"))
    jobs_speedup, jobs_reduction = _speedup(b_jobs_span, o_jobs_span)
    return {
        "pipeline_elapsed_sec": {
            "baseline": b_elapsed,
            "optimized": o_elapsed,
            "speedup": speedup,
            "reduction_pct": reduction_pct,
        },
        "jobs_span_sec": {
            "baseline": b_jobs_span,
            "optimized": o_jobs_span,
            "speedup": jobs_speedup,
            "reduction_pct": jobs_reduction,
        },
        "slowest_stage": {"baseline": _stage_brief(b_slow), "optimized": _stage_brief(o_slow)},
        "most_skewed_stage": {"baseline": _stage_brief(b_skew), "optimized": _stage_brief(o_skew)},
        "task_duration_max_ms": {
            "baseline": ((b_slow or {}).get("task_duration_ms") or {}).get("max"),
            "optimized": ((o_slow or {}).get("task_duration_ms") or {}).get("max"),
        },
        "task_duration_skew_max_over_median": {
            "baseline": ((b_slow or {}).get("task_duration_ms") or {}).get("max_over_median"),
            "optimized": ((o_slow or {}).get("task_duration_ms") or {}).get("max_over_median"),
        },
        "partition_records_skew_max_over_median": {
            "baseline": ((b_skew or {}).get("records") or {}).get("max_over_median"),
            "optimized": ((o_skew or {}).get("records") or {}).get("max_over_median"),
        },
        "top_partition_records": {
            "baseline": ((b_skew or {}).get("records") or {}).get("max"),
            "optimized": ((o_skew or {}).get("records") or {}).get("max"),
        },
        "shuffle_read_bytes": {"baseline": b_tot.get("shuffle_read_bytes"), "optimized": o_tot.get("shuffle_read_bytes")},
        "shuffle_write_bytes": {"baseline": b_tot.get("shuffle_write_bytes"), "optimized": o_tot.get("shuffle_write_bytes")},
        "shuffle_read_records": {"baseline": b_tot.get("shuffle_read_records"), "optimized": o_tot.get("shuffle_read_records")},
        "shuffle_write_records": {"baseline": b_tot.get("shuffle_write_records"), "optimized": o_tot.get("shuffle_write_records")},
        "spill_bytes": {
            "baseline": int(b_tot.get("memory_bytes_spilled", 0)) + int(b_tot.get("disk_bytes_spilled", 0)),
            "optimized": int(o_tot.get("memory_bytes_spilled", 0)) + int(o_tot.get("disk_bytes_spilled", 0)),
        },
        "output_part_files": {
            "baseline": base_worker.get("output_part_files"),
            "optimized": opt_worker.get("output_part_files"),
        },
        "physical_plan_operators": {
            "baseline": (base_worker.get("physical_plan") or {}).get("operator_counts"),
            "optimized": (opt_worker.get("physical_plan") or {}).get("operator_counts"),
        },
    }


# ---------------------------------------------------------------------------
# 卖家汇总结果读取（pyarrow，精确到分）与 DWS 对照
# ---------------------------------------------------------------------------
def read_seller_summary(path: Path | str) -> list[dict[str, Any]]:
    import pyarrow.parquet as pq

    table = pq.read_table(str(path), columns=list(SUMMARY_COLUMNS))
    data = table.to_pydict()
    rows: list[dict[str, Any]] = []
    for i in range(table.num_rows):
        row: dict[str, Any] = {
            "seller_id": data["seller_id"][i],
            "seller_state": data["seller_state"][i],
        }
        for f in INT_FIELDS:
            row[f] = int(data[f][i] or 0)
        for f in DECIMAL_FIELDS:
            row[f"{f}_cents"] = decimal_to_cents(data[f][i])
        rows.append(row)
    return rows


def load_dws_seller_totals(dws_root: Path | str) -> dict[str, dict[str, int]]:
    """读取 T4 落盘的 dws_seller_daily（180 分区），按 seller_id 汇总 item_cnt / item_amount / delivered_item_amount。"""
    import pyarrow.dataset as ds

    dataset = ds.dataset(str(Path(dws_root) / "dws_seller_daily"), format="parquet")
    table = dataset.to_table(columns=["seller_id", "item_cnt", "item_amount", "delivered_item_amount"])
    data = table.to_pydict()
    out: dict[str, dict[str, int]] = {}
    for i in range(table.num_rows):
        sid = data["seller_id"][i]
        acc = out.setdefault(sid, {"item_cnt": 0, "item_amount_cents": 0, "delivered_item_amount_cents": 0})
        acc["item_cnt"] += int(data["item_cnt"][i] or 0)
        acc["item_amount_cents"] += decimal_to_cents(data["item_amount"][i])
        acc["delivered_item_amount_cents"] += decimal_to_cents(data["delivered_item_amount"][i])
    return out


def compare_with_dws(dws_root: Path | str, bench_rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """1x 卖家汇总与 T4 `dws_seller_daily` 做逐卖家对账（无损回灌等价验证：不重写 DWS 也能证明同口径）。"""
    dws = load_dws_seller_totals(dws_root)
    bench = {r["seller_id"]: r for r in bench_rows}
    keys_d, keys_b = set(dws), set(bench)
    only_d = sorted(keys_d - keys_b)
    only_b = sorted(keys_b - keys_d)
    fields = (("item_cnt", "item_cnt"), ("item_amount_cents", "item_amount_cents"), ("delivered_item_amount_cents", "delivered_item_amount_cents"))
    mismatched_rows = 0
    examples: list[dict[str, Any]] = []
    for sid in sorted(keys_d & keys_b):
        row_bad = False
        for dws_field, bench_field in fields:
            if dws[sid][dws_field] != bench[sid][bench_field]:
                row_bad = True
                if len(examples) < 5:
                    examples.append({"seller_id": sid, "field": dws_field, "dws": dws[sid][dws_field], "benchmark": bench[sid][bench_field]})
        if row_bad:
            mismatched_rows += 1

    def _totals(src: dict[str, dict[str, int]]) -> dict[str, int]:
        out = {"seller_cnt": len(src), "item_cnt": 0, "item_amount_cents": 0, "delivered_item_amount_cents": 0}
        for v in src.values():
            for k in ("item_cnt", "item_amount_cents", "delivered_item_amount_cents"):
                out[k] += v[k]
        return out

    dws_tot, bench_tot = _totals(dws), _totals(bench)
    passed = not only_d and not only_b and mismatched_rows == 0 and all(dws_tot[k] == bench_tot[k] for k in dws_tot)
    return {
        "source": "warehouse_hdfs/dws/dws_seller_daily（T4 产出，按 seller_id 汇总 180 个 dt 分区）",
        "fields_compared": [f for f, _ in fields],
        "sellers_dws": len(dws),
        "sellers_benchmark": len(bench),
        "only_in_dws_count": len(only_d),
        "only_in_benchmark_count": len(only_b),
        "mismatched_rows": mismatched_rows,
        "mismatch_examples": examples,
        "dws_totals": {
            "seller_cnt": dws_tot["seller_cnt"],
            "item_cnt": dws_tot["item_cnt"],
            "item_amount": format_cents(dws_tot["item_amount_cents"]),
            "delivered_item_amount": format_cents(dws_tot["delivered_item_amount_cents"]),
        },
        "benchmark_totals": {
            "seller_cnt": bench_tot["seller_cnt"],
            "item_cnt": bench_tot["item_cnt"],
            "item_amount": format_cents(bench_tot["item_amount_cents"]),
            "delivered_item_amount": format_cents(bench_tot["delivered_item_amount_cents"]),
        },
        "passed": passed,
    }


# ---------------------------------------------------------------------------
# Spark Worker：单场景单会话顺序执行
# ---------------------------------------------------------------------------
def load_benchmark_inputs(spark, layout: Layout, *, sellers_dt: str | None = None):
    """只读取压测所需 3 张 ODS 表并做列裁剪，避免无关表 IO 与内存占用。"""
    items_path = layout.ods_root / "order_items"
    orders_path = layout.ods_root / "orders"
    if not items_path.is_dir():
        raise FileNotFoundError(f"ODS order_items 目录不存在: {items_path}")
    if not orders_path.is_dir():
        raise FileNotFoundError(f"ODS orders 目录不存在: {orders_path}")
    items = spark.read.parquet(str(items_path)).select("order_id", "seller_id", "price", "freight_value")
    orders = spark.read.parquet(str(orders_path)).select("order_id", "order_status")
    snapshots = [sellers_dt] if sellers_dt else list_dt_partitions(layout.ods_root / "sellers")
    if not snapshots or not snapshots[0]:
        raise FileNotFoundError(f"ODS sellers 无快照分区: {layout.ods_root / 'sellers'}")
    snapshot_dt = snapshots[-1]
    sellers_path = layout.ods_root / "sellers" / f"dt={snapshot_dt}"
    sellers = spark.read.parquet(str(sellers_path)).select("seller_id", "seller_state")
    return items, orders, sellers, snapshot_dt


def amplify_items(items, amplify: int):
    """受控放大：内存中把每条明细行复制 `amplify` 份（分布比例不变，仅增加数据量，用于补充压测）。"""
    from pyspark.sql import functions as F

    if isinstance(amplify, bool) or not isinstance(amplify, int) or amplify < 1:
        raise ValueError(f"amplify 必须 >= 1: {amplify!r}")
    if amplify == 1:
        return items
    return items.withColumn("_copy", F.explode(F.sequence(F.lit(1), F.lit(amplify)))).drop("_copy")


def build_seller_aggregate(items, orders, sellers, scenario: str, *, salt_buckets: int = DEFAULT_SALT_BUCKETS):
    """卖家粒度汇总（Baseline 直接 Join+聚合；Optimized 广播小表 + 两阶段 Salting 聚合）。

    输入列：items(order_id, seller_id, price, freight_value)；orders(order_id, order_status)；
    sellers(seller_id, seller_state)。输出 8 列，金额 decimal(18,2)，计数 long。
    """
    from pyspark.sql import functions as F

    if scenario not in SCENARIOS:
        raise ValueError(f"未知压测场景: {scenario!r}（可选 {SCENARIOS}）")
    orders_ctx = orders.select("order_id", "order_status")
    sellers_dim = sellers.select("seller_id", "seller_state")
    if scenario == "baseline":
        joined = items.join(orders_ctx, "order_id", "inner").join(sellers_dim, "seller_id", "inner")
    else:
        joined = items.join(F.broadcast(orders_ctx), "order_id", "inner").join(
            F.broadcast(sellers_dim), "seller_id", "inner"
        )

    price_d = F.col("price").cast("decimal(18,2)")
    freight_d = F.col("freight_value").cast("decimal(18,2)")
    amount_d = (price_d + freight_d).cast("decimal(18,2)")
    delivered = F.col("order_status") == "delivered"
    prepared = joined.select(
        "order_id",
        "seller_id",
        "seller_state",
        price_d.alias("_price"),
        freight_d.alias("_freight"),
        amount_d.alias("_amount"),
        F.when(delivered, F.lit(1)).otherwise(F.lit(0)).cast("long").alias("_delivered_cnt"),
        F.when(delivered, amount_d).otherwise(F.lit(0).cast("decimal(18,2)")).alias("_delivered_amount"),
    )
    aggs = [
        SaltedAgg("item_cnt", "count", None),
        SaltedAgg("price_sum", "sum", "_price"),
        SaltedAgg("freight_sum", "sum", "_freight"),
        SaltedAgg("item_amount", "sum", "_amount"),
        SaltedAgg("delivered_item_cnt", "sum", "_delivered_cnt"),
        SaltedAgg("delivered_item_amount", "sum", "_delivered_amount"),
    ]
    group_cols = ["seller_id", "seller_state"]
    if scenario == "baseline":
        out = prepared.groupBy(*group_cols).agg(*[agg_column(a) for a in aggs])
    else:
        out = two_phase_salted_aggregate(
            prepared,
            group_cols,
            aggs,
            salt_source_cols=["order_id", "seller_id"],
            salt_buckets=salt_buckets,
        )
    return out.select(
        F.col("seller_id"),
        F.col("seller_state"),
        F.col("item_cnt").cast("long").alias("item_cnt"),
        F.col("price_sum").cast("decimal(18,2)").alias("price_sum"),
        F.col("freight_sum").cast("decimal(18,2)").alias("freight_sum"),
        F.col("item_amount").cast("decimal(18,2)").alias("item_amount"),
        F.col("delivered_item_cnt").cast("long").alias("delivered_item_cnt"),
        F.col("delivered_item_amount").cast("decimal(18,2)").alias("delivered_item_amount"),
    )


def _http_json(url: str, timeout: float = 15.0) -> Any:
    last_exc: Exception | None = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - localhost Spark UI only
                return json.loads(resp.read().decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(0.3 * (attempt + 1))
    raise RuntimeError(f"请求 Spark REST 失败: {url}: {last_exc}")


def collect_spark_metrics(ui_web_url: str, app_id: str, timeout: float = 15.0) -> dict[str, Any]:
    """从本机 Spark UI REST API 拉取 jobs / stages / taskList 并归并（AppStatusStore，与 SparkListener 同源）。"""
    parsed = urllib.parse.urlsplit(ui_web_url)
    port = parsed.port or BENCHMARK_UI_PORT
    app_base = f"http://127.0.0.1:{port}/api/v1/applications/{app_id}"
    jobs = _http_json(f"{app_base}/jobs", timeout=timeout)
    stages = _http_json(f"{app_base}/stages", timeout=timeout)
    stage_tasks: dict[str, list[dict[str, Any]]] = {}
    for st in stages or []:
        sid, aid = st.get("stageId"), st.get("attemptId")
        if (st.get("numTasks") or 0) > 0 and str(st.get("status", "")).upper() != "SKIPPED":
            # Spark REST taskList 默认只返回前 20 条，显式传 length 拉全量任务指标
            stage_tasks[f"{sid}:{aid}"] = _http_json(
                f"{app_base}/stages/{sid}/{aid}/taskList?offset=0&length=100000", timeout=timeout
            )
    summary = summarize_spark_metrics(jobs, stages, stage_tasks)
    summary["metrics_source"] = (
        "Spark UI REST API /api/v1/applications/{appId}/{jobs,stages,stages/{stageId}/{attemptId}/taskList}"
        "（AppStatusStore，与 SparkListener 同源的任务级指标；taskList 传 offset=0&length=100000 拉全量任务）"
    )
    return summary


def attach_action_window(spark_metrics: dict[str, Any], action_start_epoch: float, action_end_epoch: float) -> None:
    """标注 write Action 的 Spark Job 窗口（仅统计该窗口内提交的 Job，排除读取阶段的 schema 推断 Job）。"""
    jobs = spark_metrics.get("jobs") or []
    picked: list[dict[str, Any]] = []
    for job in jobs:
        sub = parse_spark_time(job.get("submission_time"))
        comp = parse_spark_time(job.get("completion_time"))
        if sub is not None and sub >= action_start_epoch - 0.05 and comp is not None:
            picked.append({**job, "_sub": sub, "_comp": comp})
    if picked:
        jobs_span = round(max(j["_comp"] for j in picked) - min(j["_sub"] for j in picked), 3)
        jobs_sum = round(sum(j["_comp"] - j["_sub"] for j in picked), 3)
    else:
        jobs_span, jobs_sum = None, None
    spark_metrics["action_window"] = {
        "start_epoch": round(action_start_epoch, 3),
        "end_epoch": round(action_end_epoch, 3),
        "job_ids": [j.get("job_id") for j in picked],
        "job_count": len(picked),
        "jobs_span_sec": jobs_span,
        "jobs_sum_sec": jobs_sum,
        "note": "仅统计 write Action 窗口内提交的 Spark Job（按 submissionTime >= action_start_epoch 过滤）",
    }


def run_worker(
    *,
    scenario: str,
    amplify: int,
    salt_buckets: int,
    shuffle_partitions: int,
    ui_port: int,
    work_dir: Path | str,
    result_file: Path | str,
) -> dict[str, Any]:
    """在独立子进程中执行单个场景：建会话 → 读 ODS → Join+聚合 → 写 /tmp → 采指标 → spark.stop()。"""
    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    layout = Layout.from_settings(stats_file=str(result_file))
    worker_started_epoch = time.time()
    t_start = time.perf_counter()

    t0 = time.perf_counter()
    spark = build_benchmark_session(
        scenario,
        app_name=f"bigdata-gov-t5-{scenario}-x{amplify}",
        shuffle_partitions=shuffle_partitions,
        ui_port=ui_port,
    )
    session_boot_sec = time.perf_counter() - t0
    sc = spark.sparkContext
    app_id = sc.applicationId
    ui_web_url = sc.uiWebUrl
    spark_version = spark.version
    conf_all = dict(sc.getConf().getAll())
    effective_conf = {k: conf_all.get(k) for k in CONFIG_KEYS_OF_INTEREST if conf_all.get(k) is not None}

    result: dict[str, Any] = {
        "scenario": scenario,
        "amplify": amplify,
        "app_id": app_id,
        "spark_version": spark_version,
        "spark_config": effective_conf,
        "timings": {},
        "physical_plan": {},
        "spark_metrics": {},
    }
    spark_stop_sec = 0.0
    try:
        items, orders, sellers, seller_snapshot_dt = load_benchmark_inputs(spark, layout)
        items = amplify_items(items, amplify)
        out = build_seller_aggregate(items, orders, sellers, scenario, salt_buckets=salt_buckets)
        out_dir = work_dir / f"{scenario}_amp{amplify}_out"
        if out_dir.exists():
            shutil.rmtree(out_dir)

        t1 = time.perf_counter()
        action_start_epoch = time.time()
        out.write.mode("overwrite").parquet(str(out_dir))  # 唯一 Action：结果落 /tmp 临时目录
        action_end_epoch = time.time()
        pipeline_elapsed_sec = time.perf_counter() - t1

        try:
            plan_text = out._jdf.queryExecution().executedPlan().toString()
            plan_summary = summarize_physical_plan(plan_text)
        except Exception as exc:  # noqa: BLE001
            plan_summary = {"error": f"{type(exc).__name__}: {exc}"}
        try:
            spark_metrics = collect_spark_metrics(ui_web_url, app_id)
            attach_action_window(spark_metrics, action_start_epoch, action_end_epoch)
        except Exception as exc:  # noqa: BLE001
            spark_metrics = {"error": f"{type(exc).__name__}: {exc}"}

        result.update(
            {
                "seller_snapshot_dt": seller_snapshot_dt,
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


# ---------------------------------------------------------------------------
# 编排器：顺序跑各场景独立子进程 → 等价性对账 → 汇总 JSON
# ---------------------------------------------------------------------------
def _run_worker_subprocess(
    *,
    scenario: str,
    amplify: int,
    salt_buckets: int,
    shuffle_partitions: int,
    ui_port: int,
    amp_dir: Path,
) -> tuple[dict[str, Any], dict[str, float]]:
    result_file = amp_dir / f"{scenario}.json"
    log_file = amp_dir / f"{scenario}.log"
    if result_file.exists():
        result_file.unlink()
    cmd = [
        sys.executable,
        "-m",
        "etl.spark.spark_skew_benchmark",
        "--worker-scenario",
        scenario,
        "--amplify",
        str(amplify),
        "--salt-buckets",
        str(salt_buckets),
        "--shuffle-partitions",
        str(shuffle_partitions),
        "--ui-port",
        str(ui_port),
        "--work-dir",
        str(amp_dir),
        "--result-file",
        str(result_file),
    ]
    start_epoch = time.time()
    with open(log_file, "w", encoding="utf-8") as handle:
        proc = subprocess.run(cmd, cwd=str(REPO_ROOT), stdout=handle, stderr=subprocess.STDOUT, check=False)
    end_epoch = time.time()
    if proc.returncode != 0 or not result_file.is_file():
        tail = "\n".join(log_file.read_text(encoding="utf-8", errors="replace").splitlines()[-40:])
        raise RuntimeError(
            f"T5 worker 失败 scenario={scenario} amplify={amplify} rc={proc.returncode}；日志尾部：\n{tail}"
        )
    return json.loads(result_file.read_text(encoding="utf-8")), {
        "start_epoch": round(start_epoch, 3),
        "end_epoch": round(end_epoch, 3),
    }


def run_benchmark(options: BenchmarkOptions) -> dict[str, Any]:
    layout = Layout.from_settings(stats_file=str(options.output_file))
    options.work_dir.mkdir(parents=True, exist_ok=True)
    scenario_list = SCENARIOS if options.mode == "both" else (options.mode,)
    picked_salt = int(options.salt_buckets)
    if picked_salt < 2:
        raise ValueError("salt_buckets 至少为 2（1 桶等价于不加盐，无法打散倾斜）")

    runs: list[dict[str, Any]] = []
    for amp in options.amplifies:
        amp_dir = options.work_dir / f"amplify_{amp}"
        amp_dir.mkdir(parents=True, exist_ok=True)
        worker_results: dict[str, dict[str, Any]] = {}
        windows: dict[str, dict[str, float]] = {}
        for idx, scenario in enumerate(scenario_list):
            worker_results[scenario], windows[scenario] = _run_worker_subprocess(
                scenario=scenario,
                amplify=amp,
                salt_buckets=picked_salt,
                shuffle_partitions=options.shuffle_partitions,
                ui_port=options.ui_port + idx,
                amp_dir=amp_dir,
            )

        run_record: dict[str, Any] = {
            "label": "1x_real" if amp == 1 else f"{amp}x_amplified",
            "amplify": amp,
            "data_scope": (
                "1x 真实 ODS 全量（114,191 条 order_items × orders × sellers，Top1 卖家 19.03%）"
                if amp == 1
                else f"受控放大 {amp}x（内存中复制明细行 {amp} 份；卖家分布比例不变，仅作补充压测，与 1x 真实基线区分）"
            ),
            "worker_windows": windows,
            "scenarios": {},
        }

        rows_by_scenario: dict[str, list[dict[str, Any]]] = {}
        totals_by_scenario: dict[str, dict[str, int]] = {}
        for scenario in scenario_list:
            worker = worker_results[scenario]
            rows = read_seller_summary(worker["output_path"])
            totals = seller_totals_cents(rows)
            rows_by_scenario[scenario] = rows
            totals_by_scenario[scenario] = totals
            worker["seller_summary"] = {
                "totals": format_totals_cents(totals),
                "skew_profile": seller_concentration(rows),
            }
            worker["anchor_check"] = check_anchors(totals, amp)
            if amp == 1:
                worker["dws_seller_daily_parity"] = compare_with_dws(layout.dws_root, rows)
            run_record["scenarios"][scenario] = worker

        if options.mode == "both":
            base_rows, opt_rows = rows_by_scenario["baseline"], rows_by_scenario["optimized"]
            equivalence = compare_seller_summaries(base_rows, opt_rows)
            anchors_b = check_anchors(totals_by_scenario["baseline"], amp)
            anchors_o = check_anchors(totals_by_scenario["optimized"], amp)
            equivalence["anchor_check_baseline"] = anchors_b
            equivalence["anchor_check_optimized"] = anchors_o
            dws_b = worker_results["baseline"].get("dws_seller_daily_parity")
            equivalence["dws_seller_daily_parity_passed"] = None if amp != 1 else bool(dws_b and dws_b.get("passed"))
            equivalence["passed"] = bool(
                equivalence["exact_match"]
                and anchors_b["passed"]
                and anchors_o["passed"]
                and (amp != 1 or equivalence["dws_seller_daily_parity_passed"])
            )
            run_record["equivalence"] = equivalence
            run_record["comparison"] = build_comparison(
                worker_results["baseline"], worker_results["optimized"]
            )
        else:
            run_record["equivalence"] = {"skipped": True, "reason": "仅运行单一场景（--mode 非 both）"}

        runs.append(run_record)

    baseline_cfg = benchmark_session_config("baseline", shuffle_partitions=options.shuffle_partitions, ui_port=options.ui_port)
    optimized_cfg = benchmark_session_config("optimized", shuffle_partitions=options.shuffle_partitions, ui_port=options.ui_port)
    payload: dict[str, Any] = {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "node": NODE,
        "stage": "SPARK_SKEW_BENCHMARK",
        "script": "etl/spark/spark_skew_benchmark.py",
        "data_source_tag": DATA_SOURCE_TAG_DEFAULT,
        "data_source_note": "基于 Olist 表结构的脱敏仿真数据（seed=42），非真实 Olist 交易统计",
        "description": (
            "同口径 A/B：Baseline（AQE/广播关闭，SortMerge Join + 分组聚合）vs "
            "Optimized（AQE + Broadcast 小维表 + 热点 seller_id 两阶段 Salting 聚合）"
        ),
        "environment": {
            "spark_master": "local[2]",
            "spark_version": runs[0]["scenarios"][scenario_list[0]].get("spark_version") if runs else None,
            "driver_memory": "1536m",
            "driver_max_result_size": "512m",
            "shuffle_partitions": options.shuffle_partitions,
            "salt_buckets": picked_salt,
            "advisory_partition_size": "1m（小数据量下保持 AQE coalesce 并行度）",
            "hive_enabled": False,
            "execution_model": (
                "每个场景独立子进程 + 独立 SparkSession 顺序执行；Action 写 /tmp 临时 Parquet；"
                "每轮结束 spark.stop() 且子进程退出释放 JVM；mage-etl mem_limit=4.5GiB 未调整"
            ),
            "metrics_source": "Spark UI REST API（AppStatusStore，与 SparkListener 同源）+ time.perf_counter 精确计时",
            "baseline_config": {k: baseline_cfg[k] for k in sorted(baseline_cfg) if k.startswith("spark.sql") or k.startswith("spark.driver")},
            "optimized_config": {k: optimized_cfg[k] for k in sorted(optimized_cfg) if k.startswith("spark.sql") or k.startswith("spark.driver")},
        },
        "reference_anchors_1x": {
            "seller_cnt": ANCHORS_1X["seller_cnt"],
            "sellers_dim_rows": 3000,
            "sellers_dim_note": "sellers 维表 3,000 行，其中 91 个卖家无 order_items 明细；卖家粒度汇总为有明细的活跃卖家 2,909",
            "item_cnt": ANCHORS_1X["item_cnt"],
            "price_sum": format_cents(ANCHORS_1X["price_sum_cents"]),
            "freight_sum": format_cents(ANCHORS_1X["freight_sum_cents"]),
            "item_amount": format_cents(ANCHORS_1X["item_amount_cents"]),
            "delivered_item_amount": format_cents(ANCHORS_1X["delivered_item_amount_cents"]),
            "source": "T2/T4 实测基线（logs/t2_source_stats.json、logs/t4_dwd_stats.json）",
        },
        "runs": runs,
    }

    # 1x 真实数据头部摘要（便于看板/README 直接引用）
    real_run = next((r for r in runs if r["amplify"] == 1), None)
    if real_run and options.mode == "both":
        cmp = real_run["comparison"]
        eq = real_run["equivalence"]
        payload["headline_1x"] = {
            "label": "1x_real",
            "equivalence_passed": eq["passed"],
            "item_cnt": eq["totals_baseline"]["item_cnt"],
            "item_amount": eq["totals_baseline"]["item_amount"],
            "delivered_item_amount": eq["totals_baseline"]["delivered_item_amount"],
            "pipeline_elapsed_sec": cmp["pipeline_elapsed_sec"],
            "jobs_span_sec": cmp["jobs_span_sec"],
            "task_duration_max_ms": cmp["task_duration_max_ms"],
            "task_duration_skew_max_over_median": cmp["task_duration_skew_max_over_median"],
            "partition_records_skew_max_over_median": cmp["partition_records_skew_max_over_median"],
            "top_partition_records": cmp["top_partition_records"],
            "shuffle_read_bytes": cmp["shuffle_read_bytes"],
            "shuffle_write_bytes": cmp["shuffle_write_bytes"],
            "output_part_files": cmp["output_part_files"],
        }
    return payload


def print_brief(payload: dict[str, Any], output_file: Path | str, also_write: Path | str | None = None) -> None:
    print(f"[T5] 写入 {output_file}" + (f"（别名 {also_write}）" if also_write else ""))
    for run in payload.get("runs", []):
        print(f"[T5] run={run['label']} amplify={run['amplify']}")
        for scenario, worker in run["scenarios"].items():
            totals = worker["seller_summary"]["totals"]
            slow = (worker.get("spark_metrics") or {}).get("slowest_stage") or {}
            print(
                f"  - {scenario}: pipeline={worker['timings']['pipeline_elapsed_sec']}s "
                f"slowest_stage={slow.get('stage_id')}({slow.get('stage_duration_sec')}s, "
                f"task_max={((slow.get('task_duration_ms') or {}).get('max'))}ms) "
                f"item_cnt={totals['item_cnt']} item_amount={totals['item_amount']} "
                f"delivered={totals['delivered_item_amount']} output_files={worker.get('output_part_files')}"
            )
        eq = run.get("equivalence") or {}
        if "exact_match" in eq:
            print(
                f"  - equivalence: passed={eq.get('passed')} exact_match={eq['exact_match']} "
                f"rows_compared={eq['rows_compared']} mismatched_rows={eq['mismatched_rows']} diff={eq['diff']}"
            )
            cmp = run.get("comparison") or {}
            pe = cmp.get("pipeline_elapsed_sec", {})
            print(
                f"  - speedup: pipeline {pe.get('baseline')}s -> {pe.get('optimized')}s "
                f"speedup={pe.get('speedup')}x reduction={pe.get('reduction_pct')}%"
            )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="T5 PySpark 数据倾斜治理 A/B 压测（baseline vs optimized + Salting 数值等价性）"
    )
    parser.add_argument("--mode", choices=("both", "baseline", "optimized"), default="both", help="一键对比开关（SRS FR-02.2）")
    parser.add_argument("--amplify", default="1", help="放大倍数列表，逗号分隔；1=真实数据，例如 1,5")
    parser.add_argument("--salt-buckets", type=int, default=DEFAULT_SALT_BUCKETS, help="Salting 盐桶数（默认 10，0~9）")
    parser.add_argument("--shuffle-partitions", type=int, default=BENCHMARK_SHUFFLE_PARTITIONS, help="两套方案共用的 shuffle 分区数")
    parser.add_argument("--ui-port", type=int, default=BENCHMARK_UI_PORT, help="Spark UI 起始端口（仅绑定 127.0.0.1，用于采集指标）")
    parser.add_argument("--output", default=None, help="输出 JSON 路径（默认 logs/t5_skew_benchmark.json）")
    parser.add_argument("--also-write", default=None, help="额外写出同一份 JSON 的别名路径（例如 logs/spark_benchmark.json）")
    parser.add_argument("--work-dir", default=None, help="临时工作目录（默认系统 temp/t5_skew_benchmark）")
    parser.add_argument("--worker-scenario", choices=("baseline", "optimized"), help=argparse.SUPPRESS)
    parser.add_argument("--result-file", help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    work_dir = Path(args.work_dir) if args.work_dir else Path(tempfile.gettempdir()) / "t5_skew_benchmark"

    if args.worker_scenario:
        if not args.result_file:
            raise SystemExit("worker 模式需要 --result-file")
        result = run_worker(
            scenario=args.worker_scenario,
            amplify=parse_amplify(str(args.amplify))[0],
            salt_buckets=args.salt_buckets,
            shuffle_partitions=args.shuffle_partitions,
            ui_port=args.ui_port,
            work_dir=work_dir,
            result_file=args.result_file,
        )
        print(
            f"[T5 worker] scenario={result['scenario']} amplify={result['amplify']} "
            f"pipeline={result['timings'].get('pipeline_elapsed_sec')}s "
            f"worker_total={result['timings'].get('worker_total_sec')}s"
        )
        return 0

    amplifies = parse_amplify(args.amplify)
    output_file = Path(args.output) if args.output else default_output_file()
    options = BenchmarkOptions(
        mode=args.mode,
        amplifies=amplifies,
        salt_buckets=args.salt_buckets,
        shuffle_partitions=args.shuffle_partitions,
        ui_port=args.ui_port,
        output_file=output_file,
        work_dir=work_dir,
    )
    payload = run_benchmark(options)
    write_json_atomic(output_file, payload)
    also_write = Path(args.also_write) if args.also_write else None
    if also_write:
        write_json_atomic(also_write, payload)
    print_brief(payload, output_file, also_write)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())