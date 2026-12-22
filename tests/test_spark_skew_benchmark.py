"""T5 unit tests (pure Python): 倾斜基准脚本的指标归并 / 等价性对账 / 选项解析 / 会话配置。

不依赖 PySpark 与 Java，宿主机与容器内均可直接运行；
需要 Spark 会话的加盐聚合、两阶段 Salting 与 A/B 管道等价性测试见 tests/test_skew_ops_spark.py。
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from etl.spark import skew_ops
from etl.spark import spark_skew_benchmark as b


# ---------------------------------------------------------------------------
# 选项 / 环境
# ---------------------------------------------------------------------------
def test_parse_amplify():
    assert b.parse_amplify("1") == [1]
    assert b.parse_amplify("1,5") == [1, 5]
    assert b.parse_amplify(" 3 , 1 ") == [3, 1]
    assert b.parse_amplify([1, 5]) == [1, 5]
    for bad in ("", "0", "11", "1,1", "a", "1,,2", "-1", "1.5", [], [0], [True], [12]):
        with pytest.raises(ValueError):
            b.parse_amplify(bad)


def test_default_output_file_resolution(monkeypatch, tmp_path):
    monkeypatch.delenv("T5_BENCHMARK_FILE", raising=False)
    monkeypatch.delenv("ODS_STATS_FILE", raising=False)
    assert b.default_output_file() == b.REPO_ROOT / "logs" / "t5_skew_benchmark.json"

    monkeypatch.setenv("ODS_STATS_FILE", str(tmp_path / "logs" / "t3_ods_stats.json"))
    assert b.default_output_file() == tmp_path / "logs" / "t5_skew_benchmark.json"

    monkeypatch.setenv("T5_BENCHMARK_FILE", str(tmp_path / "custom.json"))
    assert b.default_output_file() == tmp_path / "custom.json"


def test_benchmark_session_config_ab():
    base = skew_ops.benchmark_session_config("baseline")
    opt = skew_ops.benchmark_session_config("optimized")
    for conf in (base, opt):
        assert conf["spark.driver.memory"] == "1536m"
        assert conf["spark.driver.maxResultSize"] == "512m"
        assert conf["spark.sql.shuffle.partitions"] == "32"
        assert conf["spark.ui.enabled"] == "true"
        assert conf["spark.ui.bindAddress"] == "127.0.0.1"
        assert conf["spark.sql.adaptive.advisoryPartitionSizeInBytes"] == "1m"

    assert base["spark.sql.adaptive.enabled"] == "false"
    assert base["spark.sql.adaptive.skewJoin.enabled"] == "false"
    assert base["spark.sql.adaptive.coalescePartitions.enabled"] == "false"
    assert base["spark.sql.autoBroadcastJoinThreshold"] == "-1"

    assert opt["spark.sql.adaptive.enabled"] == "true"
    assert opt["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert opt["spark.sql.adaptive.coalescePartitions.enabled"] == "true"
    assert int(opt["spark.sql.autoBroadcastJoinThreshold"]) == 10 * 1024 * 1024

    custom = skew_ops.benchmark_session_config("optimized", shuffle_partitions=16, ui_port=4060)
    assert custom["spark.sql.shuffle.partitions"] == "16"
    assert custom["spark.ui.port"] == "4060"
    with pytest.raises(ValueError):
        skew_ops.benchmark_session_config("unknown")
    with pytest.raises(ValueError):
        skew_ops.benchmark_session_config("baseline", shuffle_partitions=0)
    assert skew_ops.BENCHMARK_MASTER == "local[2]"


def test_salted_agg_spec_validation():
    skew_ops.validate_agg_specs([skew_ops.SaltedAgg("c", "count", None), skew_ops.SaltedAgg("s", "sum", "x")])
    with pytest.raises(ValueError):
        skew_ops.validate_agg_specs([])
    with pytest.raises(ValueError):
        skew_ops.validate_agg_specs([skew_ops.SaltedAgg("a", "avg", "x")])
    with pytest.raises(ValueError):
        skew_ops.validate_agg_specs([skew_ops.SaltedAgg("a", "sum", None)])
    with pytest.raises(ValueError):
        skew_ops.validate_agg_specs([skew_ops.SaltedAgg("a", "count", "*")])
    with pytest.raises(ValueError):
        skew_ops.validate_agg_specs([skew_ops.SaltedAgg("a", "count"), skew_ops.SaltedAgg("a", "sum", "x")])
    with pytest.raises(TypeError):
        skew_ops.validate_agg_specs([("a", "count")])


# ---------------------------------------------------------------------------
# 时间 / 分布统计
# ---------------------------------------------------------------------------
def test_parse_spark_time():
    expected = datetime(2026, 12, 22, 11, 47, 58, 383000, tzinfo=timezone.utc).timestamp()
    assert b.parse_spark_time("2026-12-22T11:47:58.383GMT") == pytest.approx(expected)
    assert b.parse_spark_time("2026-12-22T11:47:58GMT") == pytest.approx(
        datetime(2026, 12, 22, 11, 47, 58, tzinfo=timezone.utc).timestamp()
    )
    assert b.parse_spark_time(None) is None
    assert b.parse_spark_time("") is None
    assert b.parse_spark_time("not-a-time") is None


def test_summarize_distribution():
    out = b.summarize_distribution([500, 600, 700, 4000])
    assert out["count"] == 4
    assert out["min"] == 500.0
    assert out["median"] == 650.0
    assert out["p95"] == 4000.0  # 最近秩法：ceil(0.95*4)=4 -> 第 4 个样本
    assert out["max"] == 4000.0
    assert out["mean"] == 1450.0
    assert out["max_over_median"] == round(4000 / 650, 2)

    ten = list(range(1, 101))
    out10 = b.summarize_distribution(ten)
    assert out10["median"] == 50.5
    assert out10["p95"] == 95.0
    assert out10["max_over_median"] == round(100 / 50.5, 2)

    single = b.summarize_distribution([7])
    assert single == {"count": 1, "min": 7.0, "median": 7.0, "p95": 7.0, "max": 7.0, "mean": 7.0, "max_over_median": 1.0}

    zero = b.summarize_distribution([0, 0, 5])
    assert zero["median"] == 0.0 and zero["max_over_median"] is None

    empty = b.summarize_distribution([])
    assert empty["count"] == 0 and empty["max"] is None and empty["max_over_median"] is None


# ---------------------------------------------------------------------------
# Spark REST 指标归并
# ---------------------------------------------------------------------------
def _job(job_id, sub, comp, stage_ids):
    return {
        "jobId": job_id,
        "status": "SUCCEEDED",
        "name": "parquet",
        "numTasks": 4,
        "numCompletedTasks": 4,
        "stageIds": stage_ids,
        "submissionTime": sub,
        "completionTime": comp,
    }


def _stage(sid, num_tasks, sub, comp, **kw):
    base = {
        "stageId": sid,
        "attemptId": 0,
        "name": "parquet at NativeMethodAccessorImpl.java:0",
        "status": "COMPLETE",
        "numTasks": num_tasks,
        "submissionTime": sub,
        "completionTime": comp,
        "executorRunTime": 1000,
        "shuffleReadBytes": 0,
        "shuffleWriteBytes": 0,
        "shuffleReadRecords": 0,
        "shuffleWriteRecords": 0,
        "inputRecords": 0,
        "outputRecords": 0,
        "memoryBytesSpilled": 0,
        "diskBytesSpilled": 0,
    }
    base.update(kw)
    return base


def _task(task_id, partition, duration, rec_read=0, write_written=0, input_read=0, output_written=0):
    return {
        "taskId": task_id,
        "index": partition,
        "partitionId": partition,
        "duration": duration,
        "status": "SUCCESS",
        "taskMetrics": {
            "executorRunTime": duration,
            "shuffleReadMetrics": {"recordsRead": rec_read, "localBytesRead": 0, "remoteBytesRead": 0},
            "shuffleWriteMetrics": {"recordsWritten": write_written, "bytesWritten": 0},
            "inputMetrics": {"recordsRead": input_read},
            "outputMetrics": {"recordsWritten": output_written},
        },
    }


def _sample_rest():
    jobs = [
        _job(0, "2026-12-22T10:00:00.000GMT", "2026-12-22T10:00:01.500GMT", [0]),
        _job(1, "2026-12-22T10:00:01.600GMT", "2026-12-22T10:00:05.600GMT", [1]),
    ]
    stages = [
        _stage(0, 3, "2026-12-22T10:00:00.000GMT", "2026-12-22T10:00:01.500GMT", shuffleWriteBytes=300, shuffleWriteRecords=30),
        _stage(
            1,
            4,
            "2026-12-22T10:00:01.600GMT",
            "2026-12-22T10:00:05.600GMT",
            executorRunTime=4000,
            shuffleReadBytes=1000,
            shuffleReadRecords=30000,
            diskBytesSpilled=64,
        ),
    ]
    tasks = {
        "0:0": [_task(1, 0, 100, write_written=10), _task(2, 1, 120, write_written=10), _task(3, 2, 110, write_written=10)],
        "1:0": [
            _task(10, 0, 4000, rec_read=15000),
            _task(11, 1, 500, rec_read=5000),
            _task(12, 2, 600, rec_read=5000),
            _task(13, 3, 700, rec_read=5000),
        ],
    }
    return jobs, stages, tasks


def test_summarize_spark_metrics():
    jobs, stages, tasks = _sample_rest()
    summary = b.summarize_spark_metrics(jobs, stages, tasks)

    assert summary["jobs_span_sec"] == pytest.approx(5.6)
    assert summary["jobs_sum_sec"] == pytest.approx(5.5)
    assert len(summary["jobs"]) == 2 and summary["jobs"][1]["duration_sec"] == pytest.approx(4.0)

    assert summary["stage_count"] == 2
    assert summary["slowest_stage_id"] == 1
    slow = summary["slowest_stage"]
    assert slow["stage_duration_sec"] == pytest.approx(4.0)
    assert slow["task_duration_ms"]["max"] == 4000.0
    assert slow["task_duration_ms"]["median"] == 650.0
    assert slow["task_duration_ms"]["p95"] == 4000.0
    assert slow["task_duration_ms"]["max_over_median"] == round(4000 / 650, 2)

    # 分区记录数口径：reduce 阶段优先 Shuffle Read records
    assert slow["records_basis"] == "shuffleReadRecords"
    assert slow["records"]["max"] == 15000.0
    assert slow["records"]["median"] == 5000.0
    assert slow["records"]["max_over_median"] == 3.0
    assert slow["top_partitions"][0]["partition"] == 0
    assert slow["top_partitions"][0]["records"] == 15000

    # 写 Stage 采用 Shuffle Write records 口径
    stage0 = summary["stages"][0]
    assert stage0["records_basis"] == "shuffleWriteRecords"
    assert stage0["records"]["max"] == 10.0 and stage0["records"]["median"] == 10.0

    assert summary["most_skewed_stage_id"] == 1
    assert summary["most_skewed_stage"]["stage_id"] == 1

    totals = summary["totals"]
    assert totals["shuffle_read_bytes"] == 1000
    assert totals["shuffle_write_bytes"] == 300
    assert totals["shuffle_read_records"] == 30000
    assert totals["shuffle_write_records"] == 30
    assert totals["task_count"] == 7
    assert totals["disk_bytes_spilled"] == 64


def test_summarize_spark_metrics_empty_and_output_basis():
    summary = b.summarize_spark_metrics([], [], {})
    assert summary["slowest_stage"] is None and summary["most_skewed_stage"] is None
    assert summary["totals"]["task_count"] == 0

    stages = [_stage(3, 2, "2026-12-22T10:00:00.000GMT", "2026-12-22T10:00:02.000GMT", outputRecords=4)]
    tasks = {"3:0": [_task(1, 0, 100, output_written=1), _task(2, 1, 300, output_written=3)]}
    s = b.summarize_spark_metrics([], stages, tasks)
    assert s["stages"][0]["records_basis"] == "outputRecords"
    assert s["stages"][0]["records"]["max"] == 3.0 and s["stages"][0]["records"]["median"] == 2.0
    assert s["most_skewed_stage"] is None  # output 口径不参与倾斜阶段评选


def test_slowest_stage_ranks_by_exec_time_not_queue_wait_span():
    # stage 1 提交早但被 2 核排队拖出 9s span，真正执行的 executorRunTime 只有 0.1s；
    # stage 2 span 只有 2s 但 executorRunTime 10s → 最慢 stage 应为 2（不被排队假象误导）。
    stages = [
        _stage(1, 1, "2026-12-22T10:00:00.000GMT", "2026-12-22T10:00:09.000GMT", executorRunTime=100),
        _stage(2, 2, "2026-12-22T10:00:07.000GMT", "2026-12-22T10:00:09.000GMT", executorRunTime=10000),
    ]
    tasks = {
        "1:0": [_task(1, 0, 100, write_written=10)],
        "2:0": [_task(2, 0, 5000, write_written=10), _task(3, 1, 5000, write_written=10)],
    }
    summary = b.summarize_spark_metrics([], stages, tasks)
    assert summary["slowest_stage_id"] == 2
    assert "executorRunTime" in summary["slowest_stage_rank_basis"]
    s1 = summary["stages"][0]
    assert s1["stage_duration_sec"] == pytest.approx(9.0)
    assert s1["stage_exec_sec"] == pytest.approx(0.1)
    assert summary["slowest_stage"]["stage_exec_sec"] == pytest.approx(10.0)


def test_summarize_physical_plan():
    plan = """
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- Exchange hashpartitioning(seller_id#1, seller_state#2, _salt#9, 32), ENSURE_REQUIREMENTS
   +- HashAggregate(keys=[seller_id#1, seller_state#2, _salt#9], functions=[count(1), sum(_amount)])
      +- BroadcastHashJoin [seller_id#1], [seller_id#20], Inner, BuildLeft
         +- BroadcastHashJoin [order_id#0], [order_id#10], Inner, BuildRight
            +- SortMergeJoin [seller_id#1], [seller_id#20], Inner
               +- Exchange hashpartitioning(seller_id#1, 32), REPARTITION_BY_COL
                  +- AQEShuffleRead coalesced
                     +- Sort [seller_id#1 ASC NULLS FIRST]
      +- HashAggregate(keys=[seller_id#1, seller_state#2, _salt#9], functions=[final sum])
"""
    out = b.summarize_physical_plan(plan)
    assert out["operator_counts"]["BroadcastHashJoin"] == 2
    assert out["operator_counts"]["SortMergeJoin"] == 1
    assert out["operator_counts"]["Exchange"] == 2
    assert out["exchange_count"] == 2
    assert out["broadcast_join_count"] == 2
    assert out["sort_merge_join_count"] == 1
    assert out["aggregate_count"] == 2  # 示例文本中实际出现 2 次 HashAggregate
    assert any("hashpartitioning(seller_id" in line for line in out["plan_outline"])
    assert b.summarize_physical_plan(None)["operator_counts"] == {}


# ---------------------------------------------------------------------------
# 金额 / 等价性 / 锚点
# ---------------------------------------------------------------------------
def test_decimal_to_cents_and_format_cents():
    assert b.decimal_to_cents(Decimal("15081711.48")) == 1508171148
    assert b.decimal_to_cents("0.05") == 5
    assert b.decimal_to_cents(Decimal("0")) == 0
    assert b.decimal_to_cents(5) == 500
    assert b.decimal_to_cents(None) == 0
    assert b.decimal_to_cents(Decimal("11483128.41")) == 1148312841
    with pytest.raises(ValueError):
        b.decimal_to_cents(Decimal("1.005"))
    with pytest.raises(TypeError):
        b.decimal_to_cents(True)

    assert b.format_cents(1508171148) == "15081711.48"
    assert b.format_cents(5) == "0.05"
    assert b.format_cents(0) == "0.00"
    assert b.format_cents(-125) == "-1.25"
    assert b.format_cents(None) == "0.00"


def _row(
    seller_id,
    state="SP",
    item_cnt=2,
    price_cents=1000,
    freight_cents=200,
    delivered_item_cnt=1,
    delivered_item_amount_cents=1200,
):
    return {
        "seller_id": seller_id,
        "seller_state": state,
        "item_cnt": item_cnt,
        "delivered_item_cnt": delivered_item_cnt,
        "price_sum_cents": price_cents,
        "freight_sum_cents": freight_cents,
        "item_amount_cents": price_cents + freight_cents,
        "delivered_item_amount_cents": delivered_item_amount_cents,
    }


def test_seller_totals_and_format():
    rows = [_row("s1", item_cnt=3, price_cents=3000, freight_cents=600), _row("s2", item_cnt=2)]
    totals = b.seller_totals_cents(rows)
    assert totals["seller_cnt"] == 2
    assert totals["item_cnt"] == 5
    assert totals["item_amount_cents"] == 3600 + 1200
    formatted = b.format_totals_cents(totals)
    assert formatted["item_amount"] == "48.00"
    assert formatted["item_cnt"] == 5


def test_compare_seller_summaries_exact_and_mismatch():
    rows = [_row("s1"), _row("s2", state="RJ", item_cnt=4, price_cents=4000, freight_cents=800, delivered_item_amount_cents=4800)]
    eq = b.compare_seller_summaries(rows, list(reversed(rows)))
    assert eq["exact_match"] is True
    assert eq["rows_compared"] == 2 and eq["mismatched_rows"] == 0
    assert eq["diff_zero"] is True
    assert eq["diff"]["item_cnt"] == 0 and eq["diff"]["item_amount"] == "0.00"
    assert eq["totals_baseline"]["item_cnt"] == 6
    assert eq["totals_baseline"]["item_amount"] == "60.00"

    bad = [_row("s1"), _row("s2", state="RJ", item_cnt=5, price_cents=4000, freight_cents=800, delivered_item_amount_cents=4800)]
    eq2 = b.compare_seller_summaries(rows, bad)
    assert eq2["exact_match"] is False
    assert eq2["mismatched_rows"] == 1
    assert eq2["field_mismatches"]["item_cnt"] == 1
    assert eq2["mismatch_examples"][0]["seller_id"] == "s2"
    assert eq2["mismatch_examples"][0]["field"] == "item_cnt"
    assert eq2["diff"]["item_cnt"] == -1

    eq3 = b.compare_seller_summaries(rows, [rows[0]])
    assert eq3["key_set_equal"] is False
    assert eq3["only_in_baseline_count"] == 1 and eq3["only_in_baseline_sample"] == ["s2"]
    assert eq3["exact_match"] is False

    with pytest.raises(ValueError):
        b.compare_seller_summaries([_row("s1"), _row("s1")], rows)


def test_check_anchors():
    ok = b.check_anchors(b.ANCHORS_1X, 1)
    assert ok["passed"] is True and ok["failed_metrics"] == []
    by_metric = {c["metric"]: c for c in ok["checks"]}
    assert by_metric["item_amount_cents"]["expected"] == "15081711.48"
    assert by_metric["item_amount_cents"]["actual"] == "15081711.48"
    assert by_metric["delivered_item_amount_cents"]["expected"] == "14576143.85"

    x5 = {k: (v if k == "seller_cnt" else v * 5) for k, v in b.ANCHORS_1X.items()}
    ok5 = b.check_anchors(x5, 5)
    assert ok5["passed"] is True
    assert {c["metric"]: c for c in ok5["checks"]}["item_cnt"]["expected"] == 570955

    bad = dict(b.ANCHORS_1X)
    bad["item_cnt"] -= 1
    bad_res = b.check_anchors(bad, 1)
    assert bad_res["passed"] is False and bad_res["failed_metrics"] == ["item_cnt"]


def test_seller_concentration_profile():
    rows = [_row("hot", item_cnt=40), *[_row(f"s{i}", item_cnt=5) for i in range(1, 5)]]
    prof = b.seller_concentration(rows)
    assert prof["seller_cnt"] == 5 and prof["total_items"] == 60
    assert prof["top1_items"] == 40
    assert prof["top1_share_pct"] == pytest.approx(66.6667)
    assert prof["top5_share_pct"] == pytest.approx(100.0)
    assert prof["max_over_avg"] == pytest.approx(40 / 12, abs=0.01)
    assert prof["max_over_median"] == 8.0


def test_attach_action_window_filters_schema_jobs():
    jobs, stages, tasks = _sample_rest()
    summary = b.summarize_spark_metrics(jobs, stages, tasks)
    action_start = b.parse_spark_time("2026-12-22T10:00:01.0GMT")
    b.attach_action_window(summary, action_start, action_start + 5)
    aw = summary["action_window"]
    assert aw["job_ids"] == [1]  # job 0 属于 action 之前的 schema 推断 Job，被排除
    assert aw["job_count"] == 1
    assert aw["jobs_span_sec"] == pytest.approx(4.0)
    assert aw["jobs_sum_sec"] == pytest.approx(4.0)

    empty = b.summarize_spark_metrics([], [], {})
    b.attach_action_window(empty, 0.0, 1.0)
    assert empty["action_window"]["job_count"] == 0
    assert empty["action_window"]["jobs_span_sec"] is None


def test_build_comparison_speedup_and_stage_brief():
    def _worker(elapsed, stage):
        return {
            "timings": {"pipeline_elapsed_sec": elapsed},
            "output_part_files": 32,
            "physical_plan": {"operator_counts": {"Exchange": 1}},
            "spark_metrics": {
                "jobs_span_sec": elapsed + 6.5,  # 含读取阶段 schema 推断 Job（不参与公平对比）
                "action_window": {"jobs_span_sec": elapsed},
                "slowest_stage": stage,
                "most_skewed_stage": stage,
                "totals": {
                    "shuffle_read_bytes": 100,
                    "shuffle_write_bytes": 50,
                    "shuffle_read_records": 10,
                    "shuffle_write_records": 5,
                    "memory_bytes_spilled": 0,
                    "disk_bytes_spilled": 0,
                },
            },
        }

    stage = {
        "stage_id": 9,
        "num_tasks": 32,
        "stage_duration_sec": 4.0,
        "task_duration_ms": {"max": 4000.0, "median": 500.0, "max_over_median": 8.0},
        "records_basis": "shuffleReadRecords",
        "records": {"max": 21000.0, "median": 3000.0, "max_over_median": 7.0},
        "top_partitions": [],
        "shuffle_read_bytes": 100,
        "shuffle_write_bytes": 0,
    }
    cmp = b.build_comparison(_worker(10.0, stage), _worker(4.0, stage))
    assert cmp["pipeline_elapsed_sec"]["baseline"] == 10.0
    assert cmp["pipeline_elapsed_sec"]["optimized"] == 4.0
    assert cmp["pipeline_elapsed_sec"]["speedup"] == 2.5
    assert cmp["pipeline_elapsed_sec"]["reduction_pct"] == 60.0
    assert cmp["jobs_span_sec"] == {
        "baseline": 10.0,
        "optimized": 4.0,
        "speedup": 2.5,
        "reduction_pct": 60.0,
    }
    assert cmp["task_duration_max_ms"] == {"baseline": 4000.0, "optimized": 4000.0}
    assert cmp["partition_records_skew_max_over_median"] == {"baseline": 7.0, "optimized": 7.0}
    assert cmp["slowest_stage"]["baseline"]["stage_id"] == 9
    assert cmp["output_part_files"] == {"baseline": 32, "optimized": 32}
    assert b.build_comparison(_worker(0.0, None), _worker(0.0, None))["pipeline_elapsed_sec"]["speedup"] is None