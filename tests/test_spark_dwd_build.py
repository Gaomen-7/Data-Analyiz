"""T4 unit tests (pure Python): Spark DWD 构建脚本的 dt 计划 / 评论评分解析 / 权重归一化 / 选项解析。

不依赖 PySpark 与 Java，宿主机与容器内均可直接运行；
需要 Spark 会话的清洗、防膨胀、漂移归一化与落盘测试见 tests/test_spark_dwd_build_spark.py。
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from etl.spark import spark_dwd_build as m


# ---------------------------------------------------------------------------
# dt 校验 / 分区发现 / 目标 dt 解析
# ---------------------------------------------------------------------------
def test_validate_dt():
    assert m.validate_dt("2026-12-01") == "2026-12-01"
    for bad in ("2026-12-1", "20261201", "2026-13-01", "", None):
        with pytest.raises(ValueError):
            m.validate_dt(bad)


def test_list_dt_partitions_only_dirs_with_parquet(tmp_path: Path):
    (tmp_path / "dt=2026-12-02").mkdir()
    (tmp_path / "dt=2026-12-02" / "part-00000.snappy.parquet").write_bytes(b"x")
    (tmp_path / "dt=2026-12-01").mkdir()
    (tmp_path / "dt=2026-12-01" / "part-00000.snappy.parquet").write_bytes(b"x")
    (tmp_path / "dt=2026-12-03").mkdir()  # 空目录：无 parquet 忽略
    (tmp_path / "dt=bad").mkdir()
    (tmp_path / "dt=bad" / "part-00000.snappy.parquet").write_bytes(b"x")
    (tmp_path / "_state").mkdir()
    assert m.list_dt_partitions(tmp_path) == ["2026-12-01", "2026-12-02"]
    assert m.list_dt_partitions(tmp_path / "missing") == []


def test_resolve_target_dts_modes():
    avail = ["2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03"]
    assert m.resolve_target_dts("full", avail) == avail
    assert m.resolve_target_dts("dt", avail, dt="2026-12-01") == ["2026-12-01"]
    assert m.resolve_target_dts("dt", avail, start_dt="2026-12-01", end_dt="2026-12-02") == ["2026-12-01", "2026-12-02"]
    assert m.resolve_target_dts("dt", avail, dt="2026-12-02", start_dt="2026-12-01", end_dt="2026-12-01") == ["2026-12-02"]
    with pytest.raises(ValueError):
        m.resolve_target_dts("dt", avail, dt="2026-10-01")  # 不在 ODS 分区内
    with pytest.raises(ValueError):
        m.resolve_target_dts("dt", avail)  # 缺 dt / 窗口
    with pytest.raises(ValueError):
        m.resolve_target_dts("dt", avail, start_dt="2026-12-10", end_dt="2026-12-20")
    with pytest.raises(ValueError):
        m.resolve_target_dts("weird", avail)
    with pytest.raises(ValueError):
        m.resolve_target_dts("full", [])


# ---------------------------------------------------------------------------
# 评论评分解析（与 Spark get_json_object / from_json 口径一致）
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "payload, expected",
    [
        ('{"review_score": 5, "tags": ["a"]}', (5, "OK")),
        ('{"review_score": 4.0}', (4, "OK")),
        ('{"review_score": "3"}', (3, "REVIEW_SCORE_AS_STRING")),
        ('{"review_score": " 2 "}', (2, "REVIEW_SCORE_AS_STRING")),
        ('{"review_score": "4.0"}', (4, "REVIEW_SCORE_AS_STRING")),
        ('{"review_score": 9}', (None, "INVALID_REVIEW_SCORE")),
        ('{"review_score": 0}', (None, "INVALID_REVIEW_SCORE")),
        ('{"review_score": -1}', (None, "INVALID_REVIEW_SCORE")),
        ('{"review_score": "abc"}', (None, "INVALID_REVIEW_SCORE")),
        ('{"review_score": null}', (None, "MISSING_REVIEW_SCORE")),
        ('{"review_comment_title": "x"}', (None, "MISSING_REVIEW_SCORE")),
        ('{"review_score": 4, "tags": [', (None, "MALFORMED_PAYLOAD_JSON")),
        ("not-json", (None, "MALFORMED_PAYLOAD_JSON")),
        ("[1, 2]", (None, "MALFORMED_PAYLOAD_JSON")),
        (None, (None, "MISSING_PAYLOAD_JSON")),
        ("", (None, "MISSING_PAYLOAD_JSON")),
        ("   ", (None, "MISSING_PAYLOAD_JSON")),
    ],
)
def test_parse_review_score_py(payload, expected):
    assert m.parse_review_score_py(payload) == expected


# ---------------------------------------------------------------------------
# weight_g 安全强转与值域校验
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "weight_col, physical_json, expected",
    [
        (1533, None, 1533),
        ("1533", None, 1533),
        (None, '{"weight_g": "1533", "length_cm": 20}', 1533),
        (None, '{"weight_g": 250}', 250),
        (None, '{"weight_g": "0"}', None),  # 低于合法下限
        (None, '{"weight_g": "-5"}', None),  # 负值非法
        (None, '{"weight_g": "1000001"}', None),  # 超上限
        (0, '{"weight_g": "500"}', 500),  # 数值列非法 → 回退 JSON
        (2_500_000, None, None),
        (None, "not-json", None),
        (None, '{"weight_g": "abc"}', None),
        (None, '{"length_cm": 20}', None),
        (None, None, None),
        (True, None, None),
    ],
)
def test_normalize_weight_g_py(weight_col, physical_json, expected):
    assert m.normalize_weight_g_py(weight_col, physical_json) == expected


# ---------------------------------------------------------------------------
# 选项 / 布局 / 工具函数
# ---------------------------------------------------------------------------
def test_options_from_runtime_vars():
    opts = m.options_from_runtime_vars({"mode": "DT", "dt": "2026-12-01", "hive": "false", "record_etl_runs": False})
    assert opts.mode == "dt" and opts.dt == "2026-12-01"
    assert opts.hive is False and opts.record_etl_runs is False
    default = m.options_from_runtime_vars({})
    assert default.mode == "full" and default.hive is True and default.record_etl_runs is True
    assert default.master == "local[2]" and default.driver_memory == "1536m" and default.shuffle_partitions == 8
    assert default.data_source_tag == "SYNTHETIC_OLIST_SCHEMA"
    window = m.options_from_runtime_vars({"mode": "dt", "start_dt": "2026-12-01", "end_dt": "2026-12-03"})
    assert window.dt is None and window.start_dt == "2026-12-01" and window.end_dt == "2026-12-03"
    with pytest.raises(ValueError):
        m.options_from_runtime_vars({"mode": "incremental"})


def test_layout_derives_paths_and_stats_location(tmp_path: Path, monkeypatch):
    for key in ("ODS_ROOT", "ODS_STATS_FILE", "T4_STATS_FILE"):
        monkeypatch.delenv(key, raising=False)
    hdfs = tmp_path / "warehouse_hdfs"
    layout = m.Layout.from_settings(ods_root=str(hdfs / "ods"), stats_file=None)
    assert layout.hdfs_root == hdfs and layout.ods_root == hdfs / "ods"
    assert layout.dwd_root == hdfs / "dwd" and layout.dws_root == hdfs / "dws" and layout.ads_root == hdfs / "ads"
    assert layout.state_dir == hdfs / "_state"
    # 未显式给 stats_file / ods_root：回退到仓库默认 warehouse_hdfs 与 logs/t4_dwd_stats.json
    legacy = m.Layout.from_settings(ods_root=None, hdfs_root=None, stats_file=None)
    assert legacy.stats_file == m.REPO_ROOT / "logs" / "t4_dwd_stats.json"
    assert legacy.hdfs_root == m.REPO_ROOT / "warehouse_hdfs"
    assert layout.table_path("dwd", "dwd_order_wide") == hdfs / "dwd" / "dwd_order_wide"
    with pytest.raises(KeyError):
        layout.table_path("ods", "orders")
    # 容器内：ODS_ROOT=/data/hdfs_warehouse/ods、ODS_STATS_FILE=/home/src/logs/t3_ods_stats.json
    monkeypatch.setenv("ODS_ROOT", "/data/hdfs_warehouse/ods")
    monkeypatch.setenv("ODS_STATS_FILE", "/home/src/logs/t3_ods_stats.json")
    container = m.Layout.from_settings(ods_root=None, hdfs_root=None, stats_file=None)
    assert container.hdfs_root == Path("/data/hdfs_warehouse")
    assert container.dwd_root == Path("/data/hdfs_warehouse/dwd")
    assert container.state_dir == Path("/data/hdfs_warehouse/_state")
    assert container.stats_file == Path("/home/src/logs/t4_dwd_stats.json")


def test_write_json_atomic_and_remove_partition_dir(tmp_path: Path):
    target = tmp_path / "logs" / "stats.json"
    from decimal import Decimal

    payload = {"amount": Decimal("15081711.48"), "path": tmp_path, "nested": {"rows": 100000}}
    m.write_json_atomic(target, payload)
    loaded = json.loads(target.read_text(encoding="utf-8"))
    assert loaded == {"amount": "15081711.48", "path": str(tmp_path), "nested": {"rows": 100000}}
    assert not target.with_suffix(".json.tmp").exists()

    part = tmp_path / "tbl" / "dt=2026-12-01"
    part.mkdir(parents=True)
    (part / "part-00000.parquet").write_bytes(b"x")
    assert m.remove_partition_dir(tmp_path / "tbl", "2026-12-01") is True
    assert not part.exists()
    assert m.remove_partition_dir(tmp_path / "tbl", "2026-12-01") is False
    with pytest.raises(ValueError):
        m.remove_partition_dir(tmp_path / "tbl", "bad-dt")


def test_rate_pct():
    assert m.rate_pct(7750, 96578) == 8.0246
    assert m.rate_pct(427, 100000) == 0.427
    assert m.rate_pct(1, 0) == 0.0
    assert m.rate_pct(None, None) == 0.0
    assert m.rate_pct(2, 3, digits=2) == 66.67


def test_baseline_and_constants():
    from decimal import Decimal

    assert m.BASELINE_TOTAL_AMOUNT == Decimal("15081711.48")
    assert m.FACT_TABLES == ("orders", "order_items", "order_payments", "order_reviews")
    assert m.DIM_TABLES == ("customers", "sellers", "products", "product_attributes", "geolocation")
    table_names = [t for _, t, _ in m.HIVE_TABLES]
    assert table_names == [
        "dwd_order_wide", "dwd_order_quarantine", "dws_seller_daily", "ads_order_daily", "ads_payment_daily",
    ]
    assert "CREATE TABLE IF NOT EXISTS gov_etl_runs" in m.GOV_ETL_RUNS_DDL
    assert "stage VARCHAR(32)" in m.GOV_ETL_RUNS_DDL and "duration_sec NUMERIC(10,2)" in m.GOV_ETL_RUNS_DDL