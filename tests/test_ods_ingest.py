"""T3 unit tests: ODS ingestion helpers (dt windows, watermark, drift flags, streaming parquet writer)."""
from __future__ import annotations

import json
from datetime import datetime, time as dtime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl.ingestion import ods_ingest as m


# ---------------------------------------------------------------------------
# dt 闭开区间 / 分区 / 计划
# ---------------------------------------------------------------------------
def test_dt_bounds_closed_open_and_calendar_rollover():
    start, end = m.dt_bounds("2026-12-01")
    assert start == datetime(2026, 12, 1, 0, 0, 0)
    assert end == datetime(2026, 12, 2, 0, 0, 0)
    assert (end - start).total_seconds() == 86400
    assert m.next_dt_after("2026-12-31") == "2027-01-01"
    assert m.next_dt_after("2026-02-28") == "2026-03-01"
    for bad in ("2026-12-1", "2026-13-01", "20261201", ""):
        with pytest.raises(ValueError):
            m.dt_bounds(bad)


def test_partition_dir_and_partition_column_not_in_fact_files():
    assert m.partition_dir("/tmp/ods", "orders", "2026-12-01") == Path("/tmp/ods/orders/dt=2026-12-01")
    # 分区列 dt 仅存在于路径（Hive 风格），不重复写入 Parquet 文件
    for table in m.FACT_TABLES:
        assert "dt" not in m.ODS_SCHEMAS[table].names
    assert m.ODS_SCHEMAS["orders"].names == m.PG_COLUMNS["orders"]
    assert m.ODS_SCHEMAS["order_items"].names == m.PG_COLUMNS["order_items"]
    assert m.ODS_SCHEMAS["order_payments"].names == m.MSSQL_COLUMNS


def test_compute_fact_dts_modes():
    avail = ["2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03"]
    assert m.compute_fact_dts("full", avail) == avail
    assert m.compute_fact_dts("full", avail, start_dt="2026-12-01", end_dt="2026-12-02") == ["2026-12-01", "2026-12-02"]
    assert m.compute_fact_dts("incremental", avail) == avail
    # last_dt=12-01 → 从次日 12-02 起，已处理分区不重复抽取
    assert m.compute_fact_dts("incremental", avail, last_dt="2026-12-01") == ["2026-12-02", "2026-12-03"]
    assert m.compute_fact_dts("incremental", avail, last_dt="2026-12-03") == []
    assert m.compute_fact_dts("incremental", avail, last_dt="2026-12-03", start_dt="2026-12-01", end_dt="2026-12-01") == ["2026-12-01"]
    assert m.compute_fact_dts("dt", avail, dt="2026-12-01") == ["2026-12-01"]
    assert m.compute_fact_dts("dt", avail, dt="2026-10-01") == ["2026-10-01"]  # 窗口外允许回补（产出 0 行分区）
    with pytest.raises(ValueError):
        m.compute_fact_dts("dt", avail)
    with pytest.raises(ValueError):
        m.compute_fact_dts("weird", avail)


def test_dim_snapshot_dt_rules():
    avail = ["2026-06-25", "2026-12-21"]
    assert m.dim_snapshot_dt("dt", avail, dt="2026-12-01", end_dt=None, snapshot_dt=None) == "2026-12-01"
    assert m.dim_snapshot_dt("full", avail, dt=None, end_dt=None, snapshot_dt=None) == "2026-12-21"
    assert m.dim_snapshot_dt("full", avail, dt=None, end_dt="2026-12-10", snapshot_dt=None) == "2026-12-10"
    assert m.dim_snapshot_dt("full", avail, dt=None, end_dt="2026-12-10", snapshot_dt="2026-12-05") == "2026-12-05"


# ---------------------------------------------------------------------------
# 水位线状态
# ---------------------------------------------------------------------------
def test_watermark_state_monotonic_and_atomic(tmp_path: Path):
    state_file = tmp_path / "state" / "ods_watermark.json"
    state = m.load_state(state_file)
    assert state["tables"] == {}

    m.record_partition_in_state(state, "orders", "2026-12-05", 10, is_dim=False)
    assert state["tables"]["orders"]["last_dt"] == "2026-12-05"
    assert state["tables"]["orders"]["last_rows"] == 10

    # 回补更早分区不会把水位线回退
    m.record_partition_in_state(state, "orders", "2026-12-01", 8, is_dim=False)
    assert state["tables"]["orders"]["last_dt"] == "2026-12-05"
    assert state["tables"]["orders"]["last_rows"] == 8

    m.record_partition_in_state(state, "orders", "2026-12-06", 11, is_dim=False)
    assert state["tables"]["orders"]["last_dt"] == "2026-12-06"

    m.record_partition_in_state(state, "customers", "2026-12-21", 100, is_dim=True)
    m.save_state(state_file, state)
    reloaded = m.load_state(state_file)
    assert reloaded["tables"]["customers"]["snapshot_dt"] == "2026-12-21"
    assert reloaded["tables"]["orders"]["last_dt"] == "2026-12-06"
    assert reloaded["updated_at"]
    assert [p.name for p in state_file.parent.iterdir()] == ["ods_watermark.json"]


# ---------------------------------------------------------------------------
# MongoDB Schema 漂移防御
# ---------------------------------------------------------------------------
def _review_doc(**overrides):
    payload = {
        "review_score": 5, "review_comment_title": None, "review_comment_message": None,
        "tags": ["fast"], "helpful_votes": 0, "verified_purchase": True, "device": "web",
        "media": {"has_photo": False, "photo_count": 1}, "model_version": "review-schema-v1",
    }
    doc = {
        "_id": "r1", "review_id": "r1", "order_id": "o1", "customer_id": "c1", "dt": "2026-12-01",
        "order_status": "delivered", "review_creation_date": "2026-12-01 10:00:00",
        "review_answer_timestamp": None, "payload_json": json.dumps(payload),
        "schema_version": "v1", "source_mode": "SYNTHETIC_OLIST_SCHEMA",
    }
    doc.update(overrides)
    return doc


def test_classify_review_doc_all_drift_types():
    ok = m.classify_review_doc(_review_doc())
    assert ok["schema_drift_flag"] == "OK" and ok["payload_parse_ok"] is True
    assert ok["review_score_is_numeric"] is True and ok["review_score_is_string"] is False

    missing = m.classify_review_doc(_review_doc(payload_json=None))
    assert missing["schema_drift_flag"] == "MISSING_PAYLOAD_JSON"
    assert missing["is_payload_missing"] and not missing["payload_parse_ok"]
    doc_no_key = _review_doc()
    doc_no_key.pop("payload_json")
    assert m.classify_review_doc(doc_no_key)["is_payload_missing"] is True

    malformed = m.classify_review_doc(_review_doc(payload_json='{"review_score":5,"tags":'))
    assert malformed["schema_drift_flag"] == "MALFORMED_PAYLOAD_JSON"
    assert malformed["is_payload_malformed"] and not malformed["payload_parse_ok"]

    score_str = m.classify_review_doc(_review_doc(payload_json=json.dumps({"review_score": "5", "tags": []})))
    assert score_str["schema_drift_flag"] == "REVIEW_SCORE_AS_STRING"
    assert score_str["review_score_is_string"] and not score_str["review_score_is_numeric"]

    no_tags = m.classify_review_doc(_review_doc(payload_json=json.dumps({"review_score": 4})))
    assert no_tags["schema_drift_flag"] == "MISSING_TAGS"
    assert no_tags["is_tags_missing"] is True

    legacy = m.classify_review_doc(_review_doc(legacy_channel="app_v1", legacy_flags=["migrated_from_legacy"]))
    assert legacy["schema_drift_flag"] == "LEGACY_EXTRA_FIELDS"
    assert legacy["has_legacy_fields"] is True


def test_build_review_row_keeps_raw_json_and_aligns_schema():
    doc = _review_doc(legacy_channel="app_v1", legacy_flags=["migrated_from_legacy"], payload_json=None)
    row = m.build_review_row(doc)
    table = m.dict_rows_to_table([row], m.ODS_SCHEMAS["order_reviews"])
    assert table.num_rows == 1
    out = table.to_pylist()[0]
    assert out["is_payload_missing"] is True
    assert out["legacy_channel"] == "app_v1" and out["legacy_flags"] == ["migrated_from_legacy"]
    assert out["payload_json"] is None
    # 原始文档完整保留（含被判定为漂移的字段）
    assert json.loads(out["raw_doc_json"]) == doc


def test_classify_product_attribute_doc_and_row_conversion():
    base = {
        "_id": "p1", "product_id": "p1", "snapshot_date": "2026-12-21",
        "source_mode": "SYNTHETIC_OLIST_SCHEMA",
        "category": {"name_pt": "beleza_saude", "name_en": "health_beauty", "segment": "home"},
        "physical": {"weight_g": 500, "length_cm": 20, "height_cm": 10, "width_cm": 15, "volume_cm3": 3000},
        "media": {"photos_qty": 2, "has_video": False, "cover_url": "https://cdn.example.invalid/p/p1.jpg"},
        "tags": ["eco"], "warranty": {"months": 12, "type": "seller"},
    }
    row = m.build_product_attribute_row(base)
    out = m.dict_rows_to_table([row], m.ODS_SCHEMAS["product_attributes"]).to_pylist()[0]
    assert out["schema_drift_flag"] == "OK"
    assert out["physical_weight_g"] == 500 and out["tags"] == ["eco"]
    assert out["media_has_video"] is False and out["warranty_months"] == 12

    no_physical = {k: v for k, v in base.items() if k != "physical"}
    out_np = m.build_product_attribute_row(no_physical)
    assert out_np["schema_drift_flag"] == "PHYSICAL_MISSING"
    assert out_np["physical_weight_g"] is None and out_np["physical_json"] is None

    no_tags = {k: v for k, v in base.items() if k != "tags"}
    assert m.build_product_attribute_row(no_tags)["schema_drift_flag"] == "TAGS_MISSING"

    weight_str = {**base, "physical": {**base["physical"], "weight_g": "1533"}}
    out_ws = m.build_product_attribute_row(weight_str)
    assert out_ws["schema_drift_flag"] == "WEIGHT_G_AS_STRING"
    assert out_ws["physical_weight_g"] == 1533  # 安全转数值，但不丢失原始字符串
    assert json.loads(out_ws["physical_json"])["weight_g"] == "1533"

    geo = {
        "_id": "17728", "zip_code_prefix": "17728", "city": "duque de caxias", "state": "RJ",
        "region": "Sudeste", "lat": -22.8, "lng": -41.86, "precision": "city_level_synthetic",
        "source_mode": "SYNTHETIC_OLIST_SCHEMA",
    }
    geo_out = m.dict_rows_to_table([m.build_geolocation_row(geo)], m.ODS_SCHEMAS["geolocation"]).to_pylist()[0]
    assert geo_out["lat"] == pytest.approx(-22.8) and geo_out["zip_code_prefix"] == "17728"
    assert json.loads(geo_out["raw_doc_json"])["city"] == "duque de caxias"


# ---------------------------------------------------------------------------
# 流式分区写入 / 幂等覆盖 / 失败保护
# ---------------------------------------------------------------------------
def _orders_batch(rows: list[tuple]) -> pa.Table:
    schema = m.ODS_SCHEMAS["orders"]
    return m.tuples_to_table(rows, schema)


def _order_tuple(order_id: str, ts: datetime, status: str = "delivered"):
    return (order_id, "cust1", status, ts, ts, None, None, ts)


def test_write_partition_overwrite_is_idempotent_and_snappy(tmp_path: Path):
    parts = []
    first = m.write_partition(tmp_path, "orders", "2026-12-01", m.ODS_SCHEMAS["orders"], [
        _orders_batch([_order_tuple("o1", datetime(2026, 12, 1, 0, 0, 0)), _order_tuple("o2", datetime(2026, 12, 1, 12, 0, 0))]),
    ])
    assert first == 2
    # 重跑同一 dt：用不同行数覆盖，结果只保留第二次的内容
    second = m.write_partition(tmp_path, "orders", "2026-12-01", m.ODS_SCHEMAS["orders"], [
        _orders_batch([_order_tuple("o1", datetime(2026, 12, 1, 0, 0, 0)), _order_tuple("o2", datetime(2026, 12, 1, 12, 0, 0)),
                       _order_tuple("o3", datetime(2026, 12, 1, 23, 59, 59))]),
    ])
    assert second == 3
    part_dir = tmp_path / "orders" / "dt=2026-12-01"
    files = sorted(part_dir.glob("*.parquet"))
    assert [f.name for f in files] == [m.PARTITION_FILE_NAME]
    pf = pq.ParquetFile(files[0])
    assert pf.metadata.num_rows == 3
    assert pf.metadata.row_group(0).column(0).compression == "SNAPPY"
    ids = pf.read(columns=["order_id"])["order_id"].to_pylist()
    assert sorted(ids) == ["o1", "o2", "o3"]
    # 无残留 staging 目录
    assert [p.name for p in (tmp_path / "orders").iterdir()] == ["dt=2026-12-01"]


def test_write_partition_empty_is_valid_and_failure_keeps_old_partition(tmp_path: Path):
    n = m.write_partition(tmp_path, "orders", "2026-12-02", m.ODS_SCHEMAS["orders"], [])
    assert n == 0
    part = tmp_path / "orders" / "dt=2026-12-02" / m.PARTITION_FILE_NAME
    assert pq.ParquetFile(part).metadata.num_rows == 0

    good = [_orders_batch([_order_tuple("keep", datetime(2026, 12, 2, 1, 0, 0))])]
    m.write_partition(tmp_path, "orders", "2026-12-02", m.ODS_SCHEMAS["orders"], good)

    def failing_batches():
        yield _orders_batch([_order_tuple("bad", datetime(2026, 12, 2, 2, 0, 0))])
        raise RuntimeError("simulated mid-write failure")

    with pytest.raises(RuntimeError):
        m.write_partition(tmp_path, "orders", "2026-12-02", m.ODS_SCHEMAS["orders"], failing_batches())
    ids = pq.ParquetFile(part).read(columns=["order_id"])["order_id"].to_pylist()
    assert ids == ["keep"]  # 旧分区未被破坏
    assert [p.name for p in (tmp_path / "orders").iterdir()] == ["dt=2026-12-02"]  # staging 已清理


def test_ods_counters_boundary_and_drift_aggregates(tmp_path: Path):
    # 两个 dt 分区：验证 list_ods_partitions 忽略隐藏 staging，计数与边界统计正确
    (tmp_path / "orders" / ".staging_dt=2026-12-03-1-abc").mkdir(parents=True)
    b1 = _orders_batch([
        _order_tuple("a", datetime(2026, 12, 1, 0, 0, 0)),
        _order_tuple("b", datetime(2026, 12, 1, 12, 30, 0)),
        _order_tuple("c", datetime(2026, 12, 1, 23, 59, 59)),
    ])
    b2 = _orders_batch([_order_tuple("d", datetime(2026, 12, 2, 0, 0, 0))])
    m.write_partition(tmp_path, "orders", "2026-12-01", m.ODS_SCHEMAS["orders"], [b1])
    m.write_partition(tmp_path, "orders", "2026-12-02", m.ODS_SCHEMAS["orders"], [b2])
    parts = m.list_ods_partitions(tmp_path, "orders")
    assert list(parts) == ["2026-12-01", "2026-12-02"]
    assert m.count_ods_rows(tmp_path, "orders") == 4
    assert m.count_ods_rows(tmp_path, "orders", ["2026-12-01"]) == 3
    assert m.boundary_counts_from_parquet(tmp_path, "orders", "order_purchase_timestamp", None) == {
        "at_00:00:00": 2, "at_23:59:59": 1,
    }
    assert m.boundary_counts_from_parquet(tmp_path, "orders", "order_purchase_timestamp", ["2026-12-02"]) == {
        "at_00:00:00": 1, "at_23:59:59": 0,
    }

    # 漂移标志聚合（order_reviews）
    ok = m.build_review_row(_review_doc())
    missing = m.build_review_row(_review_doc(_id="r2", review_id="r2", payload_json=None))
    legacy = m.build_review_row(_review_doc(_id="r3", review_id="r3", legacy_channel="app_v1"))
    table = m.dict_rows_to_table([ok, missing, legacy], m.ODS_SCHEMAS["order_reviews"])
    m.write_partition(tmp_path, "order_reviews", "2026-12-01", m.ODS_SCHEMAS["order_reviews"], [table])
    assert m.count_ods_rows(tmp_path, "order_reviews") == 3
    assert m.count_flag_true(tmp_path, "order_reviews", "payload_parse_ok") == 2
    assert m.count_flag_true(tmp_path, "order_reviews", "is_payload_missing") == 1
    assert m.count_flag_true(tmp_path, "order_reviews", "has_legacy_fields") == 1
    dist = m.drift_flag_distribution(tmp_path, "order_reviews")
    assert dist == {"OK": 1, "MISSING_PAYLOAD_JSON": 1, "LEGACY_EXTRA_FIELDS": 1}


# ---------------------------------------------------------------------------
# MongoDB 分批流式读取（无 sort、游标关闭）
# ---------------------------------------------------------------------------
class _FakeCursor:
    def __init__(self, docs):
        self._docs = docs
        self.batch_size_calls = []
        self.closed = False

    def batch_size(self, size):
        self.batch_size_calls.append(size)
        return self

    def __iter__(self):
        return iter(self._docs)

    def close(self):
        self.closed = True

    def sort(self, *a, **k):  # pragma: no cover
        raise AssertionError("Mongo 抽取禁止使用无索引 sort")


class _FakeCollection:
    def __init__(self, docs):
        self.docs = docs
        self.queries = []
        self.cursor = None

    def find(self, query, *args, **kwargs):
        self.queries.append(query)
        self.cursor = _FakeCursor(self.docs)
        return self.cursor


def test_mongo_cursor_batches_streaming_and_no_sort():
    docs = [_review_doc(_id=f"r{i}", review_id=f"r{i}") for i in range(5)]
    coll = _FakeCollection(docs)
    batches = list(m.iter_mongo_docs(coll, {"dt": "2026-12-01"}, m.build_review_row, m.ODS_SCHEMAS["order_reviews"], 2))
    assert coll.queries == [{"dt": "2026-12-01"}]
    assert coll.cursor.batch_size_calls == [2]
    assert coll.cursor.closed is True
    assert [b.num_rows for b in batches] == [2, 2, 1]
    assert sum(b.num_rows for b in batches) == 5
    assert batches[0].schema == m.ODS_SCHEMAS["order_reviews"]


# ---------------------------------------------------------------------------
# 查询构造与运行参数
# ---------------------------------------------------------------------------
def test_partition_queries_use_closed_open_interval():
    sql, params = m.pg_query_for("orders", "2026-12-01")
    assert "order_purchase_timestamp >= %s" in sql and "order_purchase_timestamp < %s" in sql
    assert params == ("2026-12-01", datetime(2026, 12, 1), datetime(2026, 12, 2))
    sql_items, params_items = m.pg_query_for("order_items", "2026-12-01")
    assert "WHERE dt = %s" in sql_items and params_items == ("2026-12-01",)
    sql_ms, params_ms = m.mssql_query_for("2026-12-01", "?")
    assert "payment_timestamp >= ?" in sql_ms and "payment_timestamp < ?" in sql_ms
    assert params_ms == ("2026-12-01", datetime(2026, 12, 1), datetime(2026, 12, 2))


def test_options_from_runtime_vars_and_table_resolution():
    opts = m.options_from_runtime_vars({
        "mode": "DT", "dt": "2026-12-01", "tables": "orders, order_reviews",
        "include_dims": "true", "batch_size": 3000, "ods_root": "/tmp/x",
    })
    assert opts.mode == "dt" and opts.dt == "2026-12-01"
    assert opts.tables == ["orders", "order_reviews"]
    assert opts.include_dims is True and opts.batch_size == 3000 and opts.ods_root == "/tmp/x"
    facts, dims = m._resolve_tables(opts)
    assert facts == ["orders", "order_reviews"] and dims == []

    default_dt = m.options_from_runtime_vars({"mode": "dt", "dt": "2026-12-01"})
    facts, dims = m._resolve_tables(default_dt)
    assert facts == list(m.FACT_TABLES) and dims == []

    default_full = m.options_from_runtime_vars({"mode": "full"})
    facts, dims = m._resolve_tables(default_full)
    assert facts == list(m.FACT_TABLES) and dims == list(m.DIM_TABLES)

    with pytest.raises(ValueError):
        m._resolve_tables(m.IngestOptions(tables=["not_a_table"]))