"""T6/T7 质量门禁单元测试（宿主机 .venv 与容器内均可运行，不依赖真实数仓/真实 PG）。

覆盖：规则清单与六维分布（T7 起 37 条）、阈值表达式解析、37 条规则在合成 180 天迷你数仓上的全量 PASS 集成、
      PASS/WARN/BLOCK 分级与退出码、--mode dt 范围过滤、PG 落库（Fake 连接验证 SQL 与隔离标记）、
      6 类故障注入（含 delay_spike 重度 BLOCK / 轻度 WARN 边界、零改动报错）与 ADS 发布阻断/放行。
"""
from __future__ import annotations

import json
import shutil
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from etl.quality import ads_publish, inject_fault, quality_gate, verify_fault_blocking
from etl.quality.quality_gate import (
    CHECK_REGISTRY, DIMENSIONS, GateOptions, QualityGateBlockedError, RuleContext, compare_threshold,
    load_rules, parse_threshold, run_quality_gate,
)

def _repo_root() -> Path:
    for cand in (Path(__file__).resolve().parents[1], Path.cwd()):
        if (cand / "etl" / "quality" / "rules.yaml").exists():
            return cand
    return Path(__file__).resolve().parents[1]


REPO_ROOT = _repo_root()
RULES_FILE = REPO_ROOT / "etl" / "quality" / "rules.yaml"
START_DATE = date(2026, 6, 25)


def _ts(day: date, hh: int = 0, mm: int = 0, ss: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hh, mm, ss)


def _d(v) -> Decimal:
    return Decimal(str(v)).quantize(Decimal("0.01"))


def _write(root: Path, rel: str, dt: str, table: pa.Table) -> None:
    part = root / rel / f"dt={dt}"
    part.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, part / "part-00000.parquet", compression="snappy")


def build_mini_warehouse(root: Path, days: int = 9, start: date = START_DATE) -> Path:
    """生成与 T4 分区布局一致的迷你数仓（每天 4 单：3 delivered + 1 shipped，金额 12 元/单）。"""
    dates = [start + timedelta(days=i) for i in range(days)]
    customers = pa.table({"customer_id": [f"c-{i}" for i in range(4)]})
    sellers = pa.table({"seller_id": ["s-0", "s-1"]})
    products = pa.table({"product_id": ["p-0", "p-1"]})
    for rel, tbl in (("ods/customers", customers), ("ods/sellers", sellers), ("ods/products", products)):
        _write(root, rel, dates[-1].isoformat(), tbl)
    (root / "dwd" / "dwd_order_quarantine").mkdir(parents=True, exist_ok=True)

    ts_type = pa.timestamp("us")
    dec = pa.decimal128(18, 2)
    for day in dates:
        dt = day.isoformat()
        order_ids, purchases, approveds, delivered_dates, estimated_dates = [], [], [], [], []
        statuses, scores, valids = [], [], []
        for i in range(4):
            order_ids.append(f"o-{dt}-{i}")
            delivered = i < 3
            if i == 0:
                purchase = _ts(day, 0, 0, 0)
            elif i == 1:
                purchase = _ts(day, 23, 59, 59)
            elif i == 2:
                purchase = _ts(day, 12, 0, 0)
            else:
                purchase = _ts(day, 9, 0, 0)
            purchases.append(purchase)
            approveds.append(purchase + timedelta(minutes=30))
            delivered_dates.append(purchase + timedelta(days=2) if delivered else None)
            estimated_dates.append(purchase + timedelta(days=5))
            statuses.append("delivered" if delivered else "shipped")
            scores.append([5, 4, 1, 3][i])
            valids.append(True)
        n = len(order_ids)
        dwd = pa.table({
            "order_id": pa.array(order_ids, pa.string()),
            "customer_id": pa.array([f"c-{i}" for i in range(n)], pa.string()),
            "primary_seller_id": pa.array([f"s-{i % 2}" for i in range(n)], pa.string()),
            "primary_product_id": pa.array([f"p-{i % 2}" for i in range(n)], pa.string()),
            "order_status": pa.array(statuses, pa.string()),
            "total_item_amount": pa.array([_d(12)] * n, dec),
            "total_price": pa.array([_d(10)] * n, dec),
            "total_freight_value": pa.array([_d(2)] * n, dec),
            "payment_value": pa.array([_d(12)] * n, dec),
            "order_purchase_timestamp": pa.array(purchases, ts_type),
            "order_approved_at": pa.array(approveds, ts_type),
            "order_delivered_customer_date": pa.array(delivered_dates, ts_type),
            "order_estimated_delivery_date": pa.array(estimated_dates, ts_type),
            "review_score": pa.array(scores, pa.int32()),
            "review_score_valid": pa.array(valids, pa.bool_()),
            "product_weight_g": pa.array([500] * n, pa.int64()),
            "is_delayed": pa.array([False] * n, pa.bool_()),
        })
        _write(root, "dwd/dwd_order_wide", dt, dwd)
        _write(root, "ods/orders", dt, pa.table({
            "order_id": pa.array(order_ids, pa.string()),
            "order_purchase_timestamp": pa.array(purchases, ts_type),
        }))
        _write(root, "ods/order_items", dt, pa.table({
            "order_id": pa.array(order_ids, pa.string()),
            "order_item_id": pa.array([1] * n, pa.int16()),
            "product_id": pa.array([f"p-{i % 2}" for i in range(n)], pa.string()),
            "seller_id": pa.array([f"s-{i % 2}" for i in range(n)], pa.string()),
            "price": pa.array([_d(10)] * n, dec),
            "freight_value": pa.array([_d(2)] * n, dec),
        }))
        _write(root, "ods/order_payments", dt, pa.table({
            "order_id": pa.array(order_ids, pa.string()),
            "payment_sequential": pa.array([1] * n, pa.int16()),
            "payment_type": pa.array(["credit_card"] * n, pa.string()),
            "payment_value": pa.array([_d(12)] * n, dec),
        }))
        _write(root, "ods/order_reviews", dt, pa.table({
            "payload_json": pa.array([json.dumps({"review_score": 5})] * n, pa.string()),
            "payload_parse_ok": pa.array([True] * n, pa.bool_()),
        }))
        _write(root, "dws/dws_seller_daily", dt, pa.table({
            "seller_id": pa.array(["s-0", "s-1"], pa.string()),
            "payment_type": pa.array(["credit_card", "credit_card"], pa.string()),
            "item_amount": pa.array([_d(24), _d(24)], dec),
            "delivered_item_amount": pa.array([_d(24), _d(12)], dec),
        }))
        _write(root, "ads/ads_order_daily", dt, pa.table({
            "order_cnt": pa.array([4], pa.int64()),
            "valid_order_cnt": pa.array([3], pa.int64()),
            "paid_order_cnt": pa.array([4], pa.int64()),
            "approved_order_cnt": pa.array([4], pa.int64()),
            "shipped_order_cnt": pa.array([4], pa.int64()),
            "delivered_order_cnt": pa.array([3], pa.int64()),
            "gmv": pa.array([_d(36)], dec),
            "total_payment_value": pa.array([_d(48)], dec),
            "total_item_amount": pa.array([_d(48)], dec),
        }))
        _write(root, "ads/ads_payment_daily", dt, pa.table({
            "payment_type": pa.array(["credit_card"], pa.string()),
            "gmv": pa.array([_d(36)], dec),
        }))
    return root


def write_rules(path: Path, rules: list[dict]) -> Path:
    path.write_text(yaml.safe_dump({"version": "1.0", "rules": rules}, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return path


class FakeCursor:
    def __init__(self, conn: "FakeConn"):
        self.conn = conn
        self._result: list[tuple] = []

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        self._result = []
        if "RETURNING run_id" in sql:
            self.conn.etl_seq += 1
            self._result = [(self.conn.etl_seq,)]
        elif "SELECT DISTINCT ON" in sql:
            self._result = []

    def executemany(self, sql, seq):
        rows = list(seq)
        self.conn.bulk.append((sql, rows))

    def fetchone(self):
        return self._result.pop(0) if self._result else None

    def fetchall(self):
        rows, self._result = self._result, []
        return rows

    def close(self):
        pass


class FakeConn:
    def __init__(self):
        self.executed: list[tuple] = []
        self.bulk: list[tuple] = []
        self.commits = 0
        self.etl_seq = 5000

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1


@pytest.fixture(scope="module")
def warehouse_180(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("wh180")
    return build_mini_warehouse(root, days=180)


@pytest.fixture()
def warehouse_small(tmp_path) -> Path:
    return build_mini_warehouse(tmp_path / "wh", days=9, start=date(2026, 12, 13))


def patched_rules_for_fixture(tmp_path: Path) -> Path:
    text = RULES_FILE.read_text(encoding="utf-8")
    text = text.replace('threshold_expr: "=15081711.48"', 'threshold_expr: "=8640"')
    text = text.replace("expected: 15081711.48", "expected: 8640")
    text = text.replace("expected_delivered_gmv_full: 14576143.85", "expected_delivered_gmv_full: 6480")
    path = tmp_path / "rules_patched.yaml"
    path.write_text(text, encoding="utf-8")
    return path


ETL_OVERRIDE = {"INGEST": 5.0, "ODS_TO_DWD": 10.0, "QUALITY_GATE": 2.0, "DWD_TO_ADS": 1.0}


# ---------------------------------------------------------------------------
# 规则清单、阈值解析
# ---------------------------------------------------------------------------
def test_rules_catalog_matches_dictionary():
    cfg = load_rules(RULES_FILE)
    rules = cfg["rules"]
    ids = [r["rule_id"] for r in rules]
    assert len(rules) == 37 and len(set(ids)) == 37
    documented = {
        "Q-COMP-01", "Q-COMP-02", "Q-COMP-03", "Q-COMP-04", "Q-COMP-05",
        "Q-UNIQ-01", "Q-UNIQ-02", "Q-UNIQ-03",
        "Q-CONS-01", "Q-CONS-02", "Q-CONS-03", "Q-ACC-01", "Q-ACC-02", "Q-ACC-03",
        "Q-TIME-01", "Q-TIME-02", "Q-TIME-03", "Q-STAB-01", "Q-STAB-02",
    }
    assert documented <= set(ids)
    assert all(r["check"] in CHECK_REGISTRY for r in rules)
    dims = {r["dimension"] for r in rules}
    assert dims == set(DIMENSIONS)
    dist = {d: sum(1 for r in rules if r["dimension"] == d) for d in DIMENSIONS}
    assert dist == {"COMPLETENESS": 9, "UNIQUENESS": 6, "CONSISTENCY": 5, "ACCURACY": 8, "TIMELINESS": 7, "STABILITY": 2}
    for r in rules:
        assert r["severity"] in ("BLOCK", "WARN")
        parse_threshold(r["threshold_expr"])
    assert sum(1 for r in rules if r["severity"] == "BLOCK") == 33
    assert sum(1 for r in rules if r["severity"] == "WARN") == 4
    by_id = {r["rule_id"]: r for r in rules}
    # T7 增补：履约延迟率严重超限红线（BLOCK <=25%），字典 Q-TIME-03（WARN <=15%）口径保持不变
    assert by_id["Q-TIME-07"]["check"] == "delay_rate" and by_id["Q-TIME-07"]["severity"] == "BLOCK"
    assert by_id["Q-TIME-07"]["threshold_expr"] == "<=0.25" and by_id["Q-TIME-07"]["extension"] is True
    assert by_id["Q-TIME-03"]["severity"] == "WARN" and by_id["Q-TIME-03"]["threshold_expr"] == "<=0.15"
    # 字典 19 条规则的 ID/级别不得被改写
    dict_block = {"Q-COMP-01", "Q-COMP-02", "Q-COMP-03", "Q-COMP-05", "Q-UNIQ-01", "Q-UNIQ-02", "Q-UNIQ-03",
                  "Q-CONS-01", "Q-CONS-02", "Q-CONS-03", "Q-ACC-01", "Q-ACC-02", "Q-ACC-03", "Q-TIME-01", "Q-STAB-01"}
    dict_warn = {"Q-COMP-04", "Q-TIME-02", "Q-TIME-03", "Q-STAB-02"}
    assert {r["rule_id"] for r in rules if r["rule_id"] in dict_block and r["severity"] == "BLOCK"} == dict_block
    assert {r["rule_id"] for r in rules if r["rule_id"] in dict_warn and r["severity"] == "WARN"} == dict_warn


@pytest.mark.parametrize("expr,metric,expected", [
    ("<=0.005", 0.005, True), ("<=0.005", 0.0051, False),
    (">=0.99", 0.99, True), (">=0.99", 0.9896, False),
    ("=0", 0.0, True), ("=0", 0.0001, False),
    ("=15081711.48", 15081711.48, True), ("=15081711.48", 15081711.49, False),
    ("[-0.20,0.20]", -0.20, True), ("[-0.20,0.20]", 0.21, False),
])
def test_threshold_compare(expr, metric, expected):
    assert compare_threshold(metric, parse_threshold(expr)) is expected


# ---------------------------------------------------------------------------
# 36 条规则全量集成（合成 180 天迷你数仓）
# ---------------------------------------------------------------------------
def test_full_rules_all_pass_on_mini_warehouse(warehouse_180, tmp_path):
    stats_file = tmp_path / "full_stats.json"
    options = GateOptions(
        mode="full", data_root=str(warehouse_180), rules_file=str(patched_rules_for_fixture(tmp_path)),
        stats_file=str(stats_file), record_pg=False, source_provider="ods", etl_durations_override=ETL_OVERRIDE,
    )
    stats = run_quality_gate(options)
    assert stats["decision"] == "PASS" and stats["exit_code"] == 0
    assert stats["summary"]["evaluated_rules"] == 37
    assert stats["summary"]["passed"] == 37
    assert stats["summary"]["block_failed"] == 0 and stats["summary"]["warn_failed"] == 0
    assert stats["summary"]["dimension_scores"] == {d: 100.0 for d in DIMENSIONS}
    assert stats["summary"]["health_score"] == 100.0
    assert stats["summary"]["rows_checked"] == 720
    assert stats["dt"] == "2026-12-21"
    assert json.loads(stats_file.read_text(encoding="utf-8"))["run_id"] == stats["run_id"]
    by_id = {r["rule_id"]: r for r in stats["rules"]}
    assert by_id["Q-ACC-05"]["metric_value"] == pytest.approx(8640.0)
    assert by_id["Q-CONS-04"]["metric_value"] == pytest.approx(0.0)
    assert by_id["Q-COMP-04"]["metric_value"] == pytest.approx(1.0)
    assert by_id["Q-ACC-03"]["metric_value"] == pytest.approx(0.0)
    assert by_id["Q-TIME-07"]["metric_value"] == pytest.approx(0.0) and by_id["Q-TIME-07"]["status"] == "PASS"
    for r in stats["rules"]:
        assert isinstance(r["duration_ms"], float) and r["duration_ms"] >= 0


def test_dt_mode_scopes_rows_and_skips_full_only_rule(warehouse_180, tmp_path):
    stats = run_quality_gate(GateOptions(
        mode="dt", dt="2026-12-21", data_root=str(warehouse_180),
        rules_file=str(patched_rules_for_fixture(tmp_path)), record_pg=False,
        source_provider="ods", etl_durations_override=ETL_OVERRIDE,
    ))
    assert stats["decision"] == "PASS" and stats["summary"]["rows_checked"] == 4
    assert stats["summary"]["evaluated_rules"] == 36
    assert [s["rule_id"] for s in stats["skipped_rules"]] == ["Q-ACC-05"]
    by_id = {r["rule_id"]: r for r in stats["rules"]}
    assert by_id["Q-CONS-01"]["detail"]["dwd_total"] == pytest.approx(48.0)
    with pytest.raises(ValueError):
        run_quality_gate(GateOptions(mode="dt", dt="2030-01-01", data_root=str(warehouse_180), record_pg=False))


# ---------------------------------------------------------------------------
# PASS / WARN / BLOCK 决策、退出码、PG 落库
# ---------------------------------------------------------------------------
BASE_RULES = [
    {"rule_id": "T-COMP-01", "dimension": "COMPLETENESS", "target_table": "dwd_order_wide",
     "check": "null_rate", "threshold_expr": "=0", "severity": "BLOCK",
     "params": {"table": "dwd_order_wide", "column": "order_id"}},
    {"rule_id": "T-TIME-01", "dimension": "TIMELINESS", "target_table": "dwd_order_wide",
     "check": "delay_rate", "threshold_expr": "<=-0.01", "severity": "WARN",
     "params": {"table": "dwd_order_wide"}},
    {"rule_id": "T-UNIQ-01", "dimension": "UNIQUENESS", "target_table": "dwd_order_wide",
     "check": "duplicate_rate", "threshold_expr": "=0", "severity": "BLOCK",
     "params": {"table": "dwd_order_wide", "keys": ["order_id"]}},
]
# 在干净迷你数仓上必然未通过的 BLOCK 规则（空值率 0 不满足 >0），用于验证 BLOCK 分支与 Exit Code 2
FAILING_BLOCK_RULE = {
    "rule_id": "T-CONS-99", "dimension": "CONSISTENCY", "target_table": "dwd_order_wide",
    "check": "null_rate", "threshold_expr": ">0", "severity": "BLOCK",
    "params": {"table": "dwd_order_wide", "column": "order_id"},
}


def test_pass_warn_block_decisions_and_exit_codes(warehouse_small, tmp_path):
    pass_rules = write_rules(tmp_path / "pass.yaml", BASE_RULES[:1])
    warn_rules = write_rules(tmp_path / "warn.yaml", BASE_RULES[:2])
    block_rules = write_rules(tmp_path / "block.yaml", BASE_RULES + [FAILING_BLOCK_RULE])

    r_pass = run_quality_gate(GateOptions(mode="full", data_root=str(warehouse_small), rules_file=str(pass_rules),
                                          record_pg=False, source_provider="ods"))
    assert (r_pass["decision"], r_pass["exit_code"]) == ("PASS", 0)
    assert r_pass["summary"]["dimension_scores"] == {"COMPLETENESS": 100.0}

    r_warn = run_quality_gate(GateOptions(mode="full", data_root=str(warehouse_small), rules_file=str(warn_rules),
                                          record_pg=False, source_provider="ods"))
    assert (r_warn["decision"], r_warn["exit_code"]) == ("WARN", 0)
    assert [r["rule_id"] for r in r_warn["rules"] if r["status"] == "WARN"] == ["T-TIME-01"]
    # 维度得分：COMPLETENESS=100，TIMELINESS（WARN 权重 1，未通过）=0
    assert r_warn["summary"]["dimension_scores"] == {"COMPLETENESS": 100.0, "TIMELINESS": 0.0}
    assert r_warn["summary"]["health_score"] == 50.0

    r_block = run_quality_gate(GateOptions(mode="full", data_root=str(warehouse_small), rules_file=str(block_rules),
                                           record_pg=False, source_provider="ods"))
    assert (r_block["decision"], r_block["exit_code"]) == ("BLOCK", 2)
    assert [r["rule_id"] for r in r_block["rules"] if r["status"] == "WARN"] == ["T-TIME-01"]
    assert r_block["summary"]["failed_block_rule_ids"] == ["T-CONS-99"]

    # CLI 主入口退出码：WARN -> 0，BLOCK -> 2
    assert quality_gate.main(["--mode", "full", "--data-root", str(warehouse_small), "--rules-file", str(warn_rules),
                              "--no-pg", "--source-provider", "ods"]) == 0
    assert quality_gate.main(["--mode", "full", "--data-root", str(warehouse_small), "--rules-file", str(block_rules),
                              "--no-pg", "--source-provider", "ods"]) == 2


def test_pg_write_rows_status_and_drill_isolation(warehouse_small, tmp_path):
    warn_rules = write_rules(tmp_path / "warn.yaml", BASE_RULES[:2])
    conn = FakeConn()
    stats = run_quality_gate(GateOptions(
        mode="full", data_root=str(warehouse_small), rules_file=str(warn_rules), record_pg=True,
        pg_conn=conn, source_provider="ods", run_id="prod-test-run",
    ))
    assert stats["decision"] == "WARN"
    assert any("CREATE TABLE IF NOT EXISTS gov_quality_results" in sql for sql, _ in conn.executed)
    assert any("ADD COLUMN IF NOT EXISTS run_id" in sql for sql, _ in conn.executed)
    assert len(conn.bulk) == 1
    insert_sql, rows = conn.bulk[0]
    assert "INSERT INTO gov_quality_results" in insert_sql and len(rows) == 2
    row_by_rule = {row[1]: row for row in rows}
    # (dt, rule_id, dimension, target_table, metric, threshold, passed, severity, run_id, status, duration_ms)
    assert row_by_rule["T-COMP-01"][6] is True and row_by_rule["T-COMP-01"][9] == "PASS"
    assert row_by_rule["T-TIME-01"][6] is False and row_by_rule["T-TIME-01"][9] == "WARN"
    assert all(row[8] == "prod-test-run" for row in rows)
    etl_inserts = [(sql, params) for sql, params in conn.executed if "INSERT INTO gov_etl_runs" in sql]
    assert etl_inserts[-1][1][0:4] == ("2026-12-21", "QUALITY_GATE", "SUCCESS", 36)
    assert stats["pg"]["etl_run"]["stage"] == "QUALITY_GATE" and stats["pg"]["etl_run"]["status"] == "SUCCESS"
    assert stats["pg"]["rows_inserted"] == 2

    block_rules = write_rules(tmp_path / "block.yaml", BASE_RULES + [FAILING_BLOCK_RULE])
    conn2 = FakeConn()
    stats_block = run_quality_gate(GateOptions(
        mode="full", data_root=str(warehouse_small), rules_file=str(block_rules), record_pg=True,
        pg_conn=conn2, drill=True, source_provider="ods", run_id="drill-test-run",
    ))
    assert stats_block["decision"] == "BLOCK"
    rows2 = conn2.bulk[0][1]
    assert {row[1]: row[9] for row in rows2} == {
        "T-COMP-01": "PASS", "T-TIME-01": "WARN", "T-UNIQ-01": "PASS", "T-CONS-99": "BLOCK",
    }
    etl2 = [(sql, params) for sql, params in conn2.executed if "INSERT INTO gov_etl_runs" in sql]
    assert etl2[-1][1][0:4] == ("2026-12-21", "QUALITY_GATE_DRILL", "BLOCKED", 36)
    assert stats_block["pg"]["run_id"] == "drill-test-run"


# ---------------------------------------------------------------------------
# 6 类故障注入与 ADS 发布闸门
# ---------------------------------------------------------------------------
FAULT_RULES = [
    {"rule_id": "F-COMP-02", "dimension": "COMPLETENESS", "target_table": "dwd_order_wide", "check": "null_rate",
     "threshold_expr": "<=0.005", "severity": "BLOCK", "params": {"table": "dwd_order_wide", "column": "customer_id"}},
    {"rule_id": "F-UNIQ-01", "dimension": "UNIQUENESS", "target_table": "dwd_order_wide", "check": "duplicate_rate",
     "threshold_expr": "=0", "severity": "BLOCK", "params": {"table": "dwd_order_wide", "keys": ["order_id"]}},
    {"rule_id": "F-CONS-01", "dimension": "CONSISTENCY", "target_table": "dwd_order_wide",
     "check": "cross_source_payment_diff_rate", "threshold_expr": "<=0.0001", "severity": "BLOCK",
     "params": {"table": "dwd_order_wide", "column": "payment_value"}},
    {"rule_id": "F-CONS-02", "dimension": "CONSISTENCY", "target_table": "dwd_order_wide",
     "check": "payment_item_mismatch_count", "threshold_expr": "=0", "severity": "BLOCK",
     "params": {"table": "dwd_order_wide", "tolerance": 0.005}},
    {"rule_id": "F-ACC-03", "dimension": "ACCURACY", "target_table": "dwd_order_wide",
     "check": "out_of_domain_rate", "threshold_expr": "<=0.005", "severity": "BLOCK",
     "params": {"table": "dwd_order_wide", "column": "review_score", "allowed_values": [1, 2, 3, 4, 5], "null_is_violation": False}},
    {"rule_id": "F-COMP-04", "dimension": "COMPLETENESS", "target_table": "ods_order_reviews",
     "check": "true_rate", "threshold_expr": ">=0.99", "severity": "WARN",
     "params": {"table": "ods_order_reviews", "column": "payload_parse_ok"}},
    {"rule_id": "F-COMP-08", "dimension": "COMPLETENESS", "target_table": "dwd_order_wide",
     "check": "row_conservation", "threshold_expr": "=0", "severity": "BLOCK",
     "params": {"source": "ods_orders", "detail": "dwd_order_wide", "quarantine": "dwd_order_quarantine"}},
    {"rule_id": "F-TIME-03", "dimension": "TIMELINESS", "target_table": "dwd_order_wide",
     "check": "delay_rate", "threshold_expr": "<=0.15", "severity": "WARN", "params": {"table": "dwd_order_wide"}},
    {"rule_id": "F-TIME-07", "dimension": "TIMELINESS", "target_table": "dwd_order_wide",
     "check": "delay_rate", "threshold_expr": "<=0.25", "severity": "BLOCK", "params": {"table": "dwd_order_wide"}},
    {"rule_id": "F-STAB-01", "dimension": "STABILITY", "target_table": "dwd_order_wide",
     "check": "row_wobble_prev7", "threshold_expr": "[-0.20,0.20]", "severity": "BLOCK",
     "params": {"table": "dwd_order_wide"}},
]


@pytest.mark.parametrize("fault_type,kwargs,expected_status", [
    ("dup_pk", {"rows": 2}, {"F-UNIQ-01": "BLOCK", "F-COMP-08": "BLOCK"}),
    ("null_col", {"rows": 3, "column": "customer_id"}, {"F-COMP-02": "BLOCK"}),
    ("amt_mismatch", {"rows": 3, "delta": 100}, {"F-CONS-01": "BLOCK", "F-CONS-02": "BLOCK"}),
    ("mongo_missing", {"rows": 5}, {"F-COMP-04": "WARN", "F-ACC-03": "BLOCK"}),
    ("row_drop", {"ratio": 0.5}, {"F-CONS-01": "BLOCK", "F-COMP-08": "BLOCK", "F-STAB-01": "BLOCK"}),
    ("delay_spike", {"rows": 30}, {"F-TIME-03": "WARN", "F-TIME-07": "BLOCK"}),
])
def test_inject_faults_trigger_expected_rules(warehouse_small, tmp_path, fault_type, kwargs, expected_status):
    sandbox = tmp_path / f"sandbox_{fault_type}"
    shutil.copytree(warehouse_small, sandbox)
    report = inject_fault.inject_fault(sandbox, fault_type, **kwargs)
    assert report["fault_type"] == fault_type and report["scope"] == "SANDBOX_COPY_ONLY"
    rules_path = write_rules(tmp_path / "fault_rules.yaml", FAULT_RULES)
    stats = run_quality_gate(GateOptions(mode="full", data_root=str(sandbox), rules_file=str(rules_path),
                                          record_pg=False, source_provider="ods"))
    status_by_rule = {r["rule_id"]: r["status"] for r in stats["rules"]}
    for rule_id, status in expected_status.items():
        assert status_by_rule[rule_id] == status, (fault_type, rule_id, status_by_rule)
    if any(s == "BLOCK" for s in expected_status.values()):
        assert stats["decision"] == "BLOCK" and stats["exit_code"] == 2
    else:
        assert stats["decision"] == "WARN" and stats["exit_code"] == 0


def test_inject_guard_refuses_main_warehouse(warehouse_small, monkeypatch, tmp_path):
    monkeypatch.setattr(inject_fault, "default_data_root", lambda: str(warehouse_small))
    monkeypatch.delenv("T6_ALLOW_MAIN_INJECT", raising=False)
    with pytest.raises(inject_fault.InjectGuardError):
        inject_fault.inject_fault(warehouse_small, "dup_pk")
    assert inject_fault.main(["--fault-type", "dup_pk", "--data-root", str(warehouse_small)]) == 3
    # 原数据未被修改
    dwd = list((warehouse_small / "dwd" / "dwd_order_wide").glob("dt=*/*.parquet"))
    assert sum(pq.ParquetFile(f).metadata.num_rows for f in dwd) == 36


def test_ads_publish_blocked_by_gate_and_released_on_warn(warehouse_small, tmp_path):
    # 门禁结论缺失 → 拒绝发布
    with pytest.raises(ads_publish.AdsPublishBlockedError):
        ads_publish.publish_ads(ads_publish.PublishOptions(data_root=str(warehouse_small), record_pg=False))
    # BLOCK → 拒绝发布，不写 manifest
    block_stats = tmp_path / "gate_block.json"
    block_stats.write_text(json.dumps({"decision": "BLOCK", "run_id": "drill-x"}), encoding="utf-8")
    with pytest.raises(ads_publish.AdsPublishBlockedError):
        ads_publish.publish_ads(ads_publish.PublishOptions(
            data_root=str(warehouse_small), gate_stats_file=str(block_stats), record_pg=False))
    assert not (warehouse_small / "_state" / "ads_publish_manifest.json").exists()
    assert ads_publish.main(["--data-root", str(warehouse_small), "--gate-stats-file", str(block_stats), "--no-pg"]) == 2

    # WARN → 放行并写 manifest + PG 记录（drill 隔离 stage）
    warn_stats = tmp_path / "gate_warn.json"
    warn_stats.write_text(json.dumps({"decision": "WARN", "run_id": "drill-warn"}), encoding="utf-8")
    conn = FakeConn()
    result = ads_publish.publish_ads(ads_publish.PublishOptions(
        data_root=str(warehouse_small), gate_stats_file=str(warn_stats), record_pg=True, pg_conn=conn,
        drill=True, dt="2026-12-21", mode="dt",
    ))
    manifest = json.loads((warehouse_small / "_state" / "ads_publish_manifest.json").read_text(encoding="utf-8"))
    assert manifest["gate_decision"] == "WARN" and manifest["gate_run_id"] == "drill-warn"
    assert manifest["tables"]["dwd_order_wide"]["rows"] == 36
    assert manifest["tables"]["ads_order_daily"]["gmv_total"] == pytest.approx(324.0)
    assert result["published"] is True
    etl = [(sql, params) for sql, params in conn.executed if "INSERT INTO gov_etl_runs" in sql]
    assert etl[-1][1][0:4] == ("2026-12-21", "DWD_TO_ADS_DRILL", "SUCCESS", 36)
    assert result["pg"]["etl_run"]["stage"] == "DWD_TO_ADS_DRILL"


def test_mage_gate_block_error_attributes(tmp_path):
    err = QualityGateBlockedError("blocked", {"run_id": "r1", "decision": "BLOCK"})
    assert err.exit_code == 2 and err.summary["run_id"] == "r1"


# ---------------------------------------------------------------------------
# T7：6 类脏数据 100% 阻断 ADS 的边界与验收矩阵
# ---------------------------------------------------------------------------
def test_delay_spike_mild_warn_only_released(warehouse_small, tmp_path):
    """轻度履约延迟（18.5%，仅超 Q-TIME-03 WARN 阈值 <=15%，未超 Q-TIME-07 BLOCK 红线 <=25%）→ WARN 放行不阻断。"""
    sandbox = tmp_path / "sandbox_delay_mild"
    shutil.copytree(warehouse_small, sandbox)
    report = inject_fault.inject_fault(sandbox, "delay_spike", rows=5)
    assert report["modified_rows"] == 5
    rules_path = write_rules(tmp_path / "fault_rules.yaml", FAULT_RULES)
    stats = run_quality_gate(GateOptions(mode="full", data_root=str(sandbox), rules_file=str(rules_path),
                                          record_pg=False, source_provider="ods"))
    by_rule = {r["rule_id"]: r for r in stats["rules"]}
    assert by_rule["F-TIME-03"]["metric_value"] == pytest.approx(5 / 27, rel=1e-4)
    assert by_rule["F-TIME-03"]["status"] == "WARN"
    assert by_rule["F-TIME-07"]["status"] == "PASS"
    assert stats["decision"] == "WARN" and stats["exit_code"] == 0


def test_inject_zero_modification_fails_loudly(warehouse_small, tmp_path):
    """注入未命中任何行（dt 不存在 / rows=0）必须报错，禁止静默成功。"""
    sandbox = tmp_path / "sandbox_noop"
    shutil.copytree(warehouse_small, sandbox)
    with pytest.raises(RuntimeError, match="未修改任何行"):
        inject_fault.inject_fault(sandbox, "null_col", dt="2099-01-01", rows=10)
    with pytest.raises(RuntimeError, match="未修改任何行"):
        inject_fault.inject_fault(sandbox, "delay_spike", rows=0)
    rc = inject_fault.main(["--fault-type", "delay_spike", "--data-root", str(sandbox), "--rows", "0"])
    assert rc == 1
    # 零改动失败后沙箱文件不应被改写
    dwd = list((sandbox / "dwd" / "dwd_order_wide").glob("dt=*/*.parquet"))
    assert sum(pq.ParquetFile(f).metadata.num_rows for f in dwd) == 36


@pytest.mark.parametrize("fault_type,kwargs", [
    ("dup_pk", {}), ("null_col", {"column": "customer_id"}), ("amt_mismatch", {"delta": 100}),
    ("mongo_missing", {}), ("row_drop", {}), ("delay_spike", {}),
])
def test_inject_rows_zero_rejected_for_all_fault_types(warehouse_small, tmp_path, fault_type, kwargs):
    """审计修复①：6 类故障显式 rows=0 均不得回退为默认值，必须走零改动守卫报错。"""
    sandbox = tmp_path / f"sandbox_zero_{fault_type}"
    shutil.copytree(warehouse_small, sandbox)
    with pytest.raises(RuntimeError, match="未修改任何行"):
        inject_fault.inject_fault(sandbox, fault_type, rows=0, **kwargs)
    dwd = list((sandbox / "dwd" / "dwd_order_wide").glob("dt=*/*.parquet"))
    assert sum(pq.ParquetFile(f).metadata.num_rows for f in dwd) == 36


def test_inject_guard_refuses_main_subdirectory(warehouse_small, monkeypatch, tmp_path):
    """审计修复②：指向主数仓内部子目录的副本同样必须拒绝（is_relative_to）。"""
    sub = warehouse_small / "_tmp_inside_copy"
    shutil.copytree(warehouse_small / "dwd" / "dwd_order_wide", sub / "dwd" / "dwd_order_wide")
    monkeypatch.setattr(inject_fault, "default_data_root", lambda: str(warehouse_small))
    monkeypatch.delenv("T6_ALLOW_MAIN_INJECT", raising=False)
    with pytest.raises(inject_fault.InjectGuardError):
        inject_fault.inject_fault(sub, "dup_pk", rows=1)
    assert inject_fault.main(["--fault-type", "dup_pk", "--data-root", str(sub), "--rows", "1"]) == 3
    total = sum(pq.ParquetFile(f).metadata.num_rows for f in (sub / "dwd" / "dwd_order_wide").glob("dt=*/*.parquet"))
    assert total == 36


def test_amt_mismatch_counts_only_non_null_rows(warehouse_small, tmp_path):
    """审计修复③：payment_value 为 NULL 的行跳过修改且不计入 modified_rows / total_delta。"""
    sandbox = tmp_path / "sandbox_amt_null"
    shutil.copytree(warehouse_small, sandbox)
    dwd_root = sandbox / "dwd" / "dwd_order_wide"
    part_dirs = sorted(dwd_root.glob("dt=*"))
    first_path = part_dirs[-1] / "part-00000.parquet"
    second_path = part_dirs[-2] / "part-00000.parquet"
    tbl = pq.ParquetFile(first_path).read()
    values_before = tbl.column("payment_value").to_pylist()
    order_ids = tbl.column("order_id").to_pylist()
    nulled = [i for i, v in enumerate(values_before) if v is not None][:2]
    for i in nulled:
        values_before[i] = None
    idx = tbl.schema.get_field_index("payment_value")
    tbl = tbl.set_column(idx, "payment_value", pa.array(values_before, type=tbl.schema.field(idx).type))
    pq.write_table(tbl, first_path, compression="snappy")
    second_before = pq.ParquetFile(second_path).read().column("payment_value").to_pylist()

    report = inject_fault.inject_fault(sandbox, "amt_mismatch", rows=3, delta=100)
    # 最新分区剩 2 个非 NULL 行 → 修改 2 行，余下 1 行顺延到前一分区
    assert report["rows_modified"] == 3
    assert report["total_delta"] == 300.0
    assert [p["rows_modified"] for p in report["partitions_touched"]] == [2, 1]
    after_first = pq.ParquetFile(first_path).read()
    values_after = after_first.column("payment_value").to_pylist()
    assert all(values_after[i] is None for i in nulled)
    changed_idx = [i for i, (a, b) in enumerate(zip(values_before, values_after)) if a is not None and a != b]
    assert len(changed_idx) == 2 and all(values_after[i] - values_before[i] == Decimal("100.00") for i in changed_idx)
    assert set(report["order_ids_sample"]).isdisjoint({order_ids[i] for i in nulled})
    after_second = pq.ParquetFile(second_path).read().column("payment_value").to_pylist()
    assert sum(1 for a, b in zip(second_before, after_second) if b - a == Decimal("100.00")) == 1


def test_t7_fault_matrix_covers_six_classes_with_block_rules():
    cfg = load_rules(RULES_FILE)
    rules = {r["rule_id"]: r for r in cfg["rules"]}
    cases = verify_fault_blocking.FAULT_CASES
    assert [c["fault_type"] for c in cases] == list(inject_fault.FAULT_TYPES)
    assert len(cases) == 6 and len({c["case"] for c in cases}) == 6
    assert verify_fault_blocking.EXPECTED_RULES_TOTAL == len(cfg["rules"]) == 37
    for c in cases:
        assert c["expected_block_rules"], c
        for rid in c["expected_block_rules"]:
            assert rules[rid]["severity"] == "BLOCK", (c["fault_type"], rid)
        for rid in c["expected_warn_rules"]:
            assert rules[rid]["severity"] == "WARN", (c["fault_type"], rid)
    delay = next(c for c in cases if c["fault_type"] == "delay_spike")
    assert delay["params"]["rows"] == inject_fault.DEFAULT_DELAY_SPIKE_ROWS == 25000
    assert delay["expected_block_rules"] == ["Q-TIME-07"]
    # 默认参数下 25,000 行足以把真实基线延迟率（8.02%）推过 25% 红线
    assert (7750 + inject_fault.DEFAULT_DELAY_SPIKE_ROWS) / 96578 > 0.25


def _passing_case_result() -> dict:
    return {
        "injection": {"modified_rows": 25},
        "dwd_injection_probe": {"changed": True},
        "expected_block_rules": ["Q-UNIQ-01"],
        "expected_warn_rules": ["Q-COMP-04"],
        "cli": {
            "process_exit_code": 2, "declared_exit_code": 2, "decision": "BLOCK",
            "rules": [{"rule_id": "Q-UNIQ-01", "status": "BLOCK"}, {"rule_id": "Q-COMP-04", "status": "WARN"}],
        },
        "mage_pipeline": {
            "process_exit_code": 1,
            "downstream": {"blocked_exception_in_log": True, "gate_block_logged": True,
                           "publish_block_logged": False, "manifest_exists": False},
        },
        "ads_digest": {"before": {"sha256": "h"}, "after_gate": {"sha256": "h"},
                       "after_mage": {"sha256": "h"}, "main_warehouse_ads": "h"},
        "pg": {"all_new_etl_rows_drill": True, "quality_gate_drill_blocked_present": True,
               "dwd_to_ads_rows_absent": True},
    }


def test_t7_case_acceptance_flags_each_failure():
    evaluate = verify_fault_blocking.evaluate_case_acceptance
    ok = _passing_case_result()
    assert all(evaluate(ok).values()) and len(evaluate(ok)) == 9

    mutations = {
        "cli_exit_code_2": lambda r: r["cli"].update(process_exit_code=0, declared_exit_code=0, decision="WARN"),
        "expected_block_rules_hit": lambda r: r["cli"]["rules"][0].update(status="PASS"),
        "expected_warn_rules_hit": lambda r: r["cli"]["rules"][1].update(status="PASS"),
        "mage_pipeline_blocked": lambda r: r["mage_pipeline"]["downstream"].update(publish_block_logged=True),
        "ads_publish_not_executed": lambda r: r["mage_pipeline"]["downstream"].update(manifest_exists=True),
        "ads_tree_unchanged_zero_pollution": lambda r: r["ads_digest"]["after_mage"].update(sha256="polluted"),
        "pg_drill_only_records": lambda r: r["pg"].update(all_new_etl_rows_drill=False),
        "sandbox_changed_by_injection": lambda r: r["dwd_injection_probe"].update(changed=False),
        "inject_modified_rows": lambda r: r["injection"].update(modified_rows=0),
    }
    for key, mutate in mutations.items():
        r = _passing_case_result()
        mutate(r)
        assert evaluate(r)[key] is False, key