#!/usr/bin/env python3
"""OPT-REAL-1 — REES46 2019-Dec 真实电商事件流公共定义 + pyarrow 统计/质量门禁（纯 Python，不依赖 pyspark）。

数据源：REES46 Cosmetics Shop 2019-12 单月事件流 `2019-Dec.csv`（3,533,286 行，31 个 UTC 日分区，真实脏数据）。
隔离目录：`warehouse_hdfs/_opt_rees46/{ods,dwd,dim,dws,ads}`（被 .gitignore 的 `warehouse_hdfs/` 覆盖），
绝不触碰 P0 主线 `warehouse_hdfs/{ods,dwd,dws,ads}` 与 PG 元数据表。

被三类调用方复用：
  * `etl/opt_rees46/rees46_etl.py`        Spark 清洗建模后调用 `collect_warehouse_snapshot` / `run_quality_checks` 写 ETL 证据
  * `etl/opt_rees46/verify_opt_rees46.py` 独立质量门禁（读 Parquet → 逐项核对锚点 → `logs/opt_rees46_quality_report.json`）
  * `tests/test_opt_rees46.py`            宿主机单测（pyarrow 合成夹具，不依赖 396MB CSV / pyspark）
"""
from __future__ import annotations

import hashlib
import json
import os
from collections import Counter
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

NODE = "OPT-REAL-1"
DATA_SOURCE_TAG = "REES46_COSMETICS_2019_DEC_REAL"
SOURCE_NAME = "REES46 Cosmetics Shop 2019-12（公开真实电商事件流）"
INPUT_ZIP_SHA256 = "2cbd4915d652481a32712882793d76456b3f8774b3edb68039763cd443d8e3e1"
EVENT_TYPES: tuple[str, ...] = ("view", "cart", "remove_from_cart", "purchase")
QUARANTINE_REASON_NEGATIVE_PRICE = "NEGATIVE_PRICE"
UNKNOWN_KEY = "UNKNOWN"

# 总设计师流式实测锚点（0 偏差红线；金额以「分」整数比较）
ANCHORS: dict[str, Any] = {
    "input_rows": 3533286,
    "days": 31,
    "first_dt": "2019-12-01",
    "last_dt": "2019-12-31",
    "event_counts": {"view": 1728331, "cart": 927124, "remove_from_cart": 664655, "purchase": 213176},
    "dirty": {
        "brand_missing": 1510289,
        "category_missing": 3474821,
        "session_missing": 779,
        "negative_price": 18,
        "zero_price": 7589,
    },
    "negative_price_events": {"purchase": 18},
    "valid_rows": 3533268,
    "quarantine_rows": 18,
    "valid_event_counts": {"view": 1728331, "cart": 927124, "remove_from_cart": 664655, "purchase": 213158},
    "brand_keys": 253,  # 252 个真实品牌 + UNKNOWN（brand 缺失归一化键）
    "positive_purchase_gmv_cents": 107816453,  # 1,078,164.53
}


# ---------------------------------------------------------------------------
# 目录布局与金额工具
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Rees46Layout:
    """OPT-REAL-1 独立数仓根目录（默认 容器 `/data/hdfs_warehouse/_opt_rees46` = 宿主机 `warehouse_hdfs/_opt_rees46`）。"""

    root: Path

    @classmethod
    def from_root(cls, root: str | Path) -> "Rees46Layout":
        return cls(Path(root))

    @property
    def ods_events(self) -> Path:
        return self.root / "ods" / "ods_rees46_events"

    @property
    def dwd_events(self) -> Path:
        return self.root / "dwd" / "dwd_events"

    @property
    def dwd_quarantine(self) -> Path:
        return self.root / "dwd" / "dwd_events_quarantine"

    @property
    def dim_brand(self) -> Path:
        return self.root / "dim" / "dim_brand"

    @property
    def dws_brand_daily(self) -> Path:
        return self.root / "dws" / "dws_rees46_brand_daily"

    @property
    def ads_daily_funnel(self) -> Path:
        return self.root / "ads" / "ads_rees46_daily_funnel"

    def table_map(self) -> dict[str, Path]:
        return {
            "ods_rees46_events": self.ods_events,
            "dwd_events": self.dwd_events,
            "dwd_events_quarantine": self.dwd_quarantine,
            "dim_brand": self.dim_brand,
            "dws_rees46_brand_daily": self.dws_brand_daily,
            "ads_rees46_daily_funnel": self.ads_daily_funnel,
        }


def write_json_atomic(path: str | Path, payload: Any) -> Path:
    """原子写 JSON（同目录临时文件 + os.replace），避免中途失败留下半截证据文件。"""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, p)
    return p


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def decimal_to_cents(value: Any) -> int:
    """金额（Decimal / str / int）精确转为「分」整数；超过两位小数直接报错，避免静默舍入。"""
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


def expected_days(anchors: dict[str, Any] | None = None) -> list[str]:
    cfg = anchors or ANCHORS
    start = date.fromisoformat(cfg["first_dt"])
    end = date.fromisoformat(cfg["last_dt"])
    span = (end - start).days + 1
    if span != int(cfg["days"]):
        raise ValueError(f"锚点日期跨度 {span} 与 days={cfg['days']} 不一致")
    return [(start + timedelta(days=i)).isoformat() for i in range(span)]


# ---------------------------------------------------------------------------
# pyarrow 流式扫描（逐 RecordBatch，不整表读入内存）
# ---------------------------------------------------------------------------
def _iter_batches(root: Path | str, columns: list[str], batch_size: int = 131072):
    if not Path(root).exists():
        raise FileNotFoundError(f"Parquet 目录不存在: {root}")
    dataset = ds.dataset(str(root), format="parquet", partitioning="hive")
    scanner = dataset.scanner(columns=columns, batch_size=batch_size)
    yield from scanner.to_batches()


def _to_plain(col):
    if pa.types.is_dictionary(col.type):
        return pc.cast(col, pa.string())
    return col


def _value_counts(col) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in pc.value_counts(col).to_pylist():
        key = item["values"]
        if key is not None:
            out[str(key)] = int(item["counts"])
    return out


def _sum_bool(mask) -> int:
    return int(pc.sum(pc.cast(mask, pa.int64())).as_py() or 0)


def _blank_count(col) -> int:
    """统计 null 或空白字符串（与 Spark `nullif(trim(col), '')` 口径一致）。"""
    if not pa.types.is_string(col.type):
        return _sum_bool(pc.is_null(col))
    filled = pc.fill_null(pc.utf8_trim_whitespace(col), "")
    return _sum_bool(pc.equal(filled, ""))


def _price_to_cents(price):
    """decimal 价格列 → 分（int64）：乘 100 后 cast，避免浮点误差。"""
    if not pa.types.is_decimal(price.type):
        raise TypeError(f"price 列应为 decimal 类型，实际 {price.type}")
    scale = pa.scalar(Decimal("100"), type=price.type)
    return pc.cast(pc.multiply(price, scale), pa.int64())


def _sum_filtered(values, mask) -> int:
    filtered = pc.filter(values, mask)
    if len(filtered) == 0:
        return 0
    return int(pc.sum(filtered).as_py() or 0)


def _keys_digest(keys) -> str:
    return hashlib.sha256("\n".join(sorted(keys)).encode("utf-8")).hexdigest()


def scan_events_table(root: Path | str, *, kind: str = "ods", batch_size: int = 131072) -> dict[str, Any]:
    """流式统计 ODS / DWD 事件表：行数、事件/日期分布、缺失与负价脏数据、正向购买 GMV（分）。"""
    if kind == "ods":
        columns = ["event_type", "brand", "category_code", "user_session", "price", "dt"]
    elif kind == "dwd":
        columns = ["event_type", "brand_key", "brand_missing", "category_missing", "session_missing", "price", "price_cents", "dt"]
    else:
        raise ValueError(f"kind 仅支持 ods/dwd: {kind!r}")

    event_counts: Counter = Counter()
    day_counts: Counter = Counter()
    negative_by_event: Counter = Counter()
    brand_key_counts: Counter = Counter()
    brand_keys_seen: set[str] = set()
    acc = {
        "rows": 0,
        "brand_missing": 0,
        "category_missing": 0,
        "session_missing": 0,
        "price_negative": 0,
        "price_zero": 0,
        "price_null": 0,
        "purchase_positive_gmv_cents": 0,
        "purchase_all_gmv_cents": 0,
        "negative_price_gmv_cents": 0,
        "price_cents_purchase_sum": 0,
    }
    for batch in _iter_batches(root, columns, batch_size):
        acc["rows"] += batch.num_rows
        event_type = _to_plain(batch.column("event_type"))
        event_counts.update(_value_counts(event_type))
        day_counts.update(_value_counts(_to_plain(batch.column("dt"))))

        price = batch.column("price")
        zero_lit = pa.scalar(Decimal("0.00"), type=price.type)
        negative = pc.fill_null(pc.less(price, zero_lit), False)
        zero_mask = pc.fill_null(pc.equal(price, zero_lit), False)
        purchase = pc.fill_null(pc.equal(event_type, "purchase"), False)
        cents = _price_to_cents(price)

        acc["price_negative"] += _sum_bool(negative)
        acc["price_zero"] += _sum_bool(zero_mask)
        acc["price_null"] += _sum_bool(pc.is_null(price))
        negative_by_event.update(_value_counts(pc.filter(event_type, negative)))
        acc["purchase_positive_gmv_cents"] += _sum_filtered(cents, pc.and_(purchase, pc.invert(negative)))
        acc["purchase_all_gmv_cents"] += _sum_filtered(cents, purchase)
        acc["negative_price_gmv_cents"] += _sum_filtered(cents, pc.and_(purchase, negative))

        if kind == "ods":
            brand = batch.column("brand")
            acc["brand_missing"] += _blank_count(brand)
            acc["category_missing"] += _blank_count(batch.column("category_code"))
            acc["session_missing"] += _blank_count(batch.column("user_session"))
            trimmed = pc.fill_null(pc.utf8_trim_whitespace(brand), "")
            brand_keys_seen.update(v for v in pc.unique(trimmed).to_pylist() if v)
        else:
            acc["brand_missing"] += _sum_bool(batch.column("brand_missing"))
            acc["category_missing"] += _sum_bool(batch.column("category_missing"))
            acc["session_missing"] += _sum_bool(batch.column("session_missing"))
            brand_key_counts.update(_value_counts(_to_plain(batch.column("brand_key"))))
            acc["price_cents_purchase_sum"] += _sum_filtered(batch.column("price_cents"), purchase)

    if kind == "dwd":
        brand_keys_seen = set(brand_key_counts)

    return {
        "kind": kind,
        **acc,
        "event_counts": {e: int(event_counts.get(e, 0)) for e in EVENT_TYPES},
        "day_counts": dict(sorted(day_counts.items())),
        "negative_by_event": dict(sorted(negative_by_event.items())),
        "brand_key_counts": dict(sorted(brand_key_counts.items())) if kind == "dwd" else {},
        "brand_keys_count": len(brand_keys_seen),
        "brand_keys_sha256": _keys_digest(brand_keys_seen),
        "_brand_keys": frozenset(brand_keys_seen),
    }


def scan_quarantine(root: Path | str, batch_size: int = 131072) -> dict[str, Any]:
    """流式统计 `dwd_events_quarantine`：隔离行数、原因分布、是否全部为负价、缺失标志守恒。"""
    columns = ["event_type", "brand", "category_code", "user_session", "price", "quarantine_reason", "dt"]
    event_counts: Counter = Counter()
    reason_counts: Counter = Counter()
    day_counts: Counter = Counter()
    rows = 0
    price_negative = 0
    brand_missing = category_missing = session_missing = 0
    for batch in _iter_batches(root, columns, batch_size):
        rows += batch.num_rows
        event_counts.update(_value_counts(_to_plain(batch.column("event_type"))))
        reason_counts.update(_value_counts(_to_plain(batch.column("quarantine_reason"))))
        day_counts.update(_value_counts(_to_plain(batch.column("dt"))))
        price = batch.column("price")
        zero_lit = pa.scalar(Decimal("0.00"), type=price.type)
        price_negative += _sum_bool(pc.fill_null(pc.less(price, zero_lit), False))
        brand_missing += _blank_count(batch.column("brand"))
        category_missing += _blank_count(batch.column("category_code"))
        session_missing += _blank_count(batch.column("user_session"))
    return {
        "rows": rows,
        "event_counts": {e: int(event_counts.get(e, 0)) for e in EVENT_TYPES},
        "reason_counts": dict(sorted(reason_counts.items())),
        "day_counts": dict(sorted(day_counts.items())),
        "price_negative": price_negative,
        "brand_missing": brand_missing,
        "category_missing": category_missing,
        "session_missing": session_missing,
    }


def scan_dim_brand(root: Path | str) -> dict[str, Any]:
    if not Path(root).exists():
        raise FileNotFoundError(f"Parquet 目录不存在: {root}")
    table = ds.dataset(str(root), format="parquet").to_table(columns=["brand_key", "is_unknown"])
    keys = {v for v in table.column("brand_key").to_pylist() if v is not None}
    is_unknown = [bool(v) for v in table.column("is_unknown").to_pylist()]
    return {
        "rows": table.num_rows,
        "brand_keys_count": len(keys),
        "brand_keys_sha256": _keys_digest(keys),
        "unknown_flag_rows": sum(1 for v in is_unknown if v),
        "_brand_keys": frozenset(keys),
    }


def scan_dws_brand_daily(root: Path | str, batch_size: int = 131072) -> dict[str, Any]:
    columns = [
        "dt", "brand_key", "brand_missing", "total_events", "view_cnt", "cart_cnt",
        "remove_from_cart_cnt", "purchase_cnt", "purchase_gmv", "zero_price_events",
    ]
    rows = 0
    day_counts: Counter = Counter()
    keys_seen: set[str] = set()
    brand_pairs: set[tuple[str, str]] = set()
    sums = {"total_events": 0, "view_cnt": 0, "cart_cnt": 0, "remove_from_cart_cnt": 0, "purchase_cnt": 0, "zero_price_events": 0}
    purchase_gmv_cents = 0
    for batch in _iter_batches(root, columns, batch_size):
        rows += batch.num_rows
        dts = _to_plain(batch.column("dt")).to_pylist()
        brands = batch.column("brand_key").to_pylist()
        day_counts.update(d for d in dts if d is not None)
        for dt, brand in zip(dts, brands):
            brand_pairs.add((dt, brand))
            keys_seen.add(brand)
        for name in sums:
            sums[name] += int(pc.sum(batch.column(name)).as_py() or 0)
        purchase_gmv_cents += int(pc.sum(_price_to_cents(batch.column("purchase_gmv"))).as_py() or 0)
    return {
        "rows": rows,
        "day_counts": dict(sorted(day_counts.items())),
        "brand_keys_count": len(keys_seen),
        "brand_keys_sha256": _keys_digest(keys_seen),
        "duplicate_keys": rows - len(brand_pairs),
        "total_events_sum": sums["total_events"],
        "view_cnt_sum": sums["view_cnt"],
        "cart_cnt_sum": sums["cart_cnt"],
        "remove_from_cart_cnt_sum": sums["remove_from_cart_cnt"],
        "purchase_cnt_sum": sums["purchase_cnt"],
        "zero_price_events_sum": sums["zero_price_events"],
        "purchase_gmv_cents": purchase_gmv_cents,
        "_brand_keys": frozenset(keys_seen),
    }


def scan_ads_daily_funnel(root: Path | str) -> dict[str, Any]:
    if not Path(root).exists():
        raise FileNotFoundError(f"Parquet 目录不存在: {root}")
    columns = [
        "dt", "raw_events", "valid_events", "view_cnt", "cart_cnt", "remove_from_cart_cnt",
        "purchase_cnt", "positive_purchase_gmv", "quarantined_negative_price_rows",
    ]
    table = ds.dataset(str(root), format="parquet").to_table(columns=columns)
    dts = table.column("dt").to_pylist()
    col = lambda name: [int(v or 0) for v in table.column(name).to_pylist()]  # noqa: E731
    return {
        "rows": table.num_rows,
        "days": sorted(set(dts)),
        "duplicate_dt": table.num_rows - len(set(dts)),
        "raw_events_sum": sum(col("raw_events")),
        "valid_events_sum": sum(col("valid_events")),
        "view_cnt_sum": sum(col("view_cnt")),
        "cart_cnt_sum": sum(col("cart_cnt")),
        "remove_from_cart_cnt_sum": sum(col("remove_from_cart_cnt")),
        "purchase_cnt_sum": sum(col("purchase_cnt")),
        "quarantined_sum": sum(col("quarantined_negative_price_rows")),
        "positive_purchase_gmv_cents": int(pc.sum(_price_to_cents(table.column("positive_purchase_gmv"))).as_py() or 0),
    }


def collect_warehouse_snapshot(layout: Rees46Layout) -> dict[str, Any]:
    """扫描全部 OPT-REAL-1 输出表（只读、流式）。"""
    return {
        "ods": scan_events_table(layout.ods_events, kind="ods"),
        "dwd": scan_events_table(layout.dwd_events, kind="dwd"),
        "quarantine": scan_quarantine(layout.dwd_quarantine),
        "dim": scan_dim_brand(layout.dim_brand),
        "dws": scan_dws_brand_daily(layout.dws_brand_daily),
        "ads": scan_ads_daily_funnel(layout.ads_daily_funnel),
    }


def public_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
    """去掉内部集合字段（`_brand_keys`），得到可直接 JSON 序列化的指标字典。"""
    return {
        table: {k: v for k, v in metrics.items() if not k.startswith("_")}
        for table, metrics in snapshot.items()
    }


# ---------------------------------------------------------------------------
# 质量门禁：锚点核对（行数守恒 / 脏数据 / GMV 对账 / 31 天连续）
# ---------------------------------------------------------------------------
def _check(checks: list[dict[str, Any]], check_id: str, group: str, description: str, expected: Any, actual: Any, passed: bool | None = None) -> None:
    checks.append(
        {
            "id": check_id,
            "group": group,
            "description": description,
            "expected": expected,
            "actual": actual,
            "passed": bool(expected == actual) if passed is None else bool(passed),
        }
    )


def _days_check(actual_days: list[str], expected: list[str]) -> tuple[str, str, bool]:
    got = sorted(actual_days)
    ok = got == expected and len(set(actual_days)) == len(actual_days)
    exp_text = f"{expected[0]}..{expected[-1]} 共 {len(expected)} 天连续无缺口"
    got_text = f"{got[0] if got else 'NONE'}..{got[-1] if got else 'NONE'} 共 {len(got)} 天（唯一 {len(set(actual_days))} 天）"
    return exp_text, got_text, ok


def run_quality_checks(snapshot: dict[str, Any], *, anchors: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """对快照逐项核对锚点；返回 [{id, group, description, expected, actual, passed}]。"""
    a = anchors or ANCHORS
    ods, dwd, quar, dim, dws, ads = (snapshot[k] for k in ("ods", "dwd", "quarantine", "dim", "dws", "ads"))
    days = expected_days(a)
    ap = a["positive_purchase_gmv_cents"]
    checks: list[dict[str, Any]] = []

    # ---- 1) 行数、日期连续、行数守恒 ----
    _check(checks, "ods_total_rows", "rows", "ODS 输入总行数 == 锚点", a["input_rows"], ods["rows"])
    _check(checks, "ods_day_count", "rows", "ODS 日分区数 == 锚点", a["days"], len(ods["day_counts"]))
    exp, got, ok = _days_check(list(ods["day_counts"].keys()), days)
    _check(checks, "ods_days_continuous", "rows", "ODS 31 天连续无缺口且每日非空", exp, got, ok and all(v > 0 for v in ods["day_counts"].values()))
    for e in EVENT_TYPES:
        _check(checks, f"ods_event_count_{e}", "rows", f"ODS {e} 行为计数 == 锚点", a["event_counts"][e], ods["event_counts"].get(e, 0))
    _check(checks, "row_conservation", "rows", "DWD 有效行 + 隔离行 == ODS 总行数", a["input_rows"], dwd["rows"] + quar["rows"])
    _check(checks, "valid_rows", "rows", "DWD 有效行数 == 锚点", a["valid_rows"], dwd["rows"])
    _check(checks, "quarantine_rows", "rows", "隔离表行数 == 锚点", a["quarantine_rows"], quar["rows"])
    for e in EVENT_TYPES:
        _check(
            checks, f"event_type_conservation_{e}", "rows", f"{e} 事件数 DWD + 隔离 == ODS",
            ods["event_counts"].get(e, 0), dwd["event_counts"].get(e, 0) + quar["event_counts"].get(e, 0),
        )
    for e in EVENT_TYPES:
        _check(checks, f"valid_event_count_{e}", "rows", f"DWD 有效 {e} 事件数 == 锚点", a["valid_event_counts"][e], dwd["event_counts"].get(e, 0))

    # ---- 2) 真实脏数据 ----
    dirty = a["dirty"]
    _check(checks, "dirty_brand_missing", "dirty", "ODS brand 缺失行数 == 锚点", dirty["brand_missing"], ods["brand_missing"])
    _check(checks, "dirty_category_missing", "dirty", "ODS category_code 缺失行数 == 锚点", dirty["category_missing"], ods["category_missing"])
    _check(checks, "dirty_session_missing", "dirty", "ODS user_session 缺失行数 == 锚点", dirty["session_missing"], ods["session_missing"])
    _check(checks, "dirty_negative_price", "dirty", "ODS price<0 行数 == 锚点", dirty["negative_price"], ods["price_negative"])
    _check(checks, "dirty_zero_price", "dirty", "ODS price==0 行数 == 锚点", dirty["zero_price"], ods["price_zero"])
    _check(checks, "dirty_negative_price_by_event", "dirty", "负价行事件分布（全部在 purchase）", a["negative_price_events"], ods["negative_by_event"])
    _check(
        checks, "quarantine_reason_all_negative_price", "dirty", "隔离表原因全部为 NEGATIVE_PRICE",
        {QUARANTINE_REASON_NEGATIVE_PRICE: a["quarantine_rows"]}, quar["reason_counts"],
    )
    _check(checks, "quarantine_all_price_negative", "dirty", "隔离表全部行 price<0", a["quarantine_rows"], quar["price_negative"])
    _check(checks, "dwd_no_negative_price", "dirty", "DWD 有效表无 price<0 行", 0, dwd["price_negative"])
    for flag, label in (("brand_missing", "brand"), ("category_missing", "category_code"), ("session_missing", "user_session")):
        _check(
            checks, f"dirty_flag_conservation_{flag}", "dirty", f"{label} 缺失标志 DWD + 隔离 == ODS",
            ods[flag], dwd[flag] + quar[flag],
        )
    _check(
        checks, "dwd_unknown_brand_eq_brand_missing", "dirty", "DWD brand_key='UNKNOWN' 行数 == brand_missing 标志数",
        dwd["brand_missing"], dwd["brand_key_counts"].get(UNKNOWN_KEY, 0),
    )
    _check(checks, "brand_keys_count", "dirty", "DWD brand_key 去重数 == 锚点（252 真实品牌 + UNKNOWN）", a["brand_keys"], dwd["brand_keys_count"])

    # ---- 3) 正向购买 GMV 对账（分，0 差异） ----
    layers = {
        "ods_positive_purchase": ods["purchase_positive_gmv_cents"],
        "dwd_positive_purchase": dwd["purchase_positive_gmv_cents"],
        "dwd_price_cents_sum": dwd["price_cents_purchase_sum"],
        "dws_brand_daily": dws["purchase_gmv_cents"],
        "ads_daily_funnel": ads["positive_purchase_gmv_cents"],
    }
    _check(checks, "gmv_ods_positive_purchase", "gmv", "ODS 正向购买 GMV == 锚点（分）", ap, layers["ods_positive_purchase"])
    _check(checks, "gmv_dwd_positive_purchase", "gmv", "DWD 正向购买 GMV == 锚点（分）", ap, layers["dwd_positive_purchase"])
    _check(checks, "gmv_dwd_price_cents_sum", "gmv", "DWD price_cents 整数分求和 == 锚点（分）", ap, layers["dwd_price_cents_sum"])
    _check(checks, "gmv_dws_brand_daily", "gmv", "DWS 品牌日汇总 GMV == 锚点（分）", ap, layers["dws_brand_daily"])
    _check(checks, "gmv_ads_daily_funnel", "gmv", "ADS 日漏斗 GMV == 锚点（分）", ap, layers["ads_daily_funnel"])
    _check(checks, "gmv_layers_diff_zero", "gmv", "ODS/DWD/DWS/ADS 五层 GMV 最大差异 == 0（分）", 0, max(layers.values()) - min(layers.values()))
    _check(checks, "dwd_purchase_cnt", "gmv", "DWD 正向 purchase 计数 == 锚点", a["valid_event_counts"]["purchase"], dwd["event_counts"].get("purchase", 0))

    # ---- 4) DWS / ADS 结构与汇总对账 ----
    _check(checks, "dws_day_count", "structure", "DWS 品牌日汇总日分区数 == 锚点", a["days"], len(dws["day_counts"]))
    exp, got, ok = _days_check(list(dws["day_counts"].keys()), days)
    _check(checks, "dws_days_continuous", "structure", "DWS 分区日期 31 天连续", exp, got, ok)
    same_keys = dws["_brand_keys"] == dwd["_brand_keys"] == dim["_brand_keys"]
    _check(
        checks, "dws_dim_brand_keys_eq_dwd", "structure", "DWS / dim_brand / DWD 品牌键集合完全一致",
        f"{dwd['brand_keys_count']} keys sha256={dwd['brand_keys_sha256'][:12]}",
        f"dws={dws['brand_keys_count']} dim={dim['brand_keys_count']} sha={dws['brand_keys_sha256'][:12]}/{dim['brand_keys_sha256'][:12]}",
        same_keys,
    )
    _check(checks, "dws_primary_key_unique", "structure", "DWS (dt, brand_key) 主键唯一", 0, dws["duplicate_keys"])
    _check(checks, "dws_total_events_sum", "structure", "DWS total_events 合计 == DWD 有效行数", dwd["rows"], dws["total_events_sum"])
    dws_counts_sum = dws["view_cnt_sum"] + dws["cart_cnt_sum"] + dws["remove_from_cart_cnt_sum"] + dws["purchase_cnt_sum"]
    _check(checks, "dws_events_sum_eq_total", "structure", "DWS 四类事件计数合计 == DWS total_events", dws["total_events_sum"], dws_counts_sum)
    _check(
        checks, "dws_event_counts_match_dwd", "structure", "DWS 四类事件计数汇总 == DWD 事件分布",
        dwd["event_counts"],
        {"view": dws["view_cnt_sum"], "cart": dws["cart_cnt_sum"], "remove_from_cart": dws["remove_from_cart_cnt_sum"], "purchase": dws["purchase_cnt_sum"]},
    )
    _check(checks, "ads_row_count", "structure", "ADS 日漏斗行数 == 31", a["days"], ads["rows"])
    _check(checks, "ads_primary_key_unique", "structure", "ADS dt 主键唯一", 0, ads["duplicate_dt"])
    exp, got, ok = _days_check(ads["days"], days)
    _check(checks, "ads_days_continuous", "structure", "ADS 日期 31 天连续", exp, got, ok)
    _check(checks, "ads_valid_events_sum", "structure", "ADS 每日有效事件合计 == DWD 有效行数", dwd["rows"], ads["valid_events_sum"])
    _check(checks, "ads_raw_events_sum", "structure", "ADS 每日原始事件合计 == ODS 总行数", ods["rows"], ads["raw_events_sum"])
    _check(checks, "ads_quarantined_sum", "structure", "ADS 每日隔离行合计 == 隔离表行数", quar["rows"], ads["quarantined_sum"])
    _check(checks, "ads_purchase_cnt_sum", "structure", "ADS 每日 purchase 计数合计 == DWD purchase", dwd["event_counts"].get("purchase", 0), ads["purchase_cnt_sum"])
    return checks


def build_gmv_reconciliation(snapshot: dict[str, Any], *, anchors: dict[str, Any] | None = None) -> dict[str, Any]:
    a = anchors or ANCHORS
    ods, dwd, dws, ads = snapshot["ods"], snapshot["dwd"], snapshot["dws"], snapshot["ads"]
    layers_cents = {
        "ods_positive_purchase_gmv_cents": ods["purchase_positive_gmv_cents"],
        "dwd_purchase_gmv_cents": dwd["purchase_positive_gmv_cents"],
        "dwd_price_cents_sum": dwd["price_cents_purchase_sum"],
        "dws_purchase_gmv_cents": dws["purchase_gmv_cents"],
        "ads_positive_purchase_gmv_cents": ads["positive_purchase_gmv_cents"],
    }
    anchor = int(a["positive_purchase_gmv_cents"])
    return {
        "anchor_positive_purchase_gmv": format_cents(anchor),
        "anchor_positive_purchase_gmv_cents": anchor,
        "layers_cents": layers_cents,
        "layers": {k.replace("_cents", ""): format_cents(v) for k, v in layers_cents.items()},
        "diff_cents_vs_anchor": {k: v - anchor for k, v in layers_cents.items()},
        "max_abs_diff_cents": max(abs(v - anchor) for v in layers_cents.values()),
        "zero_diff": all(v == anchor for v in layers_cents.values()),
        "negative_price_excluded_gmv": format_cents(-ods["negative_price_gmv_cents"]),
        "negative_price_excluded_rows": ods["price_negative"],
    }


def summarize_checks(checks: list[dict[str, Any]]) -> dict[str, Any]:
    failed = [c["id"] for c in checks if not c["passed"]]
    return {
        "total": len(checks),
        "passed_count": len(checks) - len(failed),
        "failed_count": len(failed),
        "failed_checks": failed,
        "passed": not failed and len(checks) > 0,
    }