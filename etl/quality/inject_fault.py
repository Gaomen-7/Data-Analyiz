"""T6/T7 受控脏数据注入器（6 类故障，仅作用于沙箱副本，严禁直接修改主数仓）。

故障类型（对齐 docs/functional_design.md M3、docs/srs.md FR-03.3 与 T7 清单，6 类全部 100% 触发 BLOCK 阻断 ADS）：
  dup_pk       在 dwd_order_wide 目标 dt 分区复制若干行（order_id 重复）           → 预期 Q-UNIQ-01 / Q-COMP-08 等 BLOCK
  null_col     在 dwd_order_wide 跨分区把若干行指定列置 NULL（默认 customer_id）    → 预期 Q-COMP-02 等 BLOCK
  amt_mismatch 在 dwd_order_wide 跨分区给若干行 payment_value 加 delta（默认 +500） → 预期 Q-CONS-01/02、Q-ACC-04/05 等 BLOCK
  mongo_missing 污染 ods_order_reviews.payload_json（payload_parse_ok=false）并同步
               把对应量级 DWD 评分置兜底 -1（review_score_valid=false）            → Q-COMP-04 WARN + Q-ACC-03 BLOCK
  row_drop     删除 dwd_order_wide 目标 dt 分区若干比例行（默认 40%）               → 预期 Q-STAB-01、Q-COMP-08 等 BLOCK
  delay_spike  把 dwd_order_wide 跨分区若干已签收订单改为延迟签收（默认 25,000 行，延迟率约 33.9%）→ Q-TIME-03 WARN + Q-TIME-07 BLOCK
               （轻度场景可显式 --rows 7000 约 15.3%：仅 Q-TIME-03 WARN，用于验证 WARN 放行语义）
T7 约束：6 类故障默认参数均必须命中至少一条 BLOCK 规则；注入未修改任何行时直接报错（禁止静默成功）。

安全约束：默认拒绝在真实数仓根目录（DQ_DATA_ROOT / ODS_ROOT 父目录 / 仓库 warehouse_hdfs）上执行；
         如确需覆盖（不推荐），显式设置环境变量 T6_ALLOW_MAIN_INJECT=1。
用法示例：
  python -m etl.quality.inject_fault --fault-type amt_mismatch --data-root /tmp/t6_sandbox --rows 50 --delta 500 --report /tmp/inject.json
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from etl.quality.quality_gate import DEFAULT_RULES_FILE, default_data_root

FAULT_TYPES = ("dup_pk", "null_col", "amt_mismatch", "mongo_missing", "row_drop", "delay_spike")
DEFAULT_DELAY_SPIKE_ROWS = 25000  # 基线延迟 8.02% + 25,000/96,578 ≈ 33.9% > Q-TIME-07 25% 红线 → BLOCK
DWD_REL = "dwd/dwd_order_wide"
REVIEWS_REL = "ods/order_reviews"
# 每类故障报告中代表「实际改动行数」的字段（用于零改动守卫）
_MODIFIED_ROW_KEYS = {
    "dup_pk": "rows_added",
    "null_col": "rows_nulled",
    "amt_mismatch": "rows_modified",
    "mongo_missing": "ods_review_docs_corrupted",
    "row_drop": "rows_dropped",
    "delay_spike": "rows_converted_to_delayed",
}


class InjectGuardError(PermissionError):
    """试图直接污染主数仓时抛出（CLI 退出码 3）。"""


def _partition_files(data_root: Path, rel: str, newest_first: bool = True) -> list[tuple[str, Path]]:
    root = data_root / rel
    if not root.exists():
        raise FileNotFoundError(f"沙箱目录不存在：{root}")
    entries: list[tuple[str, Path]] = []
    for part_dir in root.glob("dt=*"):
        if not part_dir.is_dir():
            continue
        files = sorted(part_dir.glob("*.parquet"))
        if files:
            entries.append((part_dir.name[3:], files[0]))
    entries.sort(key=lambda item: item[0], reverse=newest_first)
    return entries


def _read_partition_table(path: Path) -> pa.Table:
    """只读分区文件本身的列；避免 pq.read_table 自动补出 Hive 分区列 dt 并被写回文件造成 dtype 冲突。"""
    return pq.ParquetFile(path).read()


def _write_table_atomic(table: pa.Table, path: Path) -> None:
    tmp = path.parent / (path.name + ".tmp.parquet")
    pq.write_table(table, tmp, compression="snappy")
    os.replace(tmp, path)


def _replace_column(table: pa.Table, column: str, new_values: list) -> pa.Table:
    idx = table.schema.get_field_index(column)
    if idx < 0:
        raise KeyError(f"列不存在：{column}")
    field = table.schema.field(idx)
    return table.set_column(idx, column, pa.array(new_values, type=field.type))


def _check_data_root(data_root: str | Path) -> Path:
    resolved = Path(data_root).resolve()
    main_root = Path(default_data_root()).resolve()
    if not (resolved / DWD_REL).exists():
        raise FileNotFoundError(f"data_root={resolved} 下不存在 {DWD_REL}，请确认是数仓根目录副本")
    inside_main = resolved == main_root or resolved.is_relative_to(main_root)
    if inside_main and os.getenv("T6_ALLOW_MAIN_INJECT") != "1":
        raise InjectGuardError(
            f"拒绝在真实数仓 {main_root}（含其子目录 {resolved}）上直接注入故障；请先复制到临时目录后用 --data-root 指向副本"
        )
    return resolved


def _latest_dt(data_root: Path, rel: str) -> str:
    entries = _partition_files(data_root, rel, newest_first=True)
    if not entries:
        raise FileNotFoundError(f"{data_root / rel} 没有分区数据")
    return entries[0][0]


# ---------------------------------------------------------------------------
# 6 类故障注入
# ---------------------------------------------------------------------------
def _fault_dup_pk(data_root: Path, dt: Optional[str], rows: Optional[int], **_) -> dict:
    target_dt = dt or _latest_dt(data_root, DWD_REL)
    entries = dict(_partition_files(data_root, DWD_REL))
    if target_dt not in entries:
        raise FileNotFoundError(f"dwd_order_wide 不存在目标分区 dt={target_dt}")
    path = entries[target_dt]
    table = _read_partition_table(path)
    requested = int(rows) if rows is not None else 25
    k = min(requested, table.num_rows)
    duplicated = pa.concat_tables([table, table.slice(0, k)]) if k > 0 else table
    if k > 0:
        _write_table_atomic(duplicated, path)
    order_ids = table.column("order_id").slice(0, k).to_pylist()
    return {
        "fault_type": "dup_pk", "target_dt": target_dt, "partition_file": str(path.relative_to(data_root)),
        "rows_before": table.num_rows, "rows_added": k, "rows_after": duplicated.num_rows,
        "duplicated_order_ids_sample": order_ids[:5],
        "expected_rules": ["Q-UNIQ-01", "Q-COMP-08", "Q-CONS-01", "Q-ACC-05"],
    }


def _fault_null_col(data_root: Path, dt: Optional[str], rows: Optional[int], column: Optional[str], **_) -> dict:
    target_column = column or "customer_id"
    remaining = int(rows) if rows is not None else 600
    entries = _partition_files(data_root, DWD_REL)
    if dt:
        entries = [e for e in entries if e[0] == dt]
    modified = 0
    touched = []
    for part_dt, path in entries:
        if remaining <= 0:
            break
        table = _read_partition_table(path)
        if target_column not in table.schema.names:
            raise KeyError(f"dwd_order_wide 不存在列 {target_column}")
        k = min(remaining, table.num_rows)
        if k <= 0:
            continue
        values = table.column(target_column).to_pylist()
        values[:k] = [None] * k
        table = _replace_column(table, target_column, values)
        _write_table_atomic(table, path)
        modified += k
        remaining -= k
        touched.append({"dt": part_dt, "rows_nulled": k})
    return {
        "fault_type": "null_col", "column": target_column, "rows_nulled": modified, "partitions_touched": touched,
        "expected_rules": ["Q-COMP-02 (customer_id)" if target_column == "customer_id" else f"Q-COMP-* ({target_column})", "Q-CONS-03"],
    }


def _fault_amt_mismatch(data_root: Path, dt: Optional[str], rows: Optional[int], delta: Optional[float], **_) -> dict:
    remaining = int(rows) if rows is not None else 50
    delta_value = Decimal(str(delta if delta is not None else 500.0)).quantize(Decimal("0.01"))
    entries = _partition_files(data_root, DWD_REL)
    if dt:
        entries = [e for e in entries if e[0] == dt]
    modified = 0
    touched = []
    sample_order_ids: list[str] = []
    for part_dt, path in entries:
        if remaining <= 0:
            break
        table = _read_partition_table(path)
        values = table.column("payment_value").to_pylist()
        order_ids = table.column("order_id").to_pylist()
        picked = 0
        for i, value in enumerate(values):
            if picked >= remaining:
                break
            if value is None:
                continue
            values[i] = (Decimal(value) + delta_value).quantize(Decimal("0.01"))
            picked += 1
            if len(sample_order_ids) < 5:
                sample_order_ids.append(order_ids[i])
        if picked <= 0:
            continue
        table = _replace_column(table, "payment_value", values)
        _write_table_atomic(table, path)
        modified += picked
        remaining -= picked
        touched.append({"dt": part_dt, "rows_modified": picked})
    return {
        "fault_type": "amt_mismatch", "delta_per_row": float(delta_value), "rows_modified": modified,
        "total_delta": float(delta_value * modified), "partitions_touched": touched,
        "order_ids_sample": sample_order_ids,
        "expected_rules": ["Q-CONS-01", "Q-CONS-02", "Q-ACC-04", "Q-ACC-05"],
    }


def _fault_mongo_missing(data_root: Path, dt: Optional[str], rows: Optional[int], **_) -> dict:
    remaining = int(rows) if rows is not None else 600
    # 1) 污染 ODS order_reviews：payload_parse_ok=false / payload_json 截断 / MISSING_PAYLOAD_JSON
    ods_entries = _partition_files(data_root, REVIEWS_REL)
    if dt:
        ods_entries = [e for e in ods_entries if e[0] == dt]
    ods_modified = 0
    ods_touched = []
    for part_dt, path in ods_entries:
        if remaining <= 0:
            break
        table = _read_partition_table(path)
        k = min(remaining, table.num_rows)
        cols = table.schema.names
        # 取前 k 行（偏置样本即可触发比率类规则）
        new_cols = {}
        new_cols["payload_json"] = ['{"review_score":' for _ in range(k)] + table.column("payload_json").to_pylist()[k:]
        new_cols["payload_parse_ok"] = [False] * k + table.column("payload_parse_ok").to_pylist()[k:]
        for flag, value in (("is_payload_missing", True), ("is_payload_malformed", False), ("review_score_is_numeric", False),
                            ("review_score_is_string", False), ("schema_drift_flag", "MISSING_PAYLOAD_JSON")):
            if flag in cols:
                new_cols[flag] = [value] * k + table.column(flag).to_pylist()[k:]
        for col, vals in new_cols.items():
            table = _replace_column(table, col, vals)
        _write_table_atomic(table, path)
        ods_modified += k
        remaining -= k
        ods_touched.append({"dt": part_dt, "rows_corrupted": k})

    # 2) 同步 DWD：把同样数量的有效评分置为兜底 -1，模拟解析失败下游影响（拉高 review_invalid_rate）
    dwd_remaining = ods_modified
    dwd_modified = 0
    dwd_touched = []
    for part_dt, path in _partition_files(data_root, DWD_REL):
        if dwd_remaining <= 0:
            break
        if dt and part_dt != dt:
            continue
        table = _read_partition_table(path)
        scores = table.column("review_score").to_pylist()
        valids = table.column("review_score_valid").to_pylist()
        picked = 0
        for i, (score, valid) in enumerate(zip(scores, valids)):
            if picked >= dwd_remaining:
                break
            if valid is True and score in (1, 2, 3, 4, 5):
                scores[i] = -1
                valids[i] = False
                picked += 1
        if picked:
            table = _replace_column(table, "review_score", scores)
            table = _replace_column(table, "review_score_valid", valids)
            _write_table_atomic(table, path)
            dwd_modified += picked
            dwd_remaining -= picked
            dwd_touched.append({"dt": part_dt, "rows_review_fallback": picked})
    return {
        "fault_type": "mongo_missing", "ods_review_docs_corrupted": ods_modified, "ods_partitions_touched": ods_touched,
        "dwd_review_fallback_rows": dwd_modified, "dwd_partitions_touched": dwd_touched,
        "expected_rules": ["Q-COMP-04 (WARN)", "Q-ACC-03 (BLOCK)"],
    }


def _fault_row_drop(data_root: Path, dt: Optional[str], rows: Optional[int], ratio: Optional[float], **_) -> dict:
    target_dt = dt or _latest_dt(data_root, DWD_REL)
    entries = dict(_partition_files(data_root, DWD_REL))
    if target_dt not in entries:
        raise FileNotFoundError(f"dwd_order_wide 不存在目标分区 dt={target_dt}")
    path = entries[target_dt]
    table = _read_partition_table(path)
    n = table.num_rows
    if rows is not None:
        k = min(int(rows), n)
    else:
        k = max(1, int(round(n * float(ratio if ratio is not None else 0.40))))
    k = min(k, n)
    remaining_table = table.slice(k, n - k)
    _write_table_atomic(remaining_table, path)
    return {
        "fault_type": "row_drop", "target_dt": target_dt, "partition_file": str(path.relative_to(data_root)),
        "rows_before": n, "rows_dropped": k, "rows_after": remaining_table.num_rows,
        "drop_ratio": round(k / n, 4) if n else 0.0,
        "expected_rules": ["Q-STAB-01", "Q-COMP-08", "Q-CONS-01", "Q-ACC-05"],
    }


def _fault_delay_spike(data_root: Path, dt: Optional[str], rows: Optional[int], **_) -> dict:
    requested = int(rows) if rows is not None else DEFAULT_DELAY_SPIKE_ROWS
    remaining = requested
    entries = _partition_files(data_root, DWD_REL)
    if dt:
        entries = [e for e in entries if e[0] == dt]
    modified = 0
    touched = []
    for part_dt, path in entries:
        if remaining <= 0:
            break
        table = _read_partition_table(path)
        status = table.column("order_status").to_pylist()
        delivered = table.column("order_delivered_customer_date").to_pylist()
        estimated = table.column("order_estimated_delivery_date").to_pylist()
        is_delayed = table.column("is_delayed").to_pylist()
        picked = 0
        for i in range(len(status)):
            if picked >= remaining:
                break
            if status[i] != "delivered" or delivered[i] is None or estimated[i] is None or is_delayed[i] is True:
                continue
            new_delivered = estimated[i] + timedelta(days=3)
            if delivered[i] is not None and new_delivered <= delivered[i]:
                new_delivered = delivered[i] + timedelta(days=1)
            delivered[i] = new_delivered
            is_delayed[i] = True
            picked += 1
        if picked:
            table = _replace_column(table, "order_delivered_customer_date", delivered)
            table = _replace_column(table, "is_delayed", is_delayed)
            _write_table_atomic(table, path)
            modified += picked
            remaining -= picked
            touched.append({"dt": part_dt, "rows_delayed": picked})
    return {
        "fault_type": "delay_spike", "rows_requested": requested, "rows_converted_to_delayed": modified,
        "partitions_touched": touched,
        "expected_rules": ["Q-TIME-03 (WARN, <=0.15)", "Q-TIME-07 (BLOCK, <=0.25)"],
    }


FAULT_HANDLERS: dict[str, Callable[..., dict]] = {
    "dup_pk": _fault_dup_pk,
    "null_col": _fault_null_col,
    "amt_mismatch": _fault_amt_mismatch,
    "mongo_missing": _fault_mongo_missing,
    "row_drop": _fault_row_drop,
    "delay_spike": _fault_delay_spike,
}


def inject_fault(
    data_root: str | Path,
    fault_type: str,
    dt: Optional[str] = None,
    rows: Optional[int] = None,
    column: Optional[str] = None,
    delta: Optional[float] = None,
    ratio: Optional[float] = None,
) -> dict:
    if fault_type not in FAULT_HANDLERS:
        raise ValueError(f"未知 fault_type={fault_type!r}，可选：{FAULT_TYPES}")
    root = _check_data_root(data_root)
    started = time.time()
    report = FAULT_HANDLERS[fault_type](root, dt, rows, column=column, delta=delta, ratio=ratio)
    modified_rows = int(report.get(_MODIFIED_ROW_KEYS[fault_type]) or 0)
    if modified_rows <= 0:
        raise RuntimeError(
            f"故障 {fault_type} 未修改任何行（可能 --dt 不存在或无匹配行，如 delay_spike 仅作用于未延迟的 delivered 订单）；拒绝静默成功"
        )
    report.update({
        "data_root": str(root),
        "injected_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "duration_sec": round(time.time() - started, 2),
        "scope": "SANDBOX_COPY_ONLY",
        "modified_rows": modified_rows,
    })
    return report


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T6/T7 受控脏数据注入器（仅沙箱副本）")
    parser.add_argument("--fault-type", required=True, choices=list(FAULT_TYPES))
    parser.add_argument("--data-root", required=True, help="数仓副本根目录（包含 ods/dwd/dws/ads）")
    parser.add_argument("--dt", default=None, help="目标分区（缺省：最新分区或跨分区从最新向前）")
    parser.add_argument("--rows", type=int, default=None)
    parser.add_argument("--column", default=None, help="null_col 的目标列（默认 customer_id）")
    parser.add_argument("--delta", type=float, default=None, help="amt_mismatch 单行加价金额（默认 500.0）")
    parser.add_argument("--ratio", type=float, default=None, help="row_drop 删除比例（默认 0.40）")
    parser.add_argument("--report", default=None, help="注入报告 JSON 输出路径")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        report = inject_fault(
            data_root=args.data_root, fault_type=args.fault_type, dt=args.dt, rows=args.rows,
            column=args.column, delta=args.delta, ratio=args.ratio,
        )
        if args.report:
            path = Path(args.report)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print("[T6][INJECT] " + json.dumps(report, ensure_ascii=False, default=str))
        return 0
    except InjectGuardError as exc:
        print(f"[T6][INJECT][REFUSED] {exc}", file=sys.stderr)
        return 3
    except Exception as exc:
        print(f"[T6][INJECT][ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())