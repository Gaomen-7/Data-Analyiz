"""T8 特征构造：从真实 T4 数仓（180 天 DWD/ODS/ADS）与 T6/T7 PostgreSQL 元数据构造日分区特征向量。

口径来源：docs/metrics_dictionary.md §7（T8 特征字段映射）、docs/functional_design.md M4、
         docs/metrics_dictionary.md §5/§6（指标与质量规则公式）。所有特征均从落盘真实数据计算，不写死假数据。

9 维特征（固定顺序见 FEATURE_COLUMNS）：
  row_count         当日 dwd_order_wide 分区行数
  row_wow_ratio     周环比 (row_count_t - row_count_{t-7}) / row_count_{t-7}；前 7 天无完整历史记 0.0
  row_ma7_ratio     相对前 7 日均值波动率 (row_count_t - mean(prev7)) / mean(prev7)（Q-STAB-01 同口径）
  null_rate         max(order_id, customer_id, payment_value 空值率)（Q-COMP-01/02/03 的最严口径）
  pay_diff_rate     跨库对账差异率 |DWD 支付合计 - ODS order_payments 支付合计| / 源合计（Q-CONS-01 的 ODS 离线口径）
  etl_duration_sec  gov_etl_runs 当日各阶段（INGEST/ODS_TO_DWD/QUALITY_GATE/DWD_TO_ADS）最新 SUCCESS 耗时之和（Q-TIME-01）
  day_of_week       0=周一 … 6=周日
  is_weekend        day_of_week >= 5（0/1）
  delay_rate        履约延迟率（DOC-METRIC-04：delivered 且签收日期 > 预计送达日期 的订单 / delivered 订单）

用法：
  python -m ml.feature_builder --data-root /data/hdfs_warehouse --out /tmp/t8_features.json
  （宿主机可用 .venv 直跑；容器内请在 ai-rca-service 目录下设置 PYTHONPATH 或直接运行本文件）
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

FEATURE_COLUMNS: list[str] = [
    "row_count",
    "row_wow_ratio",
    "row_ma7_ratio",
    "null_rate",
    "pay_diff_rate",
    "etl_duration_sec",
    "day_of_week",
    "is_weekend",
    "delay_rate",
]

# 特征 → 业务维度（供 SHAP 归因汇总为业务维度贡献）
FEATURE_BUSINESS_DIMENSIONS: dict[str, str] = {
    "row_count": "order_volume",
    "row_wow_ratio": "order_volume",
    "row_ma7_ratio": "order_volume",
    "null_rate": "data_completeness",
    "pay_diff_rate": "payment_reconciliation",
    "etl_duration_sec": "upstream_delay",
    "day_of_week": "calendar_effect",
    "is_weekend": "calendar_effect",
    "delay_rate": "upstream_delay",
}

ETL_STAGES: tuple[str, ...] = ("INGEST", "ODS_TO_DWD", "QUALITY_GATE", "DWD_TO_ADS")
DWD_REL = "dwd/dwd_order_wide"
ODS_PAYMENTS_REL = "ods/order_payments"
DWD_COLUMNS = [
    "order_id", "customer_id", "payment_value", "order_status",
    "order_delivered_customer_date", "order_estimated_delivery_date", "data_source_tag",
]
ODS_PAYMENT_COLUMNS = ["payment_value"]


def repo_root() -> Path:
    """仓库根目录（ai-rca-service/ml/feature_builder.py 的上两级）。"""
    return Path(__file__).resolve().parents[2]


def default_warehouse_root() -> str:
    env_root = os.getenv("DQ_DATA_ROOT")
    if env_root:
        return env_root
    ods_root = os.getenv("ODS_ROOT")
    if ods_root:
        return str(Path(ods_root).parent)
    local = repo_root() / "warehouse_hdfs"
    return str(local if local.exists() else Path("/data/hdfs_warehouse"))


def default_source_tag() -> str:
    """默认数据来源标注（强制）：当前数仓为 SYNTHETIC_OLIST_SCHEMA 脱敏仿真数据；真实来源优先取 DWD 行的 data_source_tag。"""
    return "SYNTHETIC_OLIST_SCHEMA"


def _load_local_dotenv() -> None:
    path = repo_root() / ".env"
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def pg_connect():
    """连接治理元数据库（与 etl/quality/quality_gate.py 同口径：PG_HOST/PG_PORT/PG_USER/PG_PASSWORD/PG_DB）。"""
    import psycopg2

    _load_local_dotenv()
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        user=os.getenv("PG_USER", "dataops"),
        password=os.getenv("PG_PASSWORD", ""),
        dbname=os.getenv("PG_DB", "bigdata_gov"),
        connect_timeout=5,
    )


def aggregate_etl_stage_durations(rows: list[tuple[str, str, float]]) -> dict[str, dict[str, float]]:
    """把 (dt, stage, duration_sec) 明细（每 (dt, stage) 取最新 SUCCESS 记录）按 dt 聚合为阶段耗时字典。"""
    per_dt: dict[str, dict[str, float]] = {}
    for dt, stage, duration in rows:
        if stage not in ETL_STAGES:
            continue
        per_dt.setdefault(str(dt), {})[str(stage)] = float(duration)
    return per_dt


def fetch_etl_stage_durations(conn, stages: tuple[str, ...] = ETL_STAGES) -> dict[str, dict[str, float]]:
    """从 PostgreSQL gov_etl_runs 取每个 (dt, stage) 最新一次 SUCCESS 记录的耗时（秒），排除 *_DRILL 演练记录。"""
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT DISTINCT ON (dt, stage) dt, stage, duration_sec
            FROM gov_etl_runs
            WHERE stage = ANY(%s) AND status = 'SUCCESS'
            ORDER BY dt, stage, run_id DESC
            """,
            (list(stages),),
        )
        rows = [(r[0], r[1], float(r[2])) for r in cur.fetchall()]
    finally:
        cur.close()
    return aggregate_etl_stage_durations(rows)


def _partition_file_index(root: Path, rel: str) -> dict[str, Path]:
    base = root / rel
    if not base.exists():
        raise FileNotFoundError(f"数仓目录不存在：{base}")
    index: dict[str, Path] = {}
    for part_dir in base.glob("dt=*"):
        files = sorted(part_dir.glob("*.parquet"))
        if files:
            index[part_dir.name[3:]] = files[0]
    return dict(sorted(index.items()))


def _read_partition(path: Path, columns: list[str]) -> pa.Table:
    """只读分区文件本身列（不自动补 dt，避免 dtype 冲突）。"""
    return pq.ParquetFile(path).read(columns=columns)


def _sum_decimal_cents(column: pa.ChunkedArray) -> int:
    if column.null_count == len(column):
        return 0
    total = pc.sum(column).as_py()
    if total is None:
        return 0
    return int((Decimal(str(total)) * 100).to_integral_value())


def _null_rate(column: pa.ChunkedArray, n_rows: int) -> float:
    if n_rows <= 0:
        return 0.0
    return float(column.null_count) / float(n_rows)


def _delay_rate(table: pa.Table) -> tuple[float, int, int]:
    """DOC-METRIC-04：delivered 且 DATE(签收) > DATE(预计) 的订单数 / delivered 订单数（与 quality_gate 同口径）。"""
    if table.num_rows == 0:
        return 0.0, 0, 0
    delivered_mask = pc.fill_null(pc.equal(table.column("order_status"), "delivered"), False)
    delivered_date = pc.cast(table.column("order_delivered_customer_date"), pa.date32())
    estimated_date = pc.cast(table.column("order_estimated_delivery_date"), pa.date32())
    delayed_mask = pc.and_(delivered_mask, pc.fill_null(pc.greater(delivered_date, estimated_date), False))
    delivered = int(pc.sum(pc.cast(delivered_mask, pa.int64())).as_py() or 0)
    delayed = int(pc.sum(pc.cast(delayed_mask, pa.int64())).as_py() or 0)
    return (float(delayed) / float(delivered) if delivered else 0.0), delivered, delayed


def _day_gap(later_dt: str, earlier_dt: str) -> int:
    return (date.fromisoformat(later_dt) - date.fromisoformat(earlier_dt)).days


def compute_daily_base(data_root: str | Path, dt_start: Optional[str] = None, dt_end: Optional[str] = None) -> pd.DataFrame:
    """逐日读取真实 DWD / ODS 分区，计算不依赖历史的日级基础指标。"""
    root = Path(data_root)
    dwd_index = _partition_file_index(root, DWD_REL)
    ods_index = _partition_file_index(root, ODS_PAYMENTS_REL)
    dts = [d for d in dwd_index if (dt_start is None or d >= dt_start) and (dt_end is None or d <= dt_end)]
    if not dts:
        raise FileNotFoundError(f"{root} 下没有可用的 {DWD_REL} 分区")

    rows: list[dict[str, Any]] = []
    source_tags: set[str] = set()
    for dt in dts:
        dwd = _read_partition(dwd_index[dt], DWD_COLUMNS)
        n = dwd.num_rows
        null_rate = max(
            _null_rate(dwd.column("order_id"), n),
            _null_rate(dwd.column("customer_id"), n),
            _null_rate(dwd.column("payment_value"), n),
        )
        dwd_cents = _sum_decimal_cents(dwd.column("payment_value"))
        if dt in ods_index:
            ods = _read_partition(ods_index[dt], ODS_PAYMENT_COLUMNS)
            source_cents = _sum_decimal_cents(ods.column("payment_value"))
        else:
            source_cents = 0
        if source_cents > 0:
            pay_diff_rate = abs(dwd_cents - source_cents) / float(source_cents)
        else:
            pay_diff_rate = 0.0 if dwd_cents == 0 else 1.0
        d_rate, delivered, delayed = _delay_rate(dwd)
        day = date.fromisoformat(dt)
        tag_values = [v for v in dwd.column("data_source_tag").to_pylist() if v]
        source_tags.update(tag_values)
        rows.append({
            "dt": dt,
            "row_count": int(n),
            "null_rate": float(null_rate),
            "pay_diff_rate": float(pay_diff_rate),
            "delay_rate": float(d_rate),
            "delivered_cnt": int(delivered),
            "delayed_cnt": int(delayed),
            "dwd_payment_total": float(Decimal(dwd_cents) / 100),
            "source_payment_total": float(Decimal(source_cents) / 100),
            "day_of_week": int(day.weekday()),
            "is_weekend": int(day.weekday() >= 5),
        })
    frame = pd.DataFrame(rows)
    frame.attrs["source_tags"] = sorted(source_tags)
    return frame


def add_rolling_features(frame: pd.DataFrame) -> pd.DataFrame:
    """由 row_count 序列计算 row_wow_ratio（t vs t-7）与 row_ma7_ratio（t vs 前 7 日均值）。"""
    out = frame.copy().reset_index(drop=True)
    counts = out["row_count"].astype(float).to_numpy()
    wow: list[float] = []
    ma7: list[float] = []
    for i in range(len(out)):
        if i >= 7 and counts[i - 7] > 0:
            wow.append(float((counts[i] - counts[i - 7]) / counts[i - 7]))
        else:
            wow.append(0.0)
        prev = counts[max(0, i - 7):i]
        if len(prev) > 0 and float(np.mean(prev)) > 0:
            avg = float(np.mean(prev))
            ma7.append(float((counts[i] - avg) / avg))
        else:
            ma7.append(0.0)
    out["row_wow_ratio"] = wow
    out["row_ma7_ratio"] = ma7
    return out


@dataclass
class FeatureOptions:
    data_root: str = field(default_factory=default_warehouse_root)
    dt_start: Optional[str] = None
    dt_end: Optional[str] = None
    use_pg: bool = True
    pg_conn: Any = None
    etl_durations: Optional[dict[str, float]] = None  # 测试/离线可注入 dict[dt, total_sec]


@dataclass
class FeatureDataset:
    frame: pd.DataFrame
    metadata: dict[str, Any]


def build_features(options: Optional[FeatureOptions] = None) -> FeatureDataset:
    """构造 180 天特征矩阵。etl_duration_sec 来自 PG gov_etl_runs（无记录的 dt 记 0.0 并记录缺失天数）。"""
    options = options or FeatureOptions()
    started = time.time()
    base = compute_daily_base(options.data_root, options.dt_start, options.dt_end)
    frame = add_rolling_features(base)

    etl_source = "injected"
    stage_map: dict[str, dict[str, float]] = {}
    if options.etl_durations is not None:
        etl_totals = {str(k): float(v) for k, v in options.etl_durations.items()}
    else:
        etl_totals = {}
        if options.use_pg:
            conn = options.pg_conn
            own_conn = conn is None
            if conn is None:
                conn = pg_connect()
            try:
                stage_map = fetch_etl_stage_durations(conn)
            finally:
                if own_conn:
                    conn.close()
            etl_totals = {dt: float(sum(stages.values())) for dt, stages in stage_map.items()}
            etl_source = "pg:gov_etl_runs"
        else:
            etl_source = "disabled_zero_fallback"
    frame["etl_duration_sec"] = [float(etl_totals.get(dt, 0.0)) for dt in frame["dt"]]
    missing_etl = int(sum(1 for dt in frame["dt"] if dt not in etl_totals))

    ordered = ["dt"] + FEATURE_COLUMNS + [
        "delivered_cnt", "delayed_cnt", "dwd_payment_total", "source_payment_total",
    ]
    frame = frame[ordered]
    tags = base.attrs.get("source_tags", [])
    metadata = {
        "data_root": str(Path(options.data_root).resolve()),
        "days": int(len(frame)),
        "date_range": [str(frame["dt"].iloc[0]), str(frame["dt"].iloc[-1])] if len(frame) else [],
        "feature_columns": list(FEATURE_COLUMNS),
        "feature_business_dimensions": dict(FEATURE_BUSINESS_DIMENSIONS),
        "data_source_tag": tags[0] if tags else default_source_tag(),
        "source_tags": tags,
        "etl_duration_source": etl_source,
        "etl_duration_missing_days": missing_etl,
        "etl_duration_stage_detail": stage_map,
        "built_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "duration_sec": round(time.time() - started, 3),
    }
    return FeatureDataset(frame=frame, metadata=metadata)


def dataset_to_records(dataset: FeatureDataset) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for row in dataset.frame.to_dict(orient="records"):
        clean: dict[str, Any] = {}
        for k, v in row.items():
            if isinstance(v, (np.integer,)):
                v = int(v)
            elif isinstance(v, (np.floating,)):
                v = round(float(v), 8)
            clean[k] = v
        records.append(clean)
    return records


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T8 特征构造（真实 180 天数仓 + PG 元数据）")
    parser.add_argument("--data-root", default=None, help="数仓根目录（默认 DQ_DATA_ROOT/ODS_ROOT 父目录/warehouse_hdfs）")
    parser.add_argument("--dt-start", default=None)
    parser.add_argument("--dt-end", default=None)
    parser.add_argument("--no-pg", action="store_true", help="不连接 PG（etl_duration_sec 全 0，仅调试用）")
    parser.add_argument("--out", default=None, help="特征明细 JSON 输出路径")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    options = FeatureOptions(
        data_root=args.data_root or default_warehouse_root(),
        dt_start=args.dt_start, dt_end=args.dt_end, use_pg=not args.no_pg,
    )
    dataset = build_features(options)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {"metadata": dataset.metadata, "records": dataset_to_records(dataset)}
        out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print("[T8][FEATURE] " + json.dumps({
        "days": dataset.metadata["days"],
        "date_range": dataset.metadata["date_range"],
        "data_source_tag": dataset.metadata["data_source_tag"],
        "etl_duration_source": dataset.metadata["etl_duration_source"],
        "etl_duration_missing_days": dataset.metadata["etl_duration_missing_days"],
        "duration_sec": dataset.metadata["duration_sec"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())