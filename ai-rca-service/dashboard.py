"""T9 看板聚合数据：为 GET /api/dashboard/overview 提供 etl_runs / quality_scores / trend_series / spark_benchmark / latest_rca。"""
from __future__ import annotations

import datetime as _dt
import json
from pathlib import Path
from typing import Any, Optional

DIMENSION_ORDER = ("COMPLETENESS", "ACCURACY", "CONSISTENCY", "UNIQUENESS", "VALIDITY", "STABILITY")


def _connect(config: dict[str, Any]) -> dict[str, Any]:
    return config


def compute_quality_scores(rows: list[dict[str, Any]], dt: str, run_id: Optional[str] = None) -> dict[str, Any]:
    """按 metrics_dictionary §6.3：单维得分 = 100 × Σ(w·passed)/Σw，BLOCK=2、WARN=1；总体健康度 = 六维等权平均。"""
    if not rows:
        return {
            "dt": dt, "run_id": run_id, "overall_health": None,
            "dimensions": [], "rules": [], "rule_count": 0, "passed_count": 0,
        }
    dims: dict[str, dict[str, Any]] = {}
    rules: list[dict[str, Any]] = []
    for row in rows:
        dim = str(row.get("dimension") or "UNKNOWN")
        weight = 2.0 if str(row.get("severity")).upper() == "BLOCK" else 1.0
        bucket = dims.setdefault(dim, {"dimension": dim, "total_weight": 0.0, "passed_weight": 0.0,
                                       "rules_total": 0, "rules_passed": 0})
        bucket["total_weight"] += weight
        bucket["rules_total"] += 1
        if row.get("passed"):
            bucket["passed_weight"] += weight
            bucket["rules_passed"] += 1
        rules.append({
            "rule_id": row.get("rule_id"),
            "dimension": dim,
            "target_table": row.get("target_table"),
            "metric_value": row.get("metric_value"),
            "threshold_expr": row.get("threshold_expr"),
            "passed": bool(row.get("passed")),
            "severity": row.get("severity"),
        })
    dim_list: list[dict[str, Any]] = []
    ordered_names = [d for d in DIMENSION_ORDER if d in dims] + sorted(d for d in dims if d not in DIMENSION_ORDER)
    for name in ordered_names:
        b = dims[name]
        score = round(100.0 * b["passed_weight"] / b["total_weight"], 1) if b["total_weight"] > 0 else 0.0
        dim_list.append({
            "dimension": name,
            "score": score,
            "rules_total": b["rules_total"],
            "rules_passed": b["rules_passed"],
            "total_weight": b["total_weight"],
            "passed_weight": b["passed_weight"],
        })
    overall = round(sum(d["score"] for d in dim_list) / len(dim_list), 1) if dim_list else None
    passed_count = sum(1 for r in rules if r["passed"])
    return {
        "dt": dt,
        "run_id": run_id,
        "overall_health": overall,
        "dimensions": dim_list,
        "rules": rules,
        "rule_count": len(rules),
        "passed_count": passed_count,
    }


def _parquet_row_count(path: Path) -> Optional[int]:
    try:
        import pyarrow.parquet as pq

        return int(pq.ParquetFile(path).metadata.num_rows)
    except Exception:
        return None


def _trend_row_count(warehouse_root: Optional[Path], dt: str) -> Optional[int]:
    if warehouse_root is None:
        return None
    part_dir = warehouse_root / "dwd" / "dwd_order_wide" / f"dt={dt}"
    if not part_dir.exists():
        return None
    files = sorted(part_dir.glob("*.parquet"))
    if not files:
        return None
    return _parquet_row_count(files[0])


def build_trend_series(
    warehouse_root: Optional[Path],
    evidence_builder: Any,
    dt: str,
    days: int = 30,
) -> list[dict[str, Any]]:
    try:
        end_day = _dt.date.fromisoformat(dt)
    except ValueError:
        return []
    start_day = end_day - _dt.timedelta(days=max(1, int(days)) - 1)
    series: list[dict[str, Any]] = []
    cur = start_day
    while cur <= end_day:
        day_str = cur.isoformat()
        row_count = _trend_row_count(warehouse_root, day_str)
        snap = evidence_builder.anomaly_snapshot(day_str) if evidence_builder is not None else None
        if snap:
            series.append({
                "dt": day_str,
                "row_count": row_count,
                "is_anomaly": True,
                "anomaly_type": snap.get("anomaly_type"),
                "fault_label": snap.get("fault_label"),
                "anomaly_score": snap.get("anomaly_score"),
                "overt": snap.get("overt"),
            })
        else:
            series.append({
                "dt": day_str,
                "row_count": row_count,
                "is_anomaly": False,
                "anomaly_type": None,
                "fault_label": None,
                "anomaly_score": None,
                "overt": None,
            })
        cur += _dt.timedelta(days=1)
    return series


def load_spark_benchmark(logs_dir: Path) -> dict[str, Any]:
    path = logs_dir / "spark_benchmark.json"
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    headline = payload.get("headline_1x") or {}
    runs = []
    for run in payload.get("runs", []) or []:
        comp = run.get("comparison") or {}
        runs.append({
            "label": run.get("label"),
            "amplify": run.get("amplify"),
            "data_scope": run.get("data_scope"),
            "comparison": {
                key: comp.get(key)
                for key in ("pipeline_elapsed_sec", "jobs_span_sec", "shuffle_read_bytes",
                            "shuffle_write_bytes", "output_part_files", "equivalence_passed")
                if comp.get(key) is not None
            },
        })
    return {
        "source": "logs/spark_benchmark.json",
        "generated_at": payload.get("generated_at"),
        "data_source_tag": payload.get("data_source_tag"),
        "headline_1x": headline,
        "runs": runs,
    }


def build_overview(
    repository: Any,
    evidence_builder: Any,
    logs_dir: Path,
    warehouse_root: Optional[Path],
    dt: Optional[str] = None,
    trend_days: int = 30,
) -> dict[str, Any]:
    target_dt = dt
    if not target_dt:
        target_dt = repository.latest_dt() if repository is not None else None
    if not target_dt:
        target_dt = "2026-12-21"
    etl_runs = repository.fetch_etl_runs(target_dt) if repository is not None else []
    quality_run_id = repository.fetch_latest_quality_run_id(target_dt) if repository is not None else None
    quality_rows = repository.fetch_quality_rows(target_dt, quality_run_id) if repository is not None else []
    quality_scores = compute_quality_scores(quality_rows, target_dt, quality_run_id)
    trend_series = build_trend_series(warehouse_root, evidence_builder, target_dt, days=trend_days)
    spark_benchmark = load_spark_benchmark(logs_dir)
    latest_rca = repository.fetch_latest_report() if repository is not None else None
    return {
        "dt": target_dt,
        "generated_at": _dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        "etl_runs": etl_runs,
        "quality_scores": quality_scores,
        "trend_series": trend_series,
        "spark_benchmark": spark_benchmark,
        "latest_rca": latest_rca,
    }