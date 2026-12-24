#!/usr/bin/env python3
"""OPT-REAL-1 — REES46 2019-Dec 独立质量门禁（纯 pyarrow，不依赖 pyspark/Spark，不触碰 P0 主线门禁引擎）。

核验项（全部只读 `warehouse_hdfs/_opt_rees46/`）：
  * 31 个日分区（2019-12-01 ~ 2019-12-31）连续无缺口；
  * 行数守恒：valid 3,533,268 + quarantine 18 == 3,533,286；事件类型逐类守恒；
  * 真实脏数据：brand/category_code/user_session 缺失计数、price<0（18，全在 purchase）、price==0；
  * 负价隔离：18 行全部 reason=NEGATIVE_PRICE 且 price<0，DWD 有效表无负价；
  * GMV 对账：ODS / DWD（含 price_cents 整数分）/ DWS / ADS 五层均 == 1,078,164.53，diff = 0.00；
  * DWS (dt, brand_key) 与 ADS dt 主键唯一，品牌键集合与 DWD / dim_brand 一致。

CLI（容器内）：
  python -m etl.opt_rees46.verify_opt_rees46 --root /data/hdfs_warehouse/_opt_rees46 \
      --out /home/src/logs/opt_rees46_quality_report.json
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

from etl.opt_rees46.rees46_common import (
    ANCHORS,
    DATA_SOURCE_TAG,
    NODE,
    SOURCE_NAME,
    Rees46Layout,
    build_gmv_reconciliation,
    collect_warehouse_snapshot,
    public_snapshot,
    run_quality_checks,
    summarize_checks,
    write_json_atomic,
)

DEFAULT_ROOT = "/data/hdfs_warehouse/_opt_rees46"
DEFAULT_OUT = "/home/src/logs/opt_rees46_quality_report.json"


def build_quality_report(layout: Rees46Layout, *, anchors: dict[str, Any] | None = None) -> dict[str, Any]:
    a = anchors or ANCHORS
    snapshot = collect_warehouse_snapshot(layout)
    checks = run_quality_checks(snapshot, anchors=a)
    summary = summarize_checks(checks)
    reconciliation = build_gmv_reconciliation(snapshot, anchors=a)
    metrics = public_snapshot(snapshot)
    errors: list[str] = []
    if not reconciliation["zero_diff"]:
        errors.append(f"GMV 对账存在差异: {reconciliation['diff_cents_vs_anchor']}")
    if not summary["passed"]:
        errors.append(f"质量门禁未通过: {summary['failed_checks']}")
    return {
        "task": "OPT-REAL-1",
        "stage": "REES46_QUALITY_GATE",
        "node": NODE,
        "title": "OPT-REAL-1 REES46 2019-Dec 独立质量门禁（31 天连续 / 行数守恒 / 负价隔离 / GMV 1,078,164.53 对账）",
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "data_source_tag": DATA_SOURCE_TAG,
        "data_source": SOURCE_NAME,
        "warehouse_root": str(layout.root),
        "engine": "pure pyarrow streaming scan（不启 Spark/Derby；P0 主线 37 条质量门禁与 PG 表未被调用或写入）",
        "summary": summary,
        "gmv_reconciliation": reconciliation,
        "metrics_summary": {
            "ods_rows": metrics["ods"]["rows"],
            "ods_days": len(metrics["ods"]["day_counts"]),
            "dwd_valid_rows": metrics["dwd"]["rows"],
            "quarantine_rows": metrics["quarantine"]["rows"],
            "dwd_event_counts": metrics["dwd"]["event_counts"],
            "dws_rows": metrics["dws"]["rows"],
            "ads_rows": metrics["ads"]["rows"],
            "brand_keys": metrics["dwd"]["brand_keys_count"],
            "dirty": {
                "ods_brand_missing": metrics["ods"]["brand_missing"],
                "ods_category_missing": metrics["ods"]["category_missing"],
                "ods_session_missing": metrics["ods"]["session_missing"],
                "ods_price_negative": metrics["ods"]["price_negative"],
                "ods_price_zero": metrics["ods"]["price_zero"],
                "dwd_brand_missing_flag": metrics["dwd"]["brand_missing"],
                "dwd_category_missing_flag": metrics["dwd"]["category_missing"],
                "dwd_session_missing_flag": metrics["dwd"]["session_missing"],
            },
        },
        "metrics": metrics,
        "checks": checks,
        "passed": bool(summary["passed"] and reconciliation["zero_diff"]),
        "errors": errors,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="OPT-REAL-1 REES46 2019-Dec 独立质量门禁")
    parser.add_argument("--root", default=os.getenv("OPT_REES46_ROOT", DEFAULT_ROOT), help="独立数仓根目录")
    parser.add_argument("--out", default=os.getenv("OPT_REES46_QUALITY_REPORT", DEFAULT_OUT), help="质检报告 JSON")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    layout = Rees46Layout.from_root(args.root)
    out = Path(args.out)
    report = build_quality_report(layout)
    write_json_atomic(out, report)
    s = report["summary"]
    g = report["gmv_reconciliation"]
    print(
        f"[OPT-REAL-1 QUALITY] checks {s['passed_count']}/{s['total']} passed={report['passed']} | "
        f"gmv={g['layers']['dwd_purchase_gmv']} zero_diff={g['zero_diff']} | "
        f"rows valid={report['metrics_summary']['dwd_valid_rows']:,}+quarantine={report['metrics_summary']['quarantine_rows']:,}"
    )
    for item in report["checks"]:
        if not item["passed"]:
            print(f"  FAILED {item['id']}: expected={item['expected']!r} actual={item['actual']!r}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())