"""T6 下游 ADS 发布模块（质量门禁放行后才允许执行的 DWD→ADS 发布步骤）。

职责：
  1. 防御式复核门禁结论：只有门禁统计文件/上游摘要中 decision ∈ {PASS, WARN} 才允许发布；
     decision == BLOCK 或缺失门禁结论 → 抛出 AdsPublishBlockedError，不写 manifest、不写 PG。
  2. 读取 ADS/DWS/DWD 产物统计并原子写入 <data_root>/_state/ads_publish_manifest.json（发布清单）。
  3. 向 gov_etl_runs 写入 stage=DWD_TO_ADS（--drill 时 DWD_TO_ADS_DRILL）的 SUCCESS 汇总记录。

Mage 管道 dq_gate_ads_publish 的 publish_ads_tables block 与 etl/scheduler/run_daily_etl.sh 均调用本模块。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from etl.quality.quality_gate import (
    DataStore, _sum_cents, default_data_root, pg_connect, write_etl_run,
)


class AdsPublishBlockedError(RuntimeError):
    exit_code = 2


@dataclass
class PublishOptions:
    data_root: str = ""
    dt: Optional[str] = None
    mode: str = "full"
    drill: bool = False
    run_id: Optional[str] = None
    gate_decision: Optional[str] = None
    gate_stats_file: Optional[str] = None
    record_pg: bool = True
    primary_stage: str = "DWD_TO_ADS"
    pg_conn: Any = None


def _gate_decision(options: PublishOptions) -> tuple[str, Optional[str]]:
    decision = options.gate_decision
    run_id = options.run_id
    if options.gate_stats_file:
        stats_path = Path(options.gate_stats_file)
        if stats_path.exists():
            gate_stats = json.loads(stats_path.read_text(encoding="utf-8"))
            decision = decision or gate_stats.get("decision")
            run_id = run_id or gate_stats.get("run_id")
        elif decision is None:
            raise AdsPublishBlockedError(f"门禁统计文件不存在，无法确认放行：{stats_path}")
    if decision is None:
        raise AdsPublishBlockedError("缺少质量门禁结论（decision），拒绝发布 ADS")
    if decision == "BLOCK":
        raise AdsPublishBlockedError(f"质量门禁结论为 BLOCK（run_id={run_id}），阻断 ADS 发布")
    if decision not in ("PASS", "WARN"):
        raise AdsPublishBlockedError(f"未知质量门禁结论：{decision}")
    return decision, run_id


def publish_ads(options: PublishOptions) -> dict:
    started = time.time()
    decision, gate_run_id = _gate_decision(options)
    data_root = Path(options.data_root or default_data_root())
    store = DataStore(data_root)
    ads = store.raw("ads_order_daily")
    ads_pay = store.raw("ads_payment_daily")
    dws = store.raw("dws_seller_daily")
    dwd = store.raw("dwd_order_wide")
    dts = sorted(set(ads.column("dt").to_pylist()))
    target_dt = options.dt or (dts[-1] if dts else None)
    if not target_dt:
        raise ValueError(f"{data_root}/ads/ads_order_daily 没有任何分区")
    gmv_total = _sum_cents(ads, "gmv") / 100.0
    manifest = {
        "published_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "node": "T6",
        "stage": "ADS_PUBLISH",
        "data_source_tag": "SYNTHETIC_OLIST_SCHEMA",
        "data_root": str(data_root),
        "mode": options.mode,
        "drill": bool(options.drill),
        "dt": target_dt,
        "gate_decision": decision,
        "gate_run_id": gate_run_id,
        "tables": {
            "dwd_order_wide": {"rows": dwd.num_rows, "partitions": len(store.dts("dwd_order_wide"))},
            "dws_seller_daily": {"rows": dws.num_rows, "partitions": len(store.dts("dws_seller_daily"))},
            "ads_order_daily": {"rows": ads.num_rows, "partitions": len(dts), "gmv_total": round(gmv_total, 2)},
            "ads_payment_daily": {"rows": ads_pay.num_rows, "partitions": len(store.dts("ads_payment_daily"))},
        },
    }
    manifest_path = data_root / "_state" / "ads_publish_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = manifest_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_path, manifest_path)
    duration = round(time.time() - started, 2)

    pg_info: dict[str, Any] = {"enabled": bool(options.record_pg)}
    if options.record_pg:
        own_conn = None
        conn = options.pg_conn
        if conn is None:
            conn = pg_connect()
            own_conn = conn
        stage = options.primary_stage + ("_DRILL" if options.drill else "")
        etl_run_id = write_etl_run(conn, target_dt, stage, "SUCCESS", dwd.num_rows, duration)
        pg_info = {
            "table": "gov_etl_runs",
            "etl_run": {
                "run_id": etl_run_id, "dt": target_dt, "stage": stage, "status": "SUCCESS",
                "row_count": dwd.num_rows, "duration_sec": duration,
            },
        }
        if own_conn is not None:
            own_conn.close()

    result = {
        "published": True,
        "manifest_path": str(manifest_path),
        "manifest": manifest,
        "duration_sec": duration,
        "pg": pg_info,
    }
    print("[T6][ADS_PUBLISH] " + json.dumps({
        "published": True, "decision": decision, "gate_run_id": gate_run_id, "dt": target_dt,
        "manifest_path": str(manifest_path), "tables": manifest["tables"], "pg": pg_info, "duration_sec": duration,
    }, ensure_ascii=False, default=str))
    return result


def publish_options_from_runtime_vars(runtime_vars: dict) -> PublishOptions:
    rv = runtime_vars or {}
    record_pg = rv.get("record_pg", rv.get("record_etl_runs", True))
    if isinstance(record_pg, str):
        record_pg = record_pg.lower() not in ("0", "false", "no")
    drill = rv.get("drill", False)
    if isinstance(drill, str):
        drill = drill.lower() in ("1", "true", "yes")
    return PublishOptions(
        data_root=str(rv.get("data_root") or default_data_root()),
        dt=rv.get("dt"),
        mode=str(rv.get("mode", "full")),
        drill=bool(drill),
        run_id=rv.get("run_id"),
        gate_decision=rv.get("gate_decision"),
        gate_stats_file=rv.get("stats_file") or rv.get("gate_stats_file"),
        record_pg=bool(record_pg),
        primary_stage=str(rv.get("publish_stage", "DWD_TO_ADS")),
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="T6 ADS 发布（需门禁 PASS/WARN 放行）")
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--dt", default=None)
    parser.add_argument("--mode", default="full")
    parser.add_argument("--drill", action="store_true")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--gate-stats-file", required=True, help="质量门禁统计 JSON 路径")
    parser.add_argument("--no-pg", action="store_true")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        options = PublishOptions(
            data_root=args.data_root or default_data_root(), dt=args.dt, mode=args.mode, drill=args.drill,
            run_id=args.run_id, gate_stats_file=args.gate_stats_file, record_pg=not args.no_pg,
        )
        publish_ads(options)
        return 0
    except AdsPublishBlockedError as exc:
        print(f"[T6][ADS_PUBLISH][BLOCKED] {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"[T6][ADS_PUBLISH][ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())