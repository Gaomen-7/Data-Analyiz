"""T4 Mage Data Loader：ODS Parquet → DWD / DWS / ADS（PySpark local[2]，产物落 warehouse_hdfs/{dwd,dws,ads}/）。

上游块 `load_ods_tables`（T3）先完成 ODS 抽取/重跑；本块按同一组 runtime-vars 执行分层建模：
  mode   : full（默认，全部 dt 分区）| dt（dt 单日 或 start_dt + end_dt 窗口回补）
  dt / start_dt / end_dt : mode=dt 的目标分区
  stats_file : 统计证据输出（默认 /home/src/logs/t4_dwd_stats.json）
  record_etl_runs : 是否写 PG gov_etl_runs（默认 true，stage=ODS_TO_DWD）
  hive   : 是否注册 Hive 外部表（默认 true）
示例：
  mage run mage_project ods_to_dwd_builder --runtime-vars '{"mode":"full"}'
  mage run mage_project ods_to_dwd_builder --runtime-vars '{"mode":"dt","dt":"2026-12-01"}'
"""
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def build_dwd_tables(*args, **kwargs):
    import json
    import os
    import sys

    project_root = os.getenv("ODS_PROJECT_ROOT", "/home/src")
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    from etl.spark.spark_dwd_build import options_from_runtime_vars, run_build

    options = options_from_runtime_vars(kwargs)
    stats = run_build(options)

    summary = {
        "mode": stats["mode"],
        "scope": stats["scope"],
        "tables": stats["tables"],
        "row_conservation": {
            name: {
                k: v
                for k, v in block.items()
                if k in ("ods_orders_input", "valid", "quarantined", "conserved", "valid_pk_unique", "rows", "order_cnt_sum", "dwd_rows", "conserved")
            }
            for name, block in stats["row_conservation"].items()
        },
        "reconciliation": {
            "dwd_total_payment_value": stats["reconciliation"]["dwd_total_payment_value"],
            "dwd_total_item_amount": stats["reconciliation"]["dwd_total_item_amount"],
            "diff_vs_baseline": stats["reconciliation"]["diff_dwd_payments_vs_baseline"],
            "all_match": stats["reconciliation"]["all_match"],
            "rollup_consistent": stats["reconciliation"]["rollup_consistent"],
        },
        "hive_tables": stats.get("hive_tables", {}),
        "etl_runs": stats.get("etl_runs", {}),
        "durations_sec": stats.get("durations_sec", {}),
        "stats_written": stats["paths"]["stats_file"],
    }
    print("[T4][DWD] " + json.dumps(summary, ensure_ascii=False, default=str))
    return stats