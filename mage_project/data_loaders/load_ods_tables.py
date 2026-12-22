"""T3 Mage Data Loader：多源异构源库 → ODS Parquet（/data/hdfs_warehouse/ods/<table>/dt=<dt>/）。

支持 runtime-vars（`mage run mage_project multi_source_ods_loader --runtime-vars '<json>'`）：
  mode        : full（默认）| incremental（按水位线续抽）| dt（单分区重跑/回补）
  dt          : mode=dt 必填，如 "2026-12-01"
  start_dt / end_dt : full / incremental 的范围裁剪（可选）
  snapshot_dt : 维表快照分区日（默认取窗口最大 dt 或 mode=dt 的 dt）
  tables      : 逗号分隔表名子集（可选；mode=dt 缺省仅 4 张事实表）
  include_dims: mode=dt 时是否同时刷新 5 张维表快照（默认 false）
  batch_size  : 游标分批大小（默认 2000，Mongo 建议 2000~5000）
"""
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def load_ods_tables(*args, **kwargs):
    import json
    import os
    import sys

    project_root = os.getenv("ODS_PROJECT_ROOT", "/home/src")
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    from etl.ingestion.ods_ingest import options_from_runtime_vars, run_ingest

    options = options_from_runtime_vars(kwargs)
    stats = run_ingest(options)

    summary = {
        "mode": stats["mode"],
        "scope": stats["scope"],
        "tables": stats["reconciliation"]["summary"],
        "all_match": stats["reconciliation"]["all_match"],
        "boundary_checks": stats["boundary_checks"],
        "durations_sec": stats["durations_sec"],
        "schema_drift_ods": stats["schema_drift_ods"],
        "stats_written": options.stats_file,
    }
    print("[T3][ODS] " + json.dumps(summary, ensure_ascii=False))
    return stats