"""T6 Mage Data Loader：下游 ADS 发布 block（仅在 evaluate_quality_gate 放行后被 Mage 调度）。

行为：
  - 复核门禁结论（上游摘要 / stats_file）：BLOCK 或缺失结论直接抛 AdsPublishBlockedError（防御式二次闸门）；
  - 写入 <data_root>/_state/ads_publish_manifest.json 并登记 gov_etl_runs(stage=DWD_TO_ADS/_DRILL, SUCCESS)。
"""
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def publish_ads_tables(*args, **kwargs):
    import json
    import os
    import sys

    project_root = os.getenv("ODS_PROJECT_ROOT", "/home/src")
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    from etl.quality.ads_publish import publish_ads, publish_options_from_runtime_vars

    options = publish_options_from_runtime_vars(kwargs)
    upstream = args[0] if args and isinstance(args[0], dict) else None
    if upstream:
        options.gate_decision = upstream.get("decision") or options.gate_decision
        options.run_id = options.run_id or upstream.get("run_id")
    result = publish_ads(options)
    summary = {
        "published": result["published"],
        "manifest_path": result["manifest_path"],
        "dt": result["manifest"]["dt"],
        "gate_decision": result["manifest"]["gate_decision"],
        "gate_run_id": result["manifest"]["gate_run_id"],
        "tables": result["manifest"]["tables"],
        "pg": result["pg"],
        "duration_sec": result["duration_sec"],
    }
    print("[T6][MAGE][publish_ads_tables] " + json.dumps(summary, ensure_ascii=False, default=str))
    return summary