"""T6 Mage Data Loader：质量门禁评估 block（下游 ADS 发布的闸门）。

runtime-vars（`mage run mage_project dq_gate_ads_publish --runtime-vars '<json>'`）：
  mode (full|dt), dt, data_root, rules_file, stats_file, record_pg, drill, run_id, source_provider
行为：
  - 调用 etl.quality.quality_gate.run_quality_gate 执行六维规则并落库 gov_quality_results / gov_etl_runs；
  - decision == BLOCK（逻辑退出码 2）时抛出 QualityGateBlockedError，使本 block 失败，
    Mage 不会调度下游 publish_ads_tables block（下游 ADS 发布被实际阻断且不执行）；
  - decision == PASS/WARN 时返回摘要，下游放行。
"""
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def evaluate_quality_gate(*args, **kwargs):
    import json
    import os
    import sys

    project_root = os.getenv("ODS_PROJECT_ROOT", "/home/src")
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    from etl.quality.quality_gate import (
        QualityGateBlockedError, options_from_runtime_vars, run_quality_gate,
    )

    options = options_from_runtime_vars(kwargs)
    stats = run_quality_gate(options)
    summary = {
        "run_id": stats["run_id"],
        "mode": stats["mode"],
        "dt": stats["dt"],
        "data_root": stats["data_root"],
        "decision": stats["decision"],
        "exit_code": stats["exit_code"],
        "stats_file": stats.get("stats_file"),
        "evaluated_rules": stats["summary"]["evaluated_rules"],
        "passed": stats["summary"]["passed"],
        "warn_failed_rule_ids": stats["summary"]["failed_warn_rule_ids"],
        "block_failed_rule_ids": stats["summary"]["failed_block_rule_ids"],
        "health_score": stats["summary"]["health_score"],
        "pg": stats["pg"],
    }
    print("[T6][MAGE][evaluate_quality_gate] " + json.dumps(summary, ensure_ascii=False, default=str))
    if stats["decision"] == "BLOCK":
        raise QualityGateBlockedError(
            "质量门禁 BLOCK（exit_code=2, run_id=%s, failed_block_rules=%s）：阻断下游 ADS 发布 block"
            % (stats["run_id"], ",".join(stats["summary"]["failed_block_rule_ids"])),
            summary,
        )
    return summary