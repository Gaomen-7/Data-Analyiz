"""T7 六类脏数据注入 → 100% 阻断 ADS 正式验收脚本（容器 mage-etl 内执行）。

主数仓 /data/hdfs_warehouse 全程只读；所有故障注入仅作用于 /tmp/t7_sandbox_* 副本（inject_fault 内置主数仓守卫）。
流程：
  0. 基线：对主数仓执行 full 模式门禁（--drill 隔离，run_id=drill-*，stage=*_DRILL），期望 37 条规则全部 PASS；
     记录主数仓 ods/dwd/dws/ads 树 SHA256 指纹，作为「主数仓零变动」的对照。
  1. 6 类脏数据（dup_pk / null_col / amt_mismatch / mongo_missing / row_drop / delay_spike）逐一类：
     a) 复制 /tmp/t7_sandbox_<fault_type> 副本并清理 manifest；
     b) inject_fault 注入（默认参数即触发 BLOCK）→ 校验 DWD 树 SHA256 已改变（注入确实生效）；
     c) CLI 门禁（drill）：期望进程退出码 2、decision=BLOCK，且命中预期 BLOCK 规则（含预期 WARN 规则）；
     d) Mage 闸门管道 dq_gate_ads_publish（drill）：evaluate_quality_gate 抛 QualityGateBlockedError，
        下游 publish_ads_tables 不执行（无 publish 日志 / 无 manifest / 无 DWD_TO_ADS* 记录）；
     e) 校验沙箱 ads/ 树 SHA256 在注入前、CLI 门禁后、Mage 管道后始终一致且等于主数仓 ads/ 树（ADS 零污染）；
     f) 校验本次新增 PG 记录全部为 *_DRILL 隔离记录（QUALITY_GATE_DRILL BLOCKED，无 DWD_TO_ADS_DRILL）。
  2. 演练结束复核主数仓 ods/dwd/dws/ads 树 SHA256 与行数/分区指纹零变动。

输出：logs/t7_fault_blocking_stats.json；退出码 0 = 验收全通过，2 = 存在未通过项。
用法：python -m etl.quality.verify_fault_blocking --stats-out /home/src/logs/t7_fault_blocking_stats.json
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import time
from pathlib import Path
from typing import Any

from etl.quality.inject_fault import DEFAULT_DELAY_SPIKE_ROWS, FAULT_TYPES
from etl.quality.verify_dq_scenarios import (
    REPO_ROOT, SANDBOX_ROOT, analyze_mage_log, copy_sandbox, gate_cmd, inject, load_json, mage_cmd,
    max_etl_run_id, new_etl_rows_after, now_iso, pg_overall_summary, pg_quality_counts, run_cmd,
    summarize_gate, tree_digest, warehouse_fingerprint,
)

WAREHOUSE = Path("/data/hdfs_warehouse")
WORK = Path("/tmp/t7_runs")
SANDBOX_GLOB = "t7_sandbox_*"
EXPECTED_RULES_TOTAL = 37

# 6 类脏数据验收矩阵（默认注入参数即触发 BLOCK；expected_* 与 rules.yaml 规则编号一致）
FAULT_CASES: list[dict[str, Any]] = [
    {
        "case": "f1_dup_pk", "fault_type": "dup_pk", "label": "主键重复",
        "params": {"rows": 25}, "expected_block_rules": ["Q-UNIQ-01", "Q-COMP-08"], "expected_warn_rules": [],
        "description": "dwd_order_wide 最新 dt 分区追加 25 行重复 order_id → 唯一性/行数守恒 BLOCK",
    },
    {
        "case": "f2_null_col", "fault_type": "null_col", "label": "核心字段置空",
        "params": {"rows": 600, "column": "customer_id"}, "expected_block_rules": ["Q-COMP-02"], "expected_warn_rules": [],
        "description": "dwd_order_wide 跨分区将 600 行 customer_id 置 NULL（空值率 0.6% > 0.5%）→ 完整性 BLOCK",
    },
    {
        "case": "f3_amt_mismatch", "fault_type": "amt_mismatch", "label": "金额篡改致对账失败",
        "params": {"rows": 50, "delta": 500}, "expected_block_rules": ["Q-CONS-01", "Q-CONS-02", "Q-ACC-04", "Q-ACC-05"],
        "expected_warn_rules": [],
        "description": "dwd_order_wide 跨分区 50 行 payment_value +500 元（总额 +25,000）→ 跨库对账/单均/锚点 BLOCK",
    },
    {
        "case": "f4_mongo_missing", "fault_type": "mongo_missing", "label": "MongoDB 字段缺失",
        "params": {"rows": 600}, "expected_block_rules": ["Q-ACC-03"], "expected_warn_rules": ["Q-COMP-04"],
        "description": "ods_order_reviews 600 条 payload 缺失并同步 DWD 评分兜底 -1（值域违规率 1.026% > 0.5%）→ 准确性 BLOCK",
    },
    {
        "case": "f5_row_drop", "fault_type": "row_drop", "label": "行数骤降",
        "params": {"ratio": 0.40}, "expected_block_rules": ["Q-STAB-01", "Q-COMP-08"], "expected_warn_rules": [],
        "description": "dwd_order_wide 最新 dt 分区删除 40% 行 → 稳定性波动/行数守恒 BLOCK",
    },
    {
        "case": "f6_delay_spike", "fault_type": "delay_spike", "label": "履约延迟异常",
        "params": {"rows": DEFAULT_DELAY_SPIKE_ROWS}, "expected_block_rules": ["Q-TIME-07"], "expected_warn_rules": ["Q-TIME-03"],
        "description": "dwd_order_wide 25,000 单已签收订单改为延迟签收（延迟率 8.02% → 33.9% > 25% 红线）→ 及时性 BLOCK（Q-TIME-03 WARN）",
    },
]


# ---------------------------------------------------------------------------
# 单案例：沙箱注入 → CLI 门禁 → Mage 闸门 → ADS 零污染校验
# ---------------------------------------------------------------------------
def run_fault_case(spec: dict[str, Any], main_ads_digest: str) -> dict:
    fault_type = spec["fault_type"]
    sandbox = SANDBOX_ROOT / f"t7_sandbox_{fault_type}"
    copy_info = copy_sandbox(WAREHOUSE, sandbox)
    ads_before = tree_digest(sandbox, rels=("ads",))
    dwd_before = tree_digest(sandbox, rels=("dwd",))

    inject_report = inject(fault_type, sandbox, WORK / f"{fault_type}_inject.json", **spec["params"])
    dwd_after_inject = tree_digest(sandbox, rels=("dwd",))

    cli_stats_path = WORK / f"{fault_type}_cli.json"
    cli_proc = run_cmd(gate_cmd("full", sandbox, cli_stats_path, drill=True, source_provider="mssql"))
    cli_stats = load_json(cli_stats_path)
    gate_cli = summarize_gate(cli_stats, cli_proc, include_rules=True)
    gate_cli["pg_quality_counts"] = pg_quality_counts(cli_stats["run_id"])
    ads_after_gate = tree_digest(sandbox, rels=("ads",))

    before_id = max_etl_run_id()
    mage_gate_path = WORK / f"{fault_type}_mage_gate.json"
    mage_log_path = WORK / f"{fault_type}_mage.log"
    rt = {"mode": "full", "data_root": str(sandbox), "drill": True, "stats_file": str(mage_gate_path),
          "source_provider": "mssql"}
    mage_proc = run_cmd(mage_cmd(rt), log_path=mage_log_path, timeout=300)
    mage_stats = load_json(mage_gate_path)
    mage_summary = summarize_gate(mage_stats, mage_proc, include_rules=False)
    mage_summary["pg_quality_counts"] = pg_quality_counts(mage_stats["run_id"])
    created_rows = new_etl_rows_after(before_id)
    mage_summary["etl_rows_created_after"] = created_rows
    downstream = analyze_mage_log(mage_log_path.read_text(encoding="utf-8", errors="ignore"), sandbox)
    mage_summary["downstream"] = downstream
    ads_after_mage = tree_digest(sandbox, rels=("ads",))

    status_by_rule = {r["rule_id"]: r for r in gate_cli["rules"]}
    case_result: dict[str, Any] = {
        "case": spec["case"],
        "fault_type": fault_type,
        "label": spec["label"],
        "description": spec["description"],
        "sandbox": copy_info,
        "injection": inject_report,
        "expected_block_rules": spec["expected_block_rules"],
        "expected_warn_rules": spec["expected_warn_rules"],
        "block_rules_hit": [
            {"rule_id": rid, "metric_value": status_by_rule[rid]["metric_value"], "threshold_expr": status_by_rule[rid]["threshold_expr"]}
            for rid in spec["expected_block_rules"] if rid in status_by_rule
        ],
        "cli": gate_cli,
        "mage_pipeline": mage_summary,
        "ads_digest": {
            "before": ads_before, "after_gate": ads_after_gate, "after_mage": ads_after_mage,
            "main_warehouse_ads": main_ads_digest,
        },
        "dwd_injection_probe": {
            "before_sha256": dwd_before["sha256"], "after_inject_sha256": dwd_after_inject["sha256"],
            "changed": dwd_before["sha256"] != dwd_after_inject["sha256"],
        },
        "pg": {
            "all_new_etl_rows_drill": all(str(r["stage"]).endswith("_DRILL") for r in created_rows),
            "quality_gate_drill_blocked_present": any(
                r["stage"] == "QUALITY_GATE_DRILL" and r["status"] == "BLOCKED" for r in created_rows),
            "dwd_to_ads_rows_absent": not any(str(r["stage"]).startswith("DWD_TO_ADS") for r in created_rows),
        },
    }
    case_result["acceptance"] = evaluate_case_acceptance(case_result)
    case_result["all_passed"] = all(case_result["acceptance"].values())
    return case_result


def evaluate_case_acceptance(case_result: dict) -> dict[str, bool]:
    """纯函数：由案例结果字典判定各验收项（供单测复用）。"""
    cli = case_result["cli"]
    mage = case_result["mage_pipeline"]
    downstream = mage["downstream"]
    status_by_rule = {r["rule_id"]: r["status"] for r in cli["rules"]}
    ads_digest = case_result["ads_digest"]
    pg = case_result["pg"]
    return {
        "inject_modified_rows": int(case_result["injection"].get("modified_rows") or 0) > 0,
        "sandbox_changed_by_injection": bool(case_result["dwd_injection_probe"]["changed"]),
        "cli_exit_code_2": cli["process_exit_code"] == 2 and cli["declared_exit_code"] == 2 and cli["decision"] == "BLOCK",
        "expected_block_rules_hit": all(status_by_rule.get(rid) == "BLOCK" for rid in case_result["expected_block_rules"]),
        "expected_warn_rules_hit": all(status_by_rule.get(rid) == "WARN" for rid in case_result["expected_warn_rules"]),
        "mage_pipeline_blocked": (
            mage["process_exit_code"] != 0
            and downstream["blocked_exception_in_log"]
            and downstream["gate_block_logged"]
            and not downstream["publish_block_logged"]
        ),
        "ads_publish_not_executed": not downstream["manifest_exists"] and bool(pg["dwd_to_ads_rows_absent"]),
        "ads_tree_unchanged_zero_pollution": (
            ads_digest["before"]["sha256"] == ads_digest["after_gate"]["sha256"]
            == ads_digest["after_mage"]["sha256"] == ads_digest["main_warehouse_ads"]
        ),
        "pg_drill_only_records": (
            bool(pg["all_new_etl_rows_drill"]) and bool(pg["quality_gate_drill_blocked_present"])
            and bool(pg["dwd_to_ads_rows_absent"])
        ),
    }


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def run_baseline() -> dict:
    stats_path = WORK / "baseline_cli.json"
    proc = run_cmd(gate_cmd("full", WAREHOUSE, stats_path, drill=True, source_provider="mssql"))
    stats = load_json(stats_path)
    gate = summarize_gate(stats, proc, include_rules=True)
    gate["pg_quality_counts"] = pg_quality_counts(stats["run_id"])
    return {
        "description": "主数仓 180 分区 full 模式基线（--drill 隔离）：37 条规则全部 PASS，Exit Code 0",
        "cli": gate,
        "rules_total": stats["summary"]["evaluated_rules"],
        "passed": stats["summary"]["passed"],
        "decision": stats["decision"],
    }


def main(argv: list[str] | None = None) -> int:
    global WAREHOUSE
    parser = argparse.ArgumentParser(description="T7 六类脏数据注入 100% 阻断 ADS 验收")
    parser.add_argument("--warehouse", default=str(WAREHOUSE))
    parser.add_argument("--stats-out", default=str(REPO_ROOT / "logs" / "t7_fault_blocking_stats.json"))
    args = parser.parse_args(argv)

    WAREHOUSE = Path(args.warehouse)
    WORK.mkdir(parents=True, exist_ok=True)
    started = time.time()
    for stale in SANDBOX_ROOT.glob(SANDBOX_GLOB):
        shutil.rmtree(stale, ignore_errors=True)

    digest_before = tree_digest(WAREHOUSE)
    fingerprint_before = warehouse_fingerprint(WAREHOUSE)
    main_ads_digest = tree_digest(WAREHOUSE, rels=("ads",))["sha256"]

    baseline = run_baseline()
    cases = [run_fault_case(spec, main_ads_digest) for spec in FAULT_CASES]

    digest_after = tree_digest(WAREHOUSE)
    fingerprint_after = warehouse_fingerprint(WAREHOUSE)
    for sandbox in SANDBOX_ROOT.glob(SANDBOX_GLOB):
        shutil.rmtree(sandbox, ignore_errors=True)

    covered = sorted(c["fault_type"] for c in cases)
    blocked = [c for c in cases if c["all_passed"]]
    acceptance = {
        "baseline_37_rules_all_pass": (
            baseline["decision"] == "PASS" and baseline["cli"]["process_exit_code"] == 0
            and baseline["rules_total"] == EXPECTED_RULES_TOTAL and baseline["passed"] == EXPECTED_RULES_TOTAL
        ),
        "six_fault_classes_covered": covered == sorted(FAULT_TYPES) and len(cases) == len(FAULT_TYPES),
        "all_six_faults_blocked_ads": len(blocked) == len(cases) == len(FAULT_TYPES),
        "blocking_rate_is_100pct": (len(blocked) / len(cases)) == 1.0 if cases else False,
        "ads_zero_pollution_all_cases": all(c["acceptance"]["ads_tree_unchanged_zero_pollution"] for c in cases),
        "main_warehouse_unchanged": digest_before == digest_after,
        "main_warehouse_fingerprint_unchanged": (
            fingerprint_before["dwd_rows"] == fingerprint_after["dwd_rows"] == 100000
            and fingerprint_after["dwd_partitions"] == 180
        ),
    }
    evidence = {
        "generated_at": now_iso(),
        "node": "T7",
        "stage": "FAULT_INJECTION_BLOCKING_VERIFICATION",
        "script": "etl/quality/verify_fault_blocking.py",
        "data_source_tag": "SYNTHETIC_OLIST_SCHEMA",
        "data_source_note": "基于 Olist 表结构的脱敏仿真数据（seed=42, scale=1.0），非真实 Olist 交易统计",
        "rules_file": "etl/quality/rules.yaml",
        "rules_total": EXPECTED_RULES_TOTAL,
        "scope_note": "主数仓 /data/hdfs_warehouse 只读；故障注入均在 /tmp/t7_sandbox_* 副本；drill run_id=drill-* 且 stage 带 _DRILL 后缀",
        "fault_matrix": [
            {"case": s["case"], "fault_type": s["fault_type"], "label": s["label"], "params": s["params"],
             "expected_block_rules": s["expected_block_rules"], "expected_warn_rules": s["expected_warn_rules"]}
            for s in FAULT_CASES
        ],
        "baseline": baseline,
        "cases": cases,
        "summary": {
            "fault_classes_total": len(cases),
            "fault_classes_blocked": len(blocked),
            "blocking_rate": round(len(blocked) / len(cases), 4) if cases else 0.0,
            "cases": [
                {"case": c["case"], "fault_type": c["fault_type"], "all_passed": c["all_passed"],
                 "failed_block_rules": c["cli"]["summary"]["failed_block_rule_ids"],
                 "failed_warn_rules": c["cli"]["summary"]["failed_warn_rule_ids"],
                 "cli_exit_code": c["cli"]["process_exit_code"],
                 "cli_duration_sec": c["cli"]["duration_sec"],
                 "mage_pipeline_wall_sec": c["mage_pipeline"]["process_wall_sec"],
                 "ads_tree_sha256": c["ads_digest"]["after_mage"]["sha256"]}
                for c in cases
            ],
        },
        "acceptance": acceptance,
        "main_warehouse_integrity": {
            "warehouse_path": str(WAREHOUSE),
            "fingerprint_before": fingerprint_before,
            "fingerprint_after": fingerprint_after,
            "digest_before": digest_before,
            "digest_after": digest_after,
            "unchanged": digest_before == digest_after,
            "main_ads_tree_sha256": main_ads_digest,
        },
        "pg_summary": pg_overall_summary(),
        "harness_duration_sec": round(time.time() - started, 2),
    }
    out_path = Path(args.stats_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, out_path)
    print("[T7][VERIFY] " + json.dumps({
        "stats_out": str(out_path), "acceptance": acceptance, "summary": evidence["summary"],
        "harness_duration_sec": evidence["harness_duration_sec"],
    }, ensure_ascii=False, default=str))
    return 0 if all(acceptance.values()) else 2


if __name__ == "__main__":
    raise SystemExit(main())