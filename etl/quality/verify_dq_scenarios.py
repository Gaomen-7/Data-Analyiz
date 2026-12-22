"""T6 三场景端到端验收脚本（容器 mage-etl 内执行，真实数据只读；故障注入仅作用于 /tmp 沙箱副本）。

场景 A（真实基线 PASS）：对真实 /data/hdfs_warehouse（180 分区）执行 CLI 门禁（退出码 0）+ Mage 闸门管道
                         （evaluate_quality_gate 放行 → publish_ads_tables 执行 ADS 发布）；PG 写正式质量结果。
场景 B（受控高危故障 BLOCK）：在 /tmp 沙箱副本分别注入 amt_mismatch / dup_pk / mongo_missing 三类故障，
                         CLI 门禁退出码 2、decision=BLOCK、PG 记录 BLOCK 明细；经 Mage 闸门管道复跑，
                         evaluate_quality_gate 抛 QualityGateBlockedError 失败，下游 publish_ads_tables 未执行
                         （无 publish 日志、无 manifest、无 DWD_TO_ADS_DRILL 记录）。
场景 C（受控轻度异常 WARN）：在 /tmp 沙箱副本注入 delay_spike（仅触发 Q-TIME-03 WARN），
                         CLI 门禁退出码 0、decision=WARN、PG 记录 WARN；经 Mage 闸门管道复跑放行，下游 ADS 发布执行。

输出：logs/t6_dq_stats.json（三场景规则明细、退出码、PG 落库统计、下游阻断证据、主数仓完整性指纹）。
用法：python -m etl.quality.verify_dq_scenarios --stats-out /home/src/logs/t6_dq_stats.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import pyarrow.parquet as pq
import psycopg2

REPO_ROOT = Path(__file__).resolve().parents[2]
WAREHOUSE = Path("/data/hdfs_warehouse")
WORK = Path("/tmp/t6_runs")
SANDBOX_ROOT = Path("/tmp")
FINAL_STAGES = ("INGEST", "ODS_TO_DWD", "QUALITY_GATE", "DWD_TO_ADS")
DRILL_STAGES = ("QUALITY_GATE_DRILL", "DWD_TO_ADS_DRILL")


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------
def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def pg_connect():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"), port=int(os.getenv("PG_PORT", "5432")),
        user=os.getenv("PG_USER", "dataops"), password=os.getenv("PG_PASSWORD", ""),
        dbname=os.getenv("PG_DB", "bigdata_gov"), connect_timeout=10,
    )


def pg_fetch(sql: str, params: tuple = ()) -> list[dict]:
    conn = pg_connect()
    try:
        with conn.cursor() as cur:
            if params:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def max_etl_run_id() -> int:
    rows = pg_fetch("SELECT COALESCE(MAX(run_id), 0) AS m FROM gov_etl_runs")
    return int(rows[0]["m"])


def new_etl_rows_after(run_id: int) -> list[dict]:
    rows = pg_fetch(
        "SELECT run_id, dt, stage, status, row_count, duration_sec, created_at "
        "FROM gov_etl_runs WHERE run_id > %s ORDER BY run_id", (run_id,),
    )
    return [{k: (float(v) if hasattr(v, "as_tuple") else v) for k, v in r.items()} for r in rows]


def pg_quality_counts(run_id: str) -> dict:
    rows = pg_fetch(
        "SELECT status, COUNT(*) AS cnt FROM gov_quality_results WHERE run_id = %s GROUP BY status ORDER BY status",
        (run_id,),
    )
    counts = {r["status"]: int(r["cnt"]) for r in rows}
    total = pg_fetch("SELECT COUNT(*) AS c FROM gov_quality_results WHERE run_id = %s", (run_id,))[0]["c"]
    return {"run_id": run_id, "rows_total": int(total), "by_status": counts}


def run_cmd(cmd: list[str], log_path: Optional[Path] = None, timeout: int = 300) -> dict:
    started = time.time()
    proc = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=timeout)
    duration = round(time.time() - started, 2)
    if log_path:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text((proc.stdout or "") + (("\n[STDERR]\n" + proc.stderr) if proc.stderr else ""), encoding="utf-8")
    return {
        "command": " ".join(cmd), "exit_code": proc.returncode, "duration_sec": duration,
        "stdout_tail": (proc.stdout or "")[-1500:], "stderr_tail": (proc.stderr or "")[-1500:],
        "stdout": proc.stdout or "", "stderr": proc.stderr or "",
    }


def gate_cmd(mode: str, data_root: Path, stats_file: Path, drill: bool, source_provider: str = "mssql") -> list[str]:
    cmd = [
        "python", "-m", "etl.quality.quality_gate", "--mode", mode,
        "--data-root", str(data_root), "--stats-file", str(stats_file),
        "--source-provider", source_provider,
    ]
    if drill:
        cmd.append("--drill")
    return cmd


def mage_cmd(runtime_vars: dict) -> list[str]:
    return ["mage", "run", "mage_project", "dq_gate_ads_publish", "--runtime-vars", json.dumps(runtime_vars)]


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def compact_rules(rules: list[dict]) -> list[dict]:
    keys = ("rule_id", "dimension", "target_table", "check", "metric_value", "threshold_expr",
            "severity", "passed", "status", "duration_ms", "extension", "detail")
    return [{k: r.get(k) for k in keys} for r in rules]


def summarize_gate(stats: dict, proc: dict, include_rules: bool = True) -> dict:
    summary = stats["summary"]
    out = {
        "command": proc["command"],
        "process_exit_code": proc["exit_code"],
        "declared_exit_code": stats["exit_code"],
        "decision": stats["decision"],
        "run_id": stats["run_id"],
        "mode": stats["mode"],
        "dt": stats["dt"],
        "data_root": stats["data_root"],
        "drill": stats["drill"],
        "source_provider_used": stats.get("source_provider_used"),
        "duration_sec": stats["duration_sec"],
        "process_wall_sec": proc["duration_sec"],
        "summary": summary,
        "pg": stats["pg"],
    }
    if include_rules:
        out["rules"] = compact_rules(stats["rules"])
    return out


def copy_sandbox(src: Path, dst: Path) -> dict:
    if dst.exists():
        shutil.rmtree(dst)
    started = time.time()
    subprocess.run(["cp", "-r", str(src), str(dst)], check=True)
    manifest = dst / "_state" / "ads_publish_manifest.json"
    removed = False
    if manifest.exists():
        manifest.unlink()
        removed = True
    return {"sandbox_path": str(dst), "copied_from": str(src), "copy_seconds": round(time.time() - started, 2),
            "preexisting_manifest_removed": removed}


def inject(fault_type: str, sandbox: Path, report_path: Path, **params) -> dict:
    cmd = ["python", "-m", "etl.quality.inject_fault", "--fault-type", fault_type, "--data-root", str(sandbox),
           "--report", str(report_path)]
    for key, value in params.items():
        if value is not None:
            cmd += [f"--{key.replace('_', '-')}", str(value)]
    proc = run_cmd(cmd)
    if proc["exit_code"] != 0:
        raise RuntimeError(f"inject_fault {fault_type} 失败 rc={proc['exit_code']}: {proc['stderr_tail']}")
    return load_json(report_path)


def analyze_mage_log(log_text: str, sandbox: Path) -> dict:
    manifest = sandbox / "_state" / "ads_publish_manifest.json"
    tail_lines = [line for line in log_text.splitlines() if line.strip()][-12:]
    return {
        "gate_block_logged": "[T6][MAGE][evaluate_quality_gate]" in log_text,
        "publish_block_logged": "[T6][MAGE][publish_ads_tables]" in log_text,
        "blocked_exception_in_log": "QualityGateBlockedError" in log_text,
        "manifest_path": str(manifest),
        "manifest_exists": manifest.exists(),
        "manifest": load_json(manifest) if manifest.exists() else None,
        "log_tail": tail_lines,
    }


def tree_digest(root: Path, rels: tuple[str, ...] = ("ods", "dwd", "dws", "ads")) -> dict:
    digest = hashlib.sha256()
    files = 0
    total_bytes = 0
    for rel in rels:
        base = root / rel
        if not base.exists():
            continue
        paths = sorted(p for p in base.glob("**/*.parquet") if p.is_file())
        for path in paths:
            files += 1
            data = path.read_bytes()
            total_bytes += len(data)
            digest.update(str(path.relative_to(root)).encode("utf-8"))
            digest.update(hashlib.sha256(data).digest())
    return {"files_hashed": files, "total_bytes": total_bytes, "sha256": digest.hexdigest()}


def warehouse_fingerprint(root: Path) -> dict:
    dwd_dir = root / "dwd" / "dwd_order_wide"
    dts = sorted(p.name[3:] for p in dwd_dir.glob("dt=*") if p.is_dir())
    rows = sum(pq.ParquetFile(f).metadata.num_rows for f in dwd_dir.glob("dt=*/*.parquet"))
    ads_dir = root / "ads" / "ads_order_daily"
    ads_dts = sorted(p.name[3:] for p in ads_dir.glob("dt=*") if p.is_dir())
    return {
        "dwd_partitions": len(dts), "dwd_min_dt": dts[0] if dts else None, "dwd_max_dt": dts[-1] if dts else None,
        "dwd_rows": int(rows), "ads_order_daily_partitions": len(ads_dts),
    }


# ---------------------------------------------------------------------------
# 场景执行
# ---------------------------------------------------------------------------
def run_scenario_a(stats_out: Path) -> dict:
    """真实基线：CLI 门禁 exit 0 + Mage 闸门管道放行并执行下游 ADS 发布（正式 PG 记录，非 drill）。"""
    a_cli_stats = WORK / "scenario_a_cli.json"
    proc = run_cmd(gate_cmd("full", WAREHOUSE, a_cli_stats, drill=False, source_provider="mssql"))
    stats = load_json(a_cli_stats)
    gate_cli = summarize_gate(stats, proc, include_rules=True)
    gate_cli["pg_quality_counts"] = pg_quality_counts(stats["run_id"])
    etl_ids = [r["run_id"] for r in pg_fetch(
        "SELECT run_id FROM gov_etl_runs WHERE stage='QUALITY_GATE' AND status='SUCCESS' ORDER BY run_id DESC LIMIT 1")]
    gate_cli["etl_run_rows"] = pg_fetch(
        "SELECT run_id, dt, stage, status, row_count, duration_sec FROM gov_etl_runs "
        "WHERE stage='QUALITY_GATE' ORDER BY run_id DESC LIMIT 1") if etl_ids else []

    before_id = max_etl_run_id()
    a_gate_stats = WORK / "scenario_a_mage_gate.json"
    a_log = WORK / "scenario_a_mage.log"
    rt = {"mode": "full", "data_root": str(WAREHOUSE), "stats_file": str(a_gate_stats), "source_provider": "mssql"}
    mage_proc = run_cmd(mage_cmd(rt), log_path=a_log, timeout=300)
    mage_stats = load_json(a_gate_stats)
    mage_summary = summarize_gate(mage_stats, mage_proc, include_rules=False)
    mage_summary["pg_quality_counts"] = pg_quality_counts(mage_stats["run_id"])
    mage_summary["etl_rows_created_after"] = new_etl_rows_after(before_id)
    mage_summary["downstream"] = analyze_mage_log(a_log.read_text(encoding="utf-8", errors="ignore"), WAREHOUSE)
    mage_summary["downstream_released"] = bool(
        mage_proc["exit_code"] == 0 and mage_summary["downstream"]["publish_block_logged"]
        and mage_summary["downstream"]["manifest_exists"]
        and any(r["stage"] == "DWD_TO_ADS" and r["status"] == "SUCCESS" for r in mage_summary["etl_rows_created_after"])
    )
    return {
        "scenario": "A_BASELINE_PASS",
        "description": "真实 warehouse_hdfs（180 分区）全量质量门禁：当前规则清单全部 PASS，CLI 退出码 0；Mage 闸门管道放行下游 ADS 发布",
        "data_root": str(WAREHOUSE),
        "is_drill": False,
        "cli": gate_cli,
        "mage_pipeline": mage_summary,
    }


def run_block_case(name: str, fault_type: str, inject_params: dict) -> dict:
    sandbox = SANDBOX_ROOT / f"t6_sandbox_{name}"
    copy_info = copy_sandbox(WAREHOUSE, sandbox)
    inject_report = inject(fault_type, sandbox, WORK / f"{name}_inject.json", **inject_params)

    cli_stats_path = WORK / f"{name}_cli.json"
    cli_proc = run_cmd(gate_cmd("full", sandbox, cli_stats_path, drill=True, source_provider="mssql"))
    cli_stats = load_json(cli_stats_path)
    gate_cli = summarize_gate(cli_stats, cli_proc, include_rules=True)
    gate_cli["pg_quality_counts"] = pg_quality_counts(cli_stats["run_id"])
    before_id = max_etl_run_id()

    mage_gate_path = WORK / f"{name}_mage_gate.json"
    mage_log_path = WORK / f"{name}_mage.log"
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
    blocked = bool(
        cli_proc["exit_code"] == 2 and cli_stats["decision"] == "BLOCK"
        and mage_proc["exit_code"] != 0 and not downstream["publish_block_logged"]
        and not downstream["manifest_exists"]
        and not any(r["stage"] == "DWD_TO_ADS_DRILL" for r in created_rows)
        and downstream["blocked_exception_in_log"]
    )
    return {
        "case": name,
        "fault_type": fault_type,
        "description": f"沙箱副本注入 {fault_type} → 门禁 BLOCK（逻辑退出码 2）→ Mage 下游 ADS 发布 block 未执行",
        "sandbox": copy_info,
        "injection": inject_report,
        "cli": gate_cli,
        "mage_pipeline": mage_summary,
        "downstream_ads_blocked": blocked,
        "all_drill_rows_isolated": all(str(r["stage"]).endswith("_DRILL") for r in created_rows),
    }


def run_scenario_c() -> dict:
    sandbox = SANDBOX_ROOT / "t6_sandbox_warn"
    copy_info = copy_sandbox(WAREHOUSE, sandbox)
    inject_report = inject("delay_spike", sandbox, WORK / "warn_inject.json", rows=7000)

    cli_stats_path = WORK / "scenario_c_cli.json"
    cli_proc = run_cmd(gate_cmd("full", sandbox, cli_stats_path, drill=True, source_provider="mssql"))
    cli_stats = load_json(cli_stats_path)
    gate_cli = summarize_gate(cli_stats, cli_proc, include_rules=True)
    gate_cli["pg_quality_counts"] = pg_quality_counts(cli_stats["run_id"])
    before_id = max_etl_run_id()

    mage_gate_path = WORK / "scenario_c_mage_gate.json"
    mage_log_path = WORK / "scenario_c_mage.log"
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
    released = bool(
        cli_proc["exit_code"] == 0 and cli_stats["decision"] == "WARN"
        and mage_proc["exit_code"] == 0 and downstream["publish_block_logged"]
        and downstream["manifest_exists"]
        and any(r["stage"] == "DWD_TO_ADS_DRILL" and r["status"] == "SUCCESS" for r in created_rows)
    )
    mage_summary["downstream_released"] = released
    return {
        "scenario": "C_WARN_RELEASED",
        "description": "沙箱副本注入 delay_spike（仅 Q-TIME-03 延迟率超 15% → WARN）→ 门禁退出码 0 放行 → Mage 下游 ADS 发布执行",
        "sandbox": copy_info,
        "injection": inject_report,
        "cli": gate_cli,
        "mage_pipeline": mage_summary,
        "warn_released": released,
    }


def pg_overall_summary() -> dict:
    quality_rows = pg_fetch(
        "SELECT CASE WHEN run_id LIKE 'drill-%' THEN 'drill' ELSE 'prod' END AS kind, status, COUNT(*) AS cnt "
        "FROM gov_quality_results GROUP BY 1, 2 ORDER BY 1, 2"
    )
    quality_total = pg_fetch("SELECT COUNT(*) AS c FROM gov_quality_results")[0]["c"]
    etl_rows = pg_fetch(
        "SELECT stage, status, COUNT(*) AS cnt, MIN(run_id) AS min_id, MAX(run_id) AS max_id "
        "FROM gov_etl_runs WHERE stage IN ('QUALITY_GATE','DWD_TO_ADS','QUALITY_GATE_DRILL','DWD_TO_ADS_DRILL') "
        "GROUP BY stage, status ORDER BY stage, status"
    )
    return {
        "gov_quality_results_total_rows": int(quality_total),
        "gov_quality_results_by_kind_status": [
            {"kind": r["kind"], "status": r["status"], "rows": int(r["cnt"])} for r in quality_rows
        ],
        "gov_etl_runs_gate_and_publish": [
            {"stage": r["stage"], "status": r["status"], "rows": int(r["cnt"]), "min_run_id": int(r["min_id"]), "max_run_id": int(r["max_id"])}
            for r in etl_rows
        ],
    }


def main() -> int:
    global WAREHOUSE
    parser = argparse.ArgumentParser(description="T6 三场景端到端验收")
    parser.add_argument("--warehouse", default=str(WAREHOUSE))
    parser.add_argument("--stats-out", default=str(REPO_ROOT / "logs" / "t6_dq_stats.json"))
    parser.add_argument("--keep-work", action="store_true")
    args = parser.parse_args()

    WAREHOUSE = Path(args.warehouse)
    WORK.mkdir(parents=True, exist_ok=True)
    started = time.time()

    # 清理同脚本上次遗留的沙箱
    for stale in SANDBOX_ROOT.glob("t6_sandbox_*"):
        shutil.rmtree(stale, ignore_errors=True)

    # 主数仓只读完整性基线（A 之前）
    digest_before_a = tree_digest(WAREHOUSE)
    fingerprint_before = warehouse_fingerprint(WAREHOUSE)

    scenario_a = run_scenario_a(WORK)
    digest_after_a = tree_digest(WAREHOUSE)
    scenario_a["real_data_unchanged_by_gate"] = digest_before_a == digest_after_a

    # 主数仓在故障演练前的指纹（场景 A 发布后）
    digest_before_drills = digest_after_a

    block_cases = [
        run_block_case("b1_amt_mismatch", "amt_mismatch", {"rows": 50, "delta": 500}),
        run_block_case("b2_dup_pk", "dup_pk", {"rows": 25}),
        run_block_case("b3_mongo_missing", "mongo_missing", {"rows": 600}),
    ]
    scenario_c = run_scenario_c()

    digest_after_drills = tree_digest(WAREHOUSE)
    fingerprint_after = warehouse_fingerprint(WAREHOUSE)

    # 清理沙箱与临时证据目录（保留 /tmp/t6_runs 便于排查，可用 --keep-work 控制；默认清理沙箱副本）
    for sandbox in SANDBOX_ROOT.glob("t6_sandbox_*"):
        shutil.rmtree(sandbox, ignore_errors=True)

    catalog = []
    for rule in scenario_a["cli"]["rules"]:
        catalog.append({
            "rule_id": rule["rule_id"], "dimension": rule["dimension"], "target_table": rule["target_table"],
            "threshold_expr": rule["threshold_expr"], "severity": rule["severity"], "extension": rule["extension"],
            "baseline_metric_value": rule["metric_value"], "baseline_status": rule["status"],
        })

    evidence = {
        "generated_at": now_iso(),
        "node": "T6",
        "stage": "QUALITY_GATE_E2E_VERIFICATION",
        "script": "etl/quality/verify_dq_scenarios.py",
        "data_source_tag": "SYNTHETIC_OLIST_SCHEMA",
        "data_source_note": "基于 Olist 表结构的脱敏仿真数据（seed=42, scale=1.0），非真实 Olist 交易统计",
        "rules_file": "etl/quality/rules.yaml",
        "rule_catalog": {
            "total": len(catalog),
            "documented_baseline_rules": sum(1 for r in catalog if not r["extension"]),
            "extension_rules": sum(1 for r in catalog if r["extension"]),
            "by_dimension": scenario_a["cli"]["summary"]["dimension_distribution"],
            "by_severity": {"BLOCK": sum(1 for r in catalog if r["severity"] == "BLOCK"),
                            "WARN": sum(1 for r in catalog if r["severity"] == "WARN")},
            "rules": catalog,
        },
        "scenarios": {
            "scenario_a_baseline_pass": scenario_a,
            "scenario_b_blocked": {
                "description": "沙箱副本注入 3 类高危故障 → CLI 门禁全部 BLOCK 且退出码 2 → Mage 下游 ADS 发布 block 全部被阻断未执行",
                "cases": block_cases,
                "all_cli_exit_code_2": all(c["cli"]["process_exit_code"] == 2 for c in block_cases),
                "all_downstream_ads_blocked": all(c["downstream_ads_blocked"] for c in block_cases),
            },
            "scenario_c_warn_released": scenario_c,
        },
        "acceptance": {
            "scenario_a_pass_exit_0": scenario_a["cli"]["process_exit_code"] == 0
            and scenario_a["cli"]["decision"] == "PASS"
            and scenario_a["cli"]["summary"]["passed"] == scenario_a["cli"]["summary"]["evaluated_rules"]
            and scenario_a["mage_pipeline"]["downstream_released"],
            "scenario_b_block_exit_2_and_downstream_blocked": all(
                c["cli"]["process_exit_code"] == 2 and c["cli"]["decision"] == "BLOCK" and c["downstream_ads_blocked"]
                for c in block_cases
            ),
            "scenario_c_warn_exit_0_and_released": scenario_c["warn_released"],
            "main_warehouse_unchanged_by_drills": digest_before_drills == digest_after_drills,
            "main_warehouse_fingerprint_unchanged": fingerprint_before["dwd_rows"] == fingerprint_after["dwd_rows"] == 100000
            and fingerprint_after["dwd_partitions"] == 180,
        },
        "main_warehouse_integrity": {
            "warehouse_path": str(WAREHOUSE),
            "fingerprint_before": fingerprint_before,
            "fingerprint_after_drills": fingerprint_after,
            "digest_before_scenario_a": digest_before_a,
            "digest_after_scenario_a": digest_after_a,
            "digest_before_drills": digest_before_drills,
            "digest_after_drills": digest_after_drills,
            "unchanged_after_drills": digest_before_drills == digest_after_drills,
            "drill_isolation": "故障注入均在 /tmp/t6_sandbox_* 副本；drill 记录使用 run_id 前缀 drill- 与 stage 后缀 _DRILL",
        },
        "pg_summary": pg_overall_summary(),
        "harness_duration_sec": round(time.time() - started, 2),
    }
    out_path = Path(args.stats_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, out_path)
    print("[T6][VERIFY] " + json.dumps({
        "stats_out": str(out_path), "acceptance": evidence["acceptance"],
        "scenarios": {
            "A": {"exit": scenario_a["cli"]["process_exit_code"], "decision": scenario_a["cli"]["decision"],
                  "released": scenario_a["mage_pipeline"]["downstream_released"]},
            "B": [{"case": c["case"], "exit": c["cli"]["process_exit_code"], "decision": c["cli"]["decision"],
                   "failed_block": c["cli"]["summary"]["failed_block_rule_ids"], "blocked": c["downstream_ads_blocked"]}
                  for c in block_cases],
            "C": {"exit": scenario_c["cli"]["process_exit_code"], "decision": scenario_c["cli"]["decision"],
                  "failed_warn": scenario_c["cli"]["summary"]["failed_warn_rule_ids"], "released": scenario_c["warn_released"]},
        },
        "pg": evidence["pg_summary"], "duration_sec": evidence["harness_duration_sec"],
    }, ensure_ascii=False, default=str))
    if not args.keep_work:
        shutil.rmtree(WORK, ignore_errors=True)
    ok = all(evidence["acceptance"].values())
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())