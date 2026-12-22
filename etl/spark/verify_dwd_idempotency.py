#!/usr/bin/env python3
"""T4 验收辅助：`mode=dt` 边界分区连续重跑幂等性验证（默认 dt=2026-12-01，重跑 2 次）。

在宿主机执行（只读 Parquet 做内容哈希 + subprocess 调 `docker exec mage-etl mage run ...`）：
  python etl/spark/verify_dwd_idempotency.py --dt 2026-12-01 --reruns 2

验证内容：
  1. 重跑前后 ODS 4 张事实表 dt 分区与 DWD/DWS/ADS 各表 dt 分区的行数、文件数、内容 SHA256 完全一致；
  2. 主键唯一（行数 == distinct PK 数）；
  3. 00:00:00 / 23:59:59 边界行完整保留（DWD 与 ODS orders 口径一致）；
  4. 相邻 dt 分区（dt 前一日/后一日）内容不变（dynamic 分区覆盖只影响目标 dt）；
  5. 每次重跑的 DWD 块统计（耗时 / 行数 / 金额对账）追加到结果 JSON。
输出：logs/t4_boundary_rerun_stats.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
HDFS = REPO_ROOT / "warehouse_hdfs"
BOUNDARY_TIMES = ("00:00:00", "23:59:59")

# (layer, table, key columns)
DWD_TABLES: list[tuple[str, str, Callable[[dict], tuple]]] = [
    ("dwd", "dwd_order_wide", lambda r: (r["order_id"],)),
    ("dws", "dws_seller_daily", lambda r: (r["dt"], r["seller_id"], r["seller_state"], r["seller_region"], r["payment_type"])),
    ("ads", "ads_order_daily", lambda r: (r["dt"],)),
    ("ads", "ads_payment_daily", lambda r: (r["dt"], r["payment_type"])),
]
ODS_FACTS: list[tuple[str, Callable[[dict], tuple]]] = [
    ("orders", lambda r: (r["order_id"],)),
    ("order_items", lambda r: (r["order_id"], r["order_item_id"])),
    ("order_payments", lambda r: (r["order_id"], r["payment_sequential"])),
    ("order_reviews", lambda r: (r["_id"],)),
]


def _canonical(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _canonical(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_canonical(v) for v in obj]
    if isinstance(obj, (datetime,)):
        return obj.isoformat(sep=" ", timespec="microseconds")
    if isinstance(obj, bytes):
        return obj.hex()
    return obj if obj is None or isinstance(obj, (str, int, float, bool)) else str(obj)


def partition_fingerprint(path: Path, key_fn: Callable[[dict], tuple]) -> dict[str, Any]:
    """读取分区目录下全部 Parquet 文件 → 行数 / 文件数 / 主键唯一性 / 排序后的内容 SHA256。"""
    files = sorted(path.rglob("*.parquet")) if path.is_dir() else []
    if not files:
        return {"files": 0, "rows": 0, "distinct_pk": 0, "pk_unique": True, "sha256": hashlib.sha256(b"").hexdigest()}
    rows: list[dict] = []
    for f in files:
        rows.extend(pq.read_table(f).to_pylist())
    rows = [_canonical(r) for r in rows]
    rows.sort(key=lambda r: json.dumps(key_fn(r), ensure_ascii=False, default=str))
    payload = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    distinct_pk = len({json.dumps(key_fn(r), ensure_ascii=False, default=str) for r in rows})
    return {
        "files": len(files),
        "rows": len(rows),
        "distinct_pk": distinct_pk,
        "pk_unique": distinct_pk == len(rows),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def snapshot(dt: str) -> dict[str, Any]:
    snap: dict[str, Any] = {"dt": dt, "ods": {}, "dwd": {}, "probe_neighbors": {}}
    for table, key_fn in ODS_FACTS:
        snap["ods"][table] = partition_fingerprint(HDFS / "ods" / table / f"dt={dt}", key_fn)
    for layer, table, key_fn in DWD_TABLES:
        snap["dwd"][f"{layer}.{table}"] = partition_fingerprint(HDFS / layer / table / f"dt={dt}", key_fn)

    # 边界行：DWD 宽表 dt 分区的 00:00:00 / 23:59:59 下单订单，与 ODS orders 分区对齐
    dwd_files = sorted((HDFS / "dwd" / "dwd_order_wide" / f"dt={dt}").rglob("*.parquet"))
    dwd_rows = [r for f in dwd_files for r in pq.read_table(f, columns=["order_id", "order_purchase_timestamp"]).to_pylist()]
    ods_files = sorted((HDFS / "ods" / "orders" / f"dt={dt}").rglob("*.parquet"))
    ods_rows = [r for f in ods_files for r in pq.read_table(f, columns=["order_id", "order_purchase_timestamp"]).to_pylist()]
    ts_fmt = lambda t: t.strftime("%H:%M:%S") if t is not None else None  # noqa: E731
    boundary: dict[str, Any] = {}
    for hms in BOUNDARY_TIMES:
        dwd_ids = sorted(r["order_id"] for r in dwd_rows if ts_fmt(r["order_purchase_timestamp"]) == hms)
        ods_ids = sorted(r["order_id"] for r in ods_rows if ts_fmt(r["order_purchase_timestamp"]) == hms)
        boundary[hms] = {"dwd_cnt": len(dwd_ids), "ods_cnt": len(ods_ids), "ids": dwd_ids, "match_ods": dwd_ids == ods_ids}
    all_ts = [r["order_purchase_timestamp"] for r in dwd_rows if r["order_purchase_timestamp"] is not None]
    boundary["dwd_min_purchase_ts"] = min(all_ts).isoformat(sep=" ") if all_ts else None
    boundary["dwd_max_purchase_ts"] = max(all_ts).isoformat(sep=" ") if all_ts else None
    snap["boundary"] = boundary

    # 相邻分区探针：只应重写目标 dt，其他分区内容不得变化
    for probe_dt in _neighbor_dts(dt):
        snap["probe_neighbors"][probe_dt] = {
            "dwd_order_wide": partition_fingerprint(HDFS / "dwd" / "dwd_order_wide" / f"dt={probe_dt}", lambda r: (r["order_id"],)),
            "ads_order_daily": partition_fingerprint(HDFS / "ads" / "ads_order_daily" / f"dt={probe_dt}", lambda r: (r["dt"],)),
        }
    return snap


def _neighbor_dts(dt: str) -> list[str]:
    base = HDFS / "dwd" / "dwd_order_wide"
    if not base.is_dir():
        return []
    dts = sorted(d.name[3:] for d in base.iterdir() if d.is_dir() and d.name.startswith("dt="))
    idx = dts.index(dt) if dt in dts else -1
    out = []
    if idx > 0:
        out.append(dts[idx - 1])
    if 0 <= idx < len(dts) - 1:
        out.append(dts[idx + 1])
    return out


def run_mage_dt(dt: str, run_no: int, log_path: str) -> dict[str, Any]:
    stats_path = f"/tmp/t4_rerun_{run_no}_stats.json"
    runtime_vars = json.dumps({"mode": "dt", "dt": dt, "stats_file": stats_path})
    cmd = [
        "docker", "exec", "mage-etl", "bash", "-lc",
        f"cd /home/src && rm -f {stats_path} && mage run mage_project ods_to_dwd_builder --runtime-vars '{runtime_vars}' > /home/src/logs/{log_path} 2>&1",
    ]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd)
    elapsed = round(time.perf_counter() - t0, 2)
    stats: dict[str, Any] = {}
    read = subprocess.run(
        ["docker", "exec", "mage-etl", "bash", "-lc", f"cat {stats_path}"], capture_output=True, text=True, check=False
    )
    if read.returncode == 0 and read.stdout.strip():
        stats = json.loads(read.stdout)
    return {
        "run": run_no,
        "returncode": proc.returncode,
        "wall_sec": elapsed,
        "mage_dwd_block_sec": stats.get("wall_clock_sec"),
        "durations_sec": stats.get("durations_sec"),
        "target_dts": stats.get("scope", {}).get("target_dt_sample"),
        "rows_on_target_dts": stats.get("etl_runs", {}).get("rows_on_target_dts"),
        "etl_runs": stats.get("etl_runs"),
        "reconciliation_all_match": stats.get("reconciliation", {}).get("all_match"),
        "rollup_consistent": stats.get("reconciliation", {}).get("rollup_consistent"),
        "target_files": {k: {d: v[d] for d in stats.get("scope", {}).get("target_dt_sample", []) if d in v} for k, v in stats.get("parquet_files_by_dt", {}).items()},
        "hive_tables": stats.get("hive_tables"),
    }


def _diff(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    changed: dict[str, Any] = {}
    for section in ("ods", "dwd"):
        for k, v in before[section].items():
            a = after[section].get(k, {})
            if v != a:
                changed[f"{section}.{k}"] = {"before": v, "after": a}
    if before["boundary"] != after["boundary"]:
        changed["boundary"] = {"before": before["boundary"], "after": after["boundary"]}
    for probe_dt, tables in before["probe_neighbors"].items():
        for tname, fp in tables.items():
            if after["probe_neighbors"].get(probe_dt, {}).get(tname) != fp:
                changed[f"probe_neighbors.{probe_dt}.{tname}"] = {"before": fp, "after": after["probe_neighbors"].get(probe_dt, {}).get(tname)}
    return changed


def main() -> int:
    parser = argparse.ArgumentParser(description="T4 mode=dt 边界幂等重跑验证")
    parser.add_argument("--dt", default="2026-12-01")
    parser.add_argument("--reruns", type=int, default=2)
    parser.add_argument("--out", default=str(REPO_ROOT / "logs" / "t4_boundary_rerun_stats.json"))
    args = parser.parse_args()

    before = snapshot(args.dt)
    runs: list[dict[str, Any]] = []
    snapshots: list[dict[str, Any]] = [before]
    for i in range(1, args.reruns + 1):
        run = run_mage_dt(args.dt, i, f"t4_boundary_rerun_{i}.log")
        runs.append(run)
        snapshots.append(snapshot(args.dt))
        if run["returncode"] != 0:
            break

    diffs = []
    for i in range(1, len(snapshots)):
        diffs.append({"transition": f"run{i - 1 if i > 1 else 'baseline'} -> run{i}", "changed": _diff(snapshots[i - 1], snapshots[i])})

    first, last = snapshots[0], snapshots[-1]
    all_identical = all(not d["changed"] for d in diffs)
    boundary = last["boundary"]
    pk_unique = all(v["pk_unique"] for v in last["dwd"].values()) and all(v["pk_unique"] for v in last["ods"].values())
    baseline = first["dwd"]
    summary = {
        "generated_at": datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds"),
        "node": "T4",
        "check": "mode=dt boundary rerun idempotency",
        "dt": args.dt,
        "reruns": args.reruns,
        "all_identical_across_reruns": all_identical,
        "pk_unique_all": pk_unique,
        "boundary_rows_preserved": all(
            boundary[h]["match_ods"] and boundary[h]["dwd_cnt"] == first["boundary"][h]["dwd_cnt"] > 0 for h in BOUNDARY_TIMES
        ),
        "neighbor_partitions_untouched": all(
            first["probe_neighbors"] == s["probe_neighbors"] for s in snapshots
        ),
        "fingerprints": {
            "baseline": {"ods": first["ods"], "dwd": first["dwd"], "boundary": first["boundary"]},
            "final": {"ods": last["ods"], "dwd": last["dwd"], "boundary": last["boundary"]},
            "probe_neighbors": last["probe_neighbors"],
        },
        "transitions": diffs,
        "runs": runs,
        "verdict": {
            "rows_unchanged": all(baseline[k]["rows"] == last["dwd"][k]["rows"] for k in baseline),
            "files_per_partition": {k: last["dwd"][k]["files"] for k in baseline},
            "sha256_unchanged": all(baseline[k]["sha256"] == last["dwd"][k]["sha256"] for k in baseline),
        },
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    brief = {
        "dt": args.dt,
        "all_identical_across_reruns": all_identical,
        "pk_unique_all": pk_unique,
        "boundary_rows_preserved": summary["boundary_rows_preserved"],
        "neighbor_partitions_untouched": summary["neighbor_partitions_untouched"],
        "dwd": {k: {"rows": v["rows"], "files": v["files"]} for k, v in last["dwd"].items()},
        "ods": {k: {"rows": v["rows"], "files": v["files"]} for k, v in last["ods"].items()},
        "boundary": {h: last["boundary"][h] for h in BOUNDARY_TIMES},
        "runs": [{"run": r["run"], "rc": r["returncode"], "wall_sec": r["wall_sec"], "dwd_block_sec": r["mage_dwd_block_sec"]} for r in runs],
        "out": str(out),
    }
    print(json.dumps(brief, ensure_ascii=False, indent=1))
    ok = all_identical and pk_unique and summary["boundary_rows_preserved"] and summary["neighbor_partitions_untouched"]
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())