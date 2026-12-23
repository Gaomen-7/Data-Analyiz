r"""T12 代码冻结终验脚本（宿主机执行；只读主数仓与 PG 元数据，不写任何业务/元数据表）。

用法（仓库根目录，宿主机 .venv）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t12.py --capture-baseline
    .\.venv\Scripts\python.exe web-dashboard\verify_t12.py

--capture-baseline：在重建容器之前记录“重建前基线”（容器 ID / 端口 / mem_limit / 数仓内容指纹 / PG 计数），
                    写 logs\t12_pre_rebuild_baseline.json。
默认（终验）：对比重建前基线并核验：
  1) 6 容器 running+healthy、总 mem_limit 10.0 GiB、6 服务宿主端口全部仅绑定 127.0.0.1；
  2) mage-etl 运行镜像为 mage-etl:t12（Dockerfile 固化），java 17 / pyspark 3.5.3 / pytest / ML / RAG 测试依赖可导入；
  3) 数据无损：数仓 ods/dwd/dws/ads 内容指纹与重建前完全一致、PG 计数不变（gov_rca_reports 保持 5 条基线）、
     跨源对账 15,081,711.48（diff=0.00）、GMV 14,576,143.85；
  4) 质量门禁在固化后的 mage-etl 内只读运行 37/37 PASS（exit 0，实时 SQL Server provider）；
  5) 经 127.0.0.1:8080 Nginx 反代访问：/healthz、/api/health、/api/dashboard/overview?dt=2026-12-21 均 200；
  6) 仓库安全洁净扫描：git ls-files 无敏感/大体积产物被跟踪、无密钥特征命中。
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
_LOGS_DIR = _REPO_ROOT / "logs"
_WAREHOUSE = _REPO_ROOT / "warehouse_hdfs"

EXPECTED_LIMITS_GIB = {
    "pg-meta-source": 0.7,
    "mssql-source": 2.0,
    "mongo-source": 0.8,
    "mage-etl": 4.5,
    "ai-rca": 1.5,
    "web-dashboard": 0.5,
}
EXPECTED_PORTS = {
    "pg-meta-source": 5432,
    "mssql-source": 1433,
    "mongo-source": 27017,
    "mage-etl": 6789,
    "ai-rca": 8000,
    "web-dashboard": 8080,
}
EXPECTED_TOTAL_PAYMENT = "15081711.48"
EXPECTED_GMV = "14576143.85"
STACK_BUDGET_GIB = 10.0
EXPECTED_PG = {"gov_etl_runs": 1313, "gov_quality_results": 1322, "gov_rca_reports": 5, "gov_rca_reports_prod": 2}
DATA_LAYERS = ("ods", "dwd", "dws", "ads")


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker_exe() -> str:
    found = shutil.which("docker")
    if found:
        return found
    for c in (
        Path(os.path.expandvars(r"C:\Users\admin\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe")),
        Path(r"C:\Program Files\Docker\Docker\resources\bin\docker.exe"),
    ):
        if c.exists():
            return str(c)
    return "docker"


DOCKER = docker_exe()


def docker(args: list[str], timeout: float = 60.0) -> subprocess.CompletedProcess:
    return subprocess.run([DOCKER, *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


def docker_inspect(name: str) -> dict[str, Any]:
    p = docker(["inspect", name], timeout=15)
    if p.returncode != 0:
        raise RuntimeError(f"docker inspect {name} failed: {p.stderr.strip()}")
    return json.loads(p.stdout)[0]


def psql_scalar(sql: str) -> str:
    p = docker(["exec", "pg-meta-source", "psql", "-U", "dataops", "-d", "bigdata_gov", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", sql], timeout=30)
    if p.returncode != 0:
        raise RuntimeError(f"psql failed: {p.stderr.strip()}")
    return p.stdout.strip()


def read_env_var(key: str) -> str:
    env_path = _REPO_ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if line.startswith(f"{key}="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return os.environ.get(key, "")


def sqlcmd_scalar(query: str) -> str:
    pw = read_env_var("MSSQL_PASSWORD")
    p = docker(["exec", "mssql-source", "/opt/mssql-tools18/bin/sqlcmd", "-C", "-S", "localhost", "-U", "sa", "-P", pw,
                "-d", "bigdata_gov", "-h", "-1", "-W", "-Q", f"SET NOCOUNT ON; {query}"], timeout=40)
    if p.returncode != 0:
        raise RuntimeError(f"sqlcmd failed: {p.stderr.strip()[:300]}")
    lines = [ln.strip() for ln in p.stdout.splitlines() if ln.strip()]
    return lines[-1] if lines else ""


def http_json(url: str, timeout: float = 45.0) -> tuple[int, Any, float]:
    req = urllib.request.Request(url, method="GET")
    req.add_header("Accept", "application/json")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw) if raw else None
            except Exception:  # noqa: BLE001
                payload = raw
            return resp.status, payload, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return exc.code, raw, (time.perf_counter() - t0) * 1000.0


def http_text(url: str, timeout: float = 20.0) -> tuple[int, str, float]:
    req = urllib.request.Request(url, method="GET")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace"), (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace"), (time.perf_counter() - t0) * 1000.0


def parquet_sum(rel_dir: str, column: str) -> float:
    import pyarrow.dataset as ds

    dataset = ds.dataset(str(_WAREHOUSE / rel_dir), format="parquet", partitioning="hive")
    total = 0.0
    for batch in dataset.to_batches(columns=[column]):
        total += float(sum(x for x in batch.column(0).to_pylist() if x is not None))
    return round(total, 2)


# ---------------------------------------------------------------------------
# 基线采集 / 指纹
# ---------------------------------------------------------------------------
def warehouse_fingerprint() -> dict[str, Any]:
    """对 ods/dwd/dws/ads 下全部 Parquet 计算 (相对路径|字节数|文件 sha256) 汇总指纹；另统计各层文件/分区数。"""
    layer_stats: dict[str, Any] = {}
    records: list[str] = []
    for layer in DATA_LAYERS:
        root = _WAREHOUSE / layer
        if not root.exists():
            layer_stats[layer] = {"exists": False, "files": 0, "bytes": 0, "partitions": 0}
            continue
        files = sorted(p for p in root.rglob("*") if p.is_file())
        part_dirs = sorted({str(p.parent.relative_to(root)).replace("\\", "/") for p in files})
        b = 0
        for f in files:
            size = f.stat().st_size
            b += size
            h = hashlib.sha256()
            with f.open("rb") as fh:
                for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                    h.update(chunk)
            records.append(f"{f.relative_to(_WAREHOUSE).as_posix()}|{size}|{h.hexdigest()}")
        layer_stats[layer] = {"exists": True, "files": len(files), "bytes": b, "partition_dirs": len(part_dirs)}
    tree_hash = hashlib.sha256("\n".join(records).encode("utf-8")).hexdigest()
    state_dir = _WAREHOUSE / "_state"
    state_files = sorted(p.relative_to(_WAREHOUSE).as_posix() for p in state_dir.rglob("*") if p.is_file()) if state_dir.exists() else []
    return {
        "tree_sha256": tree_hash,
        "total_data_files": sum(v["files"] for v in layer_stats.values()),
        "total_data_bytes": sum(v["bytes"] for v in layer_stats.values()),
        "layers": layer_stats,
        "state_files_count": len(state_files),
        "state_has_metastore_db": (_WAREHOUSE / "_state" / "metastore_db").exists(),
    }


def pg_counts() -> dict[str, int]:
    return {
        "gov_etl_runs": int(psql_scalar("SELECT COUNT(*) FROM gov_etl_runs") or 0),
        "gov_quality_results": int(psql_scalar("SELECT COUNT(*) FROM gov_quality_results") or 0),
        "gov_rca_reports": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports") or 0),
        "gov_rca_reports_prod": int(psql_scalar("SELECT COUNT(*) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0),
        "gov_rca_reports_latest_prod_id": int(psql_scalar("SELECT COALESCE(MAX(report_id), 0) FROM gov_rca_reports WHERE record_class = 'PROD'") or 0),
    }


def container_snapshot() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name in EXPECTED_LIMITS_GIB:
        info = docker_inspect(name)
        state = info.get("State") or {}
        hostcfg = info.get("HostConfig") or {}
        ports = ((info.get("NetworkSettings") or {}).get("Ports") or {})
        out[name] = {
            "container_id": (info.get("Id") or "")[:12],
            "image": (info.get("Config") or {}).get("Image"),
            "image_id": ((info.get("Image") or "") or "").split(":")[-1][:12],
            "created": info.get("Created"),
            "status": state.get("Status"),
            "health": (state.get("Health") or {}).get("Status"),
            "mem_limit_bytes": int(hostcfg.get("Memory") or 0),
            "ports": ports,
        }
    return out


def capture_baseline(out_path: Path) -> int:
    baseline = {
        "task": "T12",
        "kind": "pre_rebuild_baseline",
        "captured_at": now_iso(),
        "containers": container_snapshot(),
        "warehouse": warehouse_fingerprint(),
        "pg_counts": pg_counts(),
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(baseline, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({
        "out": str(out_path), "captured_at": baseline["captured_at"],
        "warehouse_tree_sha256": baseline["warehouse"]["tree_sha256"],
        "warehouse_files": baseline["warehouse"]["total_data_files"],
        "pg_counts": baseline["pg_counts"],
        "container_ids": {k: v["container_id"] for k, v in baseline["containers"].items()},
    }, ensure_ascii=False, indent=2))
    return 0


# ---------------------------------------------------------------------------
# 仓库安全洁净扫描
# ---------------------------------------------------------------------------
FORBIDDEN_TRACKED_PATTERNS = [
    (r"(^|/)\.env$", ".env"),
    (r"(^|/)\.ssh_tunnel(/|$)", ".ssh_tunnel"),
    (r"^warehouse_hdfs/", "warehouse_hdfs"),
    (r"^chroma_db/", "chroma_db"),
    (r"(^|/)node_modules/", "node_modules"),
    (r"(^|/)dist/", "dist"),
    (r"(^|/)metastore_db(/|$)", "metastore_db"),
    (r"(^|/)derby\.log$", "derby.log"),
    (r"\.whl$", "*.whl"),
    (r"\.(pem|key)$", "private key file"),
    (r"(^|/)data/raw/", "data/raw"),
    (r"(^|/)\.venv(/|$)", ".venv"),
    (r"(^|/)__pycache__(/|$)", "__pycache__"),
]
SECRET_REGEXES = [
    ("openai_or_sk_key", re.compile(r"\bsk-[A-Za-z0-9_\-]{20,}")),
    ("aws_access_key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("github_pat", re.compile(r"\bghp_[A-Za-z0-9]{30,}\b")),
    ("private_key_block", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
]


def repo_hygiene() -> dict[str, Any]:
    tracked = subprocess.run(["git", "ls-files", "-z"], cwd=str(_REPO_ROOT), capture_output=True).stdout.decode("utf-8", errors="replace").split("\0")
    tracked = [t for t in tracked if t]
    forbidden_hits: list[dict[str, str]] = []
    for rel in tracked:
        norm = rel.replace("\\", "/")
        for pat, label in FORBIDDEN_TRACKED_PATTERNS:
            if re.search(pat, norm):
                forbidden_hits.append({"file": norm, "rule": label})
    large_files: list[dict[str, Any]] = []
    secret_hits: list[dict[str, str]] = []
    secret_placeholder_ignored: list[dict[str, str]] = []
    placeholder_re = re.compile(r"(verify|dummy|mock|test|example|placeholder|fake|invalid)", re.IGNORECASE)
    text_exts = {".py", ".js", ".cjs", ".vue", ".md", ".yml", ".yaml", ".json", ".txt", ".sh", ".example", ".conf", ".html", ".css", ".toml", ".cfg", ".ini"}
    for rel in tracked:
        p = _REPO_ROOT / rel
        if not p.exists():
            continue
        size = p.stat().st_size
        if size > 10 * 1024 * 1024:
            large_files.append({"file": rel, "bytes": size})
        if p.suffix.lower() in text_exts or p.name in (".gitignore", "Dockerfile", ".env.example"):
            try:
                text = p.read_text(encoding="utf-8", errors="ignore")
            except Exception:  # noqa: BLE001
                continue
            for label, rgx in SECRET_REGEXES:
                for m in rgx.finditer(text):
                    matched = m.group(0)
                    # 测试脚本里的显式占位假 Key（如 sk-t9-verify-valid-key-0001）单独记录，不算真实密钥泄露
                    if placeholder_re.search(matched):
                        secret_placeholder_ignored.append({"file": rel, "rule": label, "match_head": matched[:24] + "..."})
                        continue
                    secret_hits.append({"file": rel, "rule": label, "match_head": matched[:12] + "..."})
    status = subprocess.run(["git", "status", "--porcelain"], cwd=str(_REPO_ROOT), capture_output=True, text=True, encoding="utf-8", errors="replace").stdout.splitlines()
    return {
        "tracked_file_count": len(tracked),
        "forbidden_tracked_hits": forbidden_hits,
        "large_tracked_files_over_10mb": large_files,
        "secret_pattern_hits": secret_hits,
        "secret_placeholder_matches_ignored": secret_placeholder_ignored,
        "working_tree_status_lines": status,
        "working_tree_clean": len(status) == 0,
        "tracked_demo_gif_bytes": (_REPO_ROOT / "docs/assets/demo_60s.gif").stat().st_size if (_REPO_ROOT / "docs/assets/demo_60s.gif").exists() else 0,
        "gitignore_ignores_env": ".env" in (_REPO_ROOT / ".gitignore").read_text(encoding="utf-8", errors="ignore").splitlines(),
    }


# ---------------------------------------------------------------------------
# 终验主流程
# ---------------------------------------------------------------------------
def run_verify(baseline_path: Path, out_path: Path, base_url: str) -> int:
    errors: list[str] = []
    checks: dict[str, dict[str, Any]] = {}

    def check(name: str, passed: bool, detail: Any = "") -> bool:
        ok = bool(passed)
        d = detail if isinstance(detail, (str, int, float, bool, type(None))) else json.dumps(detail, ensure_ascii=False)[:500]
        checks[name] = {"passed": ok, "detail": d}
        if not ok:
            errors.append(f"check failed: {name} :: {d}")
        return ok

    evidence: dict[str, Any] = {
        "task": "T12",
        "title": "T12 代码冻结终验（mage-etl 镜像固化 / 6 端口 127.0.0.1 / 重建后数据无损 / 37 条门禁 / HTTP / 仓库洁净）",
        "generated_at": now_iso(),
        "web_base_url": base_url,
        "baseline_path": str(baseline_path),
        "checks": checks,
        "errors": errors,
    }
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))

    # ---- 1) containers / ports / mem_limit ------------------------------------
    containers: list[dict[str, Any]] = []
    total_limit = 0
    port_ok = True
    for name, expected_gib in EXPECTED_LIMITS_GIB.items():
        info = docker_inspect(name)
        state = info.get("State") or {}
        hostcfg = info.get("HostConfig") or {}
        mem_limit = int(hostcfg.get("Memory") or 0)
        total_limit += mem_limit
        cid = (info.get("Id") or "")[:12]
        raw_ports = dict(((info.get("NetworkSettings") or {}).get("Ports") or {}))
        port_bindings = []
        for cport, binds in sorted(raw_ports.items()):
            for b in (binds or []):
                port_bindings.append({"container_port": cport, "host_ip": b.get("HostIp"), "host_port": b.get("HostPort")})
        exp_port = str(EXPECTED_PORTS[name])
        loopback_only = bool(port_bindings) and all(b["host_ip"] == "127.0.0.1" for b in port_bindings) and all(b["host_port"] == exp_port for b in port_bindings)
        port_ok = port_ok and loopback_only
        prev = (baseline.get("containers") or {}).get(name) or {}
        entry = {
            "name": name,
            "container_id": cid,
            "pre_rebuild_container_id": prev.get("container_id"),
            "rebuilt_since_baseline": cid != prev.get("container_id"),
            "image": (info.get("Config") or {}).get("Image"),
            "image_id": (info.get("Image") or "").split(":")[-1][:12],
            "status": state.get("Status"),
            "health": (state.get("Health") or {}).get("Status"),
            "restart_count": state.get("RestartCount"),
            "started_at": state.get("StartedAt"),
            "mem_limit_bytes": mem_limit,
            "mem_limit_gib": round(mem_limit / (1024 ** 3), 4),
            "expected_mem_limit_gib": expected_gib,
            "port_bindings": port_bindings,
            "loopback_127_0_0_1_only": loopback_only,
        }
        containers.append(entry)
        check(f"container_{name}_healthy", state.get("Status") == "running" and (state.get("Health") or {}).get("Status") == "healthy", f"status={state.get('Status')} health={(state.get('Health') or {}).get('Status')}")
        check(f"container_{name}_mem_limit_{expected_gib}g", round(mem_limit / (1024 ** 3), 3) == expected_gib, f"{mem_limit} bytes")
        check(f"container_{name}_port_loopback_only_{exp_port}", loopback_only, port_bindings)
        check(f"container_{name}_rebuilt_in_t12", cid != prev.get("container_id"), f"pre={prev.get('container_id')} now={cid}")
    budget_bytes = int(STACK_BUDGET_GIB * 1024 ** 3)
    stack = {
        "mem_limit_total_bytes": total_limit,
        "mem_limit_total_gib": round(total_limit / (1024 ** 3), 4),
        "budget_gib": STACK_BUDGET_GIB,
        "within_budget_bytes_diff": total_limit - budget_bytes,
        "stack_budget_ok": abs(total_limit - budget_bytes) <= 8,
        "all_six_healthy": all(c["status"] == "running" and c["health"] == "healthy" for c in containers),
        "all_six_ports_loopback_only": port_ok,
    }
    evidence["containers"] = containers
    evidence["stack_memory_and_ports"] = stack
    check("stack_mem_limit_10gib", stack["stack_budget_ok"], f"{total_limit} bytes")
    check("all_six_containers_healthy", stack["all_six_healthy"], "")
    check("all_six_ports_127_0_0_1_only", port_ok, "")
    # docker port 字符串证据（便于人工复核）
    dp = docker(["ps", "--format", "{{.Names}}|{{.Ports}}"], timeout=20)
    evidence["docker_ps_ports"] = [ln for ln in dp.stdout.splitlines() if "|" in ln]

    # ---- 2) mage-etl baked runtime -------------------------------------------
    baked: dict[str, Any] = {}
    try:
        py_code = (
            "import json, sys, importlib.metadata as m\n"
            "names=['pyspark','pytest','py4j','xgboost','shap','numba','llvmlite','fastapi','sqlglot','chromadb','pyarrow','pandas','numpy','pyodbc','psycopg2','pymongo','scikit-learn','scipy','openai','httpx']\n"
            "out={'python': sys.version.split()[0], 'packages': {}}\n"
            "for n in names:\n"
            "    try: out['packages'][n]=m.version(n)\n"
            "    except Exception: out['packages'][n]=None\n"
            "print(json.dumps(out))\n"
        )
        py = docker(["exec", "mage-etl", "python", "-c", py_code], timeout=30)
        pkg_info = json.loads(py.stdout) if py.returncode == 0 else {}
        jv = docker(["exec", "mage-etl", "java", "-version"], timeout=20)
        java_text = (jv.stderr or jv.stdout).strip()
        spark = docker(["exec", "mage-etl", "bash", "-lc", "python -c \"import pyspark; from pyspark.sql import SparkSession; print('pyspark_import_ok', pyspark.__version__)\""], timeout=60)
        image_info = json.loads(docker(["image", "inspect", "mage-etl:t12", "--format", "{{json .}}"], timeout=20).stdout or "{}")
        baked = {
            "image": "mage-etl:t12",
            "image_id": (image_info.get("Id") or "").split(":")[-1][:12],
            "image_created": image_info.get("Created"),
            "java_version_line": java_text.splitlines()[0] if java_text else "",
            "java_exit_code": jv.returncode,
            "python": pkg_info.get("python"),
            "packages": pkg_info.get("packages") or {},
            "pyspark_import": {"exit_code": spark.returncode, "stdout": spark.stdout.strip()[:200], "stderr_tail": spark.stderr.strip()[-300:]},
        }
        pk = baked["packages"]
        mage_entry = next((c for c in containers if c["name"] == "mage-etl"), {})
        check("mage_image_is_baked_mage-etl_t12", mage_entry.get("image") == "mage-etl:t12", mage_entry.get("image"))
        check("mage_java_17_ok", jv.returncode == 0 and "17." in java_text, java_text.splitlines()[0] if java_text else f"rc={jv.returncode}")
        check("mage_pyspark_3_5_3_import_ok", spark.returncode == 0 and pk.get("pyspark") == "3.5.3" and pk.get("py4j") == "0.10.9.7", f"rc={spark.returncode} pyspark={pk.get('pyspark')} py4j={pk.get('py4j')}")
        check("mage_pytest_9_2_0", pk.get("pytest") == "9.2.0", pk.get("pytest"))
        check("mage_xgboost_2_1_4_shap_0_49_1", pk.get("xgboost") == "2.1.4" and pk.get("shap") == "0.49.1", f"xgboost={pk.get('xgboost')} shap={pk.get('shap')}")
        check("mage_rag_test_deps_baked", pk.get("fastapi") == "0.162.5" and pk.get("sqlglot") == "30.41.0" and pk.get("chromadb") == "1.5.9", f"fastapi={pk.get('fastapi')} sqlglot={pk.get('sqlglot')} chromadb={pk.get('chromadb')}")
    except Exception as exc:  # noqa: BLE001
        errors.append(f"baked runtime check failed: {exc}")
        check("mage_image_is_baked_mage-etl_t12", False, str(exc)[:200])
    evidence["mage_etl_baked_runtime"] = baked

    # ---- 3) data integrity ----------------------------------------------------
    integrity: dict[str, Any] = {}
    try:
        wf = warehouse_fingerprint()
        b_wh = baseline.get("warehouse") or {}
        pg_now = pg_counts()
        b_pg = baseline.get("pg_counts") or {}
        integrity["warehouse"] = wf
        integrity["warehouse_matches_baseline"] = wf["tree_sha256"] == b_wh.get("tree_sha256") and wf["total_data_files"] == b_wh.get("total_data_files")
        integrity["pg_counts"] = pg_now
        integrity["pg_matches_baseline"] = pg_now == b_pg
        check("warehouse_fingerprint_unchanged", integrity["warehouse_matches_baseline"], f"{b_wh.get('tree_sha256')} -> {wf['tree_sha256']} files={wf['total_data_files']}")
        check("warehouse_data_files_2167_unchanged", wf["total_data_files"] == b_wh.get("total_data_files") and wf["layers"] == b_wh.get("layers"), wf["layers"])
        check("pg_counts_unchanged_vs_baseline", integrity["pg_matches_baseline"], f"before={b_pg} after={pg_now}")
        check("pg_rca_reports_5_rows_baseline", pg_now.get("gov_rca_reports") == EXPECTED_PG["gov_rca_reports"] and pg_now.get("gov_rca_reports_prod") == EXPECTED_PG["gov_rca_reports_prod"], pg_now)
        check("pg_etl_and_quality_counts_baseline", pg_now.get("gov_etl_runs") == EXPECTED_PG["gov_etl_runs"] and pg_now.get("gov_quality_results") == EXPECTED_PG["gov_quality_results"], pg_now)
    except Exception as exc:  # noqa: BLE001
        errors.append(f"integrity check failed: {exc}")
        check("warehouse_fingerprint_unchanged", False, str(exc)[:200])
    evidence["integrity"] = integrity

    # ---- 4) cross-source reconciliation --------------------------------------
    recon: dict[str, Any] = {}
    try:
        pg_items = psql_scalar("SELECT CAST(COALESCE(SUM(price + freight_value), 0) AS NUMERIC(18,2)) FROM order_items")
        mssql_payments = sqlcmd_scalar("SELECT CAST(COALESCE(SUM(payment_value), 0) AS DECIMAL(18,2)) FROM dbo.order_payments")
        dwd_payment = f"{parquet_sum('dwd/dwd_order_wide', 'payment_value'):.2f}"
        dwd_item = f"{parquet_sum('dwd/dwd_order_wide', 'total_item_amount'):.2f}"
        ads_payment = f"{parquet_sum('ads/ads_order_daily', 'total_payment_value'):.2f}"
        ads_gmv = f"{parquet_sum('ads/ads_order_daily', 'gmv'):.2f}"
        diff = abs(float(pg_items) - float(mssql_payments)) + abs(float(pg_items) - float(dwd_payment)) + abs(float(pg_items) - float(dwd_item)) + abs(float(pg_items) - float(ads_payment))
        recon = {
            "pg_order_items_price_plus_freight": pg_items,
            "mssql_order_payments_payment_value": mssql_payments,
            "dwd_total_item_amount": dwd_item,
            "dwd_total_payment_value": dwd_payment,
            "ads_total_payment_value": ads_payment,
            "ads_gmv_delivered": ads_gmv,
            "expected_total_payment": EXPECTED_TOTAL_PAYMENT,
            "expected_gmv": EXPECTED_GMV,
            "diff": f"{diff:.2f}",
        }
        check("recon_total_payment_15081711_48", pg_items == EXPECTED_TOTAL_PAYMENT and mssql_payments == EXPECTED_TOTAL_PAYMENT and dwd_item == EXPECTED_TOTAL_PAYMENT and dwd_payment == EXPECTED_TOTAL_PAYMENT and ads_payment == EXPECTED_TOTAL_PAYMENT, recon)
        check("recon_diff_0_00", recon["diff"] == "0.00", recon["diff"])
        check("recon_gmv_14576143_85", ads_gmv == EXPECTED_GMV, ads_gmv)
    except Exception as exc:  # noqa: BLE001
        errors.append(f"reconciliation failed: {exc}")
        check("recon_total_payment_15081711_48", False, str(exc)[:200])
    evidence["reconciliation"] = recon

    # ---- 5) quality gate inside baked mage-etl (read-only) -------------------
    gate_info: dict[str, Any] = {}
    try:
        cmd = ("cd /home/src && python -m etl.quality.quality_gate --mode full --data-root /data/hdfs_warehouse "
               "--stats-file /tmp/t12_gate.json --no-pg")
        t0 = time.perf_counter()
        p = docker(["exec", "mage-etl", "bash", "-lc", cmd], timeout=240)
        wall = round(time.perf_counter() - t0, 2)
        raw = docker(["exec", "mage-etl", "bash", "-lc", "cat /tmp/t12_gate.json"], timeout=20).stdout
        gp = json.loads(raw) if raw.strip() else {}
        gs = gp.get("summary") or {}
        gate_info = {
            "exit_code": p.returncode, "wall_sec": wall, "run_id": gp.get("run_id"), "dt": gp.get("dt"),
            "decision": gp.get("decision"), "source_provider_used": gp.get("source_provider_used"),
            "pg_enabled": (gp.get("pg") or {}).get("enabled"), "data_source_tag": gp.get("data_source_tag"),
            "summary": {k: gs.get(k) for k in ("total_rules_configured", "evaluated_rules", "passed", "warn_failed", "block_failed", "skipped_rules")},
        }
        check("quality_gate_exit_0", p.returncode == 0, p.returncode)
        check("quality_gate_37_of_37_pass", gs.get("total_rules_configured") == 37 and gs.get("evaluated_rules") == 37 and gs.get("passed") == 37 and gs.get("block_failed") == 0, gate_info["summary"])
        check("quality_gate_no_pg_write", gate_info["pg_enabled"] is False, gate_info["pg_enabled"])
        check("quality_gate_mssql_live_provider", gp.get("source_provider_used") == "mssql_live", gp.get("source_provider_used"))
    except Exception as exc:  # noqa: BLE001
        errors.append(f"quality gate failed: {exc}")
        check("quality_gate_exit_0", False, str(exc)[:200])
    evidence["quality_gate"] = gate_info

    # ---- 6) HTTP via 127.0.0.1 (Nginx -> ai-rca) ------------------------------
    http_e2e: dict[str, Any] = {}
    base = base_url.rstrip("/")
    try:
        st, html, ms = http_text(base + "/")
        http_e2e["index"] = {"status": st, "ms": round(ms, 2), "contains_app_mount": ("id=\"app\"" in html or "id='app'" in html or "<script" in html), "bytes": len(html)}
        check("http_index_200", st == 200 and len(html) > 100, st)

        st, body, ms = http_text(base + "/healthz")
        http_e2e["healthz"] = {"status": st, "ms": round(ms, 2), "body": body.strip()[:40]}
        check("http_healthz_200_ok", st == 200 and body.strip() == "ok", f"{st} {body.strip()!r}")

        st, health, ms = http_json(base + "/api/health")
        http_e2e["api_health"] = {"status": st, "ms": round(ms, 2), "body_status": (health or {}).get("status") if isinstance(health, dict) else None, "kb_chunks": ((health or {}).get("kb") or {}).get("chunk_count") if isinstance(health, dict) else None}
        check("http_api_health_200_ok", st == 200 and isinstance(health, dict) and health.get("status") == "ok", st)

        st, ov, ms = http_json(base + "/api/dashboard/overview?dt=2026-12-21")
        ov = ov if isinstance(ov, dict) else {}
        qs = ov.get("quality_scores") or {}
        latest = ov.get("latest_rca") or {}
        http_e2e["overview_2026_12_21"] = {
            "status": st, "ms": round(ms, 2), "keys": sorted(ov.keys()),
            "quality": {k: qs.get(k) for k in ("dt", "overall_health", "rule_count", "passed_count")},
            "etl_runs_count": len(ov.get("etl_runs") or []),
            "latest_rca": {k: latest.get(k) for k in ("report_id", "mode", "guardrail_status", "record_class")},
            "trend_days": len(ov.get("trend_series") or []),
        }
        check("http_overview_200", st == 200 and {"dt", "etl_runs", "quality_scores", "trend_series", "spark_benchmark", "latest_rca"}.issubset(ov.keys()), st)
        # 看板 quality_scores 取 PG 最近一次落库的门禁记录（T6 36 条规则快照，36/36 PASS、健康度 100）；
        # 实时的 37 条最新门禁由上方 quality_gate（mage-etl 只读运行）单独核验 37/37 PASS
        check("http_overview_quality_all_pass_health_100", qs.get("overall_health") == 100.0 and qs.get("passed_count") == qs.get("rule_count") and qs.get("rule_count") in (36, 37), f"rule_count={qs.get('rule_count')} passed={qs.get('passed_count')}")
        check("http_overview_latest_rca_prod", latest.get("record_class") == "PROD" and latest.get("mode") == "RULE_FALLBACK", latest.get("report_id"))
    except Exception as exc:  # noqa: BLE001
        errors.append(f"http check failed: {exc}")
        check("http_index_200", False, str(exc)[:200])
    evidence["http_e2e"] = http_e2e

    # ---- 7) repo hygiene ------------------------------------------------------
    hygiene = repo_hygiene()
    evidence["repo_hygiene"] = hygiene
    check("repo_no_forbidden_tracked_files", len(hygiene["forbidden_tracked_hits"]) == 0, hygiene["forbidden_tracked_hits"])
    check("repo_no_tracked_file_over_10mb", len(hygiene["large_tracked_files_over_10mb"]) == 0, hygiene["large_tracked_files_over_10mb"])
    check("repo_no_secret_pattern_hits", len(hygiene["secret_pattern_hits"]) == 0, hygiene["secret_pattern_hits"])
    evidence["repo_hygiene_notes"] = {
        "secret_placeholder_matches_ignored_count": len(hygiene.get("secret_placeholder_matches_ignored") or []),
        "secret_placeholder_matches_ignored_sample": (hygiene.get("secret_placeholder_matches_ignored") or [])[:3],
        "note": "ai-rca-service/verify_t9.py 中的 sk-t9-verify-valid-key-000N 为单测显式占位假 Key（用于验证占位 Key 自动降级），不是真实密钥",
    }
    check("env_ignored_by_gitignore", hygiene["gitignore_ignores_env"], hygiene["gitignore_ignores_env"])

    passed = sum(1 for c in checks.values() if c["passed"])
    evidence["summary"] = {"checks_passed": passed, "checks_total": len(checks), "all_passed": passed == len(checks), "errors": len(errors)}
    evidence["finished_at"] = now_iso()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    failed = {k: v for k, v in checks.items() if not v["passed"]}
    print(json.dumps({
        "out": str(out_path), "summary": evidence["summary"], "failed": failed, "errors": errors,
        "stack": stack, "quality_gate": gate_info.get("summary"),
        "warehouse_matches_baseline": integrity.get("warehouse_matches_baseline"),
        "pg_counts": integrity.get("pg_counts"),
        "hygiene": {"tracked": hygiene["tracked_file_count"], "forbidden": hygiene["forbidden_tracked_hits"], "large": hygiene["large_tracked_files_over_10mb"], "secrets": hygiene["secret_pattern_hits"], "clean": hygiene["working_tree_clean"]},
    }, ensure_ascii=False, indent=2))
    return 0 if evidence["summary"]["all_passed"] and not errors else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture-baseline", action="store_true")
    parser.add_argument("--baseline", default=str(_LOGS_DIR / "t12_pre_rebuild_baseline.json"))
    parser.add_argument("--out", default=str(_LOGS_DIR / "t12_final_acceptance.json"))
    parser.add_argument("--base-url", default=os.environ.get("WEB_BASE_URL", "http://127.0.0.1:8080"))
    args = parser.parse_args()
    if args.capture_baseline:
        return capture_baseline(Path(args.baseline))
    return run_verify(Path(args.baseline), Path(args.out), args.base_url)


if __name__ == "__main__":
    sys.exit(main())