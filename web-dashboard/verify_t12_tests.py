r"""T12 四端全量测试采集脚本（宿主机执行；只读仓库，跑完写 logs\t12_test_results.json）。

四端：
  1) host      : 宿主机 .venv 全量 pytest（tests/）
  2) ai-rca    : ai-rca 容器内全量 pytest（/app/tests，tests 只读挂载）
  3) mage-etl  : 固化后的 mage-etl 容器内全量 pytest（含 PySpark 集成测试；先把仓库运行所需子集打包进 /tmp/t12_pytest）
  4) web       : web-dashboard 前端 Vitest（npm test）

用法（仓库根目录）：
    .\.venv\Scripts\python.exe web-dashboard\verify_t12_tests.py
    # 可选：--only host|ai-rca|mage-etl|web（可重复）--out logs\t12_test_results.json
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
_LOGS_DIR = _REPO_ROOT / "logs"

_STAGE_ITEMS = ["tests", "ai-rca-service", "web-dashboard", "etl", "docs", "logs", "docker-compose.yml", ".gitignore", "LICENSE", "NOTICE", "README.md"]
_STAGE_EXCLUDES = {"test_wheels", "node_modules", "dist", ".vite", "coverage", "__pycache__", ".pytest_cache", ".git"}


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def docker_exe() -> str:
    return shutil.which("docker") or "docker"


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def _strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text or "")


def parse_pytest_summary(text: str) -> dict[str, int]:
    """从 pytest 结尾摘要行解析 passed/failed/skipped/errors/xfailed 计数。"""
    text = _strip_ansi(text)
    out = {"passed": 0, "failed": 0, "skipped": 0, "errors": 0, "xfailed": 0, "deselected": 0}
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    for ln in reversed(lines[-8:]):
        if "passed" in ln or "failed" in ln or "error" in ln or "skipped" in ln:
            for key in out:
                m = re.search(rf"(\d+)\s+{key}", ln)
                if m:
                    out[key] = int(m.group(1))
            if out["passed"] or out["failed"] or out["errors"] or out["skipped"]:
                out["summary_line"] = ln  # type: ignore[assignment]
                break
    return out


def parse_vitest_summary(text: str) -> dict[str, Any]:
    text = _strip_ansi(text)
    out: dict[str, Any] = {"test_files_passed": 0, "test_files_total": 0, "tests_passed": 0, "tests_failed": 0, "tests_total": 0}
    m = re.search(r"Test Files\s+(\d+)\s+passed\s+\((\d+)\)", text)
    if m:
        out["test_files_passed"], out["test_files_total"] = int(m.group(1)), int(m.group(2))
    m = re.search(r"Tests\s+(\d+)\s+passed\s+\((\d+)\)", text)
    if m:
        out["tests_passed"], out["tests_total"] = int(m.group(1)), int(m.group(2))
    # 兜底：当存在 skipped/failed 混合时，按行内各计数令牌逐项解析
    m_line = re.search(r"^\s*Tests\s+(.+)$", text, flags=re.M)
    if m_line and not m:
        for tok in re.finditer(r"(\d+)\s+(passed|failed|skipped)", m_line.group(1)):
            out[f"tests_{tok.group(2)}"] = int(tok.group(1))
    return out


def run_capture(cmd: list[str], cwd: Path | None, timeout: float) -> dict[str, Any]:
    t0 = time.perf_counter()
    p = subprocess.run(cmd, cwd=str(cwd) if cwd else None, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    dur = round(time.perf_counter() - t0, 2)
    text = (p.stdout or "") + ("\n" + p.stderr if p.stderr else "")
    return {"exit_code": p.returncode, "duration_sec": dur, "output_tail": "\n".join(text.strip().splitlines()[-45:])}


def run_host() -> dict[str, Any]:
    res = run_capture([sys.executable, "-m", "pytest", "tests", "-q", "-rs"], _REPO_ROOT, timeout=1200)
    res["command"] = ".venv\\Scripts\\python.exe -m pytest tests -q -rs"
    res["parsed"] = parse_pytest_summary(res["output_tail"])
    res["passed"] = res["exit_code"] == 0 and res["parsed"]["passed"] > 0 and res["parsed"]["failed"] == 0 and res["parsed"]["errors"] == 0
    return res


def run_ai_rca() -> dict[str, Any]:
    res = run_capture([docker_exe(), "exec", "ai-rca", "python", "-m", "pytest", "/app/tests", "-q", "-rs", "-p", "no:cacheprovider"], None, timeout=1200)
    res["command"] = "docker exec ai-rca python -m pytest /app/tests -q -rs -p no:cacheprovider"
    res["parsed"] = parse_pytest_summary(res["output_tail"])
    res["passed"] = res["exit_code"] == 0 and res["parsed"]["passed"] > 0 and res["parsed"]["failed"] == 0 and res["parsed"]["errors"] == 0
    return res


def build_stage_tar(tar_path: Path) -> dict[str, Any]:
    included_files = 0
    included_bytes = 0
    with tarfile.open(tar_path, "w") as tf:
        for item in _STAGE_ITEMS:
            src = _REPO_ROOT / item
            if not src.exists():
                continue
            if src.is_file():
                tf.add(src, arcname=item)
                included_files += 1
                included_bytes += src.stat().st_size
                continue
            for root, dirs, files in os.walk(src):
                dirs[:] = [d for d in dirs if d not in _STAGE_EXCLUDES and not d.startswith(".pyc")]
                for fn in files:
                    if fn.endswith((".pyc", ".pyo")) or fn in (".DS_Store",):
                        continue
                    fp = Path(root) / fn
                    rel = fp.relative_to(_REPO_ROOT).as_posix()
                    try:
                        tf.add(fp, arcname=rel)
                        included_files += 1
                        included_bytes += fp.stat().st_size
                    except OSError:
                        continue
    return {"files": included_files, "bytes": included_bytes, "tar_bytes": tar_path.stat().st_size}


def run_mage_etl() -> dict[str, Any]:
    tmpdir = Path(tempfile.mkdtemp(prefix="t12_stage_"))
    tar_path = tmpdir / "t12_repo.tar"
    try:
        stage_meta = build_stage_tar(tar_path)
        p = subprocess.run([docker_exe(), "cp", str(tar_path), "mage-etl:/tmp/t12_repo.tar"], capture_output=True, text=True, timeout=180)
        if p.returncode != 0:
            raise RuntimeError(f"docker cp stage tar failed: {p.stderr[:300]}")
        inner = (
            "set -e; rm -rf /tmp/t12_pytest /tmp/t12_repo.tar.x; mkdir -p /tmp/t12_pytest; "
            "tar -xf /tmp/t12_repo.tar -C /tmp/t12_pytest; cd /tmp/t12_pytest; "
            "PYTHONPATH=/tmp/t12_pytest:/tmp/t12_pytest/ai-rca-service python -m pytest tests -q -rs -p no:cacheprovider"
        )
        res = run_capture([docker_exe(), "exec", "mage-etl", "bash", "-lc", inner], None, timeout=1800)
        res["command"] = "docker exec mage-etl bash -lc 'cd /tmp/t12_pytest && PYTHONPATH=... python -m pytest tests -q -rs'"
        res["staged_repo_subset"] = stage_meta
        res["parsed"] = parse_pytest_summary(res["output_tail"])
        res["passed"] = res["exit_code"] == 0 and res["parsed"]["passed"] > 0 and res["parsed"]["failed"] == 0 and res["parsed"]["errors"] == 0
        # 清理容器内临时文件（不触碰挂载目录）
        subprocess.run([docker_exe(), "exec", "mage-etl", "bash", "-lc", "rm -rf /tmp/t12_pytest /tmp/t12_repo.tar"], capture_output=True, timeout=60)
        return res
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def run_web() -> dict[str, Any]:
    npm = shutil.which("npm.cmd") or shutil.which("npm") or "npm"
    res = run_capture([npm, "test", "--", "--run"], _REPO_ROOT / "web-dashboard", timeout=300)
    res["command"] = "cd web-dashboard && npm test -- --run"
    res["parsed"] = parse_vitest_summary(res["output_tail"])
    res["passed"] = res["exit_code"] == 0 and res["parsed"]["tests_passed"] > 0 and res["parsed"]["tests_failed"] == 0
    return res


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", nargs="*", default=None, choices=["host", "ai-rca", "mage-etl", "web"])
    parser.add_argument("--out", default=str(_LOGS_DIR / "t12_test_results.json"))
    args = parser.parse_args()
    out_path = Path(args.out)
    existing: dict[str, Any] = {}
    if out_path.exists():
        try:
            existing = json.loads(out_path.read_text(encoding="utf-8")).get("ends") or {}
        except Exception:  # noqa: BLE001
            existing = {}
    runners: list[tuple[str, Any]] = [
        ("host", run_host), ("ai-rca", run_ai_rca), ("mage-etl", run_mage_etl), ("web", run_web),
    ]
    ends: dict[str, Any] = dict(existing)
    errors: list[str] = []
    for name, fn in runners:
        if args.only and name not in args.only:
            continue
        print(f"[T12 tests] running {name} ...", flush=True)
        try:
            ends[name] = fn()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{name}: {exc}")
            ends[name] = {"passed": False, "exit_code": None, "error": str(exc)}
        print(f"[T12 tests] {name}: passed={ends[name].get('passed')} exit={ends[name].get('exit_code')} duration={ends[name].get('duration_sec')}s parsed={ends[name].get('parsed')}", flush=True)
    evidence = {
        "task": "T12",
        "title": "T12 四端全量测试结果（host / ai-rca / mage-etl(含 Spark 集成) / web-dashboard Vitest）",
        "generated_at": now_iso(),
        "ends": ends,
        "errors": errors,
        "summary": {
            "all_four_passed": all(bool((ends.get(k) or {}).get("passed")) for k in ("host", "ai-rca", "mage-etl", "web")),
            "host": (ends.get("host") or {}).get("parsed"),
            "ai_rca": (ends.get("ai-rca") or {}).get("parsed"),
            "mage_etl": (ends.get("mage-etl") or {}).get("parsed"),
            "web": (ends.get("web") or {}).get("parsed"),
        },
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"out": str(out_path), "summary": evidence["summary"], "errors": errors}, ensure_ascii=False, indent=2))
    return 0 if evidence["summary"]["all_four_passed"] and not errors else 1


if __name__ == "__main__":
    sys.exit(main())