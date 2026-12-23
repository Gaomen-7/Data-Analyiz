"""T12 收尾冻结契约单测（宿主机执行；校验 mage-etl 镜像固化与 6 服务 127.0.0.1 端口绑定）。"""
from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[1]
_COMPOSE = _REPO_ROOT / "docker-compose.yml"
_MAGE_DOCKER_DIR = _REPO_ROOT / "docker" / "mage-etl"

pytestmark = pytest.mark.skipif(
    not _COMPOSE.exists() or not _MAGE_DOCKER_DIR.exists(),
    reason="docker-compose.yml / docker 目录未挂载到当前运行环境（如 ai-rca 容器内全量 pytest），跳过 T12 契约测试",
)


def _compose() -> dict:
    return yaml.safe_load(_COMPOSE.read_text(encoding="utf-8"))


def test_all_six_services_bind_host_ports_to_loopback_only():
    services = _compose()["services"]
    assert set(services) == {"pg-meta-source", "mssql-source", "mongo-source", "mage-etl", "ai-rca", "web"}
    expected_container_ports = {
        "pg-meta-source": "5432",
        "mssql-source": "1433",
        "mongo-source": "27017",
        "mage-etl": "6789",
        "ai-rca": "8000",
        "web": "80",
    }
    for name, cport in expected_container_ports.items():
        ports = [str(p) for p in (services[name].get("ports") or [])]
        assert len(ports) == 1, f"{name} should expose exactly one host port, got {ports}"
        mapping = ports[0]
        assert mapping.startswith("127.0.0.1:"), f"{name} host port must bind 127.0.0.1 only, got {mapping}"
        assert mapping.endswith(f":{cport}"), f"{name} container port mismatch: {mapping}"


def test_mage_etl_service_builds_baked_image_and_keeps_mem_limit():
    svc = _compose()["services"]["mage-etl"]
    assert svc["build"]["context"] == "./docker/mage-etl"
    assert svc["build"]["dockerfile"] == "Dockerfile"
    assert svc["image"] == "mage-etl:t12"
    assert str(svc["mem_limit"]) == "4.5g"
    assert svc["container_name"] == "mage-etl"


def test_mage_etl_dockerfile_bakes_java_spark_pytest_and_ml_deps():
    df = (_MAGE_DOCKER_DIR / "Dockerfile").read_text(encoding="utf-8")
    assert not df.lstrip().startswith("# syntax="), "avoid dockerfile frontend pull from unreachable Docker Hub"
    assert re.search(r"^FROM\s+mageai/mageai:latest\s*$", df, flags=re.M)
    assert "openjdk-17-jre-headless" in df
    assert "requirements.txt" in df and "requirements-test.txt" in df
    req = (_MAGE_DOCKER_DIR / "requirements.txt").read_text(encoding="utf-8")
    for pin in ("pyspark==3.5.3", "pytest==9.2.0", "xgboost==2.1.4", "shap==0.49.1"):
        assert pin in req, f"Dockerfile requirements missing {pin}"
    req_test = (_MAGE_DOCKER_DIR / "requirements-test.txt").read_text(encoding="utf-8")
    for pin in ("fastapi==0.162.5", "sqlglot==30.41.0", "chromadb==1.5.9", "click==8.1.8"):
        assert pin in req_test, f"Dockerfile test requirements missing {pin}"


def test_mage_etl_stack_memory_budget_still_10gib():
    services = _compose()["services"]
    expected = {
        "pg-meta-source": "0.7g", "mssql-source": "2g", "mongo-source": "0.8g",
        "mage-etl": "4.5g", "ai-rca": "1.5g", "web": "0.5g",
    }
    for name, limit in expected.items():
        assert str(services[name]["mem_limit"]) == limit


def test_readme_documents_loopback_binding_and_baked_mage_image():
    readme = (_REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert "127.0.0.1" in readme
    assert "mage-etl:t12" in readme or "docker/mage-etl" in readme
    # 不得再宣称端口映射到 0.0.0.0 是当前状态
    assert "0.0.0.0" not in readme.replace("`0.0.0.0`", "")


def test_t12_verification_scripts_present():
    for rel in ("web-dashboard/verify_t12.py", "web-dashboard/verify_t12_tests.py", "web-dashboard/verify_t12_resource.py"):
        assert (_REPO_ROOT / rel).exists(), f"missing {rel}"
    v = (_REPO_ROOT / "web-dashboard" / "verify_t12.py").read_text(encoding="utf-8")
    assert "t12_pre_rebuild_baseline.json" in v and "t12_final_acceptance.json" in v
    assert "127.0.0.1" in v and "repo_hygiene" in v