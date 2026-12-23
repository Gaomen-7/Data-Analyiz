"""T10 Vue3 看板契约与部署约束单测（宿主机会执行全部用例；ai-rca 容器未挂载 web-dashboard 时整模块 skip）。

校验点：
  1) docker-compose web 服务 mem_limit 0.5g（512MiB）、healthcheck、depends_on ai-rca，且既有 5 容器 mem_limit 未被改动、全栈合计 10.0 GiB；
  2) Nginx 配置：静态托管 SPA、/api 前缀反代 ai-rca:8000、/api/health 映射、/healthz、无外部 CDN 依赖；
  3) Dockerfile 多阶段构建（Node 构建 → nginx:alpine 运行态）；
  4) .gitignore 管控 node_modules / dist / .vite，源码禁止 Mock 假数据、必须走真实 /api/* 前缀与 DRILL 隔离头；
  5) 前端源码包含 4 视图、护栏状态标识、口径脚注与数据来源标签。
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = next(
    (cand for cand in (Path.cwd(), Path(__file__).resolve().parents[1])
     if (cand / "docs" / "task_dag.md").exists()),
    Path(__file__).resolve().parents[1],
)
_WEB_DIR = _REPO_ROOT / "web-dashboard"
_COMPOSE = _REPO_ROOT / "docker-compose.yml"

pytestmark = pytest.mark.skipif(
    not _WEB_DIR.exists() or not _COMPOSE.exists(),
    reason="web-dashboard 未挂载到当前运行环境（如 ai-rca 容器内全量 pytest），跳过 T10 契约测试",
)

EXPECTED_EXISTING_LIMITS = {
    "mage-etl": "4.5g",
    "mssql-source": "2g",
    "mongo-source": "0.8g",
    "pg-meta-source": "0.7g",
    "ai-rca": "1.5g",
}


def _parse_gib(limit: str) -> float:
    s = str(limit).strip().lower()
    if s.endswith("g"):
        return float(s[:-1])
    if s.endswith("m"):
        return float(s[:-1]) / 1024.0
    raise AssertionError(f"unexpected mem_limit format: {limit!r}")


def _compose() -> dict:
    return yaml.safe_load(_COMPOSE.read_text(encoding="utf-8"))


def test_compose_web_service_and_memory_budget():
    services = _compose()["services"]
    assert set(services) == set(EXPECTED_EXISTING_LIMITS) | {"web"}

    web = services["web"]
    assert web["container_name"] == "web-dashboard"
    assert web["build"]["context"] == "./web-dashboard"
    assert str(web["mem_limit"]) == "0.5g"
    assert web["healthcheck"]["test"]
    assert "ai-rca" in web["depends_on"]
    assert any("80" in str(p) for p in web["ports"])

    # 既有 5 容器 mem_limit 未被改动
    for name, expected in EXPECTED_EXISTING_LIMITS.items():
        assert str(services[name]["mem_limit"]) == expected, f"{name} mem_limit changed"

    total = sum(_parse_gib(str(svc["mem_limit"])) for svc in services.values())
    assert total == pytest.approx(10.0, abs=1e-9), f"stack mem_limit total={total} GiB != 10.0 GiB"


def test_nginx_proxies_api_and_serves_spa_without_cdn():
    conf = (_WEB_DIR / "nginx.conf").read_text(encoding="utf-8")
    assert "proxy_pass http://ai-rca:8000;" in conf
    assert "proxy_pass http://ai-rca:8000/health;" in conf
    assert "location = /api/health" in conf
    assert "location /api/" in conf
    assert "try_files $uri $uri/ /index.html;" in conf
    assert "location = /healthz" in conf
    # 仅允许容器内反代目标 ai-rca；不允许任何外部 CDN / 外网域名（跳过 # 注释行后扫描全部指令）
    code = "\n".join(ln for ln in conf.splitlines() if not ln.lstrip().startswith("#"))
    urls = sorted(set(re.findall(r"https?://[A-Za-z0-9._:/-]+", code)))
    assert urls == ["http://ai-rca:8000", "http://ai-rca:8000/health"]


def test_dockerfile_is_multistage_and_lightweight():
    df = (_WEB_DIR / "Dockerfile").read_text(encoding="utf-8")
    froms = re.findall(r"^FROM\s+(.+)$", df, flags=re.M)
    assert len(froms) == 2
    assert froms[0].startswith("node:") and "AS build" in froms[0]
    assert froms[1].startswith("nginx:") and "AS runtime" in froms[1]
    assert "npm ci" in df and "npm run build" in df
    assert "COPY --from=build /app/dist /usr/share/nginx/html" in df


def test_gitignore_blocks_frontend_build_artifacts():
    gi = (_REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    for pattern in ("web-dashboard/node_modules/", "web-dashboard/dist/", "web-dashboard/.vite/"):
        assert pattern in gi


def test_index_html_has_no_external_assets():
    html = (_WEB_DIR / "index.html").read_text(encoding="utf-8")
    assert 'id="app"' in html
    assert "/src/main.js" in html
    refs = re.findall(r'(?:src|href)="([^"]+)"', html)
    assert refs, "index.html should reference local entry script"
    for ref in refs:
        assert not re.match(r"^(https?:)?//", ref), f"external asset not allowed: {ref}"
        assert not ref.startswith("http")


def test_frontend_source_contract_and_views():
    src = _WEB_DIR / "src"
    required = [
        "main.js",
        "App.vue",
        "styles.css",
        "api/client.js",
        "utils/format.js",
        "utils/labels.js",
        "utils/markdown.js",
        "components/TopBar.vue",
        "components/EtlPanel.vue",
        "components/QualityPanel.vue",
        "components/TrendSparkPanel.vue",
        "components/RcaPanel.vue",
        "components/RcaDetail.vue",
        "components/EChart.vue",
    ]
    for rel in required:
        assert (src / rel).exists(), f"missing frontend file: {rel}"

    app = (src / "App.vue").read_text(encoding="utf-8")
    for comp in ("TopBar", "EtlPanel", "QualityPanel", "TrendSparkPanel", "RcaPanel", "RcaDetail"):
        assert f"./components/{comp}.vue" in app
    for marker in ("口径与数据来源脚注", "SYNTHETIC_OLIST_SCHEMA", "RULE_FALLBACK", "BLOCKED_SQL", "BLOCKED_NUM", "不等于 LLM 结论"):
        assert marker in app, f"App.vue should declare {marker}"

    client = (src / "api/client.js").read_text(encoding="utf-8")
    for endpoint in ("/api/health", "/api/dashboard/overview", "/api/rca/analyze", "/api/demo/simulate-fallback"):
        assert endpoint in client, f"api client missing {endpoint}"
    assert "X-Record-Class" in client and "X-Run-Id" in client
    assert "DRILL" in client
    assert "force_fallback" in client
    assert "fetch(" in client

    labels = (src / "utils/labels.js").read_text(encoding="utf-8")
    for status in ("AI_VERIFIED", "RULE_FALLBACK", "PASS", "TIMEOUT_FALLBACK", "BLOCKED_SQL", "BLOCKED_NUM"):
        assert status in labels, f"labels missing guardrail status {status}"
    assert "SYNTHETIC_OLIST_SCHEMA" not in labels  # 来源标签由数据/页面声明，不靠 labels 硬编码数据

    rca_panel = (src / "components/RcaPanel.vue").read_text(encoding="utf-8")
    assert "analyzeRca" in rca_panel and "simulateFallback" in rca_panel
    assert "DRILL" in rca_panel
    assert "forceFallback" in rca_panel

    rca_detail = (src / "components/RcaDetail.vue").read_text(encoding="utf-8")
    for marker in ("不是大模型生成的结论", "TreeSHAP", "复制 SQL", "data-citation", "相似度"):
        assert marker in rca_detail, f"RcaDetail missing {marker}"

    trend = (src / "components/TrendSparkPanel.vue").read_text(encoding="utf-8")
    for marker in ("Spark 倾斜调优 A/B 对比", "headline_1x", "is_anomaly"):
        assert marker in trend

    quality = (src / "components/QualityPanel.vue").read_text(encoding="utf-8")
    for marker in ("type: 'radar'", "六维", "rules"):
        assert marker in quality

    etl = (src / "components/EtlPanel.vue").read_text(encoding="utf-8")
    for marker in ("PostgreSQL", "SQL Server", "MongoDB", "_DRILL", "gov_etl_runs"):
        assert marker in etl


def test_frontend_unit_tests_present():
    tests_dir = _WEB_DIR / "tests"
    files = sorted(p.name for p in tests_dir.glob("*.test.js"))
    assert {"format.test.js", "labels.test.js", "markdown.test.js", "client.test.js"}.issubset(set(files))
    pkg = yaml.safe_load((_WEB_DIR / "package.json").read_text(encoding="utf-8"))
    assert "test" in pkg["scripts"] and "build" in pkg["scripts"]
    assert {"vue", "echarts", "element-plus"}.issubset(set(pkg["dependencies"]))


def test_t10_verification_scripts_present():
    """T10 验收脚本（HTTP 联调 / 6 容器资源峰值 / 可选无头 UI）需随仓库交付且声明隔离与预算断言。"""
    acceptance = (_WEB_DIR / "verify_t10.py").read_text(encoding="utf-8")
    assert "t10_acceptance_stats.json" in acceptance
    assert "run_id LIKE 't10-%'" in acceptance and "record_class = 'PROD'" in acceptance
    assert "/api/dashboard/overview" in acceptance and "/api/rca/analyze" in acceptance and "/api/demo/simulate-fallback" in acceptance
    assert "X-Record-Class" in acceptance and "DRILL" in acceptance

    resource = (_WEB_DIR / "verify_t10_resource.py").read_text(encoding="utf-8")
    assert "t10_resource_peak.json" in resource
    assert "docker" in resource and "stats" in resource
    assert "10.0" in resource and "0.5" in resource and "t9_resource_peak.json" in resource
    assert "unchanged_since_t9" in resource

    ui = (_WEB_DIR / "verify_t10_ui.cjs").read_text(encoding="utf-8")
    assert "playwright-core" in ui and "t10-ui-" in ui and "all_checks_passed" in ui
    assert not any(p in ui for p in ("mockOverview", "MOCK_", "hardcode"))