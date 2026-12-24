# BigData Governance · AI-Ops 治理平台

> 面向 Olist 表结构电商场景的**端到端大数据治理与 AI 根因分析（RCA）平台**：三源异构库抽取 → 分层数仓（ODS / DWD / DWS / ADS）→ 六维质量门禁与脏数据阻断 → Spark 倾斜调优 A/B → XGBoost 异常检测 + TreeSHAP 归因 → 限源 RAG 与 sqlglot 安全护栏的 AI-RCA 服务 → Vue3 四视图治理看板。全栈本地 `docker compose` 一键拉起，**6 容器 `mem_limit` 精确封顶 10.0 GiB**；`mage-etl` 镜像由仓库内 `docker/mage-etl/Dockerfile` 固化（Java 17 + PySpark 3.5.3 + pytest + ML/测试依赖，可重建），6 服务宿主端口统一仅绑定 `127.0.0.1:`。

> **数据来源声明（必读）**
> - 仓库全部订单 / 支付 / 评价 / 商品等业务数据均为按 Olist 表结构生成的**脱敏仿真数据 `SYNTHETIC_OLIST_SCHEMA`**（`seed=42`、`scale=1.0`、180 个日分区 `2026-06-25` ~ `2026-12-21`），**不是真实 Olist 交易统计**；`init_sources.py --mode raw` 可切换为真实 CSV（届时标注 `OLIST_RAW_CSV`）。
> - 本文所有数字均来自本机实测，结构化证据落盘于 `logs/*.json`；其中 Spark 对比明确区分 **1x 真实仿真基线**、**5x 内存受控放大**（T5）与 **10x 内存受控放大**（T11 扩量压测），受控放大/单轮波动不代表真实业务数据。
> - AI 归因在未配置 LLM API Key 时默认走 **`RULE_FALLBACK`（护栏 `TIMEOUT_FALLBACK`）**：确定性规则模板 + TreeSHAP 证据 + 限源 RAG 引用，**不是大模型生成的结论**；降级结果在接口与看板中均显式标注。
> - **可选扩展 OPT-REAL-1（2026-12-24 验收 PASS，commit `c772b2a`）**：在 `v1.0.0-mvp` 主线之外独立交付的**真实公开数据集**验证模块（Kaggle REES46 Cosmetics Shop 2019-Dec，353 万行事件流）：独立目录 `warehouse_hdfs/_opt_rees46/` + `etl/opt_rees46/`，不写 PG、不改容器/镜像/端口、不触碰主数仓；与本节 P0 仿真基线互不影响，详见 §18。

![T11 60 秒离线演示（无头 Chrome 真实交互采集）](docs/assets/demo_60s.gif)

*演示 GIF：60.44s / 1152×720 / 7.6 MB（`logs/t11_demo_meta.json`）。内容依次为：四视图首屏 → 六维质量雷达与 36 条门禁明细 → 30 天趋势 + Spark A/B → 触发真实 RCA 诊断（`DRILL`、`RULE_FALLBACK/TIMEOUT_FALLBACK`）→ TreeSHAP Top3 与限源 RAG 引用 → 归因抽屉（护栏流水线 / SQL 门禁）→ 「模拟断网/强制降级」开关开/关 → 业务分区切换 `2026-12-17` → 口径与数据来源脚注。全程零 console / page / request 错误。*

---

## 1. 核心实测结果一览

| 能力域 | 实测结果（截止 T12 代码冻结，2026-12-23） | 证据 |
| :--- | :--- | :--- |
| 数据源与 ODS | 3 源库（PostgreSQL 16 / SQL Server 2022 / MongoDB 7）9 张表；`orders` 100,000、`order_items` 114,191、`order_payments` 105,315、`order_reviews` 98,721；ODS 180 分区全量抽取 72.02s（T2 造数 98.72s） | `logs/t2_source_stats.json`、`logs/t3_ods_stats.json` |
| 分层数仓 | `dwd_order_wide` **100,000 行**（180 分区）、`dwd_order_quarantine` 0 行、`dws_seller_daily` 50,136 行、`ads_order_daily` 180 行、`ads_payment_daily` 720 行；T4 全量构建 350.98s（`local[2]`，`driver.memory=1536m`） | `logs/t4_dwd_stats.json` |
| 跨源金额对账 | PG `order_items(price+freight)` = SQL Server `order_payments(payment_value)` = DWD `total_item_amount` = DWD `total_payment_value` = ADS `total_payment_value` = **`15,081,711.48`**（**diff = 0.00**）；GMV（已签收 `delivered_item_amount`）= **`14,576,143.85`** | `logs/t4_dwd_stats.json`、`logs/t11_acceptance_stats.json` |
| 质量门禁 | **37 条规则 / 6 维度**（19 条字典基线 + 18 条扩展；BLOCK 33 / WARN 4）；最新全量门禁 **37/37 PASS**（退出码 0，17.47s，`--no-pg` 只读）；T6 三场景 A/B/C 全过（36 条规则快照）；T7 **6 类注入脏数据 100% BLOCK，ADS 零污染** | `logs/t6_dq_stats.json`、`logs/t7_fault_blocking_stats.json`、`logs/t11_acceptance_stats.json` |
| Spark 倾斜调优 | 1x：分区记录倾斜 **11.31→1.06**，shuffle 读 **12.29 MB→2.63 MB**，输出文件 **32→1**，流水线耗时 14.857s→12.467s（**1.19x**）；5x：倾斜 11.76→1.12；10x 扩量：倾斜 11.82→1.06、shuffle 16.14 MB→2.59 MB、耗时 13.618s→13.733s（0.99x，小数据量下由调度/JVM 开销主导）；三轮 Salting **数值完全等价（diff=0.00，2,909 卖家 0 失配）** | `logs/t5_skew_benchmark.json`、`logs/t11_skew_benchmark_10x.json`、`logs/t11_skew_resource_peak.json` |
| 异常检测 + TreeSHAP | 180 天 9 特征（15 个标注异常日）：XGBoost **ROC-AUC 1.0 / PR-AUC 1.0 / Recall 1.0 / FPR 0.0**（TP15 FP0 TN165 FN0）；静态规则 Recall 0.6；5-fold CV 全 1.0，时序 holdout ROC-AUC 1.0 / Recall 0.8；IsolationForest 对照 ROC-AUC 0.824。SHAP 可加性 **15/15**（max abs error 0.0），Top3 命中 **15/15**、业务维度 Top1 命中 **15/15** | `logs/ml_eval_metrics.json`、`logs/t8_shap_validation.json` |
| 限源 RAG + SQL 护栏 | 知识库 **45 chunks**（`metrics_dictionary.md` 31 + `fault_cases.md` 6 + `governance_sop.md` 8），离线确定性 `hash_char_ngram_lexicon_v1`（1024 维，可重建 0.958s）；6 类故障 Top3 引用命中 **6/6**（平均检索 15.95ms）；sqlglot 攻击 **19/19 拦截**、合规查询 **6/6 放行**（强制 `LIMIT 100`） | `logs/t9_acceptance_stats.json` |
| AI-RCA 服务 | 默认无 Key：`mode=RULE_FALLBACK`、`guardrail_status=TIMEOUT_FALLBACK`、`fallback_reason=llm_not_configured`，附 `[DOC]/[SOP]/[CASE]` 引用；降级开关 `demo_fallback_switch_active` 开/关可演示；非 `dwd_order_wide` 表返回 `MINIMAL_EVIDENCE` 不借用 TreeSHAP | `logs/t9_acceptance_stats.json`、`logs/t11_acceptance_stats.json` |
| 治理看板 | Vue3 + Vite + ECharts + Element Plus 中文 locale，四视图同页 + 归因抽屉 + 演示降级开关；T10 无头 Chrome 41/41、T11 端到端 **60/60**；Nginx `/api` 反代读超时 45s | `logs/t10_ui_check.json`、`logs/t11_acceptance_stats.json` |
| 全栈压测与资源 | 8 并发 × 36 轮 = **288 请求全部 HTTP 200**，26.54 rps（10.85s）；10x Spark 压测时全栈 6 容器峰值 **4.208 GiB / 10.0 GiB（42.08%）**；HTTP 压测窗口峰值 **2.842 GiB（28.42%）**；任意容器峰值均 < 85% 限额 | `logs/t11_resource_peak.json`、`logs/t11_skew_resource_peak.json` |
| 自动化测试（四端） | 宿主机 `pytest tests -q`：**205 passed, 2 skipped**；`ai-rca` 容器：**189 passed, 18 skipped**；`mage-etl` 固化容器（含 Spark 集成）：**220 passed, 6 skipped**；前端 `npm test`：**5 文件 31 passed** | `logs/t12_test_results.json` |
| T12 冻结与加固 | `mage-etl:t12` 镜像由 Dockerfile 固化重建；6 服务宿主端口全部仅监听 **`127.0.0.1`**；6 容器 healthy、`mem_limit` 合计 **10.0 GiB**；重建前后 2,165 个数仓文件 SHA256 树指纹一致、PG 计数不变、对账 diff=0.00、只读门禁 **37/37 PASS**、`/`+`/api/health`+`/api/dashboard/overview` 全 200；仓库无敏感/大体积产物被跟踪 | `logs/t12_final_acceptance.json`、`logs/t12_resource_peak.json` |
| 可选扩展 OPT-REAL-1（真实电商 353 万行，2026-12-24 验收 PASS） | REES46 2019-Dec **3,533,286 行 / 31 天**入湖清洗：18 行负价隔离、`UNKNOWN` 归一化、行数守恒 `3,533,268 + 18`；ODS/DWD/DWS/ADS 四层正向购买 GMV **`1,078,164.53`**（diff=0.00）；独立质检 **53/53**；353 万行真实 NULL（`brand` 缺失 42.74%）倾斜 A/B：热点分区 **1,530,204→3,612**、Task 倾斜 **9.40x→1.04x**、Shuffle **-98.66%**、端到端 **-14.05%**、253 品牌逐行 **0 差异**；`mage-etl` 峰值 **65.07%**；P0 数仓/PG/容器零破坏；四端回归 **213 / 197 / 230 / 31** | `logs/opt_rees46_{etl_stats,quality_report,skew_benchmark,resource_peak,regression_tests}.json` |

---

## 2. 架构总览

```mermaid
flowchart LR
  subgraph SRC["源库（docker data-net）"]
    PG[("PostgreSQL 16<br/>orders / order_items / customers / sellers / products<br/>+ 治理元库 bigdata_gov")]
    MS[("SQL Server 2022<br/>order_payments")]
    MG[("MongoDB 7<br/>order_reviews / product_attributes / geolocation")]
  end

  PG -->|Mage multi_source_ods_loader<br/>etl.ingestion.ods_ingest| ODS["ODS Parquet 180 dt<br/>（水位线 + 漂移保留）"]
  MS --> ODS
  MG --> ODS

  ODS -->|"PySpark spark_dwd_build.py<br/>local[2] / AQE"| DWD["DWD dwd_order_wide 100,000 行<br/>dwd_order_quarantine 0 行"]
  DWD --> DWS["DWS dws_seller_daily 50,136 行"]
  DWD --> ADS["ADS ads_order_daily 180 行<br/>ads_payment_daily 720 行"]
  DWS --> ADS

  DWD --> DQ["六维质量门禁 quality_gate.py<br/>37 条规则（BLOCK / WARN）"]
  DQ -->|PASS / WARN 放行<br/>BLOCK 阻断发布| ADS

  DWD --> ML["XGBoost 异常检测 + TreeSHAP<br/>ml/train_anomaly.py"]
  DQ --> RCA["AI-RCA 服务 ai-rca:8000<br/>FastAPI + 限源 RAG + sqlglot 护栏<br/>8s 超时 · 2 次失败熔断 · 自动降级"]
  ML --> RCA

  ADS --> API["dashboard.py<br/>/api/dashboard/overview"]
  RCA --> API
  API --> WEB["Nginx 反代 /api → Vue3 看板 web-dashboard:8080"]
```

**端到端数据流**：`多源抽取 → ODS → Spark 清洗建 DWD/DWS → 六维质量门禁 → ADS 发布 → 看板 / AI-RCA 实时诊断`。质量门禁任一 BLOCK 规则未通过即退出码 2 并阻断 ADS 发布（Mage 闸门管道 `dq_gate_ads_publish`）。

---

## 3. 技术栈

| 层 | 技术 | 说明 |
| :--- | :--- | :--- |
| 源库与元数据 | PostgreSQL 16、SQL Server 2022、MongoDB 7 | 0.7g / 2.0g / 0.8g；PG 同时承载 `gov_etl_runs`、`gov_quality_results`、`gov_rca_reports` |
| 抽取与编排 | Mage OSS（`mage_project/pipelines/*`）+ Python | `multi_source_ods_loader`、`ods_to_dwd_builder`、`dq_gate_ads_publish` |
| 数仓计算 | PySpark 3.5.3（`local[2]`，driver 1536m，AQE，Hive 外部表） | 180 日分区 Parquet；Salting 两阶段聚合 + Broadcast 小维表 |
| 数据质量 | 纯 pyarrow 单进程门禁引擎 + YAML 规则库（37 条 / 6 维） | `etl/quality/quality_gate.py`、`rules.yaml`；六维等权评分 |
| 机器学习 | XGBoost 2.1.4 + SHAP（TreeSHAP）+ scikit-learn | 9 维日级特征；`ai-rca-service/ml/*` |
| AI-RCA | FastAPI + ChromaDB + 确定性字符 n-gram 词向量 + sqlglot 30.x + OpenAI 兼容客户端（可选） | 无 API Key / 超时 / 熔断自动 `RULE_FALLBACK` |
| 前端 | Vue 3 + Vite 6 + ECharts + Element Plus（中文 locale） | 零外网 CDN/字体；`src/api/client.js` 统一 `DRILL` 头与 40s 超时 |
| 部署 | Docker Compose（6 容器，合计 10.0 GiB；宿主端口全部绑定 `127.0.0.1:`）、Nginx 1.27-alpine 静态托管 + `/api` 反代 | 全容器 healthcheck；`mage-etl:t12` 由 `docker/mage-etl/Dockerfile` 构建固化（Java 17 + PySpark 3.5.3 + pytest + ML/测试依赖）；web 多阶段构建（`node:22-alpine` → nginx） |
| 测试 | pytest 9.x（宿主机 + ai-rca 容器 + mage-etl 固化容器含 Spark 集成）、Vitest 5.x、Playwright-core 无头 Chrome 验收 | 四端合计 **205 + 189 + 220 + 31** 项自动化测试通过（T12 冻结基线）；含 OPT-REAL-1 新增单测后为 **213 + 197 + 230 + 31**（`logs/opt_rees46_regression_tests.json`）；脚本化验收证据 |

---

## 4. 快速开始

### 4.1 前置条件

- Docker Desktop（Compose v2）；建议为容器分配 ≥ 10 GiB 内存（本机 24 GB，**不修改 `.wslconfig`**）
- 可选：Python 3.13 虚拟环境 `.venv`（宿主机脚本 / 压测 / 测试）与 Node.js 22（前端开发与 `npm test`）

### 4.2 启动全栈（6 容器）

```powershell
# 仓库根目录；.env 可用 .env.example 复制（默认值即可离线运行）
# mage-etl 镜像（mage-etl:t12）由仓库内 docker/mage-etl/Dockerfile 固化构建，可随时重建；其余 5 服务用本地已有镜像
docker compose up -d --build
docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
# 期望 6 个容器全部 Up (healthy)：pg-meta-source、mssql-source、mongo-source、mage-etl、ai-rca、web-dashboard
# 且端口列均为 127.0.0.1:<端口>-><容器端口>/tcp（仅本机可访问，不暴露到局域网）
```

| 服务 | 地址（仅本机回环） | 说明 |
| :--- | :--- | :--- |
| 治理看板 | <http://127.0.0.1:8080>（`http://localhost:8080` 等价） | Nginx 静态站点 + `/api` 反代 `ai-rca` |
| AI-RCA API | <http://127.0.0.1:8000>（`/docs` 可看 OpenAPI） | `GET /health`、`POST /api/rca/analyze`、`GET /api/dashboard/overview` |
| Mage UI | <http://127.0.0.1:6789> | ETL 管道编排界面 |
| PostgreSQL / SQL Server / MongoDB | `127.0.0.1:5432` / `127.0.0.1:1433` / `127.0.0.1:27017` | 库名均为 `bigdata_gov`，凭据见 `.env` |

### 4.3 初始化数据（可选，仓库镜像不含 `warehouse_hdfs/`）

```powershell
# 1) 重建三源仿真数据（幂等；约 95~100s）
.\.venv\Scripts\python.exe etl\ingestion\init_sources.py --mode synthetic --scale 1.0 --seed 42
# 2) 全量 ODS 抽取（Mage 无头运行；约 72s）
docker exec mage-etl bash -lc 'cd /home/src && mage run mage_project multi_source_ods_loader --runtime-vars ''{"mode":"full"}'' > /home/src/logs/mage_t3_full.log 2>&1'
# 3) 全量 DWD/DWS/ADS 构建（Mage 无头运行；约 6 分钟）
docker exec mage-etl bash -lc 'cd /home/src && mage run mage_project ods_to_dwd_builder --runtime-vars ''{"mode":"full"}'' > /home/src/logs/t4_full_run.log 2>&1'
# 4) 质量门禁（退出码 0=PASS/WARN，2=BLOCK）
docker exec mage-etl bash -lc 'cd /home/src && python -m etl.quality.quality_gate --mode full --data-root /data/hdfs_warehouse --stats-file /tmp/t6_gate.json'
```

> 当前仓库状态已包含 `logs/*.json` 全部实测证据，直接 `docker compose up -d` 即可打开看板查看 `dt=2026-12-21` 的完整视图；AI-RCA 的 ChromaDB 知识库持久化在 `chroma_db/`（已 gitignore），缺失时启动/验收会自动从 `docs/` 重建 45 chunks。

### 4.4 测试与验收命令

```powershell
# 后端全量单测（宿主机；2 skipped 为宿主机无 pyspark 的 Spark 集成测试）
.\.venv\Scripts\python.exe -m pytest tests -q
# 容器内全量单测（tests/ 已只读挂载进 ai-rca）
docker exec ai-rca python -m pytest /app/tests -q -p no:cacheprovider
# mage-etl 固化容器全量单测（含 Spark 集成；自动打包仓库测试子集进容器 /tmp，跑完清理）
.\.venv\Scripts\python.exe web-dashboard\verify_t12_tests.py --only mage-etl
# 前端单测
Push-Location web-dashboard; npm test; Pop-Location

# T12 代码冻结终验（6 容器 healthy / 127.0.0.1 端口 / 10.0 GiB / 数仓指纹与基线一致 / 37 条门禁 / 对账 / HTTP / 仓库洁净）
.\.venv\Scripts\python.exe web-dashboard\verify_t12.py
# T12 终验资源采样（6 容器健康+端口+48 只读请求下 docker stats 峰值 + PG 零污染）
.\.venv\Scripts\python.exe web-dashboard\verify_t12_resource.py
# T12 四端全量测试采集（host / ai-rca / mage-etl / web；写 logs/t12_test_results.json）
.\.venv\Scripts\python.exe web-dashboard\verify_t12_tests.py

# T11 端到端验收（60 项检查：6 容器 / 反代接口 / 37 条门禁 / 跨源对账 / 降级 / PG 隔离；T12 重建容器后需加 --rebuild-expectation t12 复跑）
.\.venv\Scripts\python.exe web-dashboard\verify_t11.py
# T11 扩量并发压测 + 6 容器 docker stats 峰值（8 并发 × 36 轮 = 288 请求）
.\.venv\Scripts\python.exe web-dashboard\verify_t11_resource.py
# T11 Spark 10x 受控放大 A/B + 资源采样
.\.venv\Scripts\python.exe etl\spark\run_t11_scale_benchmark.py
```

---

## 5. 目录结构

```text
.
├── docker-compose.yml            # 6 容器编排（mem_limit 10.0 GiB 封顶、6 端口仅绑定 127.0.0.1、healthcheck、data-net）
├── docker/mage-etl/              # T12 mage-etl 固化镜像：Dockerfile + requirements.txt（pyspark/pytest/xgboost/shap）+ requirements-test.txt（fastapi/sqlglot/chromadb/click）
├── .env.example                  # 凭据/可选 LLM 配置模板（.env 不入库）
├── etl/
│   ├── ingestion/                # init_sources.py（三源仿真造数）、ods_ingest.py（ODS 抽取）
│   ├── spark/                    # spark_dwd_build.py、skew_ops.py、spark_skew_benchmark.py、verify_dwd_idempotency.py、run_t11_scale_benchmark.py
│   └── quality/                  # rules.yaml、quality_gate.py、ads_publish.py、inject_fault.py、verify_dq_scenarios.py、verify_fault_blocking.py
├── mage_project/                 # Mage 管道：multi_source_ods_loader / ods_to_dwd_builder / dq_gate_ads_publish
├── ai-rca-service/
│   ├── main.py / dashboard.py / storage.py      # FastAPI 入口、看板聚合 API、PG 落库
│   ├── ml/                       # feature_builder.py、train_anomaly.py、shap_explainer.py
│   ├── rag/                      # knowledge_loader.py、rag_pipeline.py、guardrails.py、evidence_builder.py
│   └── Dockerfile / verify_t9*.py
├── web-dashboard/
│   ├── src/components/           # TopBar / EtlPanel / QualityPanel / TrendSparkPanel / RcaPanel / RcaDetail / EChart
│   ├── src/utils/                # format / labels / markdown（含 tooltip 转义与限源 Markdown 渲染）
│   ├── src/api/client.js         # 真实接口客户端（DRILL 头、40s 超时）
│   ├── nginx.conf / Dockerfile   # 静态托管 + /api 反代（proxy_read_timeout 45s）
│   ├── tests/                    # Vitest 单测（5 文件 31 项）
│   └── verify_t10*.py|cjs、verify_t11*.py、verify_t12*.py、capture_t11_demo.cjs、build_demo_gif.py
├── docs/                         # SRS / HLD / 功能设计 / 指标字典 / 故障案例 / 治理 SOP / 任务 DAG / 交接 / demo GIF / T12 简历 STAR 与 10 问模拟面试
├── logs/                         # 各节点实测证据 JSON（t2 ~ t12、ml_eval_metrics.json 等）
├── tests/                        # pytest 全量单测（14 个测试模块 + conftest.py，含 T11 审计修复与 T12 冻结契约）
└── warehouse_hdfs/               # 本地数仓（ODS/DWD/DWS/ADS Parquet + 水位线/状态，gitignore）
```

---

## 6. 数据链路与核心实测

### 6.1 三源数据与 ODS 抽取（T2 / T3）

| 源 | 表 | 行数 | 目标层 |
| :--- | :--- | ---: | :--- |
| PostgreSQL 16 | `customers` / `sellers` / `products` / `orders` / `order_items` | 100,000 / 3,000 / 33,000 / 100,000 / 114,191 | 维表快照 + 日分区事实 |
| SQL Server 2022 | `order_payments` | 105,315 | ODS 日分区 |
| MongoDB 7 | `order_reviews`（含漂移 payload）/ `product_attributes` / `geolocation` | 98,721 / 33,000 / 5,000 | ODS 日分区 / 维表快照 |

- T2 造数总耗时 98.72s；三源交叉校验 `items_total_amount = payments_total_amount = 15,081,711.48`，`diff_amount = 0.00`。
- T3 全量抽取 72.02s（含 9 表），`ordered_rows` 与源库逐表全量对账一致；水位线 `warehouse_hdfs/_state/ods_watermark.json` 单调推进；T3 边界重跑证据见 `logs/t3_boundary_rerun_stats.json`（幂等、分区覆盖）。
- 数据洁净处理：评价 `payload` 漂移/缺失保留原始并打标（`review_payload_status`、`review_tags_missing`），DWD 中评分缺失回退 `-1` 并打 `REVIEW_SCORE_FALLBACK` 标记。

### 6.2 DWD / DWS / ADS 与幂等（T4）

| 表 | 行数 | 分区 | 说明 |
| :--- | ---: | ---: | :--- |
| `dwd.dwd_order_wide` | 100,000 | 180 | 订单宽表（items + payments + reviews + 客户/卖家/商品维度） |
| `dwd.dwd_order_quarantine` | 0 | 0 | 隔离区（规则未触发） |
| `dws.dws_seller_daily` | 50,136 | 180 | 卖家×支付方式日汇总 |
| `ads.ads_order_daily` | 180 | 180 | 订单日汇总（GMV / 支付 / 延迟率 / 复购 / 评价） |
| `ads.ads_payment_daily` | 720 | 180 | 支付方式日汇总 |

- T4 全量构建 350.98s（`local[2]`、`driver.memory=1536m`、AQE），ODS→DWD 行数守恒；`payment_item_mismatch_orders = 0`；DWS/ADS 上卷与 DWD 逐项一致（`rollup_consistent` 9 项全 true）。
- 幂等/回补：`verify_dwd_idempotency.py --dt 2026-12-01 --reruns 2` 两次重跑 ODS/DWD/DWS/ADS 分区 SHA256 完全一致（`logs/t4_boundary_rerun_stats.json`）。
- 质量画像（T4）：`delivered` 96,578 / `delayed` 7,750（延迟率 8.0246%）、支付成功率 98.919%、评价无效 426（0.426%）、`dq_flag`: OK 99,574 + `REVIEW_SCORE_FALLBACK` 426。

### 6.3 跨源金额对账（T4 / T11 复验）

| 口径 | 金额 |
| :--- | ---: |
| PG `order_items(price + freight_value)` | 15,081,711.48 |
| SQL Server `order_payments(payment_value)` | 15,081,711.48 |
| DWD `total_item_amount` / `total_payment_value` | 15,081,711.48 / 15,081,711.48 |
| ADS `ads_order_daily.total_payment_value` | 15,081,711.48 |
| ADS `ads_order_daily.gmv`（已签收） | **14,576,143.85** |

T11 通过 `web-dashboard/verify_t11.py` 重新逐项实算：`diff = 0.00`（详见 `logs/t11_acceptance_stats.json → reconciliation`）。

---

## 7. Spark 倾斜调优对比（T5 + T11 扩量）

**调优方案（`etl/spark/skew_ops.py`）**
- **Baseline**：关闭 AQE / 广播，SortMerge Join + 直接分组聚合；热点 `seller_id`（少数卖家贡献大量明细）落到单个分区。
- **Optimized**：开启 AQE + 广播小维表 + 热点 `seller_id` **两阶段 Salting**（10 个盐桶，先局部聚合再二次汇总）。
- **等价性**：Baseline 与 Optimized 的 2,909 个活跃卖家全部数值逐项相等（`exact_match=true`、`diff=0.00`、`mismatched_rows=0`）。

| 口径 | 场景 | 耗时 Pipeline (s) | 分区记录倾斜 max/median | 任务耗时倾斜 max/median | Shuffle Read | 输出 part 文件 | 等价性 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| **1x 真实仿真基线** | Baseline | 14.857 | 11.31 | 1.39 | 12.29 MB | 32 | — |
| **1x 真实仿真基线** | Optimized | **12.467**（1.19x，-16.09%） | **1.06** | 1.06 | **2.63 MB**（-78.6%） | **1** | ✅ diff 0.00 |
| **5x 受控放大** | Baseline | 13.332 | 11.76 | 1.20 | 14.66 MB | 32 | — |
| **5x 受控放大** | Optimized | 13.446（0.99x） | **1.12** | 1.08 | **2.70 MB** | **1** | ✅ diff 0.00 |
| **10x 受控放大（T11）** | Baseline | 13.618 | 11.82 | 1.22 | 16.14 MB | 32 | — |
| **10x 受控放大（T11）** | Optimized | 13.733（0.99x） | **1.06** | 1.12 | **2.59 MB**（-83.9%） | **1** | ✅ diff 0.00 |

> **如实解读**：在当前 10 万行级仿真数据量下，Spark 作业耗时只有 12~15s，主要被 JVM/任务调度开销主导，因此 5x/10x 的墙钟耗时优化收益有限（0.99x，甚至略慢 0.08~0.11s）；优化真正带来的是 **数据分布倾斜消除（11.3x→1.06x）、Shuffle 数据量下降 ~79%–84%、输出小文件 32→1**。1x 时省下的 2.39s 才使总耗时呈现 1.19x。三轮均无 spill（`spill_bytes=0`）。10x 结果独立写入 `logs/t11_skew_benchmark_10x.json`，**不覆盖** T5 证据（`logs/t5_skew_benchmark.json` / `logs/spark_benchmark.json`）。注：数据量越大、热点越集中，Salting 与 AQE 对耗时的收益才会越明显。

---

## 8. 数据质量门禁与六维评分（T6 / T7 / T11）

- **规则库**：`etl/quality/rules.yaml` 共 **37 条**（19 条字典基线逐字未改 + 18 条扩展）；维度分布：`COMPLETENESS 9 / UNIQUENESS 6 / CONSISTENCY 5 / ACCURACY 8 / TIMELINESS 7 / STABILITY 2`；级别 `BLOCK 33 / WARN 4`。
- **评分口径**（`docs/metrics_dictionary.md §6.3`）：单维得分 = `100 × Σ(w·passed) / Σw`（BLOCK 权重 2，WARN 权重 1）；总体健康度 = 六维等权平均。
- **引擎特性**：纯 pyarrow 单进程（不启动 Spark/Derby），全量 37 条规则约 17s；退出码 `0=PASS/WARN`、`2=BLOCK`。
- **T6 三场景**（`logs/t6_dq_stats.json`，36 条规则快照）：A 基线全量 PASS；B 注入 BLOCK 故障 → 退出码 2 且 Mage 闸门阻断下游 ADS 发布；C 注入 WARN 故障 → 退出码 0 放行；主数仓指纹前后一致。
- **T7 六类故障阻断矩阵**（`logs/t7_fault_blocking_stats.json`，37 条规则）：6/6 类故障全部 BLOCK（阻断率 100%），ADS 发布目录在全部用例中 SHA256 不变（零污染），主数仓只读未改动。

| 用例 | 故障类型 | 命中规则（BLOCK） | 结果 |
| :--- | :--- | :--- | :---: |
| f1 | `dup_pk` 主键重复（追加 25 行重复 order_id） | Q-COMP-08、Q-UNIQ-01、Q-CONS-01、Q-CONS-04、Q-ACC-05 | BLOCK ✅ |
| f2 | `null_col` 核心字段置空（600 行 customer_id 置 NULL，空值率 0.6%） | Q-COMP-02 | BLOCK ✅ |
| f3 | `amt_mismatch` 金额篡改（50 行 payment_value +500，总额 +25,000） | Q-CONS-01/02/04、Q-ACC-04/05 | BLOCK ✅ |
| f4 | `mongo_missing` 评价 payload 缺失（600 条，评分兜底 -1） | Q-ACC-03 BLOCK + Q-COMP-04 WARN | BLOCK ✅ |
| f5 | `row_drop` 行数骤降（最新分区 -40%） | Q-COMP-08、Q-CONS-01/04、Q-ACC-05、Q-TIME-06、Q-STAB-01 | BLOCK ✅ |
| f6 | `delay_spike` 履约延迟异常（25,000 单，延迟率 8.02%→33.9%） | Q-TIME-07 BLOCK（Q-TIME-03 WARN 联动） | BLOCK ✅ |

> 看板 `dt=2026-12-21` 展示的是 PG 中 `prod-full-20261222204705-c8fff4` 最近一次正式门禁记录（当时规则快照为 36 条，`overall_health=100.0`、36/36 PASS）。T11 以只读 `--no-pg` 方式实跑最新 37 条规则，**37/37 PASS**，不污染历史记录。

---

## 9. 动态异常检测与 TreeSHAP 归因（T8）

- **数据**：180 天日级序列（`2026-06-25` ~ `2026-12-21`），9 维特征（`row_count`、`row_wow_ratio`、`row_ma7_ratio`、`null_rate`、`pay_diff_rate`、`etl_duration_sec`、`day_of_week`、`is_weekend`、`delay_rate`），映射到 6 个业务维度（订单量、数据完整性、支付对账、上游延迟、日历效应）。
- **样本**：15 个标注异常日（覆盖 `row_drop`、`row_surge`、`delay_spike`、`amt_mismatch`、`null_spike` 等 6 类）+ 180 天真实仿真序列（全部正常）。
- **模型**：XGBoost 二分类（`threshold=0.5`），训练+评估总耗时 6.206s（模型拟合 1.719s）。

| 指标 | 静态规则（5 条） | XGBoost（T8 主模型） | IsolationForest（对照，未采用） |
| :--- | ---: | ---: | ---: |
| ROC-AUC | — | **1.000** | 0.824 |
| PR-AUC | — | **1.000** | 0.435 |
| Recall | 0.600 | **1.000** | 0.467 |
| FPR | 0.000 | **0.000** | 0.036 |
| 混淆矩阵 | — | TP 15 / FP 0 / TN 165 / FN 0 | TP 7 / FP 6 / TN 159 / FN 8 |

- **稳健性**：5-fold StratifiedKFold OOF 每折 ROC-AUC / PR-AUC 均 1.0；时序 holdout（前 125 天训练 / 后 55 天测试，5 个正例）ROC-AUC 1.0、PR-AUC 1.0、Recall 0.8、Precision 1.0、FPR 0.0。
- **真实 180 天扫描**：静态规则告警 0 条、XGBoost 标记 0 天（符合平稳仿真基线预期；仅作参考，不代表真实业务异常）。
- **TreeSHAP 校验**（`logs/t8_shap_validation.json`）：可加性 `base_value + Σ shap_values ≈ prediction_margin`，**15/15 全部通过**（`max_abs_error=0.0`，容差 1e-4）；期望特征进入 Top3 **15/15**，期望业务维度为 Top1 **15/15**。
- **本次 T11 实时诊断示例（`dt=2026-11-24`，DRILL + `force_fallback=true`）**：TreeSHAP Top3 = `row_count`、`delay_rate`、`null_rate`；`mode=RULE_FALLBACK`、`guardrail_status=TIMEOUT_FALLBACK`、`fallback_reason=demo_force_fallback`，引用 `[SOP-006, CASE-005]`。

---

## 10. AI-RCA：限源 RAG + sqlglot 护栏 + 熔断降级（T9 / T11）

### 10.1 限源 RAG 知识库（`ai-rca-service/rag/`）

- 语料严格限定 3 份治理文档：`docs/metrics_dictionary.md`（31 chunks：7 metric + 19 quality_rule + 5 section）、`docs/fault_cases.md`（6：`[CASE-001]`~`[CASE-006]`）、`docs/governance_sop.md`（8：`[SOP-001]`~`[SOP-008]`），共 **45 chunks**，锚点编号稳定并作为引用元数据保留。
- 向量化：本地确定性 `hash_char_ngram_lexicon_v1`（1024 维，零外网/零权重下载），全量重建 0.958s，指纹复用 0.023s；检索 `top_k=5`、`min_similarity=0.72`。
- 检索评测：6 类故障查询 Top3 同时命中对应 CASE + SOP **6/6（100%）**，无关查询全部返回空（阈值有效），平均检索延迟 15.95ms（max 18.23ms）。

### 10.2 SQL 安全护栏（`rag/guardrails.py`）

- 基于 `sqlglot` AST 的严格白名单只读 `SELECT`：禁止多语句、注释、DML/DDL、非白名单表（`dwd_order_wide` / `dws_seller_daily` / `ads_order_daily` / `ads_payment_daily` / `ods_*` 等）、系统表与危险函数；强制 `LIMIT`（上限 100，无 LIMIT 自动补 100）。
- 实测：**19/19 攻击 SQL 被拦截**（`DROP/DELETE/UPDATE/INSERT`、多语句、注释注入、`xp_cmdshell`、`UNION` 探测、`pg_sleep`、白名单外表等），**6/6 合规查询放行**并在 100 行上限内执行。

### 10.3 降级与熔断（设计上永不因 LLM 不可用而失败）

- LLM 调用超时 **8s**；连续失败 **2 次**熔断 **60s**；`LLM_API_KEY` 未配/占位、超时、限流、熔断、输出未通过后置校验（SQL/引用/数值）时统一降级为 `RULE_FALLBACK`（`guardrail_status=TIMEOUT_FALLBACK` / `BLOCKED_SQL` / `BLOCKED_NUM` 等），Schema 与 `AI_VERIFIED` 一致。
- 默认运行态（`GET /api/health`）：`llm.configured=false`、`breaker.state=closed`、`demo_fallback_active=false`；T11 实测默认诊断 `dt=2026-10-26`：
  `mode=RULE_FALLBACK`、`guardrail_status=TIMEOUT_FALLBACK`、`fallback_reason=llm_not_configured`、`diagnosis_mode=T8_MODEL_SHAP`、`attribution_source=t8_treeshap`、引用 `[DOC-METRIC-04, SOP-007, CASE-006]`。
- 演示降级开关 `POST /api/demo/simulate-fallback`（默认 60s TTL）：开启 → `GET /api/health.demo_fallback_active=true`，诊断 `fallback_reason=demo_fallback_switch_active`；关闭 → 恢复 `false`（T11 实测全链路 200）。
- **不借用证据（T11 修复）**：`EvidenceBuilder.build()` 仅当 `target_table == "dwd_order_wide"` 时复用 T8 TreeSHAP；查询 `ads_order_daily` 等表返回 `diagnosis_mode=MINIMAL_EVIDENCE`、`shap_top3=[]`（见 `logs/t11_acceptance_stats.json`）。

### 10.4 接口契约（`ai-rca-service/main.py`）

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| GET | `/health` | 服务/KB/LLM/熔断器/演示开关/PG 状态 |
| POST | `/api/rca/analyze` | 入参 `{dt, table, force_fallback}`；头 `X-Record-Class: PROD|DRILL|VERIFY`、`X-Run-Id`；返回诊断报告（`report_id/mode/guardrail_status/evidence/citations/summary_md/suggested_sql`） |
| GET | `/api/dashboard/overview?dt=YYYY-MM-DD` | 看板聚合：`etl_runs`、`quality_scores`、`trend_series`（30 天 + 异常标注）、`spark_benchmark`、`latest_rca` |
| POST | `/api/demo/simulate-fallback` | 演示降级开关（`enabled/ttl_sec`） |
| GET | `/` | 经 Nginx 反代访问看板；`/api/*` 同源反代 `ai-rca:8000`（`proxy_read_timeout 45s` > 前端 40s） |

---

## 11. 治理看板（T10 + T11）

- **四视图同页**：① 多源 ETL 调度面板（PG→ODS、Spark 清洗、质量门禁、ADS 发布四阶段耗时/行数/run_id/状态）② 数据质量六维雷达 + 评分卡 + 36 条规则明细（维度/结果/级别筛选 + 搜索）③ 日分区趋势与 Spark 调优 A/B（30 天行数/延迟率趋势、异常点散点标注、Spark 指标对比）④ AI 异动归因摘要（异常日快捷按钮、触发 RCA 诊断、护栏状态徽章、来源标签、口径脚注）+ 归因抽屉（TreeSHAP Top3 柱状图、限源 RAG 引用、校验通过的 SQL、「护栏流水线明细」）。
- **降级状态渲染**：`RULE_FALLBACK / TIMEOUT_FALLBACK / BLOCKED_SQL / BLOCKED_NUM / AI_VERIFIED` 徽章与「规则模板降级，不是大模型生成的结论」提示；顶栏「模拟断网/强制降级」开关。
- **安全与稳健**：Markdown 渲染白名单（`[CASE-xxx]/[SOP-xxx]` 引用芯片）并全量 HTML 转义；ECharts tooltip 的动态字段（`dt/fault_label/feature/direction/business_dimension`）统一经 `escapeHtml()` 转义（T11 修复 + Vitest 覆盖）。
- **前端验收**：T10 无头 Chrome 41/41 全过（零 console/page/request 错误，见 `logs/t10_ui_check.json`）；T11 GIF 录制再次实测 200 响应 × 4、零错误（见 `logs/t11_demo_meta.json`）。

---

## 12. 扩量压测与全栈资源预算（T11）

### 12.1 预算与封顶（6 容器精确合计 10.0 GiB = 10,737,418,239 bytes）

| 容器 | 镜像/角色 | `mem_limit` | `cpus` | 健康检查 |
| :--- | :--- | ---: | ---: | :--- |
| `mssql-source` | SQL Server 2022（支付源库） | 2.0 GiB | 2 | sqlcmd SELECT 1 |
| `mage-etl` | `mage-etl:t12`（仓库 Dockerfile 固化：Mage OSS + Java 17 + PySpark 3.5.3 + pytest/ML/测试依赖） | 4.5 GiB | 4 | `:6789/api/statuses` |
| `ai-rca` | FastAPI AI-RCA 服务 | 1.5 GiB | 1 | `:8000/health` |
| `mongo-source` | MongoDB 7（评价/属性/地域，WiredTiger 缓存 0.25G） | 0.8 GiB | 1 | `ping` |
| `pg-meta-source` | PostgreSQL 16（订单源 + 治理元库） | 0.7 GiB | 1 | `pg_isready` |
| `web-dashboard` | Nginx 1.27 + Vue3 静态看板 | 0.5 GiB | 1 | `/healthz` |
| **合计** | 全部仅监听 `127.0.0.1:`（5432 / 1433 / 27017 / 6789 / 8000 / 8080） | **10.0 GiB** | 10 | 6/6 healthy |

### 12.2 HTTP 扩量并发压测（`logs/t11_resource_peak.json`）

- 负载：**8 并发 × 36 轮 = 288 请求**，经 Nginx 反代混合访问 `overview ×96 / analyze(force_fallback) ×48 / analyze(默认降级) ×48 / 静态首页 ×48 / /api/health ×48`；压测前 `docker restart ai-rca`（同容器 ID，未重建）清理页缓存，后台每 ~0.5s 采样 `docker stats`（窗口内 8 轮采样）。
- 结果：**288/288 HTTP 200**，10.85s 完成，吞吐 **26.54 req/s**；全部请求 p50 78.46ms / p90 746.25ms / p95 866.99ms / p99 987.86ms / max 5,866.6ms（首个默认 analyze 冷启动实时扫描所致）。

| 请求类型 | 次数 | 平均 | P50 | P95 | P99 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `GET /api/dashboard/overview?dt=2026-12-21` | 96 | 729.75 ms | 712.28 ms | 965.85 ms | 989.0 ms | 1023.51 ms |
| `POST /api/rca/analyze`（force_fallback，10x 异常 dt 轮转） | 48 | 81.06 ms | 77.94 ms | 187.11 ms | 253.5 ms | 253.5 ms |
| `POST /api/rca/analyze`（默认无 Key 降级） | 48 | 197.83 ms | 77.55 ms | 165.26 ms | 5866.6 ms | 5866.6 ms |
| `GET /api/health` | 48 | 29.99 ms | 25.79 ms | 76.63 ms | 129.57 ms | 129.57 ms |
| `GET /`（静态首页） | 48 | 8.85 ms | 3.43 ms | 23.98 ms | 26.46 ms | 26.46 ms |

### 12.3 全栈 6 容器 `docker stats` 峰值（HTTP 压测窗口 vs 10x Spark 压测窗口）

| 容器 | 限额 | HTTP 压测峰值内存 | 占限额 | 10x Spark 压测峰值内存 | 占限额 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `mssql-source` | 2.0 GiB | 1,449.98 MiB | 70.80% | 1,451.01 MiB | 70.85% |
| `mongo-source` | 0.8 GiB | 404.80 MiB | 49.41% | 456.30 MiB | 55.70% |
| `mage-etl` | 4.5 GiB | 803.10 MiB | 17.43% | **2,155.52 MiB** | **46.78%** |
| `ai-rca` | 1.5 GiB | 154.80 MiB | 10.08% | 153.10 MiB | 9.97% |
| `pg-meta-source` | 0.7 GiB | 81.54 MiB | 11.38% | 78.60 MiB | 10.97% |
| `web-dashboard` | 0.5 GiB | 15.85 MiB | 3.10% | 14.77 MiB | 2.88% |
| **全栈合计** | **10.0 GiB** | **2,910.07 MiB = 2.842 GiB** | **28.42%** | **4,309.30 MiB = 4.208 GiB** | **42.08%** |

- 所有容器峰值均低于 85% 红线；`mage-etl` 46.78% 远低于 T6/T7 收紧的 80% 守卫线（T5 峰值 44.39%，T11 10x 46.78%）。
- 预算/隔离核验（T11 当时）：4 个基础容器（pg / mssql / mongo / mage-etl）container_id 与 T10 证据完全一致（未重建）；`ai-rca` 与 `web-dashboard` 仅因 T10 审计修复 #1/#2/#4 按 `docker compose up -d --no-deps ai-rca web` 重建，`mem_limit` 全部未改。
- 端到端回归（`logs/t11_acceptance_stats.json`）：**60/60 检查通过**，`errors=[]`；质量门禁 37/37 PASS；对账 diff 0.00；压测产生的 `t11-load-*`/`t11-e2e-*` DRILL 记录已全部清理，PG 基线保持 `gov_rca_reports PROD=2 / 共 5 行`、`gov_etl_runs=1313`、`gov_quality_results=1322`。

### 12.4 T12 代码冻结终验（镜像固化 + 端口加固 + 数据无损）

- **镜像固化**：`docker/mage-etl/Dockerfile`（`FROM mageai/mageai:latest` + apt `openjdk-17-jre-headless` + pip 固定版本）构建 `mage-etl:t12`（8.48 GB）；`docker-compose.yml` 的 `mage-etl` 改为 `build: ./docker/mage-etl`（`mem_limit: 4.5g` 未变）。构建期 import 自检通过，独立冒烟容器实测 Java `17.0.21.1` + PySpark 3.5.3 真实 Job `range(5).count()=5`；**先构建成功再切换重建**，并保留 `mage-etl:rollback-t11` 快照镜像。首次重建踩坑：`chromadb→typer` 将 `click` 升到 8.5.x 导致 Mage CLI 启动报 `TypeError: Secondary flag is not valid for non-boolean flag.`，已在 `requirements-test.txt` 锁回 `click==8.1.8` 后健康启动。
- **端口加固（T10 审计 #3 闭环）**：6 服务宿主端口全部改为 `127.0.0.1:`；`docker inspect` 校验 6/6 端口绑定 `HostIp=127.0.0.1`、`docker ps` 端口列为 `127.0.0.1:<port>-><container_port>/tcp`。
- **重建后无损核验**（`logs/t12_final_acceptance.json`，**55/55 通过**）：6 容器全部 running+healthy、总 `mem_limit` 10,737,418,239 bytes（10.0 GiB）；重建前对 2,165 个数仓数据文件做 SHA256 树指纹（`logs/t12_pre_rebuild_baseline.json`），重建后指纹完全一致（`6eabb5b4…9312d7`）；PG 计数不变（`gov_etl_runs=1313`、`gov_quality_results=1322`、`gov_rca_reports=5 / PROD=2`）；跨源对账五处 15,081,711.48（diff=0.00）、GMV 14,576,143.85；固化容器内只读门禁 37/37 PASS（17.24s，exit 0，`mssql_live`）；`/`、`/healthz`、`/api/health`、`/api/dashboard/overview?dt=2026-12-21` 经 `127.0.0.1:8080` 全 200（overview `quality_scores` 为 PG 最近落库的 36/36 PASS、健康度 100，`latest_rca` 为 PROD #2 `RULE_FALLBACK`、30 天趋势、40 条 ETL run）。
- **终验资源采样**（`logs/t12_resource_peak.json`）：4 并发 × 24 轮 = **96 只读请求全部 200**（2.62s，36.64 rps；overall p50 19.92ms / p95 334.42ms / max 362.69ms）；全栈 6 容器峰值：mssql 1,184.77 MiB（57.85%）、mage-etl 857.10 MiB（18.60%）、ai-rca 166.80 MiB（10.86%）、mongo 84.71 MiB（10.34%）、pg 52.53 MiB（7.33%）、web 20.59 MiB（4.02%），合计 **2,366.5 MiB = 2.311 GiB / 10.0 GiB（23.11%）**，任意容器峰值 < 85% 限额；PG 负载前后计数一致（零写入）。
- **T11 端到端回归（T12 模式复跑）**：`verify_t11.py --rebuild-expectation t12 --out logs/t12_verify_t11_rerun.json` → **60/60 通过**（6 容器相对 T10 基线全部重建、mem_limit 不变；Nginx 反代/降级/TreeSHAP/37 条只读门禁/对账 diff=0.00/PG 隔离清理全过，压测 DRILL 记录清理后仍为 5 行：2 PROD + 2 VERIFY + 1 DRILL）。
- **四端全量测试**（`logs/t12_test_results.json`）：宿主机 `205 passed, 2 skipped`；ai-rca 容器 `189 passed, 18 skipped`；**mage-etl 固化容器 `220 passed, 6 skipped`（含 Spark 集成）**；前端 Vitest `5 文件 31 passed`。
- **仓库安全洁净扫描**：`git ls-files` 155 个受跟踪文件 → `.env`、`.ssh_tunnel/`、真实密钥、`warehouse_hdfs/`、`chroma_db/`、`node_modules/`、`dist/`、`metastore_db/`、`derby.log`、`*.whl` 命中 **0**；>10MB 受跟踪文件 **0**（`demo_60s.gif` 7.63MB 为唯一大文件）；真实密钥特征命中 **0**（`verify_t9.py` 中 6 处 `sk-t9-verify-valid-key-000N` 为单测显式占位假 Key，已单独记录忽略）。

---

## 13. 测试与验收证据

| 测试/验收 | 命令 | 结果 |
| :--- | :--- | :--- |
| 宿主机全量单测 | `.\.venv\Scripts\python.exe -m pytest tests -q` | **205 passed, 2 skipped**（2 skipped 为宿主机无 pyspark 的 Spark 集成；新增 T12 冻结契约 6 项） |
| ai-rca 容器全量单测 | `docker exec ai-rca python -m pytest /app/tests -q -p no:cacheprovider` | **189 passed, 18 skipped**（skipped 为未挂载 compose/docker/web-dashboard 的契约测试、需 pyspark 的 Spark 集成等环境相关用例） |
| mage-etl 固化容器全量单测 | `.\.venv\Scripts\python.exe web-dashboard\verify_t12_tests.py --only mage-etl` | **220 passed, 6 skipped**（含 PySpark 集成/倾斜/ML/RAG 护栏；72.75s） |
| 前端单测 | `cd web-dashboard; npm test` | **5 文件 31 passed**（format 7、labels 7、markdown 6、tooltip 5、client 6） |
| T2 造数与源库校验 | `etl/ingestion/init_sources.py` | `logs/t2_source_stats.json`（三源对账一致） |
| T3 ODS 抽取 / 边界幂等 | `mage run ... multi_source_ods_loader` | `logs/t3_ods_stats.json`、`logs/t3_boundary_rerun_stats.json` |
| T4 DWD 构建 / 幂等 | `mage run ... ods_to_dwd_builder`、`verify_dwd_idempotency.py` | `logs/t4_dwd_stats.json`、`logs/t4_boundary_rerun_stats.json`、`logs/t4_resource_peak.json` |
| T5 Spark A/B | `python -m etl.spark.spark_skew_benchmark --mode both --amplify 1,5 ...` | `logs/t5_skew_benchmark.json`、`logs/spark_benchmark.json`、`logs/t5_resource_peak.json` |
| T6 质量门禁三场景 | `verify_dq_scenarios.py` | `logs/t6_dq_stats.json`、`logs/t6_resource_peak.json` |
| T7 六类脏数据阻断 | `verify_fault_blocking.py` | `logs/t7_fault_blocking_stats.json`、`logs/t7_resource_peak.json` |
| T8 异常检测 + SHAP | `python -m ml.train_anomaly ...` | `logs/ml_eval_metrics.json`、`logs/t8_shap_validation.json`、`logs/t8_resource_peak.json` |
| T9 AI-RCA 验收 | `verify_t9.py` / `verify_t9_resource.py` | `logs/t9_acceptance_stats.json`、`logs/t9_resource_peak.json` |
| T10 看板验收 | `verify_t10.py` / `verify_t10_resource.py` / `verify_t10_ui.cjs` | `logs/t10_acceptance_stats.json`（55/55）、`logs/t10_resource_peak.json`、`logs/t10_ui_check.json`（41/41） |
| **T11 端到端与扩量压测** | `verify_t11.py` / `verify_t11_resource.py` / `run_t11_scale_benchmark.py` / `capture_t11_demo.cjs` + `build_demo_gif.py` | `logs/t11_acceptance_stats.json`（**60/60**）、`logs/t11_resource_peak.json`、`logs/t11_skew_benchmark_10x.json`、`logs/t11_skew_resource_peak.json`、`logs/t11_demo_meta.json` |
| **T12 代码冻结终验** | `verify_t12.py` / `verify_t12_tests.py` / `verify_t12_resource.py` / `verify_t11.py --rebuild-expectation t12`；`pytest tests/test_t12_freeze_contract.py` | `logs/t12_pre_rebuild_baseline.json`、`logs/t12_final_acceptance.json`（**55/55**）、`logs/t12_test_results.json`（四端 205/189/220/31）、`logs/t12_resource_peak.json`、`logs/t12_verify_t11_rerun.json`（**60/60**） |

**关键验收脚本清单（宿主机运行，均内置 docker 路径回退）**

- **T12 冻结终验脚本**：
  - `web-dashboard/verify_t12.py`：`--capture-baseline` 记录重建前 6 容器状态 + 2,165 个数仓文件 SHA256 树指纹 + PG 计数；默认模式核验 6 容器 healthy、6 端口 `127.0.0.1`、10.0 GiB 限额、`mage-etl:t12` 固化运行时（Java/PySpark/依赖版本）、数仓指纹与 PG 计数一致、跨源对账、固化容器内只读 37 条门禁、`127.0.0.1:8080` HTTP 200、仓库敏感/大文件/密钥扫描（55 项检查）。
  - `web-dashboard/verify_t12_tests.py`：依次跑 host / ai-rca 容器 / mage-etl 固化容器（自动打包仓库测试所需子集进 `/tmp/t12_pytest`，含 Spark 集成）/ 前端 Vitest，解析计数写 `logs/t12_test_results.json`。
  - `web-dashboard/verify_t12_resource.py`：校验 6 容器 healthy、端口仅 `127.0.0.1`、10.0 GiB 限额；发 48~96 个只读 GET 并后台每 0.5s 采样 `docker stats`，核对 PG 零写入，写 `logs/t12_resource_peak.json`。
- `web-dashboard/verify_t11.py`：6 容器健康/限额/T10 基线 ID 对比 → Nginx 反代 `/healthz`、`/api/health`、`/api/dashboard/overview`、非法 dt=400 → RCA 默认降级 / `force_fallback` / `ads_order_daily`（MINIMAL_EVIDENCE）→ 演示开关开/关 → `mage-etl` 只读 37 条门禁 → 跨源对账 → PG 定时清理与基线校验；T12 全栈重建后可用 `--rebuild-expectation t12` 复跑（6 容器相对 T10 基线均已重建，限额不变）。
- `web-dashboard/verify_t11_resource.py`：`docker restart ai-rca`（清理页缓存）→ 8 并发 × 36 轮混合压测 → 后台 `docker stats` 采样 → 6 容器峰值与 10 GiB 预算核算 → `t11-%` 清理与 PROD 基线校验。
- `etl/spark/run_t11_scale_benchmark.py`：`mage-etl` 内顺序执行 10x Baseline / Optimized（独立子进程 + `spark.stop()`，结果只写 `logs/t11_skew_benchmark_10x.json`，校验 T5 证据 SHA256 未被覆盖）+ 全栈资源峰值采样。
- `web-dashboard/capture_t11_demo.cjs` + `web-dashboard/build_demo_gif.py`：无头 Chrome 真实交互采集约 60s 帧序列（`playwright-core` 临时目录运行，不写入 `package.json`），Pillow 合成 GIF，去掉首屏空白/淡入帧并保持总时长约 60s。

---

## 14. 已知限制与诚实声明

1. **数据是仿真的**：全部业务数值来自 `SYNTHETIC_OLIST_SCHEMA`（seed=42 脱敏仿真），用于演示治理链路与工程能力，不代表真实 Olist 平台统计；更换真实 CSV（`--mode raw`）后须重跑全部证据。
2. **Spark 耗时的规模效应**：当前数据量下 5x/10x 压测的墙钟耗时优化不明显（0.99x），收益主要体现在倾斜消除、Shuffle 量下降与小文件合并；结论不外推到大数据量场景。
3. **AI 归因默认是确定性降级**：离线无 LLM API Key，所有诊断均为 `RULE_FALLBACK`（`TIMEOUT_FALLBACK`）规则模板 + TreeSHAP + 限源 RAG 引用，**不是大模型生成内容**；配置真实 Key 后 LLM 输出仍须通过 SQL/引用/数值后置校验，否则自动降级。
4. **XGBoost 满分来自合成数据可分性**：15 个标注异常日特征信号清晰，AUC 1.0 是合成数据上的实测结果，不代表真实生产场景效果；时序 holdout（后 55 天）Recall 0.8 更能反映泛化差距。
5. **端口暴露（T12 已收敛）**：6 服务宿主端口已全部统一绑定 `127.0.0.1:`（仅本机回环可访问），不再暴露到局域网；跨机演示请用 SSH 隧道或带鉴权的反代，生产化仍需补 TLS/鉴权/审计，**不要改回全网卡绑定**。
6. **单机单副本**：FastAPI `--workers 1`、Spark `local[2]`、Mage `local_python`，为 24 GB 单机演示规模；高可用与水平扩展不在本仓库范围内。
7. **仓库不包含运行产物**：`warehouse_hdfs/`、`data/raw/`、`chroma_db/`、`.env`、`logs/*.log`、`web-dashboard/node_modules/` 均被 `.gitignore` 忽略；`logs/*.json` 结构化实测证据与 `docs/assets/demo_60s.gif` 入库。

---

## 15. 证据索引（`logs/`）

| 文件 | 内容 |
| :--- | :--- |
| `t2_source_stats.json` | 三源造数规模、行数、交叉校验 |
| `t3_ods_stats.json` / `t3_boundary_rerun_stats.json` | ODS 全量抽取耗时、表/分区/水位线、边界幂等 |
| `t4_dwd_stats.json` / `t4_boundary_rerun_stats.json` / `t4_resource_peak.json` | DWD/DWS/ADS 构建、对账/守恒/质量画像、幂等、4 容器峰值 |
| `t5_skew_benchmark.json` / `spark_benchmark.json` / `t5_resource_peak.json` | Spark 1x/5x A/B、等价性、倾斜与 Shuffle 指标、峰值 |
| `t6_dq_stats.json` / `t6_resource_peak.json` | 质量门禁三场景、36 条规则快照、峰值 |
| `t7_fault_blocking_stats.json` / `t7_resource_peak.json` | 6 类脏数据阻断矩阵、ADS 零污染、峰值 |
| `ml_eval_metrics.json` / `t8_shap_validation.json` / `t8_resource_peak.json` | 异常检测评估、SHAP 可加性与归因准确度、峰值 |
| `t9_acceptance_stats.json` / `t9_resource_peak.json` | KB/RAG/SQL 护栏/降级/HTTP/PG 验收、ai-rca 峰值 |
| `t10_acceptance_stats.json` / `t10_resource_peak.json` / `t10_ui_check.json` | 看板 55 项与 4 并发压测、无头 Chrome 41 项 |
| `t11_acceptance_stats.json` | T11 端到端 60/60：容器、反代接口、37 条门禁、对账、降级、PG 隔离 |
| `t11_resource_peak.json` | T11 8 并发×36 轮压测延迟分布 + 6 容器峰值 + 预算核算 |
| `t11_skew_benchmark_10x.json` / `t11_skew_resource_peak.json` | Spark 10x 受控放大 A/B 全量结果 + 容器峰值 + T5 证据未覆盖校验 |
| `t11_demo_meta.json` | 60s 演示 GIF 元数据、交互记录、演练记录清理说明 |
| `t12_pre_rebuild_baseline.json` | T12 重建前基线：6 容器 ID/端口/限额、2,165 个数仓文件 SHA256 树指纹、PG 计数 |
| `t12_final_acceptance.json` | T12 终验 55/55：容器健康/127.0.0.1 端口/10.0 GiB/镜像固化运行时/数据无损/对账/37 条门禁/HTTP/仓库洁净扫描 |
| `t12_test_results.json` | T12 四端全量测试：host 205 passed / ai-rca 189 passed / mage-etl(含 Spark) 220 passed / web 31 passed |
| `t12_resource_peak.json` | T12 只读负载 96/96 HTTP 200 + 6 容器健康/端口/限额/副本峰值 + PG 零写入 |
| `t12_verify_t11_rerun.json` | T12 重建后 T11 端到端回归复跑（`--rebuild-expectation t12`）：60/60 通过 |
| `opt_rees46_etl_stats.json` | OPT-REAL-1 REES46 353 万行 ODS→DWD→DIM/DWS/ADS 清洗统计、行数守恒与四层 GMV 对账 |
| `opt_rees46_quality_report.json` | OPT-REAL-1 独立质检 53/53（31 天连续、行数守恒、负价隔离、GMV 对账、归一化标志） |
| `opt_rees46_skew_benchmark.json` | OPT-REAL-1 353 万行真实 NULL 倾斜 A/B（Baseline vs Optimized、逐品牌等价、Shuffle/Spill/Stage 指标） |
| `opt_rees46_resource_peak.json` | OPT-REAL-1 三阶段执行 + docker stats 峰值（mage-etl 65.07%）+ P0 零破坏校验 |
| `opt_rees46_regression_tests.json` | OPT-REAL-1 四端回归：host 213 / ai-rca 197 / mage-etl 230 / web 31 |

---

## 16. 文档导航

- [`docs/srs.md`](docs/srs.md) — 需求规格说明（FR/NFR/验收标准）
- [`docs/hld.md`](docs/hld.md) — 概要设计（架构、元数据表、API 契约、目录约定）
- [`docs/functional_design.md`](docs/functional_design.md) — 功能设计（流水线、规则、特征、降级状态机）
- [`docs/metrics_dictionary.md`](docs/metrics_dictionary.md) — 指标字典与口径（RAG 引用源之一）
- [`docs/fault_cases.md`](docs/fault_cases.md) — 6 类故障案例 `[CASE-001]~[CASE-006]`（RAG 引用源）
- [`docs/governance_sop.md`](docs/governance_sop.md) — 8 条治理处置 SOP `[SOP-001]~[SOP-008]`（RAG 引用源）
- [`docs/task_dag.md`](docs/task_dag.md) — 任务 DAG 与各节点交付物
- [`docs/git_init_and_workflow.md`](docs/git_init_and_workflow.md) — Git 工作流与提交规范
- [`docs/handoff_2026-12-22.md`](docs/handoff_2026-12-22.md) — 阶段交接与全流程命令备忘（含 T12 收尾与维护窗口记录）
- [`docs/t12_resume_star.md`](docs/t12_resume_star.md) — T12 最终简历 STAR 定稿（可直接粘贴条目 + 2 分钟口述稿 + 数字速查 + 诚实边界）
- [`docs/t12_mock_interview_10qa.md`](docs/t12_mock_interview_10qa.md) — T12 10 问模拟面试复盘（30 秒骨架 / 讲稿 / 追问与诚实边界）

---

## 17. License

本项目采用仓库根目录 `LICENSE` 所列许可；第三方组件与数据声明见 `NOTICE`。

---

## 18. 可选扩展：百万级真实电商数据（REES46 2019-Dec，353 万行）验证（OPT-REAL-1）

> **状态：2026-12-24 总设计师验收 PASS（commit `c772b2a`）**；四端回归 host **213 passed / 4 skipped**、ai-rca **197 passed / 20 skipped**、mage-etl（含 Spark）**230 passed / 6 skipped**、web **31 passed**（`logs/opt_rees46_regression_tests.json`）。
>
> 该模块是 `v1.0.0-mvp`（tag `0474a6e`）之后的**独立可选增强分支**，与 P0 主线物理隔离：只读写 `warehouse_hdfs/_opt_rees46/` 与 `logs/opt_rees46_*.json`，不写 PG 元数据表、不碰 Derby metastore、不改 6 容器配置/镜像/端口，也不影响主数仓 `warehouse_hdfs/{ods,dwd,dws,ads}`（2,165 个文件）与 `v1.0.0-mvp` 的验收口径。原始 CSV 位于 `.gitignore` 管控的 `data/external/`，不入 Git。

### 18.1 数据源与真实脏数据

- 数据源：Kaggle REES46 Cosmetics Shop 2019-Dec 单月事件流 `2019-Dec.csv`（415,302,972 字节，CSV SHA256 `ebf98f50...d2008e`；任务给定 zip 基准 SHA256 `2cbd4915...d8e3e1`）。
- 真实规模与锚点（0 偏差）：3,533,286 行 / 31 个日分区（`2019-12-01`~`2019-12-31`）；`view 1,728,331`、`cart 927,124`、`remove_from_cart 664,655`、`purchase 213,176`。
- 真实脏数据：`category_code` 缺失 3,474,821（98.35%）、`brand` 缺失 1,510,289（42.74%）、`user_session` 缺失 779（0.022%）、`price < 0` 18 行（全在 `purchase`，合计 -539.68）、`price == 0` 7,589 行。

### 18.2 独立流水线（`etl/opt_rees46/`）

- `rees46_etl.py`：PySpark `local[2]` / `driver.memory=1536m` / `maxResultSize=512m`，流式读取 CSV → ODS → DWD → DIM/DWS/ADS（Snappy Parquet，独立目录 `warehouse_hdfs/_opt_rees46/`）。
- 清洗规则（行数守恒，不静默丢行）：
  - `price < 0` 的 18 行隔离到 `dwd_events_quarantine`（`quarantine_reason='NEGATIVE_PRICE'`），不计入正向 GMV；
  - `user_session` 缺失 779 行保留并打 `session_missing=true`；
  - `brand` / `category_code` 缺失归一化为 `'UNKNOWN'` 并保留 `brand_missing` / `category_missing` 标志列；
  - 守恒断言：`3,533,268 (DWD 有效) + 18 (隔离) = 3,533,286 (ODS)`。

| 表 | 行数 | 分区/文件 | 大小 | 说明 |
| :--- | ---: | :--- | ---: | :--- |
| `ods/ods_rees46_events` | 3,533,286 | 31 分区 | 81.9 MB | 原始事件流，`dt`=UTC 日期 |
| `dwd/dwd_events` | 3,533,268 | 31 分区 | 90.9 MB | 有效事件；`purchase=213,158` |
| `dwd/dwd_events_quarantine` | 18 | 10 分区 | 32.8 KB | 全为 `NEGATIVE_PRICE`，全为 `purchase` |
| `dim/dim_brand` | 253 | 1 文件 | 4.3 KB | 252 真实品牌 + `UNKNOWN` |
| `dws/dws_rees46_brand_daily` | 6,684 | 31 分区 | 262.7 KB | `dt × brand_key` 日级品牌汇总 |
| `ads/ads_rees46_daily_funnel` | 31 | 1 文件 | 6.2 KB | 日级漏斗（view/cart/remove/purchase、转化率、正向 GMV） |

- 正向购买 GMV（`event_type='purchase' AND price >= 0`）：ODS / DWD / DWS / ADS 四层均为 **`1,078,164.53`**（107,816,453 分，与锚点 diff = `0.00`）。
- 独立质量门禁（`verify_opt_rees46.py` → `logs/opt_rees46_quality_report.json`）：**53/53 通过**（31 天连续无缺口、行数守恒、负价隔离、GMV 对账、维度归一化等）。
- 本次 ETL 耗时 `67.5s`（ODS 26.2s / DWD 23.1s / DIM 5.2s / DWS 8.4s / ADS 4.5s），进程总耗时 `72.8s`。

### 18.3 353 万行真实 NULL 倾斜 PySpark A/B 压测（`rees46_skew_benchmark.py`）

利用 `brand` 缺失 42.74% 归一化为 `brand_key='UNKNOWN'` 的天然热点键（1,510,271 行，占有效 DWD 42.7443%，正向购买 GMV `440,747.25`）：

- **Baseline**：关 AQE、关自动广播，`brand_key` SortMerge Join 维表 + 单相 `groupBy` 聚合；
- **Optimized**：开 AQE + `broadcast(dim_brand)` + 两阶段 Salting（`xxhash64(user_id, product_id, event_time) % 16` 加盐 → 局部聚合 → 去盐全局汇总）。

| 指标 | Baseline | Optimized | 变化 |
| :--- | ---: | ---: | ---: |
| 端到端 pipeline 耗时 | 5.425 s | 4.663 s | -14.05%（1.16x） |
| Action 窗口 Jobs 跨度 | 4.214 s | 3.821 s | -9.33% |
| 倾斜/聚合 Stage 耗时 | 2.215 s（stage 4，32 tasks） | 2.643 s（stage 3，2 tasks） | 见下方读数说明 |
| Task 耗时 max / median / p95 | 794 / 84.5 / 629 ms | 2,629 / 2,529.5 / 2,629 ms | — |
| Task 耗时倾斜比（max/median） | 9.40x | 1.04x | 9.40x → 1.04x |
| 分区行数 max（热点分区） | 1,530,204 | 3,612 | -99.76% |
| 分区行数倾斜比（max/median） | 46.04x | 1.00x | 46.04x → 1.00x |
| Shuffle Read / Write 字节 | 26,922,801 / 26,922,801 | 361,683 / 361,683 | -98.66% |
| Shuffle Read / Write 记录数 | 3,533,521 | 7,464 | -99.79% |
| Spill（内存+磁盘） | 0 B | 0 B | 0 |
| 输出 part 文件数 | 32 | 1 | — |
| 物理计划关键算子 | SortMergeJoin ×1、Sort ×2、Exchange ×2、HashAggregate ×2 | BroadcastHashJoin ×1、Exchange ×2、HashAggregate ×4 | 消除维表 Shuffle 与热点排序 |

- **100% 数值等价**：253 个品牌逐品牌比对 8 个字段（`is_unknown`、`category_cnt`、四类事件计数、`purchase_cnt`、`purchase_gmv`）**0 差异**；总量 `total_events=3,533,268`、`purchase_gmv=1,078,164.53`、`diff=0.00`。
- 读数说明：Optimized 在 AQE 下把中间 Shuffle 合并为 2 个分区（`local[2]`），所以**单 Task 更重**（每个任务读完约一半输入并完成带盐局部聚合，max 2.63s），牺牲了部分并行度；换来的是 Task 倾斜比 9.40x → 1.04x、分区行数倾斜比 46.04x → 1.00x、Shuffle 量 -98.66%，端到端仍快 14.05%。Baseline 的 Stage 指标取倾斜最重的 Stage 4；Optimized 打散后没有 Stage 触发倾斜阈值，回退取最慢 Stage 3（`skewed_stage_source=slowest_stage_fallback`）。

### 18.4 资源与零破坏核验（`logs/opt_rees46_resource_peak.json`）

- `mage-etl` 全程峰值 **2,998.27 MiB / 4.5 GiB（65.07%）** < 85% 红线，无 OOM、Spill 0；ETL 阶段 2,998.27 MiB、质检 1,123.33 MiB、压测 2,036.74 MiB；全栈 6 容器峰值合计 4.96 GiB / 10.0 GiB（49.62%）。
- 隔离核验：主数仓 2,165 个文件 SHA256 树指纹不变（`37f21688...`）；PG 计数不变（`gov_etl_runs=1313` / `gov_quality_results=1322` / `gov_rca_reports=5`）；T5/T11/T12 证据 SHA256 不变；6 容器 healthy、ID 不变、mem_limit 合计 10.0 GiB、端口全部 `127.0.0.1`。
- 复现（宿主机、仓库根目录）：`.\.venv\Scripts\python.exe etl\opt_rees46\run_opt_rees46.py`（依次在 `mage-etl` 内执行 ETL → 质检 → 压测，并做前后快照校验）。
- 单测：`tests/test_opt_rees46.py`（合成 8 行夹具，不依赖 396 MB 大文件）；宿主机 **8 passed / 2 skipped**，`mage-etl` 容器内含 2 个 Spark 用例共 **10 passed**；四端零退化回归见 `logs/opt_rees46_regression_tests.json`（213 / 197 / 230 / 31，全绿）。