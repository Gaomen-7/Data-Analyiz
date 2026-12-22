# 概要设计文档（High-Level Design, HLD）

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-04-HLD  
**版本**：v1.0  
**制定日期**：2026-12-22  
**总设计师 / 指挥**：项目总设计师 Agent  
**代码执行端**：`dsv4.1-1214`  

## 1. 系统总体架构图

系统采用四层解耦架构（数据与采集层、计算与治理层、智能归因层、可视化与调度层），AI 服务以**异步旁路模式**挂载于核心治理链路之外，确保 AI 故障不影响 ETL 与质量门禁可用性。

```mermaid
flowchart TB
    subgraph SRC["1. 多源异构源库层 (Docker)"]
        PG["PostgreSQL 16 (订单/客户/商品/卖家)"]
        MSSQL["SQL Server 2022 (支付/订单明细)"]
        MONGO["MongoDB 7 (评论/非结构化JSON)"]
    end

    subgraph ETL["2. 采集、分层建模与质量门禁层 (Mage OSS + PySpark)"]
        INGEST["Mage Data Loader (按 dt 闭开区间抽取)"]
        ODS["ODS Parquet 分区目录 (模拟 HDFS)"]
        SPARK["PySpark SQL 清洗与调优 (窗口去重/JSON解析/Broadcast+加盐)"]
        DWD["DWD 明细宽表 (dwd_order_wide)"]
        QGATE{"数据质量门禁 (12+ 六维规则)"}
        ADS["DWS / ADS 汇总层 (ads_order_daily)"]
    end

    subgraph AI["3. 算法与 AI 旁路归因层 (FastAPI + ChromaDB)"]
        ML["动态异常检测 (Isolation Forest / XGBoost)"]
        SHAP["TreeSHAP 维度归因贡献计算"]
        RAG["限源 RAG 知识库 (口径/案例/SOP)"]
        LLM["大模型归因生成 (8s 超时熔断)"]
        GUARD{"后置校验器 (数值核验 + sqlglot 白名单)"}
        FALLBACK["纯规则 + SHAP 无损降级视图"]
    end

    subgraph UI["4. 元数据落库与前端展示层"]
        META["PostgreSQL 治理元数据与告警表"]
        VUE["Vue3 + ECharts 治理与运维看板"]
    end

    PG & MSSQL & MONGO --> INGEST --> ODS --> SPARK --> DWD --> QGATE
    QGATE -- "通过 (Exit 0)" --> ADS --> META
    QGATE -- "阻断 (Exit 2)" --> META
    QGATE -- "异步告警 Webhook" --> ML --> SHAP --> LLM
    RAG --> LLM --> GUARD
    GUARD -- "通过" --> META
    GUARD -- "超时/失败/拦截" --> FALLBACK --> META
    META --> VUE
```

## 2. 技术栈与组件选型契约

执行端 `dsv4.1-1214` 必须严格遵守以下版本与组件契约，未经总设计师批准不得随意更换底层框架：

| 层级 | 组件 / 库 | 推荐版本 | 协议 | 职责 |
| :--- | :--- | :--- | :--- | :--- |
| 容器编排 | Docker Compose | v2+ | Apache-2.0 | 单机 24GB 内存全栈一键启停与内存硬限额 |
| ETL 编排 | `mage-ai/mage-ai` | `latest` | Apache-2.0 | 多源抽取、管道编排、Cron 调度与 `@test` 质量块 |
| 分布式计算 | PySpark | 3.5.x | Apache-2.0 | HiveQL 清洗、窗口函数、AQE 与数据倾斜调优 |
| 调度封装 | Bash Shell | GNU Bash 5+ | GPL | 幂等参数化执行、重试机制、退出码阻断控制 |
| 异构源库 | SQL Server / MongoDB / PostgreSQL | 2022 / 7.0 / 16 | 官方容器 | 模拟企业多源异构业务系统与元数据存储 |
| 机器学习 | `scikit-learn` / `xgboost` / `shap` | 稳定版 | BSD / Apache / MIT | 动态基线异常检测与 TreeSHAP 根因贡献分解 |
| AI 与校验 | FastAPI / `chromadb` / `sqlglot` / `openai` SDK | 稳定版 | MIT / Apache-2.0 | 限源 RAG、OpenAI 兼容接口调用、只读 SQL AST 校验 |
| 前端展示 | Vue3 + Vite + ECharts + Element Plus | 3.4+ | MIT | 轻量单页治理与运维演示看板 |

## 3. 核心数据模型与元数据表设计（PostgreSQL `bigdata_gov`）

除业务源表外，治理平台在 PostgreSQL 中维护 4 张核心元数据与监控表：

### 3.1 `gov_etl_runs`（ETL 调度执行日志表）
| 字段名 | 类型 | 说明 |
| :--- | :--- | :--- |
| `run_id` | `BIGSERIAL PK` | 主键 |
| `dt` | `VARCHAR(10)` | 业务分区日期（如 `2026-12-20`） |
| `stage` | `VARCHAR(32)` | `INGEST` / `ODS_TO_DWD` / `QUALITY_GATE` / `DWD_TO_ADS` |
| `status` | `VARCHAR(16)` | `SUCCESS` / `BLOCKED` / `FAILED` |
| `row_count` | `BIGINT` | 本阶段产出或处理行数 |
| `duration_sec` | `NUMERIC(10,2)` | 执行耗时（秒） |
| `created_at` | `TIMESTAMP` | 记录时间 |

### 3.2 `gov_quality_results`（数据质量六维校验结果表）
| 字段名 | 类型 | 说明 |
| :--- | :--- | :--- |
| `result_id` | `BIGSERIAL PK` | 主键 |
| `dt` | `VARCHAR(10)` | 业务分区日期 |
| `rule_id` | `VARCHAR(32)` | 规则编号（如 `Q-CONS-01`） |
| `dimension` | `VARCHAR(24)` | `COMPLETENESS` / `UNIQUENESS` / `CONSISTENCY` / `ACCURACY` / `TIMELINESS` / `STABILITY` |
| `target_table` | `VARCHAR(64)` | 校验目标表名 |
| `metric_value` | `NUMERIC(12,4)` | 实测指标值 |
| `threshold_expr` | `VARCHAR(64)` | 规则阈值表达式 |
| `passed` | `BOOLEAN` | 是否通过 |
| `severity` | `VARCHAR(16)` | `BLOCK` / `WARN` |
| `created_at` | `TIMESTAMP` | 校验时间 |

### 3.3 `gov_rca_reports`（AI 异动归因与降级报告表）
| 字段名 | 类型 | 说明 |
| :--- | :--- | :--- |
| `report_id` | `BIGSERIAL PK` | 主键 |
| `dt` | `VARCHAR(10)` | 业务分区日期 |
| `target_table` | `VARCHAR(64)` | 告警表名 |
| `mode` | `VARCHAR(24)` | `AI_VERIFIED` / `RULE_FALLBACK` |
| `anomaly_score` | `NUMERIC(6,4)` | 模型异常概率（0–1） |
| `evidence_json` | `JSONB` | 代码计算注入的原始指标 + SHAP Top3 证据包 |
| `rag_citations` | `JSONB` | 引用的 `[DOC-xxx]` / `[CASE-xxx]` / `[SOP-xxx]` 列表 |
| `summary_md` | `TEXT` | 归因摘要正文（降级时为规则摘要） |
| `suggested_sql` | `TEXT` | 经 `sqlglot` 校验通过的只读排查 SQL（拦截则为空） |
| `guardrail_status` | `VARCHAR(32)` | `PASS` / `BLOCKED_SQL` / `BLOCKED_NUM` / `TIMEOUT_FALLBACK` |
| `latency_ms` | `INTEGER` | 归因接口响应耗时（毫秒） |
| `created_at` | `TIMESTAMP` | 生成时间 |

## 4. 核心 API 接口契约（FastAPI `localhost:8000`）

### 4.1 触发异动归因：`POST /api/rca/analyze`
- **Request JSON**：
```json
{
  "table": "dwd_order_wide",
  "dt": "2026-12-20",
  "force_fallback": false
}
```
- **Response JSON（200 OK）**：
```json
{
  "report_id": 101,
  "mode": "AI_VERIFIED",
  "guardrail_status": "PASS",
  "latency_ms": 2480,
  "evidence": {
    "pay_diff_rate": "3.42%",
    "row_wow_ratio": "-18.70%",
    "shap_top3": [
      {"feature": "payment_type=voucher", "contribution": "51.2%"},
      {"feature": "order_status=canceled", "contribution": "27.4%"},
      {"feature": "seller_state=RJ", "contribution": "11.8%"}
    ]
  },
  "summary_md": "分区 2026-12-20 发生跨库对账差异（3.42%）...",
  "citations": ["DOC-METRIC-03", "CASE-012", "SOP-004"],
  "suggested_sql": "SELECT payment_type, COUNT(*) FROM dwd_order_wide WHERE dt='2026-12-20' GROUP BY payment_type;"
}
```

### 4.2 看板聚合接口：`GET /api/dashboard/overview?dt=2026-12-20`
- 返回 `etl_runs`（当日各阶段执行状态）、`quality_scores`（六维得分与规则明细）、`trend_series`（近 30 天行数与异常标记）、`spark_benchmark`（调优前后耗时对比）与 `latest_rca`（最新归因报告）。

## 5. 标准代码仓库目录结构

执行端必须严格按以下目录树组织代码：

```text
bigdata-governance-ai-ops/
├── LICENSE
├── NOTICE
├── README.md
├── .gitignore
├── .env.example
├── docker-compose.yml
├── docs/
│   ├── 01_fsr.md
│   ├── 02_srs.md
│   ├── 03_functional_design.md
│   ├── 04_hld.md
│   ├── 05_task_dag.md
│   ├── 06_git_init_and_workflow.md
│   ├── metrics_dictionary.md
│   ├── fault_cases.md
│   └── governance_sop.md
├── data/
│   └── sample/                      # 仅保留 100 行脱敏小样本用于 CI 快速单测
├── etl/
│   ├── ingestion/
│   │   └── init_sources.py
│   ├── spark/
│   │   ├── spark_dwd_build.py
│   │   └── spark_skew_benchmark.py
│   ├── quality/
│   │   ├── rules.yaml
│   │   ├── quality_gate.py
│   │   └── inject_fault.py
│   └── scheduler/
│       └── run_daily_etl.sh
├── mage_project/                    # Mage OSS 管道代码
├── ai-rca-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py
│   ├── ml/
│   │   ├── feature_builder.py
│   │   ├── train_anomaly.py
│   │   └── shap_explainer.py
│   └── rag/
│       ├── knowledge_loader.py
│       ├── rag_pipeline.py
│       └── guardrails.py
├── web-dashboard/                   # Vue3 + Vite + ECharts 前端项目
└── tests/                           # pytest 单元测试（含 sqlglot 拦截与幂等测试）
```

## 6. 生产环境（CDH 多节点集群）演进映射设计

为支撑面试中对 Hadoop 生态的深度追问，本架构所有本地模块均保留向生产 CDH 集群平滑迁移的映射位：

| 本地 24GB 容器实现 | 生产 CDH 集群映射 | 迁移改造要点 |
| :--- | :--- | :--- |
| `/data/hdfs_warehouse` Parquet 目录 | HDFS（128MB Block） | 路径前缀切换为 `hdfs://nameservice1/warehouse/`，启用小文件合并 |
| Local PySpark + Hive Support | Spark on YARN（Cluster 模式） | 通过 `spark-submit --master yarn --deploy-mode cluster` 提交，接入外部 Hive Metastore |
| 宽表高并发点查（未来扩展） | HBase + ZooKeeper | RowKey 采用 `salt_prefix + reverse(order_id)` 打散热点写 |
| Shell + Mage Cron | Apache DolphinScheduler + ZooKeeper | 沿用 `run_daily_etl.sh` 与退出码门禁协议无缝托管 |
