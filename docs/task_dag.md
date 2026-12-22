# 核心与可选目标依赖关系图（Task DAG）与执行编排

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-05-DAG  
**版本**：v1.0  
**冲刺周期**：2026-12-22（Day 1）至 2026-12-29（Day 7）  
**调度原则**：执行端 `dsv4.1-1214` 必须严格沿 **主关键路径（P0 Critical Path）** 推进；**可选目标（OPT-1 至 OPT-4）** 仅在对应前置节点验收通过且当日有余力时开启，严禁因可选目标阻塞 12-29 交付。

## 1. 全项目任务依赖关系图（Mermaid DAG）

```mermaid
flowchart LR
    T0["T0: Git 初始化与目录骨架 (Day 1 AM)"]
    T1["T1: Docker Compose 异构源库拉起 (Day 1 PM)"]
    T2["T2: 公开数据落库与口径文档 (Day 1 晚)"]
    T3["T3: Mage 多源抽取至 ODS Parquet (Day 2 AM)"]
    T4["T4: PySpark DWD/DWS/ADS 清洗建模 (Day 2 PM)"]
    T5["T5: Spark 倾斜调优基准对比 (Day 3 AM)"]
    T6["T6: 12+ 质量规则门禁与 Shell 调度 (Day 3 PM)"]
    T7["T7: 6 类脏数据注入器与阻断验收 (Day 3 晚)"]
    T8["T8: 动态异常检测与 TreeSHAP (Day 4 全天)"]
    T9["T9: 限源 RAG + sqlglot 校验 + 熔断降级 (Day 5 全天)"]
    T10["T10: Vue3 四视图治理看板联调 (Day 6 AM-PM)"]
    T11["T11: 扩量压测与实测数据回填 README (Day 6 晚 - Day 7)"]
    T12["T12: 代码冻结、简历定稿与模拟面试 (Day 7 12-29)"]

    OPT1["OPT-1: 原生 Oracle Free 容器替换 PG 源表"]
    OPT2["OPT-2: 看板一键脏数据注入与断网演示按钮"]
    OPT3["OPT-3: GitHub Actions pytest 自动单测 CI"]
    OPT4["OPT-4: Ollama 本地小模型离线备援接入"]

    T0 --> T1 --> T2 --> T3 --> T4
    T4 --> T5
    T4 --> T6 --> T7
    T5 --> T11
    T7 --> T8 --> T9 --> T10 --> T11 --> T12

    T1 -. "可选" .-> OPT1 -.-> T3
    T10 -. "可选" .-> OPT2 -.-> T11
    T9 -. "可选" .-> OPT3 -.-> T12
    T9 -. "可选" .-> OPT4 -.-> T11

    classDef critical fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#111;
    classDef optional fill:#fef7e0,stroke:#f9ab00,stroke-dasharray: 5 5,color:#333;
    class T0,T1,T2,T3,T4,T5,T6,T7,T8,T9,T10,T11,T12 critical;
    class OPT1,OPT2,OPT3,OPT4 optional;
```

## 2. 节点依赖矩阵与执行端（`dsv4.1-1214`）验收门禁

| 节点 ID | 优先级 | 前置依赖 | 预计日期 | 可并行节点 | 必须 Push 的交付物与验收指令 |
| :--- | :---: | :--- | :--- | :--- | :--- |
| **T0** | P0 | 无 | 12-22 AM | — | 初始化目录、`.gitignore`、`NOTICE`、`LICENSE`、`docs/*` |
| **T1** | P0 | T0 | 12-22 PM | — | `docker-compose.yml`、`.env.example`；`docker ps` 全绿 |
| **T2** | P0 | T1 | 12-22 晚 | — | `init_sources.py`、`metrics_dictionary.md`；3 源库可查行数 |
| **T3** | P0 | T2 | 12-23 AM | — | Mage Loader 管道；`/ods/` 产出 Parquet 分区 |
| **T4** | P0 | T3 | 12-23 PM | — | `spark_dwd_build.py`；产出 DWD/DWS/ADS Parquet 与 Hive 表 |
| **T5** | P0 | T4 | 12-24 AM | 可与 T6 并行 | `spark_skew_benchmark.py` 与 `logs/spark_benchmark.json` 实测数据 |
| **T6** | P0 | T4 | 12-24 PM | 可与 T5 并行 | `rules.yaml`、`quality_gate.py`、`run_daily_etl.sh` |
| **T7** | P0 | T6 | 12-24 晚 | — | `inject_fault.py`；验证 6 类脏数据 100% 阻断 ADS |
| **T8** | P0 | T7 | 12-25 全天 | — | `feature_builder.py`、`train_anomaly.py`、`shap_explainer.py`、`ml_eval_metrics.json` |
| **T9** | P0 | T8 | 12-26 全天 | — | `rag_pipeline.py`、`guardrails.py`、`main.py`、pytest 拦截单测通过 |
| **T10** | P0 | T9 | 12-27 AM-PM | — | `web-dashboard/` 4 视图联调通过，支持降级状态渲染 |
| **T11** | P0 | T5, T10 | 12-27 晚 - 12-28 | — | 扩量压测记录、60 秒演示 GIF、README 全部替换为「实测」值 |
| **T12** | P0 | T11 | 12-28 晚 - 12-29 | — | 代码冻结、最终简历 STAR 定稿、10 问模拟面试复盘 |
| **OPT-1** | 可选 | T1 | 弹性 | 替代 PG 订单源 | `docker-compose.yml` 增加 `oracle` profile，不阻塞主线 |
| **OPT-2** | 可选 | T10 | 12-27 晚 | — | 前端顶部一键注入故障与模拟断网演示按钮 |
| **OPT-3** | 可选 | T9 | 12-28 AM | — | `.github/workflows/ci.yml` 自动运行 `pytest tests/` |
| **OPT-4** | 可选 | T9 | 12-28 PM | — | 本地 Ollama（如 Qwen2.5-7B）作为断网第二备援 |

## 3. 关键路径与止损规则

1. **最长关键路径**：`T0 → T1 → T2 → T3 → T4 → T6 → T7 → T8 → T9 → T10 → T11 → T12`（共 12 个串行主干节点，总缓冲仅 0.5 天）。
2. **唯一可并行分叉**：`T5（Spark 倾斜调优对比）` 与 `T6（质量门禁与调度）` 均只依赖 `T4`，可在 Day 3 灵活调序或并行。
3. **强制砍枝规则**：如果在 12 月 27 日 18:00 前 `T10` 仍未完成联调，立即永久放弃 `OPT-1` 至 `OPT-4`，集中所有精力保障 `T11`（实测数据回填）与 `T12`（简历与面试准备）。
