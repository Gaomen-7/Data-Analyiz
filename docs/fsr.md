# FSR 可行性分析报告（Feasibility Study Report）

**项目名称**：BigData-Governance-AI-Ops（多源异构大数据 ETL、数据质量治理与 AI 异动归因平台）  
**文档编号**：DOC-01-FSR  
**版本**：v1.0  
**制定日期**：2026-12-22  
**目标交付节点**：2026-12-29（7 天极限 MVP 冲刺）  
**总设计师 / 指挥**：项目总设计师 Agent  
**代码执行端**：`dsv4.1-1214`  

## 1. 项目背景与目标边界

本项目面向大数据平台 ETL 开发与数据治理应届生岗位 JD，旨在 7 天内基于 Python 技术栈与 24GB 内存单机环境，构建一个**能跑、能讲、能追溯**的多源异构大数据 ETL、数仓分层建模、自动化质量门禁与 AI 异动归因辅助决策平台。

核心命题：**面向多源异构大数据平台 ETL 与数仓运维场景的数据质量异常与跨库一致性波动问题分析与 AI 辅助决策支持**。

## 2. 技术可行性分析

| 评估维度 | 方案选型 | 可行性结论 | 关键风险与缓解策略 |
| :--- | :--- | :--- | :--- |
| 核心开发语言 | Python 3.10+ / SQL / Shell | **高可行** | 完全匹配执行人主力语言 Python，规避 Java/Maven 二次开发在 7 天冲刺中的编译与依赖排错风险。 |
| 开源二开底座 | `mage-ai/mage-ai`（Apache-2.0，Stars 8,861，最近更新 2026-12-15） | **高可行** | 原生支持 Docker 一键启动、模块化 Python/SQL/PySpark Pipeline、内置 Cron 调度与 `@test` 质量断言。 |
| 异构数据源仿真 | SQL Server 2022 + MongoDB 7 + PostgreSQL 16（保留 Oracle 类型映射适配器） | **高可行** | 均提供官方 Linux Docker 镜像；若需原生 Oracle 可选 `gvenzl/oracle-free:slim`（作为可选扩展目标）。 |
| 大数据计算与存储 | PySpark 3.5（开启 Hive Support + AQE）+ 本地挂载 Parquet/Snappy 分区目录模拟 HDFS | **高可行** | 保留完整 HiveQL、窗口函数、Broadcast Join、两阶段加盐调优实操能力；避免单机折腾多节点 CDH/YARN 网络配置消耗 2 天以上时间。 |
| 算法与 AI 赋能 | Isolation Forest / XGBoost + TreeSHAP + ChromaDB RAG + `sqlglot` 只读校验 | **高可行** | 全套为纯 Python 生态，24GB 内存本地秒级推理；大模型调用通过 OpenAI 兼容协议接入，并具备超时熔断降级。 |
| 前端展示层 | Vue3 + Vite + ECharts（Nginx 托管） | **高可行** | 聚焦 4 个核心监控视图，采用轻量化组件，不在复杂动效上消耗工期。 |

## 3. 硬件与资源可行性分析（24GB 宿主机内存）

建议将 Docker Desktop 内存分配上限设为 **16GB**（为宿主机系统、浏览器与 IDE 保留 8GB 余量）。全栈同时运行时的资源预算如下：

| 容器服务 | 内存硬上限（`mem_limit`） | CPU 建议配额 | 说明 |
| :--- | :---: | :---: | :--- |
| `mssql-source`（SQL Server 2022） | 2.5 GB | 2 核 | 承载支付流水与账单源表 |
| `mongo-source`（MongoDB 7） | 1.0 GB | 1 核 | 承载评论与商品非结构化 JSON |
| `pg-meta-source`（PostgreSQL 16） | 1.0 GB | 1 核 | 承载核心订单源表、Mage 元数据与治理结果表 |
| `mage-etl`（Mage OSS + PySpark） | 6.0 GB | 4 核 | 核心 ETL 调度与 Spark 分布式倾斜调优演练 |
| `ai-rca-service`（FastAPI + ChromaDB） | 2.0 GB | 2 核 | 异常检测、TreeSHAP 归因与限源 RAG 服务 |
| `web-dashboard`（Vue3 + Nginx） | 0.5 GB | 1 核 | 静态前端看板 |
| **合计峰值** | **13.0 GB** | — | **远低于 16GB Docker 配额与 24GB 物理内存，运行安全裕度充足** |

## 4. 进度可行性分析（7 天双 Agent 协同）

- **总设计师（指挥端）**：负责架构冻结、文档与接口契约定义、每日代码 Review 与验收签核、止损降级决策。
- **执行端（`dsv4.1-1214`）**：严格按 DAG 拓扑顺序领取任务卡片，每完成一个原子子任务立即提交代码并 `git push`，同步回传实测日志与截图数据。
- **关键路径工期**：基础设施（Day 1）→ 多源 ETL 与数仓分层（Day 2）→ Spark 调优与质量门禁（Day 3）→ 异常检测与 SHAP（Day 4）→ AI 归因与降级（Day 5）→ Vue3 看板与压测（Day 6）→ 实测替换与收口（Day 7）。
- **结论**：剔除多节点 CDH 与 Java 二开后，7 天完成全链路 MVP **完全可行**；所有非核心锦上添花项（如原生 Oracle 容器、Flink 实时链路、多租户鉴权）全部划入“可选目标（Optional Track）”，不得阻塞主路径。

## 5. 合规与开源协议可行性

1. **数据源合规**：严格使用公开脱敏数据集（Kaggle Brazilian E-Commerce Olist / UCI Online Retail II），不爬取受保护站点、不含任何真实个人隐私信息。扩增数据明确标注“基于公开统计分布的脱敏仿真压测数据”。
2. **开源协议合规**：核心依赖 `mage-ai/mage-ai`、PySpark、FastAPI、ChromaDB 等均为 Apache-2.0 或 MIT 宽松协议，允许二次开发并公开展示于个人 GitHub；仓库根目录必须包含 `LICENSE` 与 `NOTICE` 致谢文件。
3. **指标真实性合规**：文档与代码注释中所有未实测前的目标数值一律标注「模拟」，上线前必须替换为本地跑通后的「实测」值，严禁虚构公司、实习经历或伪造性能指标。

## 6. 总体可行性结论

**结论：可行（GO），建议立即冻结技术栈并按 7 天 DAG 启动执行。**
