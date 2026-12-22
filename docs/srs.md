# SRS 需求分析文档（Software Requirements Specification）

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-02-SRS  
**版本**：v1.0  
**制定日期**：2026-12-22  
**目标交付节点**：2026-12-29  
**适用对象**：代码执行端 `dsv4.1-1214` 与项目总设计师验收使用  

## 1. 引言与范围定义

本需求规格说明书精确定义 BigData-Governance-AI-Ops 平台的功能需求（FR）、非功能需求（NFR）、数据口径需求与验收标准。需求划分为 **P0（必须交付，阻塞 12-29 交付）** 与 **P1/Optional（可选增强，仅在 P0 全部验收通过后启动）**。

## 2. 用户角色定义

| 角色 | 典型使用场景 | 核心诉求 |
| :--- | :--- | :--- |
| 数据平台开发工程师（运维主视角） | 触发每日分区 ETL、查看 Spark 耗时与倾斜、处理质量门禁阻断 | 调度幂等可重跑、脏数据零流入下游、30 秒定位异动根因 |
| 数据治理负责人（面试演示视角） | 审阅六维数据质量得分、查看跨库对账差异、核对口径溯源 | 口径统一、证据可追溯、AI 结论防幻觉且断网可用 |

## 3. 功能性需求（Functional Requirements）

### 3.1 多源异构数据采集与仿真层（FR-01）
- **FR-01.1 [P0] 多源落库初始化**：提供 Python 脚本 `etl/ingestion/init_sources.py`，将 Olist 公开脱敏数据集拆落至 3 类异构库：
  - PostgreSQL（订单核心表 `orders`、客户表 `customers`、商品表 `products`、卖家表 `sellers`）
  - SQL Server（支付流水表 `order_payments`、订单明细表 `order_items`）
  - MongoDB（用户评价与非结构化扩展属性集合 `order_reviews`）
- **FR-01.2 [P0] 分区扩增压测能力**：支持通过命令行参数 `--scale-factor N`（如扩大 5–10 倍至 50 万–100 万行）按日分区生成脱敏仿真增量数据，用于 Spark 倾斜调优与扩容压测。
- **FR-01.3 [P0] 多源增量抽取**：基于 `mage-ai/mage-ai` Pipeline，按业务日期 `dt` 闭开区间 `[dt 00:00:00, dt+1 00:00:00)` 抽取异构源库，以 Parquet + Snappy 格式写入 `/data/hdfs_warehouse/ods/<table>/dt=<dt>/`。
- **FR-01.4 [Optional] 原生 Oracle Free 源库接入**：在 Docker Compose 中通过 profile `oracle` 可选启动 `gvenzl/oracle-free:slim` 替代 PostgreSQL 承载订单表。

### 3.2 数仓分层清洗与 Spark SQL 调优层（FR-02）
- **FR-02.1 [P0] 四层数仓建模**：使用 PySpark（开启 Hive Support 与 AQE）完成 ODS → DWD → DWS → ADS 分层产出：
  - `dwd_order_wide`：多表关联宽表，必须使用窗口函数 `ROW_NUMBER()` 实现按 `order_id` 幂等去重，使用 `LAG()` 计算用户复购间隔，使用 `get_json_object` / `from_json` 安全解析 MongoDB JSON 评论字段。
  - `dws_seller_daily` / `ads_order_daily`：按日、按卖家大区、按支付方式聚合 GMV、订单量、支付转化漏斗与履约延迟率。
- **FR-02.2 [P0] 数据倾斜调优可复现实验**：提供一键对比开关 `--mode baseline|optimized`，在同一倾斜数据集上分别运行未调优版（关闭 Broadcast + 制造热点 Key 倾斜）与调优版（Broadcast Join + 两阶段加盐/AQE + 小文件合并），自动记录运行秒数与 Shuffle 读写指标并落盘 JSON 报告。

### 3.3 自动化调度与数据质量门禁层（FR-03）
- **FR-03.1 [P0] 数据质量六维规则引擎**：实现 `etl/quality/quality_gate.py` 并集成至 Mage `@test` 块，覆盖至少 12 条核心规则：
  1. 完整性：核心字段（`order_id`、`customer_id`、`payment_value`）空值率 ≤ 0.5%（模拟阈值）。
  2. 唯一性：`dwd_order_wide` 主键 `order_id` 重复率 = 0%。
  3. 一致性：SQL Server 源库支付总额与 Hive DWD 层支付总额对账差异率 ≤ 0.01%（模拟阈值）。
  4. 准确性：订单金额 ≥ 0、签收时间 ≥ 下单时间、评分在 `[1, 5]` 合法枚举内。
  5. 及时性：单日 ETL 耗时在 SLA 阈值内。
  6. 稳定性：当日分区行数较近 7 日均值环比波动在 ±20% 内（静态基线）。
- **FR-03.2 [P0] 质量门禁阻断与 Shell 调度**：`etl/scheduler/run_daily_etl.sh` 支持 `dt` 参数、失败自动重试 3 次、幂等覆盖写入；当 `quality_gate.py` 返回非 0 退出码时，**强制阻断 ADS 层更新**，记录告警明细至 PostgreSQL 并异步调用 AI 归因接口。
- **FR-03.3 [P0] 脏数据注入演示器**：提供 `etl/quality/inject_fault.py` 支持一键注入 6 类故障（主键重复、金额篡改致对账失败、核心字段置空、MongoDB 字段缺失、行数骤降、履约延迟异常），用于端到端验收与面试演示。

### 3.4 动态异常检测与 SHAP 归因层（FR-04）
- **FR-04.1 [P0] 动态基线异常检测**：基于历史分区时序特征（星期效应、近 7 日均值/标准差、上游耗时、行数变化率）训练 Isolation Forest / XGBoost 模型，输出异常概率、二分类判定及离线测试集 ROC-AUC / PR-AUC 与静态阈值误报率对比。
- **FR-04.2 [P0] TreeSHAP 根因贡献拆解**：对判定异常的分区，自动输出 Top 3 贡献维度及量化贡献百分比（JSON 结构化证据包）。

### 3.5 AI 异动归因摘要与防幻觉层（FR-05）
- **FR-05.1 [P0] 限源 RAG 知识库**：将 `docs/metrics_dictionary.md`（指标口径）、`docs/fault_cases.md`（历史故障案例）、`docs/governance_sop.md`（治理 SOP）切片入库 ChromaDB，检索强制应用相似度门槛（Cosine ≥ 0.72，低于阈值声明无匹配案例）。
- **FR-05.2 [P0] 证据驱动异动归因（唯一 AI 加分项）**：仅将代码计算出的实测指标值、SHAP 归因贡献、口径脚注与 RAG 片段注入 Prompt，生成包含“异动现象、根因假设 Top2（带来源编号）、只读排查 SQL、SOP 建议”的结构化摘要。
- **FR-05.3 [P0] 后置输出校验器（Guardrail）**：
  - 数值核验：正则提取摘要中的百分比/数值，校验其全部来源于输入证据包。
  - SQL 安全校验：使用 `sqlglot` 解析生成的排查 SQL，严格拦截非 `SELECT` 语句及白名单外表名。
- **FR-05.4 [P0] 熔断降级机制**：当大模型 API 超时（>8s）、密钥无效、网络断开或校验失败时，1 秒内自动降级返回 `mode="RULE_FALLBACK"`，完整保留确定性规则明细、SHAP 贡献图与静态 SOP 链接。

### 3.6 可视化演示看板（FR-06）
- **FR-06.1 [P0] Vue3 运维治理看板**：提供单页应用展示 4 个区块：多源 ETL 调度状态表、数据质量六维评分卡、日分区行数/Spark 耗时趋势图、AI 异动归因抽屉（带来源编号高亮与降级状态徽章）。
- **FR-06.2 [Optional] 一键演示控制条**：看板顶部提供按钮直接触发“注入脏数据 → 门禁拦截 → 归因分析”与“模拟 AI 断网降级”演示。

## 4. 非功能性需求（Non-Functional Requirements）

| 类别 | 需求指标 | 验收方式 |
| :--- | :--- | :--- |
| 性能 | 单机 24GB 内存下全栈启动稳定，AI 归因接口正常响应 < 5s（模拟），降级响应 < 1s（模拟） | Docker `stats` 监控与 `curl` 耗时实测 |
| 可靠性 | 任意 `dt` 分区重复执行 `run_daily_etl.sh` 结果完全一致（幂等） | 连续跑 2 次同一分区校验行数与金额完全相等 |
| 安全性 | 代码仓库零硬编码密钥（统一 `.env`），AI 生成 SQL 100% 经 `sqlglot` 只读白名单拦截 | 单元测试注入 `DROP TABLE` 验证拦截率 100% |
| 可追溯性 | 所有代码修改必须提交并 `git push`，每个模块附带可运行的单元测试或端到端验证命令 | Git 历史记录与验收日志核对 |

## 5. 验收退出标准（Definition of Done）

1. `docker-compose up -d` 在干净环境一键拉起无报错。
2. 6 类注入脏数据 100% 触发门禁阻断，ADS 表零污染。
3. 拿到本地「实测」的 Spark 调优对比、模型 ROC-AUC/PR-AUC、AI 校验与降级截图，全部更新至 README。
