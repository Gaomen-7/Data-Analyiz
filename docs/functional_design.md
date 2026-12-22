# 功能设计文档（Functional Design Document）

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-03-FDD  
**版本**：v1.0  
**制定日期**：2026-12-22  
**适用对象**：代码执行端 `dsv4.1-1214` 按模块逐项编码实现  

## 1. 功能模块总览

系统划分为 **6 大核心功能模块**，各模块之间通过 Parquet 分区目录、PostgreSQL 元数据表与 RESTful JSON API 解耦，确保执行端可按 DAG 顺序独立开发与单测。

| 模块编号 | 模块名称 | 代码目录 | 核心职责 |
| :--- | :--- | :--- | :--- |
| M1 | 多源异构数据仿真与采集 | `etl/ingestion/`、`mage_project/` | 源库建表、脱敏扩增、按 `dt` 闭开区间增量抽取至 ODS Parquet |
| M2 | 数仓分层建模与 Spark 调优 | `etl/spark/` | ODS→DWD→DWS→ADS 清洗、窗口函数去重、JSON 展开、倾斜调优对比 |
| M3 | 数据质量门禁与自动化调度 | `etl/quality/`、`etl/scheduler/` | 12+ 条六维规则校验、脏数据注入器、Shell 幂等调度与下游阻断 |
| M4 | 动态异常检测与 SHAP 归因 | `ai-rca-service/ml/` | 时序特征构造、孤立森林/XGBoost 异常打分、TreeSHAP Top3 维度分解 |
| M5 | 证据驱动 AI 归因与降级服务 | `ai-rca-service/rag/` | ChromaDB 限源 RAG、证据 Prompt、数值与 `sqlglot` 校验、超时熔断降级 |
| M6 | Vue3 数据治理与 AI 运维看板 | `web-dashboard/` | 4 视图可视化监控、口径脚注展示、降级状态提示与交互演示 |

## 2. 模块级详细功能设计

### M1：多源异构数据仿真与采集
- **输入**：Kaggle Olist 原始 CSV 文件（存放于 `data/raw/`，纳入 `.gitignore` 不上传大文件，提供下载说明与小样本测试集）。
- **核心处理逻辑**：
  1. `init_sources.py` 将 9 张表分别写入 PostgreSQL（`orders`、`customers`、`products`、`sellers`）、SQL Server（`order_payments`、`order_items`）、MongoDB（`order_reviews`，每条文档嵌套 `payload_json` 并保留部分缺失字段以仿真半结构化脏数据）。
  2. 日期映射：支持将历史订单日期平滑映射至近 180 天滚动分区，按 `--scale-factor` 扩增行数。
  3. Mage Data Loader：分别通过 `psycopg2`、`pyodbc`/`pymssql`、`pymongo` 按 `dt` 抽取写入 `/data/hdfs_warehouse/ods/<table>/dt=<dt>/`。
- **输出**：标准化 Parquet + Snappy 文件与抽取行数元数据记录。

### M2：数仓分层建模与 Spark SQL 调优
- **核心处理逻辑**：
  1. **DWD 宽表清洗（`spark_dwd_build.py`）**：
     - 窗口函数 `ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY order_purchase_timestamp DESC)` 过滤重复主键。
     - 窗口函数 `LAG(order_purchase_timestamp) OVER(PARTITION BY customer_unique_id ORDER BY order_purchase_timestamp)` 计算复购间隔天数。
     - `get_json_object` 解析 MongoDB 嵌套评论评分与标签，异常值兜底 `-1`。
  2. **倾斜对比实验（`spark_skew_benchmark.py`）**：
     - 构造某单个热门 `seller_id` 占全量订单 35% 的倾斜测试集。
     - `baseline` 模式：关闭 `autoBroadcastJoinThreshold` 与 AQE，执行多表 Join + 聚合，记录总耗时与最大 Task 耗时。
     - `optimized` 模式：开启 `Broadcast Join` + AQE Skew Join + 两阶段加盐（`0~9` 随机后缀）+ `coalesce` 合并小文件，输出对比 JSON 至 `logs/spark_benchmark.json`。
  3. **DWS/ADS 汇总**：产出 `dws_seller_daily` 与 `ads_order_daily`（GMV、支付转化漏斗、履约延迟率、30 日留存基线）。

### M3：数据质量门禁与自动化调度
- **规则配置化**：所有质量规则声明在 `etl/quality/rules.yaml`，每条规则包含 `rule_id`、`dimension`（6 维之一）、`table`、`sql_or_check`、`threshold`、`severity`（`BLOCK` / `WARN`）。
- **门禁执行流（`quality_gate.py`）**：
  1. 逐条执行规则并将结果（实测值、阈值、是否通过、耗时）写入 PostgreSQL 表 `gov_quality_results`。
  2. 若存在任一 `severity=BLOCK` 规则未通过，打印结构化告警 JSON 并以退出码 `2` 终止进程。
- **Shell 调度器（`run_daily_etl.sh`）**：
  - 支持 `./run_daily_etl.sh 2026-12-20`，内置 3 次重试、`INSERT OVERWRITE` 幂等保护；捕获到 `quality_gate.py` 退出码 `2` 时立即阻断 `dwd_to_ads` 步骤并 POST 触发 M5 归因服务。
- **脏数据注入器（`inject_fault.py`）**：
  - CLI 参数 `--fault-type [dup_pk | null_col | amt_mismatch | mongo_missing | row_drop | delay_spike] --dt <dt>`，用于一键构造验收场景。

### M4：动态异常检测与 SHAP 归因
- **特征工程（`feature_builder.py`）**：从历史 `gov_quality_results` 与 `ads_order_daily` 抽取每个分区的特征向量：`row_count`、`row_wow_ratio`、`row_ma7_ratio`、`null_rate`、`pay_diff_rate`、`etl_duration_sec`、`day_of_week`、`is_weekend`、`delay_rate`。
- **模型训练与评估（`train_anomaly.py`）**：
  - 在含 15 天标注异常的历史分区上，使用 5 折交叉验证或时间切分测试集训练 Isolation Forest 与 XGBoost。
  - 输出真实评估指标文件 `logs/ml_eval_metrics.json`（含 `roc_auc`、`pr_auc`、`static_rule_fpr`、`model_fpr`）。
- **SHAP 归因服务（`shap_explainer.py`）**：
  - 当检测到异常分区时，调用 `shap.TreeExplainer` 对各业务维度（`payment_type`、`seller_state`、`order_status`、`upstream_delay`）计算边际贡献并归一化为百分比，输出 `shap_top3` 列表。

### M5：证据驱动 AI 归因与降级服务（FastAPI）
- **核心接口**：
  1. `POST /api/rca/analyze`：触发单次异动归因分析并落库 `gov_rca_reports`。
  2. `GET /api/dashboard/overview`：供 Vue3 看板拉取调度状态、6 维质量得分、趋势序列与最新归因报告。
  3. `POST /api/demo/simulate-fallback`：演示用开关，临时强制触发 AI 降级模式验证无损切换。
- **防幻觉流水线**：
  1. 组装确定性 JSON 证据包（实测指标 + 血缘状态 + SHAP Top3 + 口径 ID）。
  2. ChromaDB 检索 3 份知识库文档，过滤相似度 `< 0.72` 的结果。
  3. 注入严格 Prompt 调用大模型（超时限制 `8s`）。
  4. 后置校验器执行：① 百分比数值子集核验；② `sqlglot` AST 解析确保排查 SQL 仅为 `SELECT` 且表名均在 `ALLOWED_TABLES` 内。
  5. 任一环节超时/报错/校验失败 → 立即返回 `mode="RULE_FALLBACK"` 降级包，绝不抛出 500 阻塞看板。

### M6：Vue3 数据治理与 AI 运维看板
- **页面布局（单页 4 宫格 + 右侧归因抽屉）**：
  1. **顶部状态栏**：当前分区 `dt` 选择器、总体健康度评分、AI 服务在线/降级状态灯。
  2. **左上（多源 ETL 调度面板）**：展示 PostgreSQL / SQL Server / MongoDB → ODS → DWD → ADS 各阶段耗时与成功/阻断状态。
  3. **右上（数据质量六维雷达/评分卡）**：完整性、唯一性、一致性、准确性、及时性、稳定性得分及规则明细表。
  4. **左下（日分区趋势与 Spark 调优对比图）**：ECharts 双轴折线图（行数趋势 + 异常红点标注）与 Spark 倾斜调优前后柱状对比图。
  5. **右下 / 抽屉（AI 异动归因摘要）**：展示异动结论、带可点击 `[DOC-xxx]`/`[CASE-xxx]` 脚注的根因假设、通过安全校验的只读 SQL（支持一键复制）、以及降级时的纯规则 + SHAP 贡献柱状图视图。
