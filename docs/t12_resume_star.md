# T12 最终简历 STAR 定稿（数据分析师 / 数据开发方向）

> 项目：BigData Governance · AI-Ops 治理平台（本地全栈，2026-12-22 ~ 2026-12-29 冲刺交付，T0–T12 全链路）
> 口径声明：全部业务数据为按 Olist 表结构生成的脱敏仿真数据 `SYNTHETIC_OLIST_SCHEMA`（seed=42、scale=1.0、180 个日分区 2026-06-25 ~ 2026-12-21），**不是真实 Olist 交易统计**；Spark 对比区分 1x 真实仿真基线与 10x 内存受控放大；未配置 LLM API Key 时 AI 归因默认走 `RULE_FALLBACK` 规则模板 + TreeSHAP + 限源 RAG 引用，**不是大模型生成的结论**。面试必须按此口径如实说明。

---

## 1. 简历项目条目（可直接粘贴，3 条主 bullet）

**BigData Governance · AI-Ops 治理平台** ｜ 数据开发 / 数据分析（个人全栈项目） ｜ 2026.12

技术栈：Python（Pandas / PyArrow / XGBoost / SHAP）、PySpark 3.5、Hive 分区表、SQL（PostgreSQL / SQL Server）、MongoDB、Mage OSS、FastAPI + ChromaDB + sqlglot、Vue3 + ECharts、Docker Compose（6 容器 / 10.0 GiB 内存预算）

- **多源数仓与质量门禁**：设计并实现 PostgreSQL / SQL Server / MongoDB 三源 9 表 → ODS（180 日分区，10 万订单 / 11.4 万明细 / 10.5 万支付 / 9.9 万评价）→ Spark DWD/DWS/ADS 分层数仓，跨源金额五处对账 `15,081,711.48`（**diff = 0.00**，GMV `14,576,143.85`）；建设 **6 维 37 条规则**质量门禁（37/37 PASS，退出码 2 阻断 ADS 发布），注入 6 类脏数据实测 **100% 阻断、ADS 零污染**。
- **Spark 倾斜治理与性能优化**：针对卖家维表关联倾斜（分区记录倾斜 11.31→实测放大 10x 为 11.82），落地 AQE 倾斜 Join + 两阶段 Salting（order_id+seller_id 10 桶）+ 小维表 Broadcast + 输出 coalesce，倾斜比降至 **1.06**、Shuffle 读 **16.14 MB → 2.59 MB（-84.0%）**、输出文件 **32 → 1**，**2,909 个卖家数值完全等价（0 失配）**；结果落盘可复现证据 JSON。
- **AI 根因分析（RCA）与治理看板**：构建 XGBoost 2.1.4 异常检测（9 维日特征 + 15 个标注异常日，ROC-AUC / PR-AUC / Recall 1.0，Recall 0.8 时序 holdout 如实汇报）+ TreeSHAP 归因（可加性误差 0.0，Top3 命中 15/15）；限源 RAG（3 份治理文档 45 chunks，本地确定性向量，6/6 故障 Top3 命中）+ sqlglot 只读 SQL 护栏（**19/19 攻击拦截、6/6 合规放行**，强制 LIMIT 100）+ 8s 超时 / 2 次失败熔断 60s 的自动降级（`RULE_FALLBACK`）；Vue3 四视图看板端到端 **60/60**，8 并发 288 请求 **288/288 HTTP 200（26.54 rps）**，全栈 6 容器峰值 **4.208 GiB / 10.0 GiB（42.08%）**。

**一页简历精简版（若版面有限，保留这一行）**

> 独立搭建三源异构数据治理平台（PySpark + SQL + Docker）：10 万订单跨源对账 diff=0.00；37 条质量规则 6 类脏数据 100% 阻断；Spark 倾斜比 11.82→1.06、Shuffle -84%；XGBoost+SHAP 异常检测召回 1.0；限源 RAG + SQL 护栏 19/19 拦截；Vue3 看板 60/60 验收，6 容器峰值 42% 内存。

---

## 2. STAR 展开（面试讲述 / 网申开放题用）

### STAR-1 数仓建设与数据质量门禁

- **S（情境）**：电商订单数据分散在 PostgreSQL（订单/明细/客户/卖家/商品）、SQL Server（支付）、MongoDB（评价/商品属性/地域）三类异构库，存在口径不一、跨源金额难对账、脏数据会直接流入 ADS 报表的问题。
- **T（任务）**：在单机 24 GB、全栈内存封顶 10.0 GiB 的限制下，建成可重跑的分层数仓，并让“数据不可信”能被机器自动拦截。
- **A（行动）**：
  1. 设计 ODS→DWD→DWS→ADS 四层：Mage 管道多源抽取（游标分批 + 水位线 + 隐藏 staging 原子替换 + 漂移保留原始 JSON），PySpark `local[2]` + AQE 构建 `dwd_order_wide`（100,000 行 / 180 分区），`order_items` / `order_payments` 先按 `order_id` 预聚合再关联防止 Fan-out；重复主键进 `dwd_order_quarantine` 隔离。
  2. 写纯 PyArrow 单进程质量门禁（不启 Spark，避免 Derby 锁与内存竞争）：6 维 37 条规则（字典基线 19 + 扩展 18，BLOCK 33 / WARN 4），BLOCK 未过退出码 2 阻断 ADS 发布。
  3. 写 6 类脏数据注入器（空值/重复/延迟/金额异常等），只在 `/tmp` 沙箱副本注入并验收阻断效果。
- **R（结果）**：PG `order_items(price+freight)` = SQL Server `order_payments` = DWD 明细金额 = DWD 支付金额 = ADS 支付金额 = **15,081,711.48（diff=0.00）**；GMV **14,576,143.85**；门禁 **37/37 PASS（17.47s）**；6 类脏数据 **100% BLOCK、ADS 零污染**；PG 元数据 `gov_etl_runs=1313`、`gov_quality_results=1322` 基线稳定。

### STAR-2 Spark 数据倾斜治理

- **S（情境）**：`dws_seller_daily` 按卖家聚合时，少数头部卖家订单量远高于均值，Shuffle 阶段长尾导致任务变慢、输出碎片 32 个小文件。
- **T（任务）**：在不改变业务口径的前提下消除倾斜，并证明优化结果数值等价。
- **A（行动）**：
  1. 写 A/B 基准框架（Baseline 关闭 AQE/skewJoin/broadcast/coalesce，Optimized 开启 AQE 倾斜 Join + 显式 `broadcast(orders/sellers)` + 两阶段 Salting，盐源 `order_id+seller_id`、10 桶），每轮独立子进程 + `spark.stop()`，逐 Stage 采集 skew ratio / shuffle / 输出文件数。
  2. 与 T4 的 `dws_seller_daily` 逐卖家对账，校验 `diff=0.00` 与 2,909 个卖家零失配；另做 1x / 5x / 10x（explode 内存受控放大）三轮验证。
- **R（结果）**：1x 倾斜 **11.31 → 1.06**、shuffle 12.29 MB→2.63 MB、输出文件 32→1、耗时 14.857s→12.467s（1.19x）；10x 扩量倾斜 **11.82 → 1.06**、shuffle **16.14 MB → 2.59 MB（-84.0%）**、耗时 0.99x（小数据量下 JVM/调度开销主导，**如实不夸大墙钟加速**）；三轮数值完全等价（0 失配）；证据落盘 `logs/t5_skew_benchmark.json`、`logs/t11_skew_benchmark_10x.json`。

### STAR-3 AI 根因分析（RCA）与限源 RAG 安全护栏

- **S（情境）**：看板发现指标异常时，排查依赖人工翻日志与 SQL；直接让 LLM 生成结论又有幻觉、越权查询、不可用等问题。
- **T（任务）**：做一条“可解释、可拦截、可降级、可验证”的自动归因链路，并接进治理看板。
- **A（行动）**：
  1. 特征工程 + XGBoost 2.1.4 异常检测（180 天 × 9 维日特征，15 个标注异常日仅在内存注入不写主数仓）；用 TreeSHAP 做可加性校正（booster `pred_contribs` bias 列校正 base_value），输出 Top3 归因特征与业务维度。
  2. 限源 RAG：语料严格限定 `metrics_dictionary.md` / `fault_cases.md` / `governance_sop.md` 共 45 chunks，本地确定性 1024 维字符 n-gram 向量（离线 0.958s 重建，检索均值 15.95ms），`top_k=5 / min_similarity=0.72`，无命中不编造。
  3. sqlglot AST 只读 `SELECT` 白名单护栏（14 表 / 6 schema，禁注释、多语句、DML/DDL、系统表与危险函数，强制 LIMIT ≤100）；LLM 8s 超时、连续 2 次失败熔断 60s，未配 Key/超时/输出校验失败统一降级 `RULE_FALLBACK`（与 AI 模式同 Schema，显式标注“规则模板降级，不是大模型结论”）。
  4. FastAPI 服务 + Vue3 四视图看板（Nginx 同源 `/api` 反代，零外网 CDN），证据 JSON + 60s 无头 Chrome 演示 GIF。
- **R（结果）**：XGBoost ROC-AUC/PR-AUC/Recall 1.0（TP15 FP0 TN165 FN0；时序 holdout Recall 0.8 如实报告，静态规则 Recall 0.6）；SHAP 可加性 15/15（最大误差 0.0）、Top3 命中 15/15、业务维度 Top1 15/15；RAG 6 类故障 Top3 命中 6/6；SQL 护栏 19/19 攻击拦截、6/6 合规放行；看板端到端 60/60，8 并发 288 请求 288/288 HTTP 200（26.54 rps），全栈 6 容器峰值 4.208 GiB（42.08%）。

### STAR-4 工程可复现与“技术债清零”（T12 收尾）

- **S/T**：早期为了赶进度，Java 17 + PySpark + pytest + ML 依赖是在 `mage-etl` 容器内手工 `apt/pip` 装的，容器一旦重建即丢失；6 个服务端口原本映射到 `0.0.0.0`。
- **A**：把容器内增量依赖固化进 `docker/mage-etl/Dockerfile`（apt Java 17 + pip 固定版本，构建期 import 自检），compose 改为 `build` 且 `mem_limit: 4.5g` 不变；**先构建验证成功再重建**，重建前对 2165 个数仓文件做 SHA256 树指纹、PG 行数基线快照；6 服务宿主端口统一 `127.0.0.1:`；新增 `verify_t12*.py` 自动核验与仓库敏感文件/密钥扫描。
- **R**：新镜像 `mage-etl:t12` 重建后 6 容器 healthy、数据指纹与基线完全一致、对账 diff=0.00、37/37 门禁 PASS、PG 5 条 RCA 基线不变；四端测试全部通过（宿主机 205 passed / 2 skipped、ai-rca 189 passed / 18 skipped、mage-etl 含 Spark 全量 220 passed / 6 skipped、前端 5 文件 31 passed）；仓库零敏感文件、零大体积产物被跟踪。

---

## 3. 2 分钟面试口述稿（约 420 字）

> 我最近做的是一个本地全栈的数据治理 + AI 根因分析平台，业务数据是按 Olist 表结构生成的脱敏仿真数据。项目解决两个痛点：一是订单数据分散在 PG、SQL Server、MongoDB 三个源，口径难对账、脏数据容易进报表；二是出了指标异常靠人查很慢，直接上大模型又不可控。
> 我做了四件事：第一，用 Mage 把三源抽到 ODS 180 个日分区，再用 PySpark 建 DWD/DWS/ADS，跨源金额五处对账做到 15,081,711.48、diff 是 0；第二，写了 6 维 37 条质量规则门禁，BLOCK 就退出码 2 阻断 ADS 发布，注入 6 类脏数据实测 100% 拦住；第三，针对 Spark 卖家维度倾斜，用 AQE + 两阶段 Salting + Broadcast，把倾斜比从 11.82 降到 1.06、Shuffle 降了 84%，并且和原结果逐卖家对账 0 失配；第四，用 XGBoost + TreeSHAP 做异常检测与归因，限源 RAG 只读三份治理文档，SQL 用 sqlglot 做白名单只读护栏，19 个攻击 SQL 全部拦截，LLM 不可用自动降级为规则模板并明确标注。最后全栈 6 容器控制在 10 GiB 内存内，峰值 42%，测试和证据都落盘可复现。
> 这个项目让我最深的体会是：指标和结论必须可追溯、可验证，不能为了好看而造假；比如 10x 压测墙钟时间并没有变快，我就如实写主要收益在倾斜消除和 Shuffle 下降。

---

## 4. 数字速查（面试前 5 分钟复习）

| 指标 | 数值 | 证据 |
| :--- | :--- | :--- |
| 订单 / 明细 / 支付 / 评价 | 100,000 / 114,191 / 105,315 / 98,721（180 分区） | `logs/t2_source_stats.json`、`logs/t3_ods_stats.json` |
| 跨源对账金额 / diff / GMV | 15,081,711.48 / 0.00 / 14,576,143.85 | `logs/t4_dwd_stats.json`、`logs/t12_final_acceptance.json` |
| 质量规则 / 最新门禁 | 37 条 / 6 维 / 37/37 PASS（17.47s） | `logs/t6_dq_stats.json`、`logs/t11_acceptance_stats.json` |
| 脏数据阻断 | 6 类 100% BLOCK、ADS 零污染 | `logs/t7_fault_blocking_stats.json` |
| Spark 倾斜（1x / 10x） | 11.31→1.06 / 11.82→1.06；Shuffle 16.14→2.59 MB（-84.0%）；文件 32→1 | `logs/t5_skew_benchmark.json`、`logs/t11_skew_benchmark_10x.json` |
| XGBoost / SHAP | AUC 1.0 / Recall 1.0（holdout 0.8）；可加性 15/15、Top3 15/15 | `logs/ml_eval_metrics.json`、`logs/t8_shap_validation.json` |
| RAG / SQL 护栏 | 45 chunks；6/6 命中；19/19 拦截 + 6/6 放行；检索 15.95ms | `logs/t9_acceptance_stats.json` |
| 看板 / 压测 | 60/60；288/288 HTTP 200；26.54 rps | `logs/t11_acceptance_stats.json`、`logs/t11_resource_peak.json` |
| 全栈资源 | 6 容器 10.0 GiB，峰值 4.208 GiB（42.08%） | `logs/t11_resource_peak.json`、`logs/t11_skew_resource_peak.json` |
| T12 终验 | 6 容器 healthy、端口仅 127.0.0.1、数据指纹一致、四端测试通过 | `logs/t12_final_acceptance.json`、`logs/t12_test_results.json` |

## 5. 诚实边界（简历与面试禁用表述）

- 不写“真实 Olist 交易数据 / 线上生产流量 / 服务真实用户”：数据为 `SYNTHETIC_OLIST_SCHEMA` 脱敏仿真。
- 不写“大模型智能归因已上线”：默认无 Key 走确定性 `RULE_FALLBACK`，LLM 仅为可选接入且输出必须过后置校验。
- 不写“10x 数据量性能提升 X 倍”：实测 10x 墙钟 0.99x，优化收益是倾斜消除、Shuffle -84%、小文件合并与等价性保障。
- 不写“AUC 1.0 代表生产效果”：满分来自合成数据特征可分性，时序 holdout Recall 0.8 更能说明泛化差距。
- 不写“高并发生产级系统”：单机单副本演示规模（FastAPI 1 worker、Spark `local[2]`、Mage local_python）。