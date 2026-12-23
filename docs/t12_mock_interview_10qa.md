# T12 10 问模拟面试复盘（数据分析师 / 数据开发岗 · 围绕本项目）

> 用法：每题先看「30 秒回答骨架」自己讲一遍，再对照「讲稿」与「追问 & 诚实边界」；所有数字以 `README.md` 与 `logs/t11_*.json`、`logs/t12_*.json` 为准。
> 口径提醒：数据为 `SYNTHETIC_OLIST_SCHEMA`（seed=42）脱敏仿真；默认 AI 归因是 `RULE_FALLBACK` 确定性降级；Spark 10x 是内存受控放大。

---

## Q1. 2 分钟介绍这个项目，你承担什么角色？

**30 秒骨架**：三源异构订单数据 → 四层数仓 → 37 条质量门禁 → Spark 倾斜调优 → XGBoost+SHAP 异常归因 → 限源 RAG + SQL 护栏 → Vue3 看板 → 6 容器 10 GiB 一键拉起；我独立负责从造数、数仓、门禁、压测、AI 服务到看板与终验的全部设计与交付。

**讲稿**：按 `docs/t12_resume_star.md` §3 口述稿。先讲业务痛点（跨源口径难对账、脏数据进报表、异常归因靠人查、直接用 LLM 不可控），再按“数据链路 → 质量 → 性能 → AI 归因 → 工程化”五段讲，每段带 1 个硬数字（diff=0.00 / 37/37 / 11.82→1.06 / 19/19 拦截 / 6 容器 42% 峰值）。

**追问 & 诚实边界**
- 面试官可能问“这是生产项目吗？”——如实说：是本地全栈个人项目，数据为脱敏仿真 Olist 表结构，目标是完整演练真实生产会遇到的治理链路与工程约束，不冒充线上系统。
- 不讲“我一个人顶一个团队”，讲“我一个人走完了全链路，所以每一层的取舍和失败都清楚”。

---

## Q2. 为什么分 ODS / DWD / DWS / ADS 四层？怎么保证可重跑、幂等？

**30 秒骨架**：ODS 贴源、可回放；DWD 做清洗与订单宽表；DWS 按卖家日聚合；ADS 只放可直接支撑看板的轻度汇总；幂等靠水位线 + 隐藏 staging 原子替换 + 分区动态覆盖。

**讲稿**
- ODS：三源 9 张表按 `dt=YYYY-MM-DD` 写 180 个日分区；事实表只用文件外路径承载 `dt`；维表按 `snapshot_dt=2026-12-21` 单份快照；Mongo 游标 `batch_size=2000` 流式写，漂移保留原始 JSON 并打显式标志列，不静默丢行。
- 幂等：分区先写隐藏 staging 再原子替换目标目录；水位线原子落盘且单调不回退；增量模式按状态文件 `last_dt` 推进；`mode=dt` 只重写目标分区但基于全量 ODS 算历史口径（LAG/留存），Hive 仅登记目标分区。
- T4 边界幂等验证：重跑 2 次比对 ODS/DWD/DWS/ADS 分区 SHA256、主键唯一、相邻分区无串扰，全部一致（`logs/t4_boundary_rerun_stats.json`）。

**追问**：为什么 DWD 宽表 100,000 行不会因 `order_items` 一行多条而膨胀？
——`order_items` 与 `order_payments` 先按 `order_id` 预聚合再关联，防止 Fan-out；宽表主键保持一单一行。

---

## Q3. 跨源对账为什么能做到 diff=0.00？口径是什么？

**30 秒骨架**：定义统一金额口径 `price + freight_value`，PG 订单明细、SQL Server 支付、DWD 两个字段、ADS 汇总五处互相对账；通过预聚合防 Fan-out、金额用 Decimal/定点舍入到 2 位小数，五处都等于 15,081,711.48。

**讲稿**
- PG `order_items` 汇总 `SUM(price + freight_value)`；
- SQL Server `order_payments` 汇总 `SUM(payment_value)`；
- DWD `dwd_order_wide` 的 `total_item_amount` 与 `total_payment_value`；
- ADS `ads_order_daily.total_payment_value`；
- 五处全部 **15,081,711.48**，绝对差累加 `diff=0.00`；GMV（已签收 `delivered_item_amount`）**14,576,143.85**。
- 实操细节：金额计算统一 `ROUND_HALF_UP` 到 2 位，聚合前避免重复关联；仿真造数时三源由同一 seed 生成并由 `init_sources.py` 做交叉校验，所以能做到精确一致；如果是真实系统，应预留容差并解释差异（手续费/退款/时区）。

**追问**：diff=0 是不是因为数据是造的？
——是，仿真数据让口径验证不受噪声干扰，这一点必须诚实说明；工程价值在于把“五处口径与预聚合逻辑”跑通并用自动化脚本持续守卫，真实数据下同一套脚本会输出非零差异明细用于定位。

---

## Q4. 37 条质量规则怎么设计？为什么用 BLOCK/WARN 和退出码 2？

**30 秒骨架**：以指标字典 19 条规则为基线逐字对齐，再增补 18 条，共 37 条 / 6 维（完整性、唯一性、合法性、一致性、准确性、稳定性/时效性）；BLOCK 33 条、WARN 4 条；门禁用退出码 2 阻断 ADS 发布，并用 6 类脏数据注入验收“门禁真能拦住”。

**讲稿**
- 规则只读 Parquet，纯 PyArrow 单进程引擎（不启 Spark，避免 Derby 锁与内存竞争），六维等权评分；最新全量门禁 37/37 PASS、退出码 0、17.47s（`--no-pg` 只读）。
- 为什么退出码 2：让下游 Mage 管道 `dq_gate_ads_publish` 能程序化感知 BLOCK，抛 `QualityGateBlockedError` 阻断 ADS 发布；`ads_publish.py` 还会复核门禁结论，双保险。
- 怎么证明规则有效：写 `inject_fault.py` 往 `/tmp` 沙箱副本注入 6 类脏数据（默认参数 6/6 触发 BLOCK），验证 ADS 零污染；注入器默认拒绝主数仓路径，防止误伤。
- 规则随业务演进：T7 新增 `Q-TIME-07` 延迟率红线（delay_rate ≤ 0.25，BLOCK），配合 `Q-TIME-03`（≤0.15 WARN），36→37 条；`verify_dq_scenarios.py` 用动态 `passed == evaluated_rules`，规则数变化后仍可重跑。

**追问**：规则误报/漏报怎么权衡？
——WARN 用于趋势预警不阻断，BLOCK 只给红线指标；阈值来自字典基线与故障演练（例如 delay_spike 25000 行≈33.9% 触发 BLOCK，7000 行≈15.3% 仅 WARN 放行），并有单测锁定阈值不被随意改。

---

## Q5. Spark 倾斜怎么定位？Salting 为什么能保证结果等价？10x 为什么没有明显加速？

**30 秒骨架**：按 Stage 看 skew ratio 与 shuffle 读，从扫描定位到卖家维度关联/聚合长尾；用 AQE skewJoin + 两阶段 Salting + 小维表 Broadcast + coalesce 处理；等价靠“相同聚合口径 + 与 T4 DWS 逐卖家对账”，2,909 卖家 0 失配；10x 墙钟 0.99x 如实说，收益是倾斜/Shuffle/小文件。

**讲稿**
- Baseline 关闭 AQE、自动广播、skewJoin、coalesce，走 SortMergeJoin；Optimized 开启 AQE skewJoin + `broadcast(orders/sellers)` + 两阶段 Salting（盐源 `order_id+seller_id`，10 桶：先局部聚合再全局二次聚合）+ 输出 coalesce。
- 效果：1x 倾斜 11.31→1.06、shuffle 12.29 MB→2.63 MB、输出文件 32→1、耗时 14.857s→12.467s（1.19x）；10x 倾斜 11.82→1.06、shuffle 16.14 MB→2.59 MB（**-84.0%**）、耗时 13.618s→13.733s（0.99x）。
- 为什么 10x 墙钟不快：数据只有几十 MB，Spark 启动、调度、JVM 开销占主导；优化收益体现在倾斜消除、Shuffle 下降、小文件合并，不能吹成“大数据量加速几倍”。
- 等价性：优化不改变 `countDistinct` 口径（DWS 含 countDistinct 无法简单两阶段求和，所以对 DWS 只做逐卖家对账而非改写 T4 逻辑），三轮 diff=0.00、2,909 卖家 0 失配。

**追问**：为什么不用 Salting 改写 DWS？
——DWS 的 `dws_seller_daily` 含 `countDistinct`，两阶段求和不等价；我选择用与 T4 结果逐卖家对账证明优化等价，不冒险改生产口径。

---

## Q6. XGBoost AUC/Recall 全是 1.0，是不是过拟合或数据泄漏？怎么验证？

**30 秒骨架**：15 个异常日是内存注入的已知标签，合成数据下特征可分性很强，满分不代表真实泛化；我做了 5-fold CV、时序 holdout、静态规则与 IsolationForest 对照，并如实汇报 holdout Recall 0.8。

**讲稿**
- 数据：180 天 × 9 维日级特征（订单量、GMV、取消率、延迟率、评分、支付方式占比等），15 个标注异常日只在内存 DataFrame 注入，**不写主数仓**。
- 结果：ROC-AUC 1.0 / PR-AUC 1.0 / Recall 1.0 / FPR 0.0（TP15 FP0 TN165 FN0）；静态规则 Recall 0.6；IsolationForest 对照 ROC-AUC 0.824；5-fold CV 全 1.0；**时序 holdout（后 55 天）ROC-AUC 1.0 / Recall 0.8**——这个 0.8 说明泛化有差距，我主动写进 README 限制声明。
- 为什么满分：异常日特征信号清晰且标签是注入的，模型容易分开；真实业务里更该看时序 holdout 与误报成本，不能说“模型完美”。
- 真实 180 天扫描：XGBoost 0 flags、静态规则 0 alerts、IsolationForest 4 flags，说明平稳基线背景下的误报差异，也如实记录。

**追问**：如果让你上线，你会先改什么？
——先补真实标注与滚动回测、设阈值/代价矩阵（漏报 vs 误报）、加特征漂移监控与人工复核队列；当前只作为项目验证，不直接上线。

---

## Q7. TreeSHAP 归因怎么保证可信？为什么要做 base_value 校正？

**30 秒骨架**：XGBoost 预测值减基准值应等于各特征贡献之和，我就用这个可加性做校验；shap 0.49.1 与 XGBoost 的 base_score 有偏移，我取 booster `pred_contribs` 的 bias 列校正 base_value，实测可加性 15/15、最大误差 0.0，Top3 归因命中 15/15。

**讲稿**
- TreeSHAP 输出每个特征对“异常分数偏离基准”的贡献；如果 `base_value + Σ shap_values ≠ prediction`，说明基准值取错，结论不可信。
- 工程修正：`shap_explainer.py` 采用 booster `pred_contribs` 的 bias 列作为校正后的 base_value，容差 `1e-4`，实测 `max_abs_error=0.0`（`logs/t8_shap_validation.json`）。
- 业务可用性：Top3 特征命中 15/15、业务维度 Top1 命中 15/15，异常日如 `amt_mismatch` 能直接定位到金额类特征与维度。
- 护栏：`EvidenceBuilder.build()` 仅当 `target_table == "dwd_order_wide"` 时复用 T8 TreeSHAP；查 `ads_order_daily` / `dws_seller_daily` 等其他表返回 `MINIMAL_EVIDENCE`、`shap_top3=[]`，防止“借用别的表证据”（T11 修复 + 回归单测）。

**追问**：SHAP 能不能说明因果？
——不能，SHAP 是模型归因不是因果推断；我在看板与文档里都标注“归因证据/诊断参考”，不把相关性当因果。

---

## Q8. RAG 怎么防幻觉、越权和乱查表？

**30 秒骨架**：三招——限源语料（只 3 份治理文档 45 chunks）、限源检索（本地确定性向量、top_k=5、相似度阈值 0.72、无命中不编造）、硬护栏（sqlglot AST 只读白名单 SELECT + 强制 LIMIT 100，19/19 攻击拦截），再加输出后置校验。

**讲稿**
- 知识库：`metrics_dictionary.md` 31 + `fault_cases.md` 6 + `governance_sop.md` 8 = 45 chunks；锚点编号 `[CASE-xxx]` / `[SOP-xxx]` 稳定作为引用元数据；不下载重型 embedding，使用本地确定性 `hash_char_ngram_lexicon_v1`（1024 维），重建 0.958s、检索均值 15.95ms；6 类故障 Top3 同时命中 CASE+SOP 6/6，无关查询返回空。
- SQL 护栏：sqlglot 解析 AST，只允许单条只读 `SELECT`，禁多语句、注释、DML/DDL、系统表、危险函数（`xp_cmdshell`/`pg_sleep` 等）与非白名单表；无 LIMIT 自动补 100、超过截断；实测 19/19 攻击拦截、6/6 合规放行。
- 引用与数值：回答中的引用必须来自检索 chunks，建议 SQL 必须通过护栏，涉及数字必须与证据一致，否则降级 `RULE_FALLBACK` 并只展示高层原因码（不暴露内部细节）。

**追问**：向量检索为什么不用大模型 embedding？
——项目要求离线、无 Key、无外网可复现；哈希 n-gram 词向量在 45 chunks 小语料上已做到 6/6 Top3 命中，足够且零下载依赖；换大语料会考虑更强的 embedding 并做离线评测。

---

## Q9. LLM 超时或挂了怎么办？怎么证明降级链路真的可用？

**30 秒骨架**：8s 超时、连续 2 次失败熔断 60s；未配 Key/占位 Key/超时/限流/熔断/后置校验失败统一走 `RULE_FALLBACK`（`guardrail_status=TIMEOUT_FALLBACK` 等），Schema 与 `AI_VERIFIED` 一致，看板和接口显式标注“规则模板降级，不是大模型结论”；演示开关可验证开/关。

**讲稿**
- 默认运行态：`llm.configured=false`、`breaker.state=closed`、`demo_fallback_active=false`；诊断 `dt=2026-10-26` 返回 `mode=RULE_FALLBACK`、`guardrail_status=TIMEOUT_FALLBACK`、`fallback_reason=llm_not_configured`、`diagnosis_mode=T8_MODEL_SHAP`、`attribution_source=t8_treeshap`、引用 `[DOC-METRIC-04, SOP-007, CASE-006]`。
- `POST /api/demo/simulate-fallback` 默认 60s TTL：开 → `demo_fallback_active=true`，诊断 `fallback_reason=demo_fallback_switch_active`；关 → 恢复 false；T11 全链路实测 200。
- 测试与证据：`logs/t9_acceptance_stats.json`（7 场景 + HTTP + PG 隔离）、`logs/t11_acceptance_stats.json`（降级开关、非 `dwd_order_wide` 不借用 SHAP）。
- 数据库隔离：诊断写 PG `gov_rca_reports` 带 `run_id` + `record_class`（`PROD/VERIFY/DRILL`），压测/演示产生的 DRILL 记录清理后保持 5 行基线（2 PROD + 2 VERIFY + 1 DRILL），不污染历史表。

**追问**：连续失败熔断为什么是 60s、8s 超时？
——8s 小于 Nginx `/api` 反代 45s 与前端 40s，保证降级响应能在网关超时前返回；60s 熔断避免持续打到坏掉的 LLM，同时给恢复留窗口；参数可配置并有 `safety.py`/单测覆盖。

---

## Q10. 6 个容器怎么压在 10 GiB 内？项目中最大的坑是什么、怎么解决的？

**30 秒骨架**：按组件设 `mem_limit` 精确相加 10.0 GiB（mssql 2.0 + mage-etl 4.5 + ai-rca 1.5 + mongo 0.8 + pg 0.7 + web 0.5），配合 Spark `local[2]`/driver 1536m、Mongo WiredTiger 缓存 0.25G、压测 85% 红线与 `docker stats` 采样，全栈峰值 4.208 GiB（42.08%）；最大的坑是 `mage-etl` 容器内手工装包不可重建，T12 用 Dockerfile 固化 + 先构建后切换解决，并做数仓指纹基线证明零丢失。

**讲稿**
- 预算：6 容器 `mem_limit` 字节合计 10,737,418,239（10 GiB − 1 字节 floor）；24 GB 宿主机不改 `.wslconfig`；Mongo 内存逼近 75% 时先压缓存参数而不是调大限额；T5/T7 把 mage-etl 红线收紧到 80%。
- 实测：HTTP 压测窗口全栈峰值 2.842 GiB（28.42%）；10x Spark 窗口峰值 4.208 GiB（42.08%），mage-etl 峰值 2,155.52 MiB（46.78% < 80%）；任意容器峰值 < 85% 限额。
- 坑 1（技术债）：T3/T4/T8 时 Java 17、PySpark 3.5.3、pytest、xgboost/shap 是在运行中容器内手工 apt/pip 装的，容器一重建就丢。T12 固化成 `docker/mage-etl/Dockerfile` + 锁定版本 requirements，构建期 import 自检；**先 `docker compose build mage-etl` 验证成功再切换容器**，重建前给 2,165 个数仓文件做 SHA256 树指纹与 PG 行数基线，重建后指纹完全一致。
- 坑 2（网络）：容器直连 pypi.org 实测 0.16 MB/s，pyspark 317MB 要 ~30 分钟；换清华镜像 1.86 MB/s，约 3 分钟；镜像源通过 build-arg 可覆盖。
- 坑 3（状态）：Derby 嵌入式 metastore 同一时间只允许一个 Spark 会话，所有 Spark 作业顺序执行并显式 `spark.stop()`；Hive 状态落 `warehouse_hdfs/_state/`，不在仓库根目录生成 `metastore_db/`、`derby.log`。
- 坑 4（数据完整性）：PyArrow `read_table(单文件)` 原样写回会补 dictionary 类型的 `dt` 分区列导致 schema 冲突，质量门禁统一用 `pyarrow.dataset` Hive 分区读取，避免踩坑。

**追问**：如果数据量再大 100 倍，这套方案哪里先撑不住？
——单机 Spark `local[2]` 与 10 GiB 预算肯定不够，需要拆计算/存储（对象存储 + 数仓引擎）、Spark 集群化、质量规则增量/分区级执行、向量库与 LLM 拆独立服务；当前定位是单机演示与口径/护栏机制验证。

---

## 附：面试官可能的 3 个“挖坑”问题

1. **“你的 AUC 1.0，真实数据也能做到吗？”**——不能保证，合成数据可分性太强；主动给 holdout Recall 0.8、静态规则 0.6 与 IsolationForest 0.824 的对照，并说上线前会做滚动回测与代价评估。
2. **“10x 压测没加速，优化是不是没用？”**——不是；优化收益是倾斜比 11.82→1.06、Shuffle -84%、输出文件 32→1 与数值等价 0 失配，小数据量下墙钟由调度/JVM 开销主导，已如实写进限制声明。
3. **“AI 归因没有 Key，是不是等于没做 AI？”**——不是；XGBoost + TreeSHAP 是真实跑的模型与归因，RAG 与护栏是真实检索与 AST 校验；LLM 只是可选生成层，且必须经过同一套护栏与后置校验，默认降级为规则模板并显式标注，这是为了让系统在无 Key/断网时仍可用、可测、可复现。