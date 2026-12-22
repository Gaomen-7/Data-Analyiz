# 历史故障案例库（Fault Cases）

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-08-CASES  
**版本**：v1.0（T7 产出）  
**数据来源标注**：`SYNTHETIC_OLIST_SCHEMA`（基于 Olist 表结构的脱敏仿真数据，seed=42、scale=1.0，共 180 个 `dt` 分区；非真实 Olist 交易统计）  
**用途**：沉淀 6 类受控脏数据的故障现象、检测规则、阻断证据与处置口径；同时作为 T9 限源 RAG 知识库（`[CASE-xxx]` 引用锚点）的案例来源。

## 0. 引用约定

- 指标口径引用 `docs/metrics_dictionary.md` 的 `[DOC-METRIC-xx]` / `[DOC-QUAL-xx]`；治理流程引用 `docs/governance_sop.md` 的 `[SOP-xxx]`。
- 每条案例均由 `etl/quality/inject_fault.py` 在 `/tmp` 沙箱副本复现，主数仓 `/data/hdfs_warehouse` 全程只读、SHA256 零变动。
- 阻断链路：`inject_fault` → `quality_gate.py`（任一 `BLOCK` 规则未通过即退出码 `2`、`decision=BLOCK`）→ Mage `dq_gate_ads_publish` 的 `evaluate_quality_gate` 抛 `QualityGateBlockedError` → 下游 `publish_ads_tables` 不执行、不生成 `ads_publish_manifest.json`、ADS 表零污染。
- 演练记录统一使用 `run_id` 前缀 `drill-` 与 `stage` 后缀 `_DRILL` 隔离，不污染正式质量基线。

## 1. 案例索引

| 案例编号 | 脏数据类别 | `fault_type` | 默认注入参数 | 命中规则（级别） | 处置 SOP |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `[CASE-001]` | 主键重复 | `dup_pk` | `--rows 25`（最新 dt 分区追加重复行） | `Q-UNIQ-01`（BLOCK）、`Q-COMP-08`（BLOCK） | `[SOP-002]` |
| `[CASE-002]` | 核心字段置空 | `null_col` | `--rows 600 --column customer_id` | `Q-COMP-02`（BLOCK） | `[SOP-003]` |
| `[CASE-003]` | 金额篡改致对账失败 | `amt_mismatch` | `--rows 50 --delta 500` | `Q-CONS-01`、`Q-CONS-02`、`Q-ACC-04`、`Q-ACC-05`（均 BLOCK） | `[SOP-004]` |
| `[CASE-004]` | MongoDB 字段缺失 | `mongo_missing` | `--rows 600` | `Q-ACC-03`（BLOCK）、`Q-COMP-04`（WARN） | `[SOP-005]` |
| `[CASE-005]` | 行数骤降 | `row_drop` | `--ratio 0.40`（最新 dt 分区删 40% 行） | `Q-STAB-01`（BLOCK）、`Q-COMP-08`（BLOCK） | `[SOP-006]` |
| `[CASE-006]` | 履约延迟异常 | `delay_spike` | `--rows 25000`（默认） | `Q-TIME-07`（BLOCK）、`Q-TIME-03`（WARN） | `[SOP-007]` |

验收结论（T7 正式证据 `logs/t7_fault_blocking_stats.json`）：6 类脏数据注入后 **6/6** 触发 `decision=BLOCK` 与 CLI 退出码 `2`，Mage 下游 `publish_ads_tables` 全部未执行，沙箱 `ads/` 目录树 SHA256 与主数仓一致（零污染），主数仓演练前后 SHA256 与指纹零变动。

---

## `[CASE-001]` 主键重复（`dup_pk`）

- **故障现象**：`dwd_order_wide` 某个 `dt` 分区出现重复 `order_id`（同一订单被计数两次），订单量、GMV 上卷与唯一性口径同时失真。
- **复现命令**：`python -m etl.quality.inject_fault --fault-type dup_pk --data-root /tmp/t7_sandbox_dup_pk --rows 25`
- **检测规则**：`Q-UNIQ-01` 主键 `order_id` 重复率 `=0`（BLOCK）；`Q-COMP-08` ODS→DWD 行数守恒偏差 `=0`（BLOCK）；连带 `Q-CONS-01`、`Q-ACC-05` 因总量偏移未通过。
- **根因**：上游重复投递或 DWD 写入缺少 `ROW_NUMBER() OVER(PARTITION BY order_id ...)` 幂等去重；重复行绕过隔离区直接进入宽表。
- **阻断与处置**：门禁退出码 `2`，`gov_etl_runs` 记 `QUALITY_GATE(_DRILL) BLOCKED`；Mage 下游 ADS 发布不执行。按 `[SOP-002]` 回滚脏分区、重新以窗口函数去重后重跑。
- **预防**：ETL 重跑保持幂等覆盖；主键唯一性规则常驻 BLOCK 级。

## `[CASE-002]` 核心字段置空（`null_col`）

- **故障现象**：`dwd_order_wide` 中 `customer_id` 等核心字段出现 NULL（本次 600/100,000 = 0.6%），客户维度下钻与留存口径出现缺口。
- **复现命令**：`python -m etl.quality.inject_fault --fault-type null_col --data-root /tmp/t7_sandbox_null_col --rows 600 --column customer_id`
- **检测规则**：`Q-COMP-02` `customer_id` 空值率 `<=0.5%`（BLOCK，实测 0.6% 越线）。
- **根因**：上游 JOIN 键缺失或字段映射错误导致关键列未落值；缺少非空约束。
- **阻断与处置**：门禁退出码 `2`、`decision=BLOCK`，下游 ADS 发布被阻断。按 `[SOP-003]` 回溯上游 `customers` 与 `orders` 关联关系、补齐映射后重跑目标分区。
- **预防**：核心主键/金额列设置 BLOCK 级空值率规则（阈值 0.5%）；ODS 入仓即做非空校验。

## `[CASE-003]` 金额篡改致对账失败（`amt_mismatch`）

- **故障现象**：`dwd_order_wide.payment_value` 被篡改（本次 50 行每行 +500 元，总额偏移 +25,000 元），与 SQL Server 源库 `dbo.order_payments` 对账不平，单均金额与总额锚点同时偏离。
- **复现命令**：`python -m etl.quality.inject_fault --fault-type amt_mismatch --data-root /tmp/t7_sandbox_amt_mismatch --rows 50 --delta 500`
- **检测规则**：`Q-CONS-01` 跨库对账差异率 `<=0.01%`（BLOCK）；`Q-CONS-02` 单均 `|payment_value − total_item_amount| > 0.005` 差异订单占比 `<=0.01%`（BLOCK）；`Q-ACC-04` 异常订单数 `=0`（BLOCK）；`Q-ACC-05` 支付总额锚点 `=15,081,711.48`（BLOCK）。
- **根因**：金额口径被破坏（脏数据写入、汇率/币种换算错误或手工改数）；口径 `[DOC-METRIC-03]` 与 `[DOC-METRIC-05]` 失配。
- **阻断与处置**：门禁退出码 `2`，ADS 不发布；按 `[SOP-004]` 冻结分区、对照 SQL Server 源库逐单核销并重跑。
- **预防**：跨库对账与金额锚点均为 BLOCK 级；DWD 写入只读源库、不允许人工改数。

## `[CASE-004]` MongoDB 字段缺失（`mongo_missing`）

- **故障现象**：`ods_order_reviews.payload_json` 约 600 条评论无法解析（`payload_parse_ok=false`），DWD `review_score` 被兜底为 `-1`，`review_score_valid=false`；评分合法性违规率由基线 0.426% 升至 1.026%。
- **复现命令**：`python -m etl.quality.inject_fault --fault-type mongo_missing --data-root /tmp/t7_sandbox_mongo_missing --rows 600`
- **检测规则**：`Q-ACC-03` `review_score ∉ {1,2,3,4,5}` 违规率 `<=0.5%`（BLOCK）；`Q-COMP-04` `ods_order_reviews` 可解析率 `>=99.0%`（WARN）。
- **根因**：半结构化上游 schema 漂移（缺 `payload_json`、截断非法 JSON、字段类型漂移），T3 已保留原始 JSON 与漂移标志列，未静默丢行。
- **阻断与处置**：门禁退出码 `2`、`decision=BLOCK`，ADS 不发布；按 `[SOP-005]` 核查 MongoDB 原文与漂移分类标志，修复解析/抽取后重跑。
- **预防**：保留 `raw_doc_json` 与 `schema_drift_flag` 显式标志；评分合法性阈值与兜底 `-1` 口径固定。

## `[CASE-005]` 行数骤降（`row_drop`）

- **故障现象**：`dwd_order_wide` 最新 `dt` 分区行数骤降（本次删除 40% 的行），当日分区行数相对前 7 日均值波动约 −40%，远超 ±20% 阈值，并伴随行数守恒与跨库对账失败。
- **复现命令**：`python -m etl.quality.inject_fault --fault-type row_drop --data-root /tmp/t7_sandbox_row_drop --ratio 0.40`
- **检测规则**：`Q-STAB-01` 当日分区行数 vs 前 7 日均值波动率 `∈ [-20%, +20%]`（BLOCK）；`Q-COMP-08` ODS→DWD 行数守恒偏差 `=0`（BLOCK）；连带 `Q-CONS-01`、`Q-ACC-05` 未通过。
- **根因**：上游抽取截断、分区覆盖写丢失或过滤条件误伤（如边界时间条件把 `00:00:00/23:59:59` 行滤掉）。
- **阻断与处置**：门禁退出码 `2`，ADS 不发布；按 `[SOP-006]` 定位缺口分区、从 ODS/源库回补并重跑，核对边界时刻行完整性（`Q-TIME-06`）。
- **预防**：静态基线波动规则（BLOCK）常驻；抽取按闭开区间 `[dt 00:00:00, dt+1 00:00:00)`，重跑原子替换分区。

## `[CASE-006]` 履约延迟异常（`delay_spike`）

- **故障现象**：`dwd_order_wide` 中大量已签收订单被改为延迟签收（本次 25,000 单，延迟率由基线 8.02% 升至约 33.9%），`DOC-METRIC-04` 履约延迟率严重超限。
- **复现命令**：`python -m etl.quality.inject_fault --fault-type delay_spike --data-root /tmp/t7_sandbox_delay_spike`（默认 25,000 行）；轻度场景可显式 `--rows 7000`（约 15.27%，仅 `Q-TIME-03` WARN，用于验证 WARN 放行语义）。
- **检测规则**：`Q-TIME-07` 履约延迟率严重超限红线 `<=25%`（BLOCK，T7 增补扩展规则）；`Q-TIME-03` 履约延迟率 `<=15%`（WARN，字典口径不变）。
- **根因**：履约/物流时效异常，或签收时间与预计送达时间字段被错误改写；上游延迟数据未拦截直接进入宽表。
- **阻断与处置**：延迟率超过 25% 红线时门禁退出码 `2`、`decision=BLOCK`，ADS 不发布；按 `[SOP-007]` 核查签收/预计送达时间字段与上游物流数据，确认是真实履约异常还是脏数据并重跑。
- **预防**：WARN（15%）用于提前告警、BLOCK（25%）用于红线阻断；时间顺序规则 `Q-ACC-02` 常驻。

---

## 2. 关联规则速查

| 规则 ID | 维度 | 目标表 | 阈值 | 级别 | 涉及案例 |
| :--- | :--- | :--- | :--- | :---: | :--- |
| `Q-UNIQ-01` | UNIQUENESS | `dwd_order_wide` | `=0` | BLOCK | `[CASE-001]` |
| `Q-COMP-02` | COMPLETENESS | `dwd_order_wide` | `<=0.005` | BLOCK | `[CASE-002]` |
| `Q-CONS-01` | CONSISTENCY | `dwd_order_wide` | `<=0.0001` | BLOCK | `[CASE-003]`、`[CASE-005]` |
| `Q-CONS-02` | CONSISTENCY | `dwd_order_wide` | `<=0.0001` | BLOCK | `[CASE-003]` |
| `Q-ACC-03` | ACCURACY | `dwd_order_wide` | `<=0.005` | BLOCK | `[CASE-004]` |
| `Q-ACC-04` | ACCURACY | `dwd_order_wide` | `=0` | BLOCK | `[CASE-003]` |
| `Q-ACC-05` | ACCURACY | `dwd_order_wide` | `=15081711.48` | BLOCK | `[CASE-003]`、`[CASE-005]` |
| `Q-COMP-04` | COMPLETENESS | `ods_order_reviews` | `>=0.99` | WARN | `[CASE-004]` |
| `Q-COMP-08` | COMPLETENESS | `dwd_order_wide` | `=0` | BLOCK | `[CASE-001]`、`[CASE-005]` |
| `Q-STAB-01` | STABILITY | `dwd_order_wide` | `[-0.20,0.20]` | BLOCK | `[CASE-005]` |
| `Q-TIME-03` | TIMELINESS | `dwd_order_wide` | `<=0.15` | WARN | `[CASE-006]` |
| `Q-TIME-07` | TIMELINESS | `dwd_order_wide` | `<=0.25` | BLOCK | `[CASE-006]` |

> 完整 37 条规则见 `etl/quality/rules.yaml` 与 `docs/metrics_dictionary.md` §6.2（19 条字典基线 + 18 条增补；T7 新增 `Q-TIME-07`）。