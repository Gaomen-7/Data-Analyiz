# 数据治理标准作业程序（Governance SOP）

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-09-SOP  
**版本**：v1.0（T7 产出）  
**数据来源标注**：`SYNTHETIC_OLIST_SCHEMA`（脱敏仿真数据，seed=42、scale=1.0）  
**用途**：固化质量门禁阻断后的标准处置步骤与红线纪律；作为 T9 限源 RAG 知识库（`[SOP-xxx]` 引用锚点）的 SOP 来源。  
**关联文档**：`docs/metrics_dictionary.md`（指标口径 `[DOC-METRIC-xx]` / `[DOC-QUAL-xx]`）、`docs/fault_cases.md`（故障案例 `[CASE-xxx]`）、`etl/quality/rules.yaml`（37 条规则）。

## 0. 门禁决策与阻断协议速查

| 门禁结论 | 触发条件 | CLI 退出码 | 下游 ADS 发布 | PG 记录 |
| :--- | :--- | :---: | :--- | :--- |
| `PASS` | 全部规则通过 | `0` | 放行（写 `ads_publish_manifest.json`） | `QUALITY_GATE SUCCESS` + `DWD_TO_ADS SUCCESS` |
| `WARN` | 无 BLOCK 未通过、存在 WARN 未通过 | `0` | 放行 | `QUALITY_GATE SUCCESS` + `DWD_TO_ADS SUCCESS` |
| `BLOCK` | 任一 `severity=BLOCK` 规则未通过 | `2` | **阻断**（不写 manifest、不写 `DWD_TO_ADS`） | `QUALITY_GATE BLOCKED` |
| 执行异常 | 引擎/输入/连接异常 | `1` | 阻断 | 不写（需人工排查） |

> 演练/验证记录统一用 `run_id` 前缀 `drill-`、`stage` 后缀 `_DRILL` 与正式记录隔离；故障注入只允许在 `/tmp` 沙箱副本执行（`inject_fault.py` 默认拒绝主数仓 `/data/hdfs_warehouse`）。

---

## `[SOP-001]` 质量门禁 BLOCK 通用应急处置

1. **确认阻断生效**：查看门禁日志 `[T6][DQ][BLOCK_ALERT]` 与 `gov_etl_runs` 最新 `stage=QUALITY_GATE, status=BLOCKED` 记录；确认 Mage 下游 `publish_ads_tables` 未执行、`ads_publish_manifest.json` 未更新、ADS 表未变化。
2. **定位失败规则**：读取 `warning_payload.failed_block_rules`（`rule_id`、`metric_value`、`threshold_expr`、`detail`），对照 `docs/metrics_dictionary.md` §6.2 与 `docs/fault_cases.md` 判断故障类别。
3. **隔离脏分区**：保持主数仓只读；在 `/tmp` 副本复现（`etl/quality/inject_fault.py` 或人工比对），严禁直接修改主数仓 ADS。
4. **修复与重跑**：按对应专项 SOP（`[SOP-002]`~`[SOP-007]`）修复上游/重跑目标 `dt` 分区；`run_daily_etl.sh <dt>` 幂等覆盖，门禁重新执行。
5. **验收闭环**：重跑后门禁 `decision ∈ {PASS, WARN}`、`gov_quality_results` 新增记录全量通过、`gov_etl_runs` 写入 `DWD_TO_ADS SUCCESS`、manifest 刷新；记录处置时间线与责任人在治理台账。

## `[SOP-002]` 主键重复处置（`[CASE-001]`）

1. 确认 `Q-UNIQ-01` 报错分区与重复行数；核对 `Q-COMP-08` 行数守恒偏差。
2. 回滚该 `dt` 分区至上一版正确快照，或从 ODS 重新构建 DWD。
3. 使用窗口函数 `ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY order_purchase_timestamp DESC)` 幂等去重；无法判定的异常行进入 `dwd_order_quarantine`，不静默丢弃。
4. 重跑 `run_daily_etl.sh <dt>`，确认 `Q-UNIQ-01 = 0` 且行数守恒。

## `[SOP-003]` 核心字段置空处置（`[CASE-002]`）

1. 确认 `Q-COMP-01/02/03`（或 `Q-COMP-06/07`）报错列与空值率。
2. 回溯上游源表（`orders`/`customers`/`payments`）与 ODS 分区，定位空值来源（JOIN 键缺失、字段映射错误或抽取截断）。
3. 修复源表映射或抽取逻辑后重跑 ODS→DWD；对确属业务缺失的数据按口径保留 NULL 并评估阈值。
4. 复跑门禁确认空值率回到阈值内。

## `[SOP-004]` 金额对账失败处置（`[CASE-003]`）

1. 确认 `Q-CONS-01`（跨库对账差异率）、`Q-CONS-02`/`Q-ACC-04`（单均差异）、`Q-ACC-05`（总额锚点 `15,081,711.48`）中哪些未通过，记录差异金额。
2. 明确对账口径：SQL Server `dbo.order_payments` 全状态总额 vs `dwd_order_wide.payment_value`（`[DOC-METRIC-03]`/`[DOC-METRIC-05]`）；必要时核对 ODS `order_payments` 回退口径。
3. 冻结脏分区，重新从源库抽取对应 `dt` 并重跑 DWD；禁止手工改数。
4. 重跑门禁确认差异率 `<=0.01%`、异常订单数 `=0`、锚点金额恢复一致。

## `[SOP-005]` MongoDB 评论字段缺失处置（`[CASE-004]`）

1. 查看 `Q-ACC-03`（值域违规率，BLOCK）与 `Q-COMP-04`（可解析率，WARN）实测值，核对 ODS `order_reviews.schema_drift_flag` 分布（`MISSING_PAYLOAD_JSON / MALFORMED_PAYLOAD_JSON / REVIEW_SCORE_AS_STRING / MISSING_TAGS / LEGACY_EXTRA_FIELDS`）。
2. 保留 `raw_doc_json` 原始文档，确认漂移为上游 schema 变化还是抽取/解析脚本缺陷；禁止静默丢行。
3. 修复解析逻辑（`get_json_object`/`from_json` 兜底）或上游文档后重跑 ODS→DWD；评分解析失败按口径兜底 `-1` 并置 `review_score_valid=false`。
4. 复跑门禁确认 `Q-ACC-03` 违规率 `<=0.5%`（仿真基线 0.426%）且 `Q-COMP-04` 可解析率 `>=99.0%`。

## `[SOP-006]` 分区行数骤降处置（`[CASE-005]`）

1. 确认 `Q-STAB-01` 波动率（阈值 `[-20%, +20%]`）与 `Q-COMP-08` 行数守恒偏差、`Q-TIME-05/06` 分区连续性与边界时刻完整性。
2. 对比 ODS `orders` 与源库行数，判断是抽取截断、分区覆盖丢失还是过滤条件误伤（重点核对 `00:00:00` / `23:59:59` 边界行）。
3. 从源库/ODS 回补目标 `dt` 分区并重跑 DWD/DWS/ADS；确认行数守恒偏差为 0。
4. 复跑门禁确认波动率回到 `±20%` 内。

## `[SOP-007]` 履约延迟异常处置（`[CASE-006]`）

1. 读取 `Q-TIME-03`（`<=15%`，WARN）与 `Q-TIME-07`（`<=25%`，BLOCK）实测延迟率及 `delivered_orders / delayed_orders` 明细，确认是否跨过 25% 红线。
2. 核查 `order_delivered_customer_date` 与 `order_estimated_delivery_date` 字段（`DOC-METRIC-04` 口径：`delivered` 且签收日期 > 预计送达日期），区分真实履约异常与字段被错误改写；对照 `Q-ACC-02` 时间顺序规则确认无倒挂。
3. 若为脏数据，回滚/重跑对应 `dt` 分区；若为真实履约异常，保留数据并按业务告警升级处理（WARN 仅告警不阻断，BLOCK 红线必须阻断 ADS）。
4. 复跑门禁确认延迟率回到 15% 以内。

## `[SOP-008]` 规则与阈值变更纪律

1. `docs/metrics_dictionary.md` §6.2 的 19 条基线规则（`rule_id`/`dimension`/`target_table`/`threshold_expr`/`severity`）不得删改；确需调整须经总设计师评审并同步更新字典与 `etl/quality/rules.yaml`。
2. 新增规则只能以增补形式（`extension: true`）加入，且不得降低既有 BLOCK 覆盖；当前 T7 增补 `Q-TIME-07`（履约延迟率 `<=0.25` BLOCK），与 `Q-TIME-03`（`<=0.15` WARN）并存。
3. 规则变更后必须重跑 `verify_dq_scenarios.py` 与 `verify_fault_blocking.py`，确认真实基线全量 PASS 且 6 类脏数据 100% 阻断。
4. 所有故障演练与测试注入仅允许在 `/tmp` 沙箱副本执行；主数仓演练前后 SHA256 必须零变动，`drill-` 记录不得计入正式质量基线。