# 指标与数据质量口径字典（Metrics & Quality Dictionary）

**项目名称**：BigData-Governance-AI-Ops  
**文档编号**：DOC-07-METRICS  
**版本**：v1.0（T2 冻结口径，后续 T4/T6/T8/T9 共同引用）  
**制定日期**：2026-12-22  
**适用对象**：代码执行端 `dsv4.1-1214`、总设计师验收、RAG 知识库（DOC-METRIC-xx 引用源）

> 说明：本字典中所有阈值均为 7 天冲刺阶段的「模拟」阈值（按任务约定标注），T11 压测后统一替换为实测值；真实 CSV 切换后，仿真基线分布自动失效，仅保留表结构、分区口径与规则公式。

---

## 1. 数据来源标注（强制）

| 标签 | 模式 | 含义 | 切换命令 |
| :--- | :---: | :--- | :--- |
| `SYNTHETIC_OLIST_SCHEMA` | `--mode synthetic`（默认，方案 B） | **脱敏仿真数据**：表结构 / 字段名 / 长尾分布贴合 Olist 公开数据集，但每一行均为 `seed=42` 伪随机生成，**不是真实 Olist 交易记录** | `python etl/ingestion/init_sources.py --mode synthetic --scale 1.0 --seed 42` |
| `OLIST_RAW_CSV` | `--mode raw`（方案 A 切换口） | 读取 `data/raw/` 下 9 个 Olist 原始 CSV，映射到同一套目标表结构；仅支持 `--scale 1.0` | `python etl/ingestion/init_sources.py --mode raw --raw-dir data/raw` |

- 原始 CSV 文件清单（`--mode raw` 要求全部存在）：`olist_customers_dataset.csv`、`olist_sellers_dataset.csv`、`olist_products_dataset.csv`、`olist_orders_dataset.csv`、`olist_order_items_dataset.csv`、`olist_order_payments_dataset.csv`、`olist_order_reviews_dataset.csv`、`olist_geolocation_dataset.csv`、`product_category_name_translation.csv`。
- `init_sources.py` 每次执行都会重建三源库源表/集合（幂等，不翻倍），并输出 `logs/t2_source_stats.json`（含每表实测行数、字段名与类型、分布、跨库对账校验、Schema 漂移计数）。
- 对外材料（README / 简历 / 看板）引用本数据时**必须**标注「基于 Olist 表结构的脱敏仿真数据」，不得表述为真实 Olist 统计结果。

### 1.1 仿真模式（seed=42, scale=1.0）实测快照

- 生成耗时：总 98.72s（`schema_reset 0.05s` / `geolocation 0.10s` / `customers+sellers 0.96s` / `products+attrs 0.83s` / `orders_stream 94.61s`（含 SQL Server 批量写入）/ `finalize_indexes 2.18s`）
- 订单分区窗口：`2026-06-25` ~ `2026-12-21`（相对执行日 2026-12-22 的近 180 天滚动窗口，共 180 个 `dt` 分区）
- 跨库对账：`SUM(order_items.price + freight_value) = SUM(order_payments.payment_value) = 15,081,711.48`，差异 `0.00`

---

## 2. 多源异构库表清单与字段契约（Olist 9 表映射）

| # | Olist 原表 | 落库位置 | 本平台表 / 集合 | 粒度 / 主键 | 实测行数 | 字段数 | 分区 |
| :-: | :--- | :--- | :--- | :--- | ---: | :-: | :--- |
| 1 | orders | PostgreSQL `bigdata_gov.public` | `orders` | 1 行/订单，PK `order_id` | 100,000 | 9 | `dt` |
| 2 | customers | PostgreSQL | `customers` | 1 行/下单客户，PK `customer_id`（`customer_unique_id` 为自然人） | 100,000 | 5 | 维表快照 |
| 3 | sellers | PostgreSQL | `sellers` | 1 行/卖家，PK `seller_id` | 3,000 | 4 | 维表快照 |
| 4 | order_items | PostgreSQL | `order_items` | 1 行/订单明细行，PK `(order_id, order_item_id)` | 114,191 | 8 | `dt`（继承订单） |
| 5 | products | PostgreSQL | `products` | 1 行/商品，PK `product_id` | 33,000 | 9 | 维表快照 |
| 6 | order_payments | SQL Server `bigdata_gov.dbo` | `order_payments` | 1 行/订单支付流水，PK `(order_id, payment_sequential)` | 105,315 | 8 | `dt`（继承订单） |
| 7 | order_reviews | MongoDB `bigdata_gov` | `order_reviews`（文档） | 1 文档/评价，`_id = review_id` | 98,721 | 13（11 基础 + 2 漂移字段） | `dt`（继承订单） |
| 8 | product_category_name_translation + 商品扩展属性 | MongoDB | `product_attributes`（文档） | 1 文档/商品，`_id = product_id`，嵌套 `category/physical/media/tags/warranty` | 33,000 | 9（顶层） | `snapshot_date` |
| 9 | geolocation | MongoDB | `geolocation`（文档） | 1 文档/邮编前缀，`_id = zip_code_prefix` | 5,000 | 9（顶层） | 无 |

> 与协议差异说明：总设计师 T2 指令将 `order_items` 归入 PostgreSQL、`order_payments` 单独落 SQL Server（原 SRS FR-01.1 为 SQL Server 承载支付+明细）；MongoDB 除 `order_reviews` 外新增 `product_attributes` 与 `geolocation` 两个非结构化集合以覆盖 Olist 全部 9 表。以本表为准。

### 2.1 PostgreSQL 表结构（`bigdata_gov`）

| 表 | 字段（类型） |
| :--- | :--- |
| `customers` | `customer_id VARCHAR(32) PK`、`customer_unique_id VARCHAR(32)`、`customer_zip_code_prefix VARCHAR(5)`、`customer_city VARCHAR(64)`、`customer_state CHAR(2)` |
| `sellers` | `seller_id VARCHAR(32) PK`、`seller_zip_code_prefix VARCHAR(5)`、`seller_city VARCHAR(64)`、`seller_state CHAR(2)` |
| `products` | `product_id VARCHAR(32) PK`、`product_category_name VARCHAR(64)`（约 0.4% 为 NULL）、`product_name_length SMALLINT`、`product_description_length SMALLINT`、`product_photos_qty SMALLINT`、`product_weight_g INTEGER`、`product_length_cm INTEGER`、`product_height_cm INTEGER`、`product_width_cm INTEGER` |
| `orders` | `order_id VARCHAR(32) PK`、`customer_id VARCHAR(32) FK`、`order_status VARCHAR(20)`、`order_purchase_timestamp TIMESTAMP`、`order_approved_at TIMESTAMP NULL`、`order_delivered_carrier_date TIMESTAMP NULL`、`order_delivered_customer_date TIMESTAMP NULL`、`order_estimated_delivery_date TIMESTAMP`、`dt CHAR(10)` |
| `order_items` | `order_id VARCHAR(32) FK`、`order_item_id SMALLINT`、`product_id VARCHAR(32) FK`、`seller_id VARCHAR(32) FK`、`shipping_limit_date TIMESTAMP`、`price NUMERIC(10,2)`、`freight_value NUMERIC(10,2)`、`dt CHAR(10)`，PK `(order_id, order_item_id)` |

索引：`orders(dt)`、`orders(customer_id)`、`orders(order_status)`、`order_items(dt)`、`order_items(seller_id)`、`order_items(product_id)`、`customers(customer_unique_id)`；外键在数据装载后统一 `ALTER TABLE` 校验建立。

### 2.2 SQL Server 表结构（`bigdata_gov.dbo.order_payments`）

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `order_id` | `VARCHAR(32)` | 关联 PostgreSQL `orders.order_id` |
| `payment_sequential` | `SMALLINT` | 同一订单内支付流水序号，从 1 开始 |
| `payment_type` | `VARCHAR(20)` | `credit_card` / `boleto` / `voucher` / `debit_card` |
| `payment_installments` | `SMALLINT` | 分期数（非信用卡固定为 1） |
| `payment_value` | `DECIMAL(10,2)` | 本笔支付金额；同一订单 `SUM(payment_value) = SUM(price + freight_value)` 精确到分 |
| `payment_status` | `VARCHAR(16)` | `PAID` / `PENDING` / `REFUNDED`（由 `order_status` 派生：取消单约 70% REFUNDED，缺货单约 60% PENDING） |
| `payment_timestamp` | `DATETIME2(0)` | 支付时间，恒落在订单 `dt` 当日 `[00:00:00, 23:59:59]` 闭区间内 |
| `dt` | `CHAR(10)` | 业务分区日期（继承订单 `dt`） |

- 主键 `(order_id, payment_sequential)`；索引 `dt`、`payment_status`。
- **边界数据**：前 180 笔订单的 `order_purchase_timestamp` 固定为各自业务日 `00:00:00`，随后 180 笔固定为 `23:59:59`（实测 `orders` 中落在 00:00:00/23:59:59 的共 360 行）；对应支付的 `payment_timestamp` 继承该边界时刻（实测 `00:00:00` 189 笔、`23:59:59` 387 笔），用于验证 FR-01.3 闭开区间 `[dt 00:00:00, dt+1 00:00:00)` 抽取不漏不重。

### 2.3 MongoDB 文档结构（`bigdata_gov`）

**`order_reviews`**（半结构化评价，顶层 11 个基础字段 + 漂移字段）：

```json
{
  "_id": "32位hex review_id",
  "review_id": "32位hex",
  "order_id": "32位hex",
  "customer_id": "32位hex",
  "dt": "YYYY-MM-DD",
  "order_status": "delivered",
  "review_creation_date": "YYYY-MM-DD HH:MM:SS",
  "review_answer_timestamp": "YYYY-MM-DD HH:MM:SS | null",
  "payload_json": "{\"review_score\":5,\"review_comment_title\":...,\"tags\":[...],\"helpful_votes\":...,\"verified_purchase\":...,\"device\":...,\"media\":{...}}",
  "schema_version": "v1",
  "source_mode": "SYNTHETIC_OLIST_SCHEMA"
}
```

- 解析约定：T4 使用 `get_json_object(payload_json, '$.review_score')` / `from_json` 解析；**缺失、截断非法 JSON、类型非数值等异常统一兜底为 `-1`**。`payload_json` 内 `review_score` 为 1~5 整数（0.22% 漂移为字符串 `"5"`），`tags` 为字符串数组。
- 受控 Schema 漂移（seed=42 实测，合计约 1.09%）：

| 漂移类型 | 注入比例 | 实测条数 | 下游处理 |
| :--- | ---: | ---: | :--- |
| 整段缺少 `payload_json` | 0.35% | 349 | `get_json_object` 返回 NULL → 兜底 `-1` |
| `payload_json` 被截断为非法 JSON | 0.08% | 78 | `from_json`/`json.loads` 失败 → 兜底 `-1` |
| `payload_json` 内 `review_score` 为字符串 | 0.25% | 220 | `CAST(... AS INT)` 安全转换 |
| `payload_json` 内缺 `tags` | 0.20% | 174 | `COALESCE(tags, ARRAY())` |
| 旧版多余字段 `legacy_channel` / `legacy_flags` | 0.20% | 196 | 忽略未知字段 |
| `product_attributes` 缺 `physical` 段 | 1.00% | 336 | 关联时允许为 NULL |
| `product_attributes` 缺 `tags` | 1.00% | 326 | `COALESCE(tags, ARRAY())` |
| `product_attributes.physical.weight_g` 为字符串 | 0.50% | 164 | 安全 CAST |

**`product_attributes`**（商品扩展属性）：`_id/product_id`、`category{name_pt,name_en,segment}`、`physical{weight_g,length_cm,height_cm,width_cm,volume_cm3}`、`media{photos_qty,has_video,cover_url}`、`tags[]`、`warranty{months,type}`、`snapshot_date`、`source_mode`。

**`geolocation`**（邮编地理维表）：`_id/zip_code_prefix`、`city`、`state`、`region`（Norte/Nordeste/Centro-Oeste/Sudeste/Sul）、`lat`、`lng`、`precision`、`source_mode`。

---

## 3. 分区与时间口径

1. **业务日期 `dt`**：`orders.dt = DATE(order_purchase_timestamp)`；`order_items.dt`、`order_payments.dt`、`order_reviews.dt` 均继承所属订单的 `dt`，保证跨源表同一业务日可等值 Join。
2. **闭开区间**：`dt` 分区数据满足 `dt 00:00:00 <= ts < dt+1 00:00:00`（左闭右开）；`orders.order_purchase_timestamp` 与 `order_payments.payment_timestamp` 均严格落在当日闭区间内。所有时间戳为本地时区（Asia/Shanghai）无时区 `TIMESTAMP`。
3. **评价时间**：`review_creation_date`、`review_answer_timestamp` 均回填在订单 `dt` 当日，便于按 `dt` 分区抽取。
4. **维表快照**：`customers`、`sellers`、`products`、`product_attributes`、`geolocation` 无 `dt` 分区，T3 抽取时按目标 `dt` 全量快照落 ODS。
5. **缺失值语义**：`order_approved_at`、`order_delivered_carrier_date`、`order_delivered_customer_date` 对未到达对应状态的订单允许 NULL；`review_answer_timestamp` 允许 NULL；`product_category_name` 允许约 0.4% NULL。

---

## 4. 仿真分布基线（`SYNTHETIC_OLIST_SCHEMA`, seed=42, scale=1.0 实测）

| 维度 | 分布 |
| :--- | :--- |
| `order_status` | delivered 96,578（96.58%）/ shipped 1,141 / unavailable 819 / canceled 703 / invoiced 388 / processing 371 |
| `payment_type`（按笔） | credit_card 75,409（71.6%）/ boleto 19,395（18.4%）/ voucher 8,977（8.5%，含多笔支付首笔为 voucher 的刻意构造）/ debit_card 1,534（1.5%） |
| `payment_status`（按笔） | PAID 104,157 / PENDING 639 / REFUNDED 519 |
| `review_score`（解析后） | 5: 56,399 / 4: 19,004 / 3: 8,070 / 2: 3,119 / 1: 11,702 / 兜底 `-1`: 427（0.43%） |
| 卖家集中度（按明细行） | top1 = 19.03%、top5 = 39.78%、top10 = 48.77%（Zipf 指数 1.15，供 T5 倾斜调优） |
| 履约延迟率 | 7,750 / 96,578 = 8.02%（按日期比较：签收日期 > 预计送达日期） |
| 日订单量波动 | 相对前 7 日均值：最小 -10.46%、最大 +10.37%（全部落在 ±20% 稳定性阈值内） |
| 订单金额 | 15,081,711.48（items 合计 = payments 合计，差异 0.00） |

---

## 5. 核心指标口径（供 T4 DWS/ADS、T8 特征、T9 RAG 引用）

| 指标 ID | 指标 | 口径公式 | 数据来源 / 归属层 | 备注 |
| :--- | :--- | :--- | :--- | :--- |
| `DOC-METRIC-01` | GMV（成交总额） | `SUM(payment_value)`，仅 `order_status = 'delivered'`，按 `dt` 分区；退款/取消订单不计入 | `dwd_order_wide`（DWD→ADS `ads_order_daily`） | 金额单位 BRL；与跨库支付全量口径区分 |
| `DOC-METRIC-02` | 有效订单量 | `COUNT(DISTINCT order_id)`，`order_status = 'delivered'`，按 `dt` | `dwd_order_wide` → `ads_order_daily` | 区别于 `orders` 全量下单量 |
| `DOC-METRIC-03` | 跨库对账差异率 | `ABS(源库支付总额 − DWD 支付总额) / 源库支付总额 × 100%`；源库 = SQL Server `SUM(order_payments.payment_value) WHERE dt=:dt`，DWD = `SUM(payment_value) WHERE dt=:dt`（全状态） | SQL Server `order_payments` vs `dwd_order_wide` | 干净基线 = 0.00%；SRS FR-03.1 阈值 ≤ 0.01% |
| `DOC-METRIC-04` | 履约延迟率 | `COUNT(delivered 且 DATE(order_delivered_customer_date) > DATE(order_estimated_delivery_date)) / COUNT(delivered) × 100%` | `dwd_order_wide` → `ads_order_daily` | 仿真基线 8.02% |
| `DOC-METRIC-05` | 支付转化漏斗 / 支付成功率 | 漏斗各阶段：下单 `COUNT(order_id)` → 支付成功 `COUNT(PAID 笔订单)` → `approved` → `shipped` → `delivered`；支付成功率 = 支付成功订单数 / 下单订单数 | `dwd_order_wide`、`ads_order_daily` | Redis? 否；ADS 宽表按支付方式拆分 |
| `DOC-METRIC-06` | 30 日留存基线 | 首购后 30 日内再次下单的 `customer_unique_id` 数 / 当期首购人数 × 100% | `dwd_order_wide`（`LAG(order_purchase_timestamp)` 计算复购间隔）→ `ads_order_daily` | 依赖 `customers.customer_unique_id` |
| `DOC-METRIC-07` | 数据质量六维得分 | 单维得分 = `100 × Σ(w·passed) / Σw`，`BLOCK` 权重 2、`WARN` 权重 1；总体健康度 = 六维等权平均 | `gov_quality_results`（QUALITY_GATE 层） | 详见 §6；范围 0~100 |

---

## 6. 数据质量六维规则口径（`quality_gate.py` 与 `rules.yaml` 共用）

### 6.1 基础指标定义

- **空值率** = `COUNT(* WHERE col IS NULL) / COUNT(*) × 100%`
- **重复率** = `(COUNT(*) − COUNT(DISTINCT key)) / COUNT(*) × 100%`（复合键按 `(col1, col2)` 计）
- **孤儿引用率** = 子表外键在父表找不到对应主键的行数 / 子表总行数 × 100%
- **违规率** = 违反指定断言的行数 / 校验总行数 × 100%
- **差异率（对账）** = `ABS(源库聚合值 − 仓内聚合值) / 源库聚合值 × 100%`
- **波动率（环比）** = `(当日值 − 前 7 日均值) / 前 7 日均值 × 100%`
- **违规/未通过处置**：`severity=BLOCK` 的任一条未通过 → `quality_gate.py` 打印结构化告警 JSON、退出码 `2`、**阻断 DWD→ADS 更新**；`severity=WARN` 未通过仅记录告警不阻断。

### 6.2 规则清单（19 条，≥12 条要求）

| 规则 ID | 维度 | 目标表（层） | 校验公式 / 断言 | 默认阈值（模拟） | 级别 | 归属层 / 节点 |
| :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| `Q-COMP-01` | 完整性 COMPLETENESS | `dwd_order_wide`（DWD） | `order_id` 空值率 | ≤ 0.5% | BLOCK | T4 产出，T6 校验 |
| `Q-COMP-02` | 完整性 | `dwd_order_wide`（DWD） | `customer_id` 空值率 | ≤ 0.5% | BLOCK | T4 / T6 |
| `Q-COMP-03` | 完整性 | `dwd_order_wide`（DWD） | `payment_value` 空值率 | ≤ 0.5% | BLOCK | T4 / T6 |
| `Q-COMP-04` | 完整性 | `ods_order_reviews`（ODS/Mongo） | `payload_json` 可解析且含数值型 `review_score` 的文档占比（可解析率） | ≥ 99.0% | WARN | T3 / T6（仿真漂移基线 99.57%） |
| `Q-COMP-05` | 完整性 | `ods_order_payments`（ODS/MSSQL） | `payment_type` 空值率 | = 0% | BLOCK | T3 / T6 |
| `Q-UNIQ-01` | 唯一性 UNIQUENESS | `dwd_order_wide`（DWD） | 主键 `order_id` 重复率（`ROW_NUMBER()` 去重后） | = 0% | BLOCK | T4 / T6 |
| `Q-UNIQ-02` | 唯一性 | `ods_order_items`（ODS/PG） | 复合键 `(order_id, order_item_id)` 重复率 | = 0% | BLOCK | T3 / T6 |
| `Q-UNIQ-03` | 唯一性 | `ods_order_payments`（ODS/MSSQL） | 复合键 `(order_id, payment_sequential)` 重复率 | = 0% | BLOCK | T3 / T6 |
| `Q-CONS-01` | 一致性 CONSISTENCY | `dwd_order_wide` vs SQL Server `order_payments` | 跨库对账差异率（`DOC-METRIC-03` 口径，DWD 侧取 `dt=:dt` 全量支付） | ≤ 0.01% | BLOCK | T6（QUALITY_GATE） |
| `Q-CONS-02` | 一致性 | `dwd_order_wide` | 每单 `SUM(payment_value)` vs `SUM(price + freight_value)` 差异订单占比 | ≤ 0.01% | BLOCK | T6 |
| `Q-CONS-03` | 一致性 | `ods_order_items` / `dwd_order_wide` | 孤儿引用率：`customer_id → customers`、`product_id → products`、`seller_id → sellers`、`order_id → orders` | = 0% | BLOCK | T4 / T6 |
| `Q-ACC-01` | 准确性 ACCURACY | `dwd_order_wide` | 金额非负违规率：`payment_value < 0 OR price < 0 OR freight_value < 0` | = 0% | BLOCK | T4 / T6 |
| `Q-ACC-02` | 准确性 | `dwd_order_wide` | 时间顺序违规率：`order_delivered_customer_date < order_purchase_timestamp`（签收非空时）或 `order_approved_at < order_purchase_timestamp` | = 0% | BLOCK | T4 / T6 |
| `Q-ACC-03` | 准确性 | `dwd_order_wide` | `review_score ∉ {1,2,3,4,5}` 的违规率（解析失败兜底 `-1` 计入违规） | ≤ 0.5% | BLOCK | T4 / T6（仿真基线 0.43%） |
| `Q-TIME-01` | 及时性 TIMELINESS | `gov_etl_runs` | 单日全链路（INGEST + ODS_TO_DWD + QUALITY_GATE + DWD_TO_ADS）总耗时 | ≤ 1800 秒 | BLOCK | T6（调度 SLA） |
| `Q-TIME-02` | 及时性 | `gov_etl_runs` | 任一单阶段（INGEST / ODS_TO_DWD / QUALITY_GATE / DWD_TO_ADS）耗时 | ≤ 600 秒 | WARN | T6 |
| `Q-TIME-03` | 及时性 | `dwd_order_wide` / `ads_order_daily` | 履约延迟率（`DOC-METRIC-04`） | ≤ 15% | WARN | T4 / T6（仿真基线 8.02%） |
| `Q-STAB-01` | 稳定性 STABILITY | `dwd_order_wide` 分区 | 当日分区行数 vs 前 7 日均值波动率 | ∈ [-20%, +20%] | BLOCK | T6（静态基线） |
| `Q-STAB-02` | 稳定性 | `ads_order_daily` | 当日 GMV（`DOC-METRIC-01`）vs 前 7 日均值波动率 | ∈ [-25%, +25%] | WARN | T6 |

### 6.3 六维得分与结果落库（`gov_quality_results`）

- 每条规则执行后写入 `gov_quality_results(dt, rule_id, dimension, target_table, metric_value, threshold_expr, passed, severity, created_at)`（字段契约见 `docs/hld.md` §3.2）；`threshold_expr` 例：`<=0.005`、`<=0.0001`、`>=0.99`、`=0`、`[-0.20,0.20]`。
- 维度得分：`score_dim = 100 × Σ_{rule∈dim, passed}(w_rule) / Σ_{rule∈dim}(w_rule)`，`w(BLOCK)=2`，`w(WARN)=1`；无适用规则的维度不计入总体健康度。
- 总体健康度：六个维度得分的等权平均（保留 1 位小数）。
- 阻断协议：任一 `BLOCK` 规则 `passed=false` → 退出码 `2`，`run_daily_etl.sh` 中止 `DWD_TO_ADS` 阶段并将告警写入 `gov_etl_runs(status='BLOCKED')`，异步触发 `POST /api/rca/analyze`。

---

## 7. 下游引用约定

- **T4 `spark_dwd_build.py`**：以本字典 §2 字段契约为准；`payload_json` 解析失败兜底 `-1`；`customer_unique_id` 经 `customers` 关联进入 DWD 宽表用于复购间隔 `LAG()`；`dt` 作为分区列。
- **T6 `rules.yaml`**：`rule_id`、`dimension`、`target_table`、`threshold_expr`、`severity` 必须与 §6.2 一致；可增补规则但不得删除 `BLOCK` 规则。
- **T8 特征字段映射**：`row_count`（当日 DWD 行数）、`row_wow_ratio`（周环比）、`row_ma7_ratio`（相对近 7 日均值）、`null_rate`（`Q-COMP-01/02/03`）、`pay_diff_rate`（`Q-CONS-01`）、`etl_duration_sec`（`Q-TIME-01`）、`day_of_week` / `is_weekend`、`delay_rate`（`DOC-METRIC-04`）。
- **T9 RAG 引用**：优先级知识库文档 `docs/metrics_dictionary.md`（本文，引用格式 `[DOC-METRIC-xx]` / `[DOC-QUAL-xx]`）、`docs/fault_cases.md`（`[CASE-xxx]`）、`docs/governance_sop.md`（`[SOP-xxx]`）。