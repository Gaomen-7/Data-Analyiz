<template>
  <div class="app-shell">
    <TopBar
      :overview="overview"
      :health="health"
      :loading="loading"
      :dt="selectedDt"
      :dates="dateOptions"
      @update:dt="onDtChange"
      @refresh="refreshAll"
    />

    <el-alert
      v-if="errorMsg"
      style="margin-top: 12px"
      type="error"
      show-icon
      :closable="false"
      :title="`数据加载失败：${errorMsg}`"
    />

    <main class="dashboard-grid" v-loading="loading" element-loading-text="正在从 ai-rca 实时加载看板数据…">
      <EtlPanel :runs="overview?.etl_runs || []" :dt="overview?.dt || ''" />
      <QualityPanel :quality="overview?.quality_scores || null" :dt="overview?.dt || ''" />
      <TrendSparkPanel
        :trend="overview?.trend_series || []"
        :benchmark="overview?.spark_benchmark || {}"
        :dt="overview?.dt || ''"
      />
      <RcaPanel
        :latest="overview?.latest_rca || null"
        :health="health"
        :trend="overview?.trend_series || []"
        :dt="overview?.dt || ''"
        @open-drawer="openDrawer"
        @health-changed="refreshHealth"
      />
    </main>

    <footer class="footnotes">
      <h3>口径与数据来源脚注</h3>
      <ul>
        <li>
          <b>数据来源标签</b>：<code>SYNTHETIC_OLIST_SCHEMA</code> —— T2 采用方案 B 内置脱敏仿真数据（Olist 表结构，seed=42，scale=1.0，180 个 dt 分区）；保留 <code>--mode raw</code> 切换口读取 Olist 原始 CSV，数据来源标注见 docs/metrics_dictionary.md §1。
        </li>
        <li>
          <b>质量健康度口径</b>：按 docs/metrics_dictionary.md §6.3，单维得分 = 100 × Σ(w·passed) / Σw（BLOCK 权重 2、WARN 权重 1）；总体健康度 = 六维（完整性 / 准确性 / 一致性 / 唯一性 / 及时性 / 稳定性）等权平均；质量规则明细来自 PostgreSQL <code>gov_quality_results</code> 最近一次门禁 run。
        </li>
        <li>
          <b>趋势与异常标注</b>：近 30 天 <code>dwd_order_wide</code> 分区行数只读统计自 Parquet 数仓；异常红点来自 T8 动态异常检测（XGBoost）与 TreeSHAP 证据 <code>logs/t8_shap_validation.json</code>，非 T8 日期不冒充模型 SHAP。
        </li>
        <li>
          <b>Spark 调优对比</b>：来自 <code>logs/spark_benchmark.json</code>；1x 为真实 ODS 全量基线，5x 为内存受控放大补充压测，两者口径分开表述，核心收益以倾斜 Stage / 长尾 Task / Shuffle 证据为准。
        </li>
        <li>
          <b>AI 归因与降级</b>：限源 RAG 仅索引 docs/metrics_dictionary.md、docs/fault_cases.md、docs/governance_sop.md（ChromaDB 45 chunks，离线确定性 Embedding）；LLM 8s 超时 + 连续失败熔断，未配置 Key / 超时 / 护栏拦截时统一降级为 <code>RULE_FALLBACK</code>（<code>TIMEOUT_FALLBACK</code> / <code>BLOCKED_SQL</code> / <code>BLOCKED_NUM</code>），降级视图为确定性规则 + TreeSHAP 摘要，<b>不等于 LLM 结论</b>。
        </li>
        <li>
          <b>隔离与洁净</b>：本看板所有数据均为经 Nginx 同源反代 <code>/api/*</code> 从 <code>ai-rca</code> 实时获取（无 Mock 假数据）；前端交互触发的诊断请求带 <code>X-Record-Class: DRILL</code> 与 <code>X-Run-Id: t10-ui-*</code>，演练后按 run_id 清理，不污染 PROD 展示基线。
        </li>
      </ul>
    </footer>

    <el-drawer v-model="drawerOpen" title="AI 异动归因报告 · 详情抽屉（含护栏流水线明细）" size="48%">
      <RcaDetail :report="drawerReport" :detailed="true" />
    </el-drawer>
  </div>
</template>

<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import TopBar from './components/TopBar.vue'
import EtlPanel from './components/EtlPanel.vue'
import QualityPanel from './components/QualityPanel.vue'
import TrendSparkPanel from './components/TrendSparkPanel.vue'
import RcaPanel from './components/RcaPanel.vue'
import RcaDetail from './components/RcaDetail.vue'
import { fetchHealth, fetchOverview } from './api/client.js'

const overview = ref(null)
const health = ref(null)
const loading = ref(false)
const errorMsg = ref('')
const selectedDt = ref('')
const drawerOpen = ref(false)
const drawerReport = ref(null)
// 已见过的分区日期集合：overview.trend_series 随所选 dt 滑动，合并保留历史日期，保证可切回最新分区
const knownDates = ref([])
const knownAnomalies = ref({})
let healthTimer = null

const dateOptions = computed(() =>
  knownDates.value.map((dt) => {
    const a = knownAnomalies.value[dt]
    return { value: dt, label: a ? `${dt} · 异常（${a}）` : dt }
  }),
)

function mergeKnownDates(series) {
  const dates = new Set(knownDates.value)
  const anomalies = { ...knownAnomalies.value }
  for (const t of series || []) {
    dates.add(t.dt)
    if (t.is_anomaly) anomalies[t.dt] = t.fault_label || t.anomaly_type
  }
  knownDates.value = Array.from(dates).sort().reverse()
  knownAnomalies.value = anomalies
}

async function loadOverview(dt) {
  loading.value = true
  errorMsg.value = ''
  try {
    const data = await fetchOverview(dt)
    overview.value = data
    selectedDt.value = data.dt || dt || ''
    mergeKnownDates(data.trend_series || [])
  } catch (err) {
    errorMsg.value = err && err.message ? err.message : String(err)
  } finally {
    loading.value = false
  }
}

async function refreshHealth() {
  try {
    const data = await fetchHealth()
    health.value = data
  } catch (err) {
    health.value = null
  }
}

async function refreshAll() {
  await Promise.all([loadOverview(selectedDt.value || undefined), refreshHealth()])
}

function onDtChange(dt) {
  if (!dt || dt === selectedDt.value) return
  selectedDt.value = dt
  loadOverview(dt)
}

function openDrawer(report) {
  drawerReport.value = report
  drawerOpen.value = true
}

onMounted(async () => {
  await Promise.all([loadOverview(), refreshHealth()])
  healthTimer = setInterval(refreshHealth, 15000)
})

onBeforeUnmount(() => {
  if (healthTimer) clearInterval(healthTimer)
})
</script>