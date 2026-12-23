<template>
  <section class="panel">
    <div class="panel-head">
      <h2 class="panel-title"><span class="index">4</span>AI 异动归因摘要（RCA）</h2>
      <div class="badge-row">
        <el-tag v-if="isLive" size="small" type="warning" effect="dark">实时诊断结果（DRILL 演练）</el-tag>
        <el-tag v-else-if="latest" size="small" type="success" effect="plain">最新 PROD 基线报告 #{{ latest.report_id }}</el-tag>
        <el-button size="small" type="primary" plain :disabled="!currentReport" @click="onOpenDrawer">打开归因抽屉</el-button>
      </div>
    </div>

    <div class="rca-controls">
      <div class="rca-control-row">
        <label class="field-label">诊断日期 dt</label>
        <el-date-picker
          v-model="form.dt"
          type="date"
          size="small"
          value-format="YYYY-MM-DD"
          format="YYYY-MM-DD"
          :clearable="false"
          style="width: 148px"
        />
        <label class="field-label">目标表</label>
        <el-select v-model="form.table" size="small" style="width: 170px">
          <el-option v-for="t in TABLES" :key="t.value" :label="t.label" :value="t.value" />
        </el-select>
        <span class="topbar-label" style="color: #64748b">强制降级</span>
        <el-switch v-model="form.forceFallback" size="small" data-testid="force-fallback-switch" />
        <el-button type="primary" size="small" :loading="analyzing" @click="runAnalyze">触发 RCA 诊断</el-button>
      </div>

      <div class="rca-control-row" v-if="anomalyOptions.length">
        <label class="field-label">近 30 天 T8 异常日</label>
        <el-button
          v-for="a in anomalyOptions"
          :key="a.dt"
          size="small"
          :type="form.dt === a.dt ? 'danger' : 'default'"
          plain
          @click="form.dt = a.dt"
        >
          {{ a.dt }} · {{ a.fault_label || a.anomaly_type }}（{{ formatScore(a.anomaly_score, 3) }}）
        </el-button>
      </div>

      <div class="rca-control-row">
        <label class="field-label">降级演示开关</label>
        <el-switch
          :model-value="isDemoActive"
          size="small"
          :loading="demoBusy"
          data-testid="demo-switch"
          active-text="模拟断网 / 强制 RULE_FALLBACK（60s TTL，DRILL 隔离）"
          inactive-text="关闭"
          @change="toggleDemo"
        />
        <el-tag size="small" :type="isDemoActive ? 'warning' : 'info'" effect="plain">
          demo_fallback_active = {{ isDemoActive }}
        </el-tag>
      </div>

      <div class="panel-sub">
        触发请求携带 <b>X-Record-Class: DRILL</b> + <b>X-Run-Id: t10-ui-*</b>，演练记录与 PROD 展示基线隔离。
        不带 Key 或开启强制降级时，后端自动走 RULE_FALLBACK（确定性规则 + TreeSHAP 摘要），不会抛出 500。
      </div>

      <el-alert v-if="errorMsg" :title="errorMsg" type="error" show-icon :closable="false" />

      <div class="rca-control-row" v-if="isLive">
        <el-tag size="small" type="warning" effect="plain">
          当前展示：{{ liveMeta.source === 'demo' ? '降级演示开关触发' : '手动触发诊断' }}
          · run_id {{ liveMeta.runId }}<template v-if="liveMeta.ttl"> · TTL {{ liveMeta.ttl }}s</template>
        </el-tag>
        <el-button size="small" link type="primary" @click="resetToLatest">恢复展示最新 PROD 报告</el-button>
      </div>
    </div>

    <RcaDetail :report="currentReport" :detailed="false" />
  </section>
</template>

<script setup>
import { computed, reactive, ref, watch } from 'vue'
import RcaDetail from './RcaDetail.vue'
import { analyzeRca, makeRunId, simulateFallback } from '../api/client.js'
import { formatScore, localIsoNow } from '../utils/format.js'

const props = defineProps({
  latest: { type: Object, default: null },
  health: { type: Object, default: null },
  trend: { type: Array, default: () => [] },
  dt: { type: String, default: '' },
})

const emit = defineEmits(['open-drawer', 'health-changed', 'report-created'])

const TABLES = [
  { label: 'dwd_order_wide', value: 'dwd_order_wide' },
  { label: 'dws_seller_daily', value: 'dws_seller_daily' },
  { label: 'ads_order_daily', value: 'ads_order_daily' },
  { label: 'ads_payment_daily', value: 'ads_payment_daily' },
  { label: 'gov_etl_runs', value: 'gov_etl_runs' },
]

const form = reactive({ dt: '', table: 'dwd_order_wide', forceFallback: false })
const analyzing = ref(false)
const demoBusy = ref(false)
const errorMsg = ref('')
const liveReport = ref(null)
const liveMeta = reactive({ source: '', runId: '', ttl: 0 })

const anomalyOptions = computed(() => (props.trend || []).filter((t) => t.is_anomaly))

function ensureDefaultDt() {
  if (form.dt) return
  if (anomalyOptions.value.length) {
    form.dt = anomalyOptions.value[0].dt
  } else if (props.dt) {
    form.dt = props.dt
  }
}

watch(
  () => [props.dt, anomalyOptions.value.length],
  () => ensureDefaultDt(),
  { immediate: true },
)

const currentReport = computed(() => liveReport.value || props.latest)
const isLive = computed(() => Boolean(liveReport.value))
const isDemoActive = computed(() => Boolean(props.health && props.health.demo_fallback_active))

function resetToLatest() {
  liveReport.value = null
  errorMsg.value = ''
}

function validateDt(dt) {
  if (!dt) return '请选择诊断日期 dt'
  if (!/^\d{4}-\d{2}-\d{2}$/.test(dt)) return 'dt 格式需为 YYYY-MM-DD'
  return ''
}

// /api/rca/analyze 与 /api/demo/simulate-fallback 的响应不带 DB 侧元字段（dt/table/created_at/record_class），
// 在前端做等价补齐，保证实时诊断结果与 overview.latest_rca 的字段结构一致。
function normalizeLiveReport(res, runId, recordClass = 'DRILL') {
  const ev = res.evidence || {}
  return {
    ...res,
    dt: res.dt || ev.dt || '',
    target_table: res.target_table || ev.table || '',
    created_at: res.created_at || localIsoNow(),
    record_class: res.record_class || recordClass,
    run_id: res.run_id || runId,
  }
}

async function runAnalyze() {
  const bad = validateDt(form.dt)
  if (bad) {
    errorMsg.value = bad
    return
  }
  errorMsg.value = ''
  analyzing.value = true
  const runId = makeRunId('t10-ui-analyze')
  try {
    const res = await analyzeRca({
      dt: form.dt,
      table: form.table,
      forceFallback: form.forceFallback,
      runId,
      recordClass: 'DRILL',
    })
    liveReport.value = normalizeLiveReport(res, runId, 'DRILL')
    liveMeta.source = 'analyze'
    liveMeta.runId = runId
    liveMeta.ttl = 0
    emit('report-created', liveReport.value)
  } catch (err) {
    errorMsg.value = `RCA 诊断失败：${err && err.message ? err.message : err}`
  } finally {
    analyzing.value = false
  }
}

async function toggleDemo(enabled) {
  errorMsg.value = ''
  demoBusy.value = true
  const runId = makeRunId('t10-ui-demo')
  const dt = form.dt || props.dt || undefined
  try {
    const res = await simulateFallback({
      dt,
      table: form.table,
      enabled: Boolean(enabled),
      ttlSec: 60,
      runId,
      recordClass: 'DRILL',
    })
    liveReport.value = normalizeLiveReport(res, runId, 'DRILL')
    liveMeta.source = 'demo'
    liveMeta.runId = runId
    liveMeta.ttl = res.demo_ttl_sec || 0
    emit('report-created', liveReport.value)
    emit('health-changed')
  } catch (err) {
    errorMsg.value = `降级演示切换失败：${err && err.message ? err.message : err}`
    emit('health-changed')
  } finally {
    demoBusy.value = false
  }
}

function onOpenDrawer() {
  if (currentReport.value) emit('open-drawer', currentReport.value)
}
</script>