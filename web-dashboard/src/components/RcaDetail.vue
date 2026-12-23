<template>
  <div v-if="report" class="rca-report">
    <div class="badge-row">
      <el-tag :type="mode.tag" effect="dark" round>{{ mode.short }}</el-tag>
      <el-tag :type="guard.tag" effect="light" round>{{ guard.short }}</el-tag>
      <el-tag type="info" effect="plain">report_id #{{ report.report_id ?? '—' }}</el-tag>
      <el-tag :type="report.record_class === 'PROD' ? 'success' : 'warning'" effect="plain">
        record_class {{ report.record_class || '—' }}
      </el-tag>
      <el-tag v-if="report.run_id" type="info" effect="plain">run_id {{ report.run_id }}</el-tag>
      <span class="panel-sub">耗时 {{ report.latency_ms ?? '—' }} ms · 生成于 {{ formatDateTime(report.created_at) }}</span>
    </div>

    <div class="degraded-banner" :class="bannerClass">
      <template v-if="degraded">
        <b>{{ guard.label }}</b><br />
        当前为<b>降级 / 拦截视图（{{ mode.short }}）</b>：下方摘要由确定性规则模板 + TreeSHAP 证据合成，<b>不是大模型生成的结论</b>。
        <template v-if="fallbackReason">
          降级原因：<b>{{ describeFallbackReason(fallbackReason) }}</b>
          <span class="panel-sub">（{{ fallbackReason }}）</span>
        </template>
      </template>
      <template v-else>
        <b>{{ mode.label }}</b>：{{ guard.desc }}
      </template>
    </div>

    <div class="meta-grid">
      <div class="meta-cell">
        <div class="k">分区 / 目标表</div>
        <div class="v">{{ report.dt || '—' }} · {{ report.target_table || '—' }}</div>
      </div>
      <div class="meta-cell">
        <div class="k">异动判定</div>
        <div class="v">{{ evidence.fault_label || '—' }} <span class="panel-sub">{{ evidence.anomaly_type }}</span></div>
      </div>
      <div class="meta-cell">
        <div class="k">异常分 / 评分来源</div>
        <div class="v">{{ formatScore(report.anomaly_score, 4) }} <span class="panel-sub">{{ scoreSourceLabel }}</span></div>
      </div>
      <div class="meta-cell">
        <div class="k">诊断模式 / 归因来源</div>
        <div class="v">{{ evidence.diagnosis_mode || '—' }} <span class="panel-sub">{{ attributionLabel }}</span></div>
      </div>
    </div>

    <div v-if="evidence.injection_description" class="cite-detail">
      注入事实：{{ evidence.injection_description }}
      <span v-if="evidence.injected_feature">
        · 指标 <code>{{ evidence.injected_feature }}</code> {{ formatRawValue(evidence.injection_before) }} → {{ formatRawValue(evidence.injection_after) }}
      </span>
    </div>

    <div>
      <div class="section-label">
        归因摘要
        <el-tag size="small" :type="degraded ? 'warning' : 'success'" effect="plain">
          {{ degraded ? '规则模板摘要（降级）' : 'AI 生成摘要（已通过三重护栏）' }}
        </el-tag>
      </div>
      <div class="summary-md" v-html="summaryHtml" @click="onSummaryClick"></div>
    </div>

    <div v-if="selectedCitation" class="cite-detail">
      <b>[{{ selectedCitation }}]</b>
      <template v-if="citationHit">
        {{ citationHit.title }} · 来源 {{ citationHit.source_file }} · 相似度 {{ Number(citationHit.similarity).toFixed(4) }}
      </template>
      <template v-else> 未在本次 RAG 命中详情中返回（仅出现在引用编号列表）</template>
      <el-button link type="primary" size="small" style="margin-left: 6px" @click="selectedCitation = ''">收起</el-button>
    </div>

    <div v-if="shapTop3.length">
      <div class="section-label">
        TreeSHAP 因子贡献 Top{{ shapTop3.length }}
        <span class="panel-sub">{{ evidence.attribution_source || '—' }}<template v-if="evidence.shap_additivity_passed === false"> · 可加性校验未过</template></span>
      </div>
      <EChart :option="shapOption" height="176px" />
      <div v-if="dimensionTop3.length" class="badge-row" style="margin-top: 4px">
        <span class="panel-sub">业务维度贡献：</span>
        <el-tag v-for="d in dimensionTop3" :key="d.business_dimension" size="small" type="info" effect="plain">
          {{ d.business_dimension }} {{ d.contribution }}
        </el-tag>
      </div>
      <div v-if="!isTreeShap" class="panel-footnote">
        注：该日期不在 T8 注入异常证据集内，以上为只读数仓扫描得到的包络偏离度排序，<b>并非 TreeSHAP 归因</b>。
      </div>
    </div>

    <div v-if="citationList.length || ragHitCount">
      <div class="section-label">
        知识库引用溯源（限源 RAG）
        <span class="panel-sub">
          hit_count {{ ragHitCount }} / top_k {{ ragTopK }} / min_similarity {{ ragMinSim }}
        </span>
      </div>
      <ul class="citation-list">
        <li v-for="c in citationList" :key="c">
          <button type="button" class="cite-chip" :class="{ active: selectedCitation === c }" @click="selectedCitation = c">[{{ c }}]</button>
          <span v-if="citationIndex[c]" class="panel-sub">
            {{ citationIndex[c].title }}（{{ citationIndex[c].source_file }}，相似度 {{ Number(citationIndex[c].similarity).toFixed(4) }}）
          </span>
          <span v-else class="panel-sub">（仅编号引用）</span>
        </li>
      </ul>
    </div>

    <div v-if="report.suggested_sql">
      <div class="section-label">
        建议排查 SQL（sqlglot 只读门禁已校验）
        <el-tag size="small" :type="sqlStatus === 'PASS' ? 'success' : 'danger'" effect="plain">{{ sqlStatus }}</el-tag>
      </div>
      <div class="sql-box">
        <pre><code>{{ report.suggested_sql }}</code></pre>
        <el-button class="sql-copy-btn" size="small" type="primary" @click="onCopy">{{ copied ? '已复制' : '复制 SQL' }}</el-button>
      </div>
      <div class="sql-meta">
        <span>门禁检查：</span>
        <ul class="check-list">
          <li v-for="c in sqlChecks" :key="c">{{ c }}</li>
        </ul>
      </div>
    </div>

    <div v-if="detailed">
      <div class="section-label">护栏流水线明细（evidence.guardrail）</div>
      <table class="pipeline-table">
        <tbody>
          <tr>
            <th>LLM</th>
            <td>
              configured={{ llm.configured }} · called={{ llm.called }} · model={{ llm.model || '—' }} · timeout={{ llm.timeout_sec ?? '—' }}s ·
              error={{ llm.error || '—' }}
            </td>
          </tr>
          <tr>
            <th>RAG 检索</th>
            <td>query=「{{ rag.query || '—' }}」 · top_k={{ rag.top_k ?? '—' }} · min_similarity={{ rag.min_similarity ?? '—' }} · hit_count={{ rag.hit_count ?? 0 }}</td>
          </tr>
          <tr>
            <th>SQL 门禁</th>
            <td>status={{ sql.status || '—' }} · reason={{ sql.reason || '—' }} · checks={{ (sql.checks || []).join(', ') || '—' }}</td>
          </tr>
          <tr>
            <th>数值校验</th>
            <td>passed={{ numeric?.passed ?? '—' }} · reason={{ numeric?.reason || '—' }}</td>
          </tr>
          <tr>
            <th>引用校验</th>
            <td>passed={{ citationsCheck?.passed ?? '—' }} · reason={{ citationsCheck?.reason || '—' }}</td>
          </tr>
          <tr>
            <th>熔断器</th>
            <td>
              state={{ breaker.state || '—' }} · consecutive_failures={{ breaker.consecutive_failures ?? '—' }} · open_count={{ breaker.open_count ?? '—' }} ·
              last_error={{ breaker.last_error || '—' }}
            </td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="panel-footnote">
      证据来源：{{ evidence.evidence_source || '—' }} · 数据来源标签 {{ evidence.data_source_tag || 'SYNTHETIC_OLIST_SCHEMA' }} · {{ evidence.guardrail_note || '' }}
    </div>
  </div>

  <el-empty v-else :image-size="70" description="暂无归因报告（可点击上方「触发 RCA 诊断」）" />
</template>

<script setup>
import { computed, ref, watch } from 'vue'
import EChart from './EChart.vue'
import { copyText, formatDateTime, formatRawValue, formatScore, stripBrackets } from '../utils/format.js'
import {
  buildCitationIndex,
  describeFallbackReason,
  guardrailMeta,
  isDegraded,
  modeMeta,
  reportCitationTokens,
} from '../utils/labels.js'
import { renderSummaryMarkdown, stripSqlSection } from '../utils/markdown.js'

const props = defineProps({
  report: { type: Object, default: null },
  detailed: { type: Boolean, default: false },
})

const selectedCitation = ref('')
const copied = ref(false)

watch(
  () => props.report?.report_id,
  () => {
    selectedCitation.value = ''
    copied.value = false
  },
)

const evidence = computed(() => props.report?.evidence || {})
const guardrail = computed(() => evidence.value.guardrail || {})
const degraded = computed(() => isDegraded(props.report))
const mode = computed(() => modeMeta(props.report?.mode))
const guard = computed(() => guardrailMeta(props.report?.guardrail_status))

const bannerClass = computed(() => {
  if (!degraded.value) return 'ai'
  const s = props.report?.guardrail_status
  return s === 'BLOCKED_SQL' || s === 'BLOCKED_NUM' ? 'blocked' : ''
})

const fallbackReason = computed(() => guardrail.value.fallback_reason || '')

const scoreSourceLabel = computed(() => {
  const s = String(evidence.value.anomaly_score_source || '')
  if (s === 't8_xgboost_model_probability') return 'T8 XGBoost 模型概率'
  if (s.startsWith('live_rule_envelope_heuristic')) return '非 T8 日期：规则 + 包络启发式'
  if (!s || s === 'none') return '无'
  return s
})

const attributionLabel = computed(() => {
  const s = String(evidence.value.attribution_source || '')
  if (s === 't8_treeshap') return 'T8 TreeSHAP'
  if (s.startsWith('envelope_deviation_ranking')) return '包络偏离排序（非 TreeSHAP）'
  if (!s || s === 'none') return '无'
  return s
})

const isTreeShap = computed(() => evidence.value.attribution_source === 't8_treeshap')

const shapTop3 = computed(() => (Array.isArray(evidence.value.shap_top3) ? evidence.value.shap_top3 : []))
const dimensionTop3 = computed(() => (Array.isArray(evidence.value.dimension_top3) ? evidence.value.dimension_top3 : []))

function contributionPct(item) {
  if (item && item.contribution_pct !== null && item.contribution_pct !== undefined) {
    const n = Number(item.contribution_pct)
    if (!Number.isNaN(n)) return n
  }
  const parsed = parseFloat(String(item?.contribution || '').replace('%', ''))
  return Number.isNaN(parsed) ? 0 : parsed
}

const shapOption = computed(() => {
  const rows = shapTop3.value.slice().reverse()
  const names = rows.map((r) => r.feature || '—')
  const values = rows.map((r) => ({
    value: contributionPct(r),
    itemStyle: {
      color: String(r.direction || '').startsWith('decreas') ? '#2f9e44' : '#d93025',
      borderRadius: [0, 4, 4, 0],
    },
    raw: r,
  }))
  return {
    animationDuration: 300,
    grid: { left: 128, right: 64, top: 8, bottom: 20 },
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'shadow' },
      formatter: (params) => {
        const p = Array.isArray(params) ? params[0] : params
        const r = p?.data?.raw || {}
        const dim = r.business_dimension ? `业务维度：${r.business_dimension}` : ''
        const dir = r.direction ? `方向：${r.direction}` : ''
        const shap = r.shap_value !== null && r.shap_value !== undefined ? `shap_value：${r.shap_value}` : ''
        return [`<b>${r.feature || p?.name || ''}</b>`, `贡献：${r.contribution || `${p?.value}%`}`, dim, dir, shap]
          .filter(Boolean)
          .join('<br/>')
      },
    },
    xAxis: {
      type: 'value',
      max: 100,
      axisLabel: { color: '#64748b', fontSize: 11, formatter: '{value}%' },
      splitLine: { lineStyle: { color: '#eef2f7' } },
    },
    yAxis: {
      type: 'category',
      data: names,
      axisLabel: { color: '#334155', fontSize: 11.5, width: 118, overflow: 'truncate' },
      axisLine: { lineStyle: { color: '#cbd5e1' } },
    },
    series: [
      {
        type: 'bar',
        barMaxWidth: 20,
        data: values,
        label: {
          show: true,
          position: 'right',
          fontSize: 11,
          color: '#334155',
          formatter: (p) => (p.data?.raw?.contribution ? String(p.data.raw.contribution) : `${p.value}%`),
        },
      },
    ],
  }
})

const rag = computed(() => guardrail.value.rag || {})
const llm = computed(() => guardrail.value.llm || {})
const sql = computed(() => guardrail.value.sql || {})
const numeric = computed(() => guardrail.value.numeric || null)
const citationsCheck = computed(() => guardrail.value.citations || null)
const breaker = computed(() => guardrail.value.breaker || {})

const ragHitCount = computed(() => Number(rag.value.hit_count ?? 0))
const ragTopK = computed(() => rag.value.top_k ?? '—')
const ragMinSim = computed(() => rag.value.min_similarity ?? '—')

const citationIndex = computed(() => buildCitationIndex(props.report))
const citationList = computed(() => reportCitationTokens(props.report))
const citationHit = computed(() => (selectedCitation.value ? citationIndex.value[selectedCitation.value] || null : null))

const sqlStatus = computed(() => sql.value.status || (sql.value.passed ? 'PASS' : '—'))
const sqlChecks = computed(() => (Array.isArray(sql.value.checks) ? sql.value.checks : []))

const summaryHtml = computed(() => {
  const md = stripSqlSection(props.report?.summary_md || '', props.report?.suggested_sql || '')
  return renderSummaryMarkdown(md)
})

function onSummaryClick(event) {
  const btn = event?.target?.closest ? event.target.closest('[data-citation]') : null
  if (btn) {
    const code = stripBrackets(btn.getAttribute('data-citation') || '')
    if (code) selectedCitation.value = code
  }
}

async function onCopy() {
  const ok = await copyText(props.report?.suggested_sql || '')
  copied.value = ok
  if (ok) setTimeout(() => { copied.value = false }, 1800)
}
</script>

<style scoped>
.citation-list {
  margin: 4px 0 0;
  padding: 0;
  list-style: none;
  display: flex;
  flex-direction: column;
  gap: 5px;
  font-size: 12.5px;
}

.citation-list li {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}

.cite-chip.active {
  background: #cfdefc;
  border-color: #1a73e8;
}
</style>