<template>
  <header class="topbar">
    <div class="topbar-title">
      <h1>BigData Governance · AI-Ops 治理看板</h1>
      <span>多源异构 ETL · 六维质量门禁 · Spark 倾斜调优 · 限源 RAG 异动归因</span>
    </div>

    <div class="topbar-item">
      <span class="topbar-label">业务分区 dt</span>
      <el-select
        :model-value="dt"
        size="small"
        filterable
        placeholder="选择分区"
        :loading="loading"
        @update:model-value="onPickDt"
      >
        <el-option
          v-for="d in dates"
          :key="d.value"
          :label="d.label"
          :value="d.value"
        />
      </el-select>
    </div>

    <div class="topbar-item">
      <span class="topbar-label">总体健康度</span>
      <span class="score-badge" :title="overallTitle">
        <strong>{{ overallText }}</strong>
        <span v-if="rulesText">/ 100</span>
      </span>
    </div>

    <div class="topbar-item">
      <span class="health-pill" :title="status.detail">
        <i class="health-dot" :class="status.tone"></i>
        <span>{{ status.label }}</span>
      </span>
    </div>

    <div class="topbar-item" v-if="health && health.kb">
      <el-tag size="small" effect="dark" type="info" round>
        KB {{ health.kb.chunk_count }} chunks
      </el-tag>
    </div>

    <div class="topbar-item">
      <el-tag size="small" effect="plain" type="warning" round title="T2 方案 B：内置脱敏仿真数据（可切换 --mode raw 读取 Olist 原始 CSV）">
        数据来源 SYNTHETIC_OLIST_SCHEMA
      </el-tag>
    </div>

    <div class="topbar-spacer"></div>

    <span class="topbar-meta" v-if="overview && overview.generated_at">
      生成于 {{ formatDateTime(overview.generated_at) }}
    </span>
    <el-button size="small" type="primary" plain :loading="loading" @click="$emit('refresh')">刷新数据</el-button>
  </header>
</template>

<script setup>
import { computed } from 'vue'
import { formatDateTime } from '../utils/format.js'
import { healthStatus } from '../utils/labels.js'

const props = defineProps({
  overview: { type: Object, default: null },
  health: { type: Object, default: null },
  loading: { type: Boolean, default: false },
  dt: { type: String, default: '' },
  dates: { type: Array, default: () => [] },
})

const emit = defineEmits(['update:dt', 'refresh'])

const status = computed(() => healthStatus(props.health))

const overallText = computed(() => {
  const v = props.overview?.quality_scores?.overall_health
  if (v === null || v === undefined) return '—'
  return Number(v).toFixed(1)
})

const rulesText = computed(() => {
  const q = props.overview?.quality_scores
  if (!q || !q.rule_count) return ''
  return `${q.passed_count}/${q.rule_count}`
})

const overallTitle = computed(() => {
  const q = props.overview?.quality_scores
  if (!q || !q.rule_count) return '当前分区无质量门禁记录'
  return `六维等权平均；规则通过 ${q.passed_count}/${q.rule_count}；run ${q.run_id || '—'}`
})

function onPickDt(value) {
  emit('update:dt', value)
}
</script>