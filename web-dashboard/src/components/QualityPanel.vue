<template>
  <section class="panel">
    <div class="panel-head">
      <h2 class="panel-title"><span class="index">2</span>数据质量六维雷达 / 评分卡</h2>
      <span class="panel-sub">
        dt={{ quality?.dt || dt || '—' }} · 规则 {{ quality?.passed_count ?? 0 }}/{{ quality?.rule_count ?? 0 }} 通过
      </span>
    </div>

    <template v-if="hasQuality">
      <div class="quality-top">
        <EChart :option="radarOption" height="240px" />
        <div class="dim-cards">
          <div class="dim-card" v-for="d in orderedDims" :key="d.dimension">
            <div class="dim-name">{{ dimensionLabel(d.dimension) }} <span class="panel-sub">{{ d.dimension }}</span></div>
            <div class="dim-score" :class="{ low: d.score < 100 }">{{ formatScore(d.score) }}</div>
            <div class="dim-meta">规则 {{ d.rules_passed }}/{{ d.rules_total }} · 权重 {{ d.passed_weight }}/{{ d.total_weight }}</div>
          </div>
        </div>
      </div>

      <div class="rules-toolbar">
        <el-select v-model="filterDim" size="small" style="width: 170px" placeholder="全部维度">
          <el-option label="全部维度" value="ALL" />
          <el-option v-for="dim in DIMENSION_ORDER" :key="dim" :label="`${dimensionLabel(dim)}（${dim}）`" :value="dim" />
        </el-select>
        <el-select v-model="filterResult" size="small" style="width: 150px">
          <el-option label="全部结果" value="ALL" />
          <el-option label="仅未通过" value="FAILED" />
          <el-option label="仅已通过" value="PASSED" />
        </el-select>
        <el-select v-model="filterSeverity" size="small" style="width: 150px">
          <el-option label="全部级别" value="ALL" />
          <el-option label="BLOCK（阻断）" value="BLOCK" />
          <el-option label="WARN（告警）" value="WARN" />
        </el-select>
        <el-input v-model="keyword" size="small" style="width: 190px" clearable placeholder="搜索 rule_id / 目标表" />
        <span class="panel-sub">共 {{ filteredRules.length }} / {{ rules.length }} 条</span>
      </div>

      <el-table :data="filteredRules" size="small" max-height="310" stripe>
        <el-table-column prop="rule_id" label="rule_id" width="118" sortable />
        <el-table-column label="维度" width="120">
          <template #default="{ row }">{{ dimensionLabel(row.dimension) }}</template>
        </el-table-column>
        <el-table-column prop="target_table" label="目标表" min-width="150" show-overflow-tooltip />
        <el-table-column label="实测值" width="150">
          <template #default="{ row }">{{ formatMetricValue(row.metric_value) }}</template>
        </el-table-column>
        <el-table-column prop="threshold_expr" label="阈值" width="110" />
        <el-table-column label="级别" width="80">
          <template #default="{ row }">
            <el-tag size="small" :type="row.severity === 'BLOCK' ? 'danger' : 'warning'" effect="plain">{{ row.severity }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="结果" width="78">
          <template #default="{ row }">
            <el-tag size="small" :type="row.passed ? 'success' : 'danger'">{{ row.passed ? '通过' : '未通过' }}</el-tag>
          </template>
        </el-table-column>
      </el-table>

      <div class="panel-footnote">
        口径（docs/metrics_dictionary.md §6.3）：单维得分 = 100 × Σ(w·passed)/Σw（BLOCK 权重 2、WARN 权重 1）；总体健康度 = 六维等权平均。
        当前展示最近一次质量门禁 run <b>{{ quality.run_id || '—' }}</b>。
      </div>
    </template>

    <el-empty v-else :image-size="70" description="该分区暂无质量门禁记录">
      <div class="panel-footnote" style="max-width: 420px">
        T6/T7 质量门禁验收只在 <b>2026-12-21</b> 分区落库了 gov_quality_results（37 条规则中的已执行快照）。
        请在顶部 dt 选择器切回 2026-12-21 查看六维评分与规则明细。
      </div>
    </el-empty>
  </section>
</template>

<script setup>
import { computed, ref } from 'vue'
import EChart from './EChart.vue'
import { formatMetricValue, formatScore } from '../utils/format.js'
import { DIMENSION_ORDER, dimensionLabel } from '../utils/labels.js'

const props = defineProps({
  quality: { type: Object, default: null },
  dt: { type: String, default: '' },
})

const filterDim = ref('ALL')
const filterResult = ref('ALL')
const filterSeverity = ref('ALL')
const keyword = ref('')

const rules = computed(() => props.quality?.rules || [])
const hasQuality = computed(() => rules.value.length > 0 && Array.isArray(props.quality?.dimensions))

const dimMap = computed(() => {
  const map = {}
  for (const d of props.quality?.dimensions || []) map[d.dimension] = d
  return map
})

const orderedDims = computed(() => {
  const known = DIMENSION_ORDER.filter((d) => dimMap.value[d]).map((d) => dimMap.value[d])
  const extra = (props.quality?.dimensions || []).filter((d) => !DIMENSION_ORDER.includes(d.dimension))
  return [...known, ...extra]
})

const radarOption = computed(() => {
  const indicators = DIMENSION_ORDER.map((dim) => ({ name: dimensionLabel(dim), max: 100 }))
  const values = DIMENSION_ORDER.map((dim) => (dimMap.value[dim] ? dimMap.value[dim].score : 0))
  return {
    tooltip: {
      trigger: 'item',
      formatter: (p) => {
        const vals = p.value || []
        return DIMENSION_ORDER.map((d, i) => `${dimensionLabel(d)}：${Number(vals[i] ?? 0).toFixed(1)}`).join('<br/>')
      },
    },
    radar: {
      indicator: indicators,
      radius: '64%',
      center: ['50%', '54%'],
      splitNumber: 4,
      axisName: { color: '#334155', fontSize: 12 },
      splitArea: { areaStyle: { color: ['#f8fbff', '#eef4ff'] } },
      splitLine: { lineStyle: { color: '#cbd5e1' } },
    },
    series: [
      {
        type: 'radar',
        name: '六维质量得分',
        symbol: 'circle',
        symbolSize: 6,
        data: [
          {
            value: values,
            name: '六维得分',
            itemStyle: { color: '#1a73e8' },
            lineStyle: { color: '#1a73e8', width: 2 },
            areaStyle: { color: 'rgba(26, 115, 232, 0.22)' },
          },
        ],
      },
    ],
  }
})

const filteredRules = computed(() => {
  const kw = keyword.value.trim().toLowerCase()
  return rules.value.filter((r) => {
    if (filterDim.value !== 'ALL' && r.dimension !== filterDim.value) return false
    if (filterResult.value === 'FAILED' && r.passed) return false
    if (filterResult.value === 'PASSED' && !r.passed) return false
    if (filterSeverity.value !== 'ALL' && String(r.severity).toUpperCase() !== filterSeverity.value) return false
    if (kw) {
      const hay = `${r.rule_id || ''} ${r.target_table || ''} ${r.dimension || ''}`.toLowerCase()
      if (!hay.includes(kw)) return false
    }
    return true
  })
})
</script>