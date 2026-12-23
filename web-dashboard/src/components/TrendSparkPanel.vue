<template>
  <section class="panel">
    <div class="panel-head">
      <h2 class="panel-title"><span class="index">3</span>日分区趋势与 Spark 调优对比</h2>
      <span class="panel-sub">近 {{ trend.length }} 天 dwd_order_wide 行数 + 异常标注（T8 TreeSHAP 证据）</span>
    </div>

    <div class="chart-block">
      <div class="block-title">
        分区行数趋势（近 30 天）
        <span class="legend-inline">
          <span><i class="legend-dot" style="background: #1a73e8"></i>分区行数（左轴）</span>
          <span><i class="legend-dot" style="background: #d93025"></i>异常日 / 异常分（右轴）</span>
        </span>
      </div>
      <EChart v-if="trend.length" :option="trendOption" height="250px" />
      <el-empty v-else :image-size="60" description="暂无趋势数据" />
      <div class="anomaly-chips" v-if="anomalyRows.length">
        <el-tag
          v-for="a in anomalyRows"
          :key="a.dt"
          size="small"
          type="danger"
          effect="light"
          :title="`anomaly_type=${a.anomaly_type} · score=${a.anomaly_score}`"
        >
          {{ a.dt }} · {{ a.fault_label || a.anomaly_type }} · 异常分 {{ formatScore(a.anomaly_score, 4) }}
        </el-tag>
      </div>
    </div>

    <div class="chart-block">
      <div class="block-title">
        Spark 倾斜调优 A/B 对比
        <template v-if="runs.length">
          <el-radio-group v-model="selectedRun" size="small">
            <el-radio-button v-for="(r, idx) in runs" :key="idx" :value="idx">
              {{ r.label }}（{{ r.amplify }}x）
            </el-radio-button>
          </el-radio-group>
        </template>
        <el-tag v-if="headline && headline.equivalence_passed" size="small" type="success" effect="plain">结果等价性 PASS</el-tag>
      </div>

      <template v-if="benchmark && benchmark.headline_1x">
        <div class="panel-sub" style="margin-bottom: 4px">
          当前口径：{{ currentRun ? currentRun.data_scope : '—' }}
        </div>
        <EChart :option="sparkOption" height="220px" />
        <div class="spark-cards">
          <div class="kpi-card">
            <div class="kpi-label">1x 流水线耗时 baseline → optimized</div>
            <div class="kpi-value">
              {{ formatNumber(headline.pipeline_elapsed_sec?.baseline, 2) }}s → {{ formatNumber(headline.pipeline_elapsed_sec?.optimized, 2) }}s
            </div>
            <div class="kpi-delta" :class="{ neg: (headline.pipeline_elapsed_sec?.reduction_pct ?? 0) < 0 }">
              speedup ×{{ headline.pipeline_elapsed_sec?.speedup }}（耗时变化 {{ headline.pipeline_elapsed_sec?.reduction_pct }}%）
            </div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">最大分区倾斜比（max / median）</div>
            <div class="kpi-value">
              {{ headline.partition_records_skew_max_over_median?.baseline }} → {{ headline.partition_records_skew_max_over_median?.optimized }}
            </div>
            <div class="kpi-delta">top 分区记录 {{ formatNumber(headline.top_partition_records?.baseline) }} → {{ formatNumber(headline.top_partition_records?.optimized) }}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Shuffle 读取字节</div>
            <div class="kpi-value">{{ formatBytes(headline.shuffle_read_bytes?.baseline) }} → {{ formatBytes(headline.shuffle_read_bytes?.optimized) }}</div>
            <div class="kpi-delta">写入 {{ formatBytes(headline.shuffle_write_bytes?.baseline) }} → {{ formatBytes(headline.shuffle_write_bytes?.optimized) }}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">输出小文件数</div>
            <div class="kpi-value">{{ headline.output_part_files?.baseline }} → {{ headline.output_part_files?.optimized }}</div>
            <div class="kpi-delta">max task {{ formatNumber(headline.task_duration_max_ms?.baseline, 0) }} → {{ formatNumber(headline.task_duration_max_ms?.optimized, 0) }} ms</div>
          </div>
        </div>
      </template>
      <el-empty v-else :image-size="60" description="暂无 Spark 调优基准证据（logs/spark_benchmark.json）" />

      <div class="panel-footnote">
        证据来源：<b>{{ benchmark?.source || 'logs/spark_benchmark.json' }}</b>（generated_at {{ formatDateTime(benchmark?.generated_at) }}）。
        1x 为真实 ODS 全量基线；5x 为内存中受控放大补充压测（wall 无稳定加速如实呈现，核心收益看倾斜 Stage / 长尾 / Shuffle 指标）。
      </div>
    </div>
  </section>
</template>

<script setup>
import { computed, ref, watch } from 'vue'
import EChart from './EChart.vue'
import { formatBytes, formatDateTime, formatNumber, formatScore } from '../utils/format.js'

const props = defineProps({
  trend: { type: Array, default: () => [] },
  benchmark: { type: Object, default: () => ({}) },
  dt: { type: String, default: '' },
})

const runs = computed(() => props.benchmark?.runs || [])
const headline = computed(() => props.benchmark?.headline_1x || null)
const selectedRun = ref(0)

watch(
  () => runs.value.length,
  (n) => {
    if (selectedRun.value >= n) selectedRun.value = 0
  },
)

const currentRun = computed(() => runs.value[selectedRun.value] || null)

const anomalyRows = computed(() => (props.trend || []).filter((t) => t.is_anomaly))

const trendOption = computed(() => {
  const series = props.trend || []
  const x = series.map((t) => t.dt)
  const rows = series.map((t) => t.row_count)
  const anomalies = []
  series.forEach((t, idx) => {
    if (t.is_anomaly) {
      anomalies.push({
        value: [idx, t.anomaly_score, t.row_count, t.fault_label || t.anomaly_type || '异常'],
        dt: t.dt,
        fault: t.fault_label || t.anomaly_type,
        type: t.anomaly_type,
        rowCount: t.row_count,
      })
    }
  })
  return {
    animationDuration: 400,
    grid: { left: 52, right: 46, top: 34, bottom: 46 },
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'cross' },
      formatter: (params) => {
        const list = Array.isArray(params) ? params : [params]
        const idx = list[0]?.dataIndex
        if (idx === undefined) return ''
        const t = series[idx]
        const lines = [`<b>${t.dt}</b>`, `分区行数：${formatNumber(t.row_count)}`]
        if (t.is_anomaly) {
          lines.push(`<span style="color:#d93025">异常：${t.fault_label || t.anomaly_type}</span>`)
          lines.push(`anomaly_type：${t.anomaly_type}`)
          lines.push(`异常分：${t.anomaly_score}（overt=${t.overt}）`)
        } else {
          lines.push('状态：正常（未命中 T8 异常标注）')
        }
        return lines.join('<br/>')
      },
    },
    legend: { top: 2, data: ['分区行数', '异常日（异常分）'], textStyle: { color: '#475569', fontSize: 12 } },
    xAxis: {
      type: 'category',
      data: x,
      boundaryGap: false,
      axisLabel: { color: '#64748b', fontSize: 11, formatter: (v) => String(v).slice(5) },
      axisLine: { lineStyle: { color: '#cbd5e1' } },
    },
    yAxis: [
      {
        type: 'value',
        name: '行数',
        nameTextStyle: { color: '#64748b', fontSize: 11 },
        axisLabel: { color: '#64748b', fontSize: 11 },
        splitLine: { lineStyle: { color: '#eef2f7' } },
      },
      {
        type: 'value',
        name: '异常分',
        min: 0,
        max: 1,
        nameTextStyle: { color: '#64748b', fontSize: 11 },
        axisLabel: { color: '#64748b', fontSize: 11 },
        splitLine: { show: false },
      },
    ],
    series: [
      {
        name: '分区行数',
        type: 'line',
        yAxisIndex: 0,
        data: rows,
        smooth: false,
        symbol: 'none',
        lineStyle: { color: '#1a73e8', width: 2 },
        areaStyle: { color: 'rgba(26, 115, 232, 0.08)' },
      },
      {
        name: '异常日（异常分）',
        type: 'scatter',
        yAxisIndex: 1,
        data: anomalies,
        symbolSize: 13,
        itemStyle: { color: '#d93025', borderColor: '#fff', borderWidth: 1.5 },
        tooltip: {
          formatter: (p) => {
            const d = p.data || {}
            return `<b>${d.dt || ''}</b><br/>${d.fault || ''}（${d.type || ''}）<br/>异常分：${p.value?.[1]}<br/>行数：${formatNumber(d.rowCount)}`
          },
        },
        z: 5,
      },
    ],
  }
})

const sparkOption = computed(() => {
  const comp = currentRun.value?.comparison || {}
  const pipeline = comp.pipeline_elapsed_sec || {}
  const span = comp.jobs_span_sec || {}
  if (!comp.pipeline_elapsed_sec && !comp.jobs_span_sec) return {}
  return {
    animationDuration: 400,
    grid: { left: 54, right: 16, top: 34, bottom: 28 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, valueFormatter: (v) => `${v} s` },
    legend: { top: 2, data: ['Baseline（关闭 AQE/Broadcast/Salting）', 'Optimized（AQE + Broadcast + Salting + Coalesce）'], textStyle: { color: '#475569', fontSize: 11 } },
    xAxis: {
      type: 'category',
      data: ['流水线总耗时 (pipeline_elapsed_sec)', 'Jobs 执行跨度 (jobs_span_sec)'],
      axisLabel: { color: '#475569', fontSize: 11 },
      axisLine: { lineStyle: { color: '#cbd5e1' } },
    },
    yAxis: {
      type: 'value',
      name: '秒',
      nameTextStyle: { color: '#64748b', fontSize: 11 },
      axisLabel: { color: '#64748b', fontSize: 11 },
      splitLine: { lineStyle: { color: '#eef2f7' } },
    },
    series: [
      {
        name: 'Baseline（关闭 AQE/Broadcast/Salting）',
        type: 'bar',
        barMaxWidth: 36,
        data: [pipeline.baseline ?? null, span.baseline ?? null],
        itemStyle: { color: '#94a3b8' },
        label: { show: true, position: 'top', fontSize: 11, formatter: (p) => (p.value != null ? `${p.value}s` : '') },
      },
      {
        name: 'Optimized（AQE + Broadcast + Salting + Coalesce）',
        type: 'bar',
        barMaxWidth: 36,
        data: [pipeline.optimized ?? null, span.optimized ?? null],
        itemStyle: { color: '#1a73e8' },
        label: { show: true, position: 'top', fontSize: 11, formatter: (p) => (p.value != null ? `${p.value}s` : '') },
      },
    ],
  }
})
</script>