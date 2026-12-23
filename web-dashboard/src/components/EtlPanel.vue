<template>
  <section class="panel">
    <div class="panel-head">
      <h2 class="panel-title"><span class="index">1</span>多源 ETL 调度面板</h2>
      <span class="panel-sub">PostgreSQL / SQL Server / MongoDB → ODS → DWD → ADS（来源：gov_etl_runs，dt={{ dt || '—' }}）</span>
    </div>

    <div class="source-row">
      <div class="source-pill" v-for="s in SOURCES" :key="s.name">
        <strong>{{ s.name }}</strong>
        <span>{{ s.tables }}</span>
      </div>
    </div>

    <div class="stage-grid">
      <div
        v-for="stage in STAGE_ORDER"
        :key="stage"
        class="stage-card"
        :class="{ blocked: latestByStage[stage] && latestByStage[stage].status !== 'SUCCESS' }"
      >
        <div class="stage-name">{{ stageLabel(stage) }}</div>
        <div>
          <el-tag :type="statusMeta(latestByStage[stage]?.status || 'MISSING').tag" size="small" effect="light">
            {{ statusMeta(latestByStage[stage]?.status || 'MISSING').label }}
          </el-tag>
        </div>
        <template v-if="latestByStage[stage]">
          <div class="stage-kv"><span>耗时</span><b>{{ formatDuration(latestByStage[stage].duration_sec) }}</b></div>
          <div class="stage-kv"><span>处理行数</span><b>{{ formatNumber(latestByStage[stage].row_count) }}</b></div>
          <div class="stage-kv"><span>run_id / 时间</span><b>#{{ latestByStage[stage].run_id }}</b></div>
          <div class="stage-kv"><span></span><b>{{ formatDateTime(latestByStage[stage].created_at) }}</b></div>
        </template>
        <div v-else class="stage-kv"><span>该分区暂无正式调度记录</span></div>
        <div class="panel-footnote" style="margin-top: 0">{{ STAGE_HINTS[stage] }}</div>
      </div>
    </div>

    <div class="drill-box">
      <el-collapse v-model="activeDrill">
        <el-collapse-item name="drill">
          <template #title>
            <span class="panel-sub">
              演练 / 审计隔离记录（stage 以 _DRILL 结尾）共 {{ drillRuns.length }} 条 · 不混入正式链路判定
            </span>
          </template>
          <el-table v-if="drillRuns.length" :data="drillRuns" size="small" max-height="220" stripe>
            <el-table-column prop="run_id" label="run_id" width="80" />
            <el-table-column prop="stage" label="stage" width="170" />
            <el-table-column label="status" width="90">
              <template #default="{ row }">
                <el-tag :type="statusMeta(row.status).tag" size="small">{{ statusMeta(row.status).label }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="row_count" width="110">
              <template #default="{ row }">{{ formatNumber(row.row_count) }}</template>
            </el-table-column>
            <el-table-column label="duration_sec" width="110">
              <template #default="{ row }">{{ formatDuration(row.duration_sec) }}</template>
            </el-table-column>
            <el-table-column label="created_at" min-width="150">
              <template #default="{ row }">{{ formatDateTime(row.created_at) }}</template>
            </el-table-column>
          </el-table>
          <div v-else class="panel-footnote">该分区没有演练记录。</div>
        </el-collapse-item>
      </el-collapse>
    </div>

    <div class="panel-footnote">
      正式链路：INGEST → ODS_TO_DWD → QUALITY_GATE → DWD_TO_ADS；任一 BLOCK 规则未通过时门禁 Exit 2 并阻断 ADS 发布。
    </div>
  </section>
</template>

<script setup>
import { computed, ref } from 'vue'
import { formatDateTime, formatDuration, formatNumber } from '../utils/format.js'
import { STAGE_HINTS, STAGE_ORDER, isDrillStage, stageBaseName, stageLabel, statusMeta } from '../utils/labels.js'

const props = defineProps({
  runs: { type: Array, default: () => [] },
  dt: { type: String, default: '' },
})

const activeDrill = ref([])

const SOURCES = [
  { name: 'PostgreSQL 16', tables: 'orders · customers · sellers · products · order_items' },
  { name: 'SQL Server 2022', tables: 'order_payments' },
  { name: 'MongoDB 7', tables: 'order_reviews · product_attributes · geolocation' },
]

const formalRuns = computed(() => (props.runs || []).filter((r) => !isDrillStage(r.stage)))
const drillRuns = computed(() => (props.runs || []).filter((r) => isDrillStage(r.stage)))

function runRank(run) {
  const ts = run.created_at ? Date.parse(String(run.created_at).replace(' ', 'T')) : 0
  return [Number.isNaN(ts) ? 0 : ts, Number(run.run_id) || 0]
}

const latestByStage = computed(() => {
  const map = {}
  for (const stage of STAGE_ORDER) {
    const rows = formalRuns.value
      .filter((r) => stageBaseName(r.stage) === stage)
      .slice()
      .sort((a, b) => {
        const [ta, ra] = runRank(a)
        const [tb, rb] = runRank(b)
        return tb - ta || rb - ra
      })
    if (rows.length) map[stage] = rows[0]
  }
  return map
})
</script>