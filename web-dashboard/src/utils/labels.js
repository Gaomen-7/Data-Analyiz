// 维度 / 阶段 / 护栏状态 / 降级原因的中文展示映射（与后端 T9 Schema 对齐）
import { extractCitationTokens } from './format.js'

export const DIMENSION_ORDER = [
  'COMPLETENESS',
  'ACCURACY',
  'CONSISTENCY',
  'UNIQUENESS',
  'TIMELINESS',
  'STABILITY',
]

export const DIMENSION_LABELS = {
  COMPLETENESS: '完整性',
  ACCURACY: '准确性',
  CONSISTENCY: '一致性',
  UNIQUENESS: '唯一性',
  TIMELINESS: '及时性',
  STABILITY: '稳定性',
}

export function dimensionLabel(dim) {
  return DIMENSION_LABELS[dim] || dim || '未知维度'
}

export const STAGE_ORDER = ['INGEST', 'ODS_TO_DWD', 'QUALITY_GATE', 'DWD_TO_ADS']

export const STAGE_LABELS = {
  INGEST: '多源抽取 → ODS',
  ODS_TO_DWD: 'Spark 清洗建模 → DWD / DWS',
  QUALITY_GATE: '六维质量门禁',
  DWD_TO_ADS: 'ADS 汇总发布',
}

export const STAGE_HINTS = {
  INGEST: 'Mage 按 dt 闭开区间抽取 PostgreSQL / SQL Server / MongoDB → ODS Parquet',
  ODS_TO_DWD: 'PySpark 窗口去重、JSON 解析兜底、DWS/ADS 建模',
  QUALITY_GATE: '37 条六维规则（BLOCK / WARN），任一 BLOCK 未过即 Exit 2',
  DWD_TO_ADS: '门禁通过后复核并发布 ADS 汇总表',
}

export function isDrillStage(stage) {
  return /_DRILL$/i.test(String(stage || ''))
}

export function stageBaseName(stage) {
  return String(stage || '').replace(/_DRILL$/i, '')
}

export function stageLabel(stage) {
  const base = stageBaseName(stage)
  const prefix = isDrillStage(stage) ? '演练 · ' : ''
  return `${prefix}${STAGE_LABELS[base] || base || '未知阶段'}`
}

export const STATUS_META = {
  SUCCESS: { label: '成功', tag: 'success' },
  BLOCKED: { label: '阻断', tag: 'danger' },
  FAILED: { label: '失败', tag: 'danger' },
  MISSING: { label: '当日无记录', tag: 'info' },
}

export function statusMeta(status) {
  return STATUS_META[String(status || '').toUpperCase()] || { label: status || '未知', tag: 'info' }
}

export const MODE_META = {
  AI_VERIFIED: {
    label: 'AI_VERIFIED · 大模型输出已通过护栏校验',
    short: 'AI_VERIFIED',
    tag: 'success',
    degraded: false,
  },
  RULE_FALLBACK: {
    label: 'RULE_FALLBACK · 确定性规则降级（非 LLM 生成）',
    short: 'RULE_FALLBACK',
    tag: 'warning',
    degraded: true,
  },
}

export function modeMeta(mode) {
  return MODE_META[mode] || { label: mode || '未知模式', short: mode || 'UNKNOWN', tag: 'info', degraded: true }
}

export const GUARDRAIL_META = {
  PASS: {
    label: 'PASS · 数值 / 引用 / SQL 三重护栏通过',
    short: 'PASS',
    tag: 'success',
    desc: 'LLM 输出通过百分比数值子集核验、引用白名单核验与 sqlglot 只读 SQL 门禁。',
  },
  TIMEOUT_FALLBACK: {
    label: 'TIMEOUT_FALLBACK · 超时 / 未配置 / 熔断降级',
    short: 'TIMEOUT_FALLBACK',
    tag: 'warning',
    desc: 'LLM 未配置、超时（默认 8s）、报错或熔断打开，已无损切换为确定性规则 + TreeSHAP 摘要。',
  },
  BLOCKED_SQL: {
    label: 'BLOCKED_SQL · SQL 只读门禁拦截后降级',
    short: 'BLOCKED_SQL',
    tag: 'danger',
    desc: 'LLM 返回的 suggested_sql 未通过 sqlglot 只读单 SELECT 白名单校验，已拦截并降级。',
  },
  BLOCKED_NUM: {
    label: 'BLOCKED_NUM · 数值 / 引用校验拦截后降级',
    short: 'BLOCKED_NUM',
    tag: 'danger',
    desc: 'LLM 摘要中的数值无法在证据集合中找到，或引用了不存在的 CASE/SOP/DOC 编号，已拦截并降级。',
  },
}

export function guardrailMeta(status) {
  return (
    GUARDRAIL_META[status] || {
      label: status || '未知护栏状态',
      short: status || 'UNKNOWN',
      tag: 'info',
      desc: '未识别的护栏状态，按降级处理。',
    }
  )
}

export function isDegraded(report) {
  if (!report) return true
  return report.mode !== 'AI_VERIFIED' || report.guardrail_status !== 'PASS'
}

export const FALLBACK_REASON_LABELS = {
  llm_not_configured: '未配置 LLM API Key（空值或占位值），直接走确定性规则降级',
  demo_force_fallback: '前端勾选 force_fallback，强制触发降级演示',
  demo_fallback_switch_active: '降级演示开关生效中（TTL 到期自动恢复）',
  circuit_breaker_open: 'LLM 熔断器打开（连续失败达阈值），直接降级',
  llm_timeout: 'LLM 调用超时（默认 8s 上限）',
  llm_unavailable: 'LLM 不可用',
}

export function describeFallbackReason(reason) {
  if (!reason) return '—'
  const r = String(reason)
  if (FALLBACK_REASON_LABELS[r]) return FALLBACK_REASON_LABELS[r]
  if (r.startsWith('sql_guardrail_blocked:')) {
    return `LLM 返回 SQL 被 sqlglot 只读门禁拦截（${r.slice('sql_guardrail_blocked:'.length)}）`
  }
  if (r.startsWith('numeric_guardrail_failed:')) {
    return `LLM 摘要数值未通过证据核验（${r.slice('numeric_guardrail_failed:'.length)}）`
  }
  if (r.startsWith('citation_guardrail_failed:')) {
    return `LLM 摘要引用未通过白名单校验（${r.slice('citation_guardrail_failed:'.length)}）`
  }
  if (r.startsWith('llm_error:')) return `LLM 调用报错（${r.slice('llm_error:'.length)}）`
  if (r.startsWith('llm_bad_output:')) return `LLM 输出格式非法（${r.slice('llm_bad_output:'.length)}）`
  return r
}

export function breakerLabel(state) {
  const map = { closed: '闭合（正常）', open: '打开（熔断中）', half_open: '半开（试探）' }
  return map[state] || state || '未知'
}

export function healthStatus(health) {
  if (!health || health.status !== 'ok') {
    return { tone: 'offline', label: 'AI 服务离线', detail: '无法连接 /api/health' }
  }
  if (health.demo_fallback_active) {
    return { tone: 'drill', label: '降级演示中（DRILL）', detail: 'demo_fallback_switch_active，到期自动恢复' }
  }
  const configured = Boolean(health.llm && health.llm.configured)
  const breakerState = health.breaker ? health.breaker.state : 'closed'
  if (breakerState === 'open') {
    return { tone: 'degraded', label: 'AI 熔断降级', detail: '熔断器 open，RULE_FALLBACK 兜底' }
  }
  if (!configured) {
    return { tone: 'degraded', label: '在线 · 规则降级模式', detail: '未配置 LLM Key，自动 RULE_FALLBACK（无损可用）' }
  }
  return { tone: 'online', label: 'AI 服务在线', detail: `LLM 已配置（${health.llm.model || 'model'}）` }
}

export function reportCitationTokens(report) {
  if (!report) return []
  const fromList = Array.isArray(report.citations) ? report.citations : []
  const fromSummary = extractCitationTokens(report.summary_md || '')
  return Array.from(new Set([...fromList, ...fromSummary]))
}

export function buildCitationIndex(report) {
  const hits = report?.evidence?.guardrail?.rag?.hits || []
  const index = {}
  for (const h of hits) {
    if (h && h.citation) index[h.citation] = h
  }
  return index
}