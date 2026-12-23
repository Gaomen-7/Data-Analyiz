// 纯函数格式化工具（供组件与 vitest 单元测试共用）

export function formatNumber(value, digits = 0) {
  if (value === null || value === undefined || value === '' || Number.isNaN(Number(value))) return '—'
  const n = Number(value)
  return n.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })
}

export function formatCompact(value) {
  if (value === null || value === undefined || value === '' || Number.isNaN(Number(value))) return '—'
  const n = Number(value)
  if (Math.abs(n) >= 10000) return `${(n / 10000).toFixed(2)} 万`
  return formatNumber(n)
}

export function formatPercent(value, digits = 2) {
  if (value === null || value === undefined || value === '' || Number.isNaN(Number(value))) return '—'
  return `${Number(value).toFixed(digits)}%`
}

export function formatDuration(sec, digits = 2) {
  if (sec === null || sec === undefined || sec === '' || Number.isNaN(Number(sec))) return '—'
  const n = Number(sec)
  if (n >= 60) return `${Math.floor(n / 60)} 分 ${(n % 60).toFixed(1)} 秒`
  return `${n.toFixed(digits)} s`
}

export function formatBytes(bytes) {
  if (bytes === null || bytes === undefined || bytes === '' || Number.isNaN(Number(bytes))) return '—'
  let n = Number(bytes)
  const units = ['B', 'KiB', 'MiB', 'GiB']
  let i = 0
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024
    i += 1
  }
  return `${n.toFixed(i === 0 ? 0 : 2)} ${units[i]}`
}

export function formatScore(value, digits = 1) {
  if (value === null || value === undefined || value === '' || Number.isNaN(Number(value))) return '—'
  return Number(value).toFixed(digits)
}

export function formatMetricValue(value) {
  if (value === null || value === undefined || value === '') return '—'
  const n = Number(value)
  if (Number.isNaN(n)) return String(value)
  // 质量指标多为比率（0~1，含 0 / 1 边界），保留最多 4 位小数并附带百分比
  if (Math.abs(n) <= 1) {
    const fixed = n.toFixed(4).replace(/0+$/, '').replace(/\.$/, '') || '0'
    return `${fixed}（${(n * 100).toFixed(2)}%）`
  }
  if (Number.isInteger(n)) return String(n)
  return n.toFixed(2)
}

export function formatDateTime(value) {
  if (!value) return '—'
  return String(value).replace('T', ' ')
}

export function localIsoNow(date = new Date()) {
  const pad = (n) => String(n).padStart(2, '0')
  const d = date instanceof Date ? date : new Date(date)
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

export function formatRawValue(value) {
  if (value === null || value === undefined) return '—'
  if (typeof value === 'number') return Number.isInteger(value) ? String(value) : String(Math.round(value * 10000) / 10000)
  return String(value)
}

export function shortRunId(runId, max = 34) {
  if (!runId) return '—'
  const s = String(runId)
  return s.length > max ? `${s.slice(0, max)}…` : s
}

export function truncate(text, max = 80) {
  if (!text) return ''
  const s = String(text)
  return s.length > max ? `${s.slice(0, max)}…` : s
}

const CITATION_RE = /(DOC-[A-Z]+-\d+|CASE-\d+|SOP-\d+)/g

export function extractCitationTokens(text) {
  if (!text) return []
  const found = String(text).match(CITATION_RE) || []
  return Array.from(new Set(found))
}

export function stripBrackets(token) {
  return String(token || '').replace(/^\[/, '').replace(/\]$/, '')
}

export async function copyText(text) {
  if (!text) return false
  try {
    if (typeof navigator !== 'undefined' && navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(text)
      return true
    }
  } catch (e) {
    // 降级到 execCommand
  }
  try {
    if (typeof document === 'undefined') return false
    const ta = document.createElement('textarea')
    ta.value = text
    ta.style.position = 'fixed'
    ta.style.opacity = '0'
    document.body.appendChild(ta)
    ta.select()
    const ok = document.execCommand('copy')
    document.body.removeChild(ta)
    return ok
  } catch (e) {
    return false
  }
}