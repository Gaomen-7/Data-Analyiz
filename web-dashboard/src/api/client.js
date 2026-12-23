// T10 看板 API 客户端：全部请求走同源 `/api/*` 前缀（由 Nginx 反代到 ai-rca:8000），无任何 Mock 假数据。
// 前端交互触发的 RCA 请求统一带 X-Record-Class: DRILL 与 X-Run-Id: t10-ui-* 头，隔离演练记录、不污染 PROD 基线。

const API_BASE = ''

export class ApiError extends Error {
  constructor(message, status = 0, detail = '') {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.detail = detail
  }
}

async function request(path, { method = 'GET', body, headers = {}, timeoutMs = 30000 } = {}) {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), timeoutMs)
  try {
    const resp = await fetch(`${API_BASE}${path}`, {
      method,
      headers: {
        Accept: 'application/json',
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
        ...headers,
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: controller.signal,
    })
    const text = await resp.text()
    let data = null
    if (text) {
      try {
        data = JSON.parse(text)
      } catch (e) {
        data = null
      }
    }
    if (!resp.ok) {
      let detail = text.slice(0, 300)
      if (data && data.detail !== undefined) {
        detail = typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail)
      }
      throw new ApiError(`HTTP ${resp.status}：${detail}`, resp.status, detail)
    }
    if (data === null) {
      throw new ApiError('响应不是合法 JSON', resp.status, 'invalid_json')
    }
    return data
  } catch (err) {
    if (err instanceof ApiError) throw err
    if (err && err.name === 'AbortError') {
      throw new ApiError(`请求超时（>${timeoutMs} ms）`, 0, 'timeout')
    }
    throw new ApiError(`网络错误：${err && err.message ? err.message : err}`, 0, 'network_error')
  } finally {
    clearTimeout(timer)
  }
}

export function fetchHealth() {
  return request('/api/health', { timeoutMs: 10000 })
}

export function fetchOverview(dt) {
  const query = dt ? `?dt=${encodeURIComponent(dt)}` : ''
  return request(`/api/dashboard/overview${query}`, { timeoutMs: 60000 })
}

export function makeRunId(prefix = 't10-ui') {
  const stamp = new Date().toISOString().replace(/[-:TZ.]/g, '').slice(0, 14)
  const rand = Math.random().toString(36).slice(2, 6)
  return `${prefix}-${stamp}-${rand}`.slice(0, 64)
}

export function analyzeRca({ dt, table = 'dwd_order_wide', forceFallback = false, runId, recordClass = 'DRILL' }) {
  const body = { table, force_fallback: Boolean(forceFallback) }
  if (dt) body.dt = dt
  return request('/api/rca/analyze', {
    method: 'POST',
    body,
    headers: {
      'X-Record-Class': recordClass,
      'X-Run-Id': runId || makeRunId('t10-ui-analyze'),
    },
    timeoutMs: 40000,
  })
}

export function simulateFallback({ dt, table = 'dwd_order_wide', enabled = true, ttlSec = 60, runId, recordClass = 'DRILL' }) {
  const body = { table, enabled: Boolean(enabled), ttl_sec: ttlSec }
  if (dt) body.dt = dt
  return request('/api/demo/simulate-fallback', {
    method: 'POST',
    body,
    headers: {
      'X-Record-Class': recordClass,
      'X-Run-Id': runId || makeRunId('t10-ui-demo'),
    },
    timeoutMs: 40000,
  })
}