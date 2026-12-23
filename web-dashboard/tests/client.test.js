import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiError, analyzeRca, fetchHealth, fetchOverview, makeRunId, simulateFallback } from '../src/api/client.js'

function mockFetch(response) {
  const calls = []
  const fn = vi.fn(async (url, init) => {
    calls.push({ url, init })
    const status = response.status ?? 200
    const body = typeof response.body === 'string' ? response.body : JSON.stringify(response.body)
    return {
      ok: status >= 200 && status < 300,
      status,
      text: async () => body,
    }
  })
  vi.stubGlobal('fetch', fn)
  return calls
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('api client', () => {
  it('fetches health and overview through the same-origin /api prefix', async () => {
    const calls = mockFetch({ body: { ok: true } })
    await fetchHealth()
    await fetchOverview('2026-12-21')
    expect(calls[0].url).toBe('/api/health')
    expect(calls[1].url).toBe('/api/dashboard/overview?dt=2026-12-21')
    expect(calls[1].init.method).toBe('GET')
  })

  it('analyzeRca posts real request with DRILL isolation headers', async () => {
    const calls = mockFetch({ body: { report_id: 9, mode: 'RULE_FALLBACK' } })
    const res = await analyzeRca({ dt: '2026-11-24', table: 'dwd_order_wide', forceFallback: true, runId: 't10-ui-test-1' })
    expect(res.report_id).toBe(9)
    const { url, init } = calls[0]
    expect(url).toBe('/api/rca/analyze')
    expect(init.method).toBe('POST')
    expect(JSON.parse(init.body)).toEqual({ table: 'dwd_order_wide', force_fallback: true, dt: '2026-11-24' })
    expect(init.headers['X-Record-Class']).toBe('DRILL')
    expect(init.headers['X-Run-Id']).toBe('t10-ui-test-1')
  })

  it('simulateFallback posts demo toggle payload and isolates drill records', async () => {
    const calls = mockFetch({ body: { demo_fallback_active: true, demo_ttl_sec: 60 } })
    const res = await simulateFallback({ dt: '2026-10-26', enabled: true, ttlSec: 60, runId: 't10-ui-demo-1' })
    expect(res.demo_fallback_active).toBe(true)
    const { url, init } = calls[0]
    expect(url).toBe('/api/demo/simulate-fallback')
    expect(JSON.parse(init.body)).toEqual({ table: 'dwd_order_wide', enabled: true, ttl_sec: 60, dt: '2026-10-26' })
    expect(init.headers['X-Record-Class']).toBe('DRILL')
    expect(init.headers['X-Run-Id']).toBe('t10-ui-demo-1')
  })

  it('auto-generates t10-ui run ids', () => {
    const id = makeRunId('t10-ui-analyze')
    expect(id.startsWith('t10-ui-analyze-')).toBe(true)
    expect(id.length).toBeLessThanOrEqual(64)
  })

  it('raises ApiError with backend detail on non-2xx responses', async () => {
    mockFetch({ status: 400, body: { detail: 'dt 格式非法（需 YYYY-MM-DD）：2026/13/40' } })
    await expect(fetchOverview('2026/13/40')).rejects.toBeInstanceOf(ApiError)
    await expect(fetchOverview('2026/13/40')).rejects.toThrow('dt 格式非法')
  })

  it('raises ApiError on non-JSON body', async () => {
    mockFetch({ status: 200, body: '<html>oops</html>' })
    await expect(fetchHealth()).rejects.toThrow('响应不是合法 JSON')
  })
})