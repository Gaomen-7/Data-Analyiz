import { describe, expect, it } from 'vitest'
import {
  DIMENSION_ORDER,
  breakerLabel,
  buildCitationIndex,
  describeFallbackReason,
  dimensionLabel,
  guardrailMeta,
  healthStatus,
  isDegraded,
  isDrillStage,
  modeMeta,
  reportCitationTokens,
  stageBaseName,
  stageLabel,
  statusMeta,
} from '../src/utils/labels.js'

describe('labels utils', () => {
  it('maps six quality dimensions in canonical order', () => {
    expect(DIMENSION_ORDER).toHaveLength(6)
    expect(DIMENSION_ORDER.map(dimensionLabel)).toEqual(['完整性', '准确性', '一致性', '唯一性', '及时性', '稳定性'])
    expect(dimensionLabel('UNKNOWN_DIM')).toBe('UNKNOWN_DIM')
  })

  it('distinguishes formal and drill stages', () => {
    expect(isDrillStage('QUALITY_GATE_DRILL')).toBe(true)
    expect(isDrillStage('QUALITY_GATE')).toBe(false)
    expect(stageBaseName('DWD_TO_ADS_DRILL')).toBe('DWD_TO_ADS')
    expect(stageLabel('ODS_TO_DWD')).toContain('Spark 清洗建模')
    expect(stageLabel('QUALITY_GATE_DRILL')).toContain('演练')
    expect(statusMeta('SUCCESS').tag).toBe('success')
    expect(statusMeta('BLOCKED').tag).toBe('danger')
    expect(statusMeta('MISSING').label).toBe('当日无记录')
  })

  it('exposes guardrail status labels for all T9 statuses', () => {
    for (const s of ['PASS', 'TIMEOUT_FALLBACK', 'BLOCKED_SQL', 'BLOCKED_NUM']) {
      expect(guardrailMeta(s).short).toBe(s)
    }
    expect(guardrailMeta('BLOCKED_SQL').tag).toBe('danger')
    expect(guardrailMeta('SOMETHING_ELSE').tag).toBe('info')
    expect(modeMeta('AI_VERIFIED').degraded).toBe(false)
    expect(modeMeta('RULE_FALLBACK').degraded).toBe(true)
  })

  it('treats any non AI_VERIFIED/PASS report as degraded', () => {
    expect(isDegraded(null)).toBe(true)
    expect(isDegraded({ mode: 'AI_VERIFIED', guardrail_status: 'PASS' })).toBe(false)
    expect(isDegraded({ mode: 'AI_VERIFIED', guardrail_status: 'BLOCKED_SQL' })).toBe(true)
    expect(isDegraded({ mode: 'RULE_FALLBACK', guardrail_status: 'TIMEOUT_FALLBACK' })).toBe(true)
    expect(isDegraded({ mode: 'RULE_FALLBACK', guardrail_status: 'BLOCKED_NUM' })).toBe(true)
  })

  it('describes fallback reasons from T9 pipeline', () => {
    expect(describeFallbackReason('llm_not_configured')).toContain('未配置 LLM API Key')
    expect(describeFallbackReason('sql_guardrail_blocked:multiple_statements')).toContain('multiple_statements')
    expect(describeFallbackReason('numeric_guardrail_failed:unsupported_numbers:99.9%')).toContain('99.9%')
    expect(describeFallbackReason('citation_guardrail_failed:unknown_citation:CASE-999')).toContain('CASE-999')
    expect(describeFallbackReason('llm_timeout')).toContain('超时')
    expect(describeFallbackReason('circuit_breaker_open')).toContain('熔断')
    expect(describeFallbackReason('')).toBe('—')
    expect(breakerLabel('open')).toContain('熔断')
  })

  it('derives topbar health status light from /api/health payload', () => {
    expect(healthStatus(null).tone).toBe('offline')
    expect(healthStatus({ status: 'ok', llm: { configured: false }, breaker: { state: 'closed' } }).tone).toBe('degraded')
    expect(healthStatus({ status: 'ok', llm: { configured: true, model: 'x' }, breaker: { state: 'closed' } }).tone).toBe('online')
    expect(healthStatus({ status: 'ok', llm: { configured: true }, breaker: { state: 'open' } }).tone).toBe('degraded')
    expect(
      healthStatus({ status: 'ok', llm: { configured: true }, breaker: { state: 'closed' }, demo_fallback_active: true }).tone,
    ).toBe('drill')
  })

  it('collects unique citations and builds index from RAG hits', () => {
    const report = {
      citations: ['DOC-METRIC-04', 'SOP-007', 'CASE-006'],
      summary_md: '结论见 [SOP-007] 与 [DOC-METRIC-04]',
      evidence: {
        guardrail: {
          rag: {
            hits: [
              { citation: 'DOC-METRIC-04', title: '履约延迟率', source_file: 'docs/metrics_dictionary.md', similarity: 0.9776 },
              { citation: 'SOP-007', title: '履约延迟异常处置', source_file: 'docs/governance_sop.md', similarity: 0.9601 },
            ],
          },
        },
      },
    }
    expect(reportCitationTokens(report)).toEqual(['DOC-METRIC-04', 'SOP-007', 'CASE-006'])
    const index = buildCitationIndex(report)
    expect(Object.keys(index)).toEqual(['DOC-METRIC-04', 'SOP-007'])
    expect(index['SOP-007'].similarity).toBeCloseTo(0.9601)
    expect(reportCitationTokens(null)).toEqual([])
  })
})