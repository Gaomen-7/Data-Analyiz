import { describe, expect, it } from 'vitest'
import {
  extractCitationTokens,
  formatBytes,
  formatCompact,
  formatDuration,
  formatMetricValue,
  formatNumber,
  formatPercent,
  formatRawValue,
  formatScore,
  shortRunId,
  stripBrackets,
  truncate,
} from '../src/utils/format.js'

describe('format utils', () => {
  it('formats numbers with thousands separators', () => {
    expect(formatNumber(100000)).toBe('100,000')
    expect(formatNumber(12.467, 2)).toBe('12.47')
    expect(formatNumber(null)).toBe('—')
    expect(formatNumber(undefined)).toBe('—')
    expect(formatNumber('abc')).toBe('—')
  })

  it('formats compact and percent values', () => {
    expect(formatCompact(123456)).toBe('12.35 万')
    expect(formatCompact(950)).toBe('950')
    expect(formatPercent(16.09)).toBe('16.09%')
    expect(formatPercent(null)).toBe('—')
  })

  it('formats durations and bytes', () => {
    expect(formatDuration(8.974)).toBe('8.97 s')
    expect(formatDuration(75.2)).toBe('1 分 15.2 秒')
    expect(formatDuration(null)).toBe('—')
    expect(formatBytes(12294788)).toBe('11.73 MiB')
    expect(formatBytes(512)).toBe('512 B')
  })

  it('formats quality metric values with ratio percentage', () => {
    expect(formatMetricValue(0.0)).toBe('0（0.00%）')
    expect(formatMetricValue(0.005)).toBe('0.005（0.50%）')
    expect(formatMetricValue(1)).toBe('1（100.00%）')
    expect(formatMetricValue(16.72)).toBe('16.72')
    expect(formatMetricValue(15081711.48)).toBe('15081711.48')
    expect(formatMetricValue(null)).toBe('—')
  })

  it('formats raw / score values', () => {
    expect(formatRawValue(0.30210000000000004)).toBe('0.3021')
    expect(formatRawValue(null)).toBe('—')
    expect(formatScore(0.8405, 4)).toBe('0.8405')
    expect(formatScore(null)).toBe('—')
  })

  it('extracts and normalizes citation tokens', () => {
    const md = '见 [DOC-METRIC-04] 与 [CASE-006] 以及 `SOP-007`，重复 [CASE-006]'
    expect(extractCitationTokens(md)).toEqual(['DOC-METRIC-04', 'CASE-006', 'SOP-007'])
    expect(stripBrackets('[CASE-006]')).toBe('CASE-006')
    expect(stripBrackets('SOP-007')).toBe('SOP-007')
  })

  it('truncates long run ids and text', () => {
    expect(shortRunId('t10-ui-20261223', 34)).toBe('t10-ui-20261223')
    expect(shortRunId('x'.repeat(50), 10)).toBe('xxxxxxxxxx…')
    expect(shortRunId('')).toBe('—')
    expect(truncate('abcdef', 3)).toBe('abc…')
    expect(truncate('', 3)).toBe('')
  })
})