import { describe, expect, it } from 'vitest'
import { anomalyPointTooltipHtml, shapTooltipHtml, trendTooltipHtml } from '../src/utils/markdown.js'

describe('ECharts tooltip HTML escaping (T10 audit #2)', () => {
  it('escapes backend fields in the trend tooltip', () => {
    const html = trendTooltipHtml(
      {
        dt: '2026-08-29',
        row_count: 123,
        is_anomaly: true,
        fault_label: '<img src=x onerror=alert(1)>',
        anomaly_type: '<b>delay_spike</b>',
        anomaly_score: 0.9,
        overt: true,
      },
      (v) => `rows=${v}`,
    )
    expect(html).not.toContain('<img')
    expect(html).toContain('&lt;img src=x onerror=alert(1)&gt;')
    expect(html).not.toContain('<b>delay_spike</b>')
    expect(html).toContain('&lt;b&gt;delay_spike&lt;/b&gt;')
    expect(html).toContain('<b>2026-08-29</b>')
    expect(html).toContain('rows=123')
  })

  it('shows normal state without anomaly fields', () => {
    const html = trendTooltipHtml({ dt: '2026-12-21', row_count: 600, is_anomaly: false }, (v) => String(v))
    expect(html).toContain('正常')
    expect(html).not.toContain('异常：')
  })

  it('escapes anomalous scatter point tooltip', () => {
    const html = anomalyPointTooltipHtml(
      { dt: '2026-08-29', fault: '<script>alert(1)</script>', type: 'a<b>', rowCount: 12 },
      0.8123,
      (v) => String(v),
    )
    expect(html).not.toContain('<script>')
    expect(html).toContain('&lt;script&gt;alert(1)&lt;/script&gt;')
    expect(html).toContain('a&lt;b&gt;')
    expect(html).toContain('0.8123')
  })

  it('escapes feature / direction / business_dimension in the SHAP tooltip', () => {
    const html = shapTooltipHtml(
      {
        feature: '<svg onload=alert(1)>',
        direction: '<i>increases</i>',
        business_dimension: 'upstream_delay',
        contribution: '76.9%',
        shap_value: 0.51,
      },
      'fallback',
      '1%',
    )
    expect(html).not.toContain('<svg')
    expect(html).toContain('&lt;svg onload=alert(1)&gt;')
    expect(html).not.toContain('<i>')
    expect(html).toContain('&lt;i&gt;increases&lt;/i&gt;')
    expect(html).toContain('业务维度：upstream_delay')
    expect(html).toContain('shap_value：0.51')
  })

  it('falls back to ECharts name/value when raw fields are missing', () => {
    const html = shapTooltipHtml({}, 'delay_rate', '12.3%')
    expect(html).toContain('<b>delay_rate</b>')
    expect(html).toContain('贡献：12.3%')
  })
})