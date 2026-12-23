import { describe, expect, it } from 'vitest'
import { escapeHtml, renderInline, renderSummaryMarkdown, stripSqlSection } from '../src/utils/markdown.js'

const SAMPLE = `## 结论（规则模板降级）
分区 2026-10-26 的 \`dwd_order_wide\` 判定为「履约延迟率飙升」异动（异常分 0.8405）。
本次为 \`RULE_FALLBACK\` 降级输出，护栏状态 \`TIMEOUT_FALLBACK\`。

## 归因证据（TreeSHAP Top3 / 证据包）
1. \`delay_rate\`（业务维度 \`upstream_delay\`），贡献 76.9%
2. \`row_count\`（业务维度 \`order_volume\`），贡献 8.7%
- [DOC-METRIC-04] 履约延迟率（docs/metrics_dictionary.md，相似度 0.9776）
- [SOP-007] 履约延迟异常处置（\`[CASE-006]\`）
- [CASE-006] 履约延迟异常（\`delay_spike\`）

## 建议排查 SQL（sqlglot 只读门禁已校验）
\`\`\`sql
SELECT COUNT(*) FROM dwd_order_wide WHERE dt = '2026-10-26' LIMIT 20;
\`\`\`
`

describe('markdown renderer', () => {
  it('escapes raw HTML to prevent XSS', () => {
    expect(escapeHtml('<script>alert(1)</script>')).toBe('&lt;script&gt;alert(1)&lt;/script&gt;')
    const html = renderSummaryMarkdown('<img src=x onerror=alert(1)> **bold**')
    expect(html).not.toContain('<img')
    expect(html).toContain('&lt;img')
    expect(html).toContain('<strong>bold</strong>')
  })

  it('renders headings, bold, inline code, lists and code fences', () => {
    const html = renderSummaryMarkdown(SAMPLE)
    expect(html).toContain('md-heading')
    expect(html).toContain('结论（规则模板降级）')
    expect(html).toContain('<ol class="md-list">')
    expect(html).toContain('<ul class="md-list">')
    expect(html).toContain('<code>dwd_order_wide</code>')
    expect(html).toContain('<pre class="md-code md-code-sql"><code>')
    expect(html).toContain('LIMIT 20;')
  })

  it('turns [DOC-xxx]/[CASE-xxx]/[SOP-xxx] citations into clickable chips', () => {
    const html = renderSummaryMarkdown(SAMPLE)
    expect(html).toContain('data-citation="DOC-METRIC-04"')
    expect(html).toContain('data-citation="SOP-007"')
    expect(html).toContain('data-citation="CASE-006"')
    expect(html).toContain('>[DOC-METRIC-04]</button>')
    expect(renderInline('见 **加粗** 与 [SOP-001]')).toContain('data-citation="SOP-001"')
  })

  it('strips the duplicated suggested SQL section from summary', () => {
    const stripped = stripSqlSection(SAMPLE, "SELECT COUNT(*) FROM dwd_order_wide WHERE dt = '2026-10-26' LIMIT 20")
    expect(stripped).not.toContain('建议排查 SQL')
    expect(stripped).not.toContain('```sql')
    expect(stripped).toContain('归因证据')
    expect(stripped).toContain('[CASE-006]')
  })

  it('keeps summary intact when SQL differs or is absent', () => {
    const md = '## 结论\n正常摘要\n\n## 建议排查 SQL\n```sql\nSELECT 1 LIMIT 1;\n```'
    expect(stripSqlSection(md, 'SELECT COUNT(*) FROM dwd_order_wide LIMIT 20;')).not.toContain('SELECT 1')
    expect(stripSqlSection('## 结论\n正文', '')).toBe('## 结论\n正文')
  })

  it('handles empty and null input safely', () => {
    expect(renderSummaryMarkdown('')).toBe('')
    expect(renderSummaryMarkdown(null)).toBe('')
    expect(stripSqlSection(null, null)).toBe('')
  })
})