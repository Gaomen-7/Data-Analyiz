// 轻量、确定性的摘要 Markdown 渲染器（不引第三方 markdown 依赖；全部内容先转义，防 XSS）
// 支持：#/##/### 标题、**加粗**、`行内代码`、``` 代码块、有序/无序列表、
// 以及可点击的 [DOC-xxx] / [CASE-xxx] / [SOP-xxx] 引用脚注芯片（data-citation 属性）。

const CITATION_TOKEN = '(?:DOC-[A-Z]+-\\d+|CASE-\\d+|SOP-\\d+)'

export function escapeHtml(text) {
  return String(text ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
}

// ECharts tooltip 的 HTML 拼接：后端返回的 dt / fault_label / feature / direction 等字段一律先转义再插值
export function trendTooltipHtml(t, formatRowCount = (v) => v) {
  if (!t) return ''
  const lines = [`<b>${escapeHtml(t.dt)}</b>`, `分区行数：${escapeHtml(formatRowCount(t.row_count))}`]
  if (t.is_anomaly) {
    lines.push(`<span style="color:#d93025">异常：${escapeHtml(t.fault_label || t.anomaly_type)}</span>`)
    lines.push(`anomaly_type：${escapeHtml(t.anomaly_type)}`)
    lines.push(`异常分：${escapeHtml(t.anomaly_score)}（overt=${escapeHtml(t.overt)}）`)
  } else {
    lines.push('状态：正常（未命中 T8 异常标注）')
  }
  return lines.join('<br/>')
}

export function anomalyPointTooltipHtml(d, score, formatRowCount = (v) => v) {
  const item = d || {}
  return `<b>${escapeHtml(item.dt || '')}</b><br/>${escapeHtml(item.fault || '')}（${escapeHtml(item.type || '')}）<br/>异常分：${escapeHtml(score)}<br/>行数：${escapeHtml(formatRowCount(item.rowCount))}`
}

export function shapTooltipHtml(r, fallbackName = '', fallbackContribution = '') {
  const item = r || {}
  const dim = item.business_dimension ? `业务维度：${escapeHtml(item.business_dimension)}` : ''
  const dir = item.direction ? `方向：${escapeHtml(item.direction)}` : ''
  const shap = item.shap_value !== null && item.shap_value !== undefined ? `shap_value：${escapeHtml(item.shap_value)}` : ''
  return [
    `<b>${escapeHtml(item.feature || fallbackName || '')}</b>`,
    `贡献：${escapeHtml(item.contribution || fallbackContribution || '')}`,
    dim,
    dir,
    shap,
  ]
    .filter(Boolean)
    .join('<br/>')
}

function citationChip(token) {
  const code = String(token).replace(/^\[/, '').replace(/\]$/, '')
  return `<button type="button" class="cite-chip" data-citation="${escapeHtml(code)}" title="点击查看引用来源 ${escapeHtml(code)}">[${escapeHtml(code)}]</button>`
}

export function renderInline(raw) {
  const text = String(raw ?? '')
  const codeSpans = []
  // 1) 先抽取行内代码，避免其内部被 bold / 引用规则误处理
  let work = text.replace(/`([^`]+)`/g, (_, code) => {
    const idx = codeSpans.length
    codeSpans.push(code)
    return `\u0000CODE${idx}\u0000`
  })
  work = escapeHtml(work)

  // 2) 加粗
  work = work.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')

  // 3) 行内代码还原：若整段就是引用编号，则渲染为可点击脚注芯片
  work = work.replace(/\u0000CODE(\d+)\u0000/g, (_, idx) => {
    const code = codeSpans[Number(idx)]
    const m = String(code).trim().match(new RegExp(`^\\[?(${CITATION_TOKEN})\\]?$`))
    if (m) return citationChip(m[1])
    return `<code>${escapeHtml(code)}</code>`
  })

  // 4) 正文中的 [DOC-xxx] / [CASE-xxx] / [SOP-xxx] 全部转为可点击脚注芯片
  work = work.replace(new RegExp(`\\[(${CITATION_TOKEN})\\]`, 'g'), (_, code) => citationChip(code))
  return work
}

export function renderSummaryMarkdown(markdown) {
  const lines = String(markdown ?? '').replace(/\r\n/g, '\n').split('\n')
  const html = []
  let inCode = false
  let codeLang = ''
  let codeBuf = []
  let listType = null

  const closeList = () => {
    if (listType) {
      html.push(listType === 'ol' ? '</ol>' : '</ul>')
      listType = null
    }
  }

  for (const line of lines) {
    const fence = line.match(/^\s*```(.*)$/)
    if (fence) {
      if (!inCode) {
        closeList()
        inCode = true
        codeLang = String(fence[1] || '').trim()
        codeBuf = []
      } else {
        const body = codeBuf.join('\n')
        html.push(`<pre class="md-code${codeLang ? ` md-code-${escapeHtml(codeLang)}` : ''}"><code>${escapeHtml(body)}</code></pre>`)
        inCode = false
        codeLang = ''
        codeBuf = []
      }
      continue
    }
    if (inCode) {
      codeBuf.push(line)
      continue
    }

    const trimmed = line.trim()
    if (!trimmed) {
      closeList()
      continue
    }
    const heading = trimmed.match(/^(#{1,4})\s+(.*)$/)
    if (heading) {
      closeList()
      const level = Math.min(heading[1].length + 1, 5) // ## → h3，适配面板字号层级
      html.push(`<h${level} class="md-heading">${renderInline(heading[2])}</h${level}>`)
      continue
    }
    const ol = trimmed.match(/^(\d+)\.\s+(.*)$/)
    if (ol) {
      if (listType !== 'ol') {
        closeList()
        html.push('<ol class="md-list">')
        listType = 'ol'
      }
      html.push(`<li>${renderInline(ol[2])}</li>`)
      continue
    }
    const ul = trimmed.match(/^[-*]\s+(.*)$/)
    if (ul) {
      if (listType !== 'ul') {
        closeList()
        html.push('<ul class="md-list">')
        listType = 'ul'
      }
      html.push(`<li>${renderInline(ul[1])}</li>`)
      continue
    }
    closeList()
    html.push(`<p class="md-p">${renderInline(trimmed)}</p>`)
  }
  if (inCode) {
    html.push(`<pre class="md-code"><code>${escapeHtml(codeBuf.join('\n'))}</code></pre>`)
  }
  closeList()
  return html.join('\n')
}

// 去掉摘要末尾的「建议排查 SQL」章节（该章节与下方带复制按钮的 SQL 卡片重复展示）
export function stripSqlSection(markdown, suggestedSql) {
  const md = String(markdown ?? '')
  if (!md) return ''
  const sqlBody = String(suggestedSql || '').trim().replace(/;\s*$/, '')
  const lines = md.replace(/\r\n/g, '\n').split('\n')
  const out = []
  let skipping = false
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i]
    const isSectionHeading = /^#{1,4}\s+.*(建议排查\s*SQL|排查\s*SQL|suggested[_\s]?sql)/i.test(line.trim())
    const isFenceHeading = /^#{1,4}\s+/.test(line.trim())
    if (isSectionHeading) {
      skipping = true
      continue
    }
    if (skipping && isFenceHeading) {
      skipping = false
    }
    if (skipping) continue
    // 若摘要中直接包含相同 SQL 代码块（无标题），也跳过该代码块
    if (sqlBody && /^\s*```/.test(line)) {
      const block = [line]
      let j = i + 1
      while (j < lines.length && !/^\s*```/.test(lines[j])) {
        block.push(lines[j])
        j += 1
      }
      if (j < lines.length) block.push(lines[j])
      const inner = block.slice(1, -1).join('\n').trim().replace(/;\s*$/, '')
      if (inner === sqlBody) {
        i = j
        continue
      }
    }
    out.push(line)
  }
  return out.join('\n').trim()
}