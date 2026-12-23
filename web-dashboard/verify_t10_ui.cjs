/**
 * T10 看板浏览器端（无头 Chrome）全链路验收脚本（可选补充证据，输出 ui_check_result.json）。
 * 依赖：playwright-core（不写入 package.json，避免增大镜像构建；可在临时目录 npm i playwright-core 后通过
 *   PLAYWRIGHT_CORE=<临时目录>/node_modules/playwright-core NODE_PATH=<临时目录>/node_modules node verify_t10_ui.cjs 运行）。
 * 校验：四视图渲染、真实接口 /api/overview 与 /api/health 加载、交互触发 /api/rca/analyze（DRILL + X-Run-Id: t10-ui-*）、
 *       demo 降级开关 /api/demo/simulate-fallback 开/关、TreeSHAP 归因抽屉、[CASE-xxx]/[SOP-xxx] 引用渲染与点击、dt 切换；
 *       要求零 console error / page error / request failure。
 * 产生的 t10-ui-* DRILL 记录由 verify_t10.py 清理（run_id LIKE 't10-%'），不污染 PROD 基线。
 */
const { chromium } = require(process.env.PLAYWRIGHT_CORE || 'playwright-core')
const fs = require('fs')
const path = require('path')

const CHROME = process.env.CHROME_PATH || 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe'
const BASE = process.env.WEB_BASE_URL || 'http://localhost:8080'
const OUT_DIR = process.env.OUT_DIR || path.join(process.env.TEMP, 't10-pw')
const result = {
  base: BASE,
  console_errors: [],
  console_warnings: [],
  page_errors: [],
  request_failures: [],
  api_responses: [],
  checks: {},
  interactions: {},
}

function check(name, cond, detail) {
  result.checks[name] = { passed: Boolean(cond), detail: detail === undefined ? '' : detail }
}

let browser = null

async function main() {
  browser = await chromium.launch({ executablePath: CHROME, headless: true, args: ['--no-sandbox', '--disable-gpu'] })
  const context = await browser.newContext({ viewport: { width: 1680, height: 1200 }, deviceScaleFactor: 1 })
  const page = await context.newPage()
  page.setDefaultTimeout(20000)
  page.on('console', (msg) => {
    if (msg.type() === 'error') result.console_errors.push(msg.text().slice(0, 500))
    else if (msg.type() === 'warning') result.console_warnings.push(msg.text().slice(0, 300))
  })
  page.on('pageerror', (err) => result.page_errors.push(String(err).slice(0, 500)))
  page.on('requestfailed', (req) => result.request_failures.push(`${req.method()} ${req.url()} :: ${req.failure()?.errorText}`))
  page.on('response', async (resp) => {
    const url = resp.url()
    if (url.includes('/api/')) {
      const entry = { method: resp.request().method(), url: url.replace(BASE, ''), status: resp.status() }
      if (resp.request().method() === 'POST') {
        const h = resp.request().headers()
        entry.headers = { 'x-record-class': h['x-record-class'], 'x-run-id': h['x-run-id'] }
        try { entry.post_body = JSON.parse(resp.request().postData() || '{}') } catch (e) { entry.post_body = null }
      }
      result.api_responses.push(entry)
    }
  })

  await page.goto(BASE + '/', { waitUntil: 'networkidle', timeout: 45000 })
  await page.waitForSelector('text=多源 ETL 调度面板', { timeout: 15000 })
  await page.waitForTimeout(1000)

  const text1 = await page.locator('body').innerText()
  check('title_rendered', text1.includes('BigData Governance · AI-Ops 治理看板'))
  check('etl_panel_rendered', text1.includes('多源 ETL 调度面板') && text1.includes('多源抽取 → ODS'))
  check('quality_panel_rendered', text1.includes('数据质量六维雷达') && text1.includes('100.0'))
  check('trend_spark_rendered', text1.includes('日分区趋势与 Spark 调优对比') && text1.includes('Spark 倾斜调优 A/B 对比'))
  check('rca_panel_rendered', text1.includes('AI 异动归因摘要') && text1.includes('履约延迟率飙升'))
  check('guardrail_badges_rendered', text1.includes('RULE_FALLBACK') && text1.includes('TIMEOUT_FALLBACK'))
  check('citation_rendered', text1.includes('[DOC-METRIC-04]') || text1.includes('[CASE-006]'))
  check('degraded_banner_rendered', text1.includes('不是大模型生成的结论'))
  check('source_tag_rendered', text1.includes('SYNTHETIC_OLIST_SCHEMA'))
  check('footnotes_rendered', text1.includes('口径与数据来源脚注'))
  check('demo_switch_present', (await page.locator('[data-testid="demo-switch"]').count()) === 1)
  const canvasCount = await page.locator('canvas').count()
  check('canvas_count', canvasCount >= 3, `canvas=${canvasCount}`)
  await page.screenshot({ path: path.join(OUT_DIR, 't10_initial.png'), fullPage: true })

  // ---- interaction 1: choose anomaly date 2026-11-24 and trigger real RCA analyze
  await page.getByRole('button', { name: /2026-11-24/ }).first().click()
  await page.waitForTimeout(200)
  const [analyzeResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/rca/analyze') && r.request().method() === 'POST', { timeout: 20000 }),
    page.getByRole('button', { name: '触发 RCA 诊断' }).click(),
  ])
  const analyzeJson = await analyzeResp.json()
  const analyzeHeaders = analyzeResp.request().headers()
  await page.waitForFunction((rid) => document.body.innerText.includes(`report_id #${rid}`), analyzeJson.report_id, { timeout: 8000 })
  await page.waitForTimeout(900)
  const text2 = await page.locator('body').innerText()
  check('analyze_http_200', analyzeResp.status() === 200, `status=${analyzeResp.status()}`)
  check('analyze_record_class_drill', analyzeHeaders['x-record-class'] === 'DRILL', analyzeHeaders['x-record-class'])
  check('analyze_run_id_isolated', String(analyzeHeaders['x-run-id'] || '').startsWith('t10-ui-'), analyzeHeaders['x-run-id'])
  check('analyze_mode_rule_fallback', analyzeJson.mode === 'RULE_FALLBACK')
  check('analyze_evidence_shap', Array.isArray(analyzeJson.evidence?.shap_top3) && analyzeJson.evidence.shap_top3.length >= 1)
  check('analyze_citations', Array.isArray(analyzeJson.citations) && analyzeJson.citations.length >= 1, analyzeJson.citations?.join(','))
  check('analyze_ui_live_tag', text2.includes('实时诊断结果（DRILL 演练）'))
  check('analyze_ui_report_id', text2.includes(`report_id #${analyzeJson.report_id}`))
  check('analyze_ui_meta_normalized', text2.includes('2026-11-24 · dwd_order_wide') && text2.includes('record_class DRILL'))
  check('analyze_ui_summary', text2.includes('分区行数骤降') || text2.includes('分区行数异常波动'))
  check('analyze_ui_tree_shap_chart', text2.includes('TreeSHAP 因子贡献 Top3'))
  result.interactions.analyze = {
    status: analyzeResp.status(),
    report_id: analyzeJson.report_id,
    mode: analyzeJson.mode,
    guardrail_status: analyzeJson.guardrail_status,
    citations: analyzeJson.citations,
    shap_top3_features: (analyzeJson.evidence?.shap_top3 || []).map((x) => x.feature),
    headers: { record_class: analyzeHeaders['x-record-class'], run_id: analyzeHeaders['x-run-id'] },
  }
  await page.screenshot({ path: path.join(OUT_DIR, 't10_analyze.png'), fullPage: true })

  // ---- interaction 2: toggle demo fallback switch on then off
  const demoSwitch = page.locator('[data-testid="demo-switch"]').first()
  const [demoOnResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/demo/simulate-fallback') && r.request().method() === 'POST', { timeout: 20000 }),
    demoSwitch.click(),
  ])
  const demoOn = await demoOnResp.json()
  await page.waitForFunction(() => document.body.innerText.includes('降级演示中（DRILL）'), { timeout: 8000 }).catch(() => {})
  await page.waitForTimeout(600)
  const text3 = await page.locator('body').innerText()
  check('demo_on_http_200', demoOnResp.status() === 200)
  check('demo_on_active', demoOn.demo_fallback_active === true, `ttl=${demoOn.demo_ttl_sec}`)
  check('demo_on_reason', demoOn.evidence?.guardrail?.fallback_reason === 'demo_fallback_switch_active', demoOn.evidence?.guardrail?.fallback_reason)
  check('demo_on_ui_banner', text3.includes('demo_fallback_switch_active'))
  check('demo_on_topbar_drill', text3.includes('降级演示中（DRILL）'))
  result.interactions.demo_on = {
    status: demoOnResp.status(), report_id: demoOn.report_id, demo_fallback_active: demoOn.demo_fallback_active,
    demo_ttl_sec: demoOn.demo_ttl_sec, fallback_reason: demoOn.evidence?.guardrail?.fallback_reason,
  }
  await page.screenshot({ path: path.join(OUT_DIR, 't10_demo_on.png'), fullPage: true })

  const [demoOffResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/demo/simulate-fallback') && r.request().method() === 'POST', { timeout: 20000 }),
    demoSwitch.click(),
  ])
  const demoOff = await demoOffResp.json()
  await page.waitForFunction(() => !document.body.innerText.includes('降级演示中（DRILL）'), { timeout: 8000 }).catch(() => {})
  await page.waitForTimeout(600)
  const text4 = await page.locator('body').innerText()
  check('demo_off_http_200', demoOffResp.status() === 200)
  check('demo_off_inactive', demoOff.demo_fallback_active === false)
  check('demo_off_ui_restored', !text4.includes('降级演示中（DRILL）'))
  result.interactions.demo_off = { status: demoOffResp.status(), report_id: demoOff.report_id, demo_fallback_active: demoOff.demo_fallback_active }

  // ---- interaction 3: open RCA detail drawer + click citation chip
  await page.getByRole('button', { name: '打开归因抽屉' }).click()
  await page.waitForSelector('.el-drawer', { timeout: 10000 })
  await page.waitForTimeout(800)
  const drawerText = await page.locator('.el-drawer').innerText()
  check('drawer_opened', drawerText.includes('护栏流水线明细') && drawerText.includes('evidence.guardrail'))
  check('drawer_copy_button', drawerText.includes('复制 SQL'))
  const chip = page.locator('.el-drawer .summary-md .cite-chip').first()
  if (await chip.count()) {
    await chip.click()
    await page.waitForTimeout(300)
    const drawerText2 = await page.locator('.el-drawer').innerText()
    check('drawer_citation_detail', drawerText2.includes('来源') && drawerText2.includes('相似度'))
  } else {
    check('drawer_citation_detail', false, 'no cite chip')
  }
  await page.screenshot({ path: path.join(OUT_DIR, 't10_drawer.png'), fullPage: false })
  await page.locator('.el-drawer__close-btn').click().catch(() => {})
  await page.waitForTimeout(700)

  // ---- interaction 4: switch dt via topbar select to 2026-12-17 (anomaly day) then back to 2026-12-21
  await page.locator('.topbar .el-select').first().click()
  await page.waitForTimeout(500)
  const opt = page.locator('.el-select-dropdown__item', { hasText: '2026-12-17' }).first()
  const [overviewResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/dashboard/overview') && r.url().includes('dt=2026-12-17'), { timeout: 20000 }),
    opt.click(),
  ])
  await page.waitForTimeout(1000)
  const text5 = await page.locator('body').innerText()
  check('dt_switch_overview_200', overviewResp.status() === 200)
  check('dt_switch_quality_empty_hint', text5.includes('该分区暂无质量门禁记录'))
  check('dt_switch_etl_updated', text5.includes('2026-12-17'))
  result.interactions.dt_switch = { status: overviewResp.status(), dt: '2026-12-17' }
  await page.screenshot({ path: path.join(OUT_DIR, 't10_dt_switch.png'), fullPage: true })

  await page.locator('.topbar .el-select').first().click()
  await page.waitForTimeout(500)
  await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/dashboard/overview') && r.url().includes('dt=2026-12-21'), { timeout: 20000 }),
    page.locator('.el-select-dropdown__item', { hasText: '2026-12-21' }).first().click(),
  ])
  await page.waitForTimeout(1000)
  const text6 = await page.locator('body').innerText()
  check('dt_back_quality_rendered', text6.includes('数据质量六维雷达') && text6.includes('100.0'))
  await page.screenshot({ path: path.join(OUT_DIR, 't10_final.png'), fullPage: true })

  check('no_console_errors', result.console_errors.length === 0, result.console_errors.slice(0, 3).join(' | '))
  check('no_page_errors', result.page_errors.length === 0, result.page_errors.slice(0, 3).join(' | '))
  check('no_request_failures', result.request_failures.length === 0, result.request_failures.slice(0, 3).join(' | '))
  result.all_checks_passed = Object.values(result.checks).every((c) => c.passed)
}

;(async () => {
  try {
    await main()
  } catch (err) {
    result.fatal = String(err && err.stack ? err.stack : err)
    result.all_checks_passed = false
  } finally {
    if (browser) {
      try { await browser.close() } catch (e) {}
    }
    result.finished_at = new Date().toISOString()
    fs.writeFileSync(path.join(OUT_DIR, 'ui_check_result.json'), JSON.stringify(result, null, 2))
    const failed = Object.entries(result.checks).filter(([, v]) => !v.passed).map(([k]) => k)
    console.log(JSON.stringify({ all_checks_passed: result.all_checks_passed, failed, fatal: result.fatal || null, console_errors: result.console_errors.slice(0, 3), page_errors: result.page_errors.slice(0, 3), request_failures: result.request_failures.slice(0, 3), interactions: result.interactions }, null, 2))
    process.exit(result.all_checks_passed ? 0 : 1)
  }
})()