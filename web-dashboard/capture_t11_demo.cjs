/**
 * T11 离线演示 GIF 的原始帧采集脚本（无头 Chrome，约 60 秒，1440×900 视口）。
 *
 * 依赖：playwright-core（不写入 package.json；可在临时目录 npm i playwright-core 后运行）
 *   $env:PLAYWRIGHT_CORE="$env:TEMP\t10-pw\node_modules\playwright-core"
 *   $env:NODE_PATH="$env:TEMP\t10-pw\node_modules"
 *   node web-dashboard\capture_t11_demo.cjs
 *
 * 输出：$env:OUT_DIR（默认 %TEMP%\t11-demo-frames）下的 frame_*.jpg + meta.json；
 *       随后由 web-dashboard/build_demo_gif.py 合成 docs/assets/demo_60s.gif。
 * 说明：仅操作 DRILL 隔离记录（前端 run_id 前缀 t10-ui-*）并在结束时关闭降级开关；录制后由 verify_t11.py 统一清理 t10-% / t11-% 演练行。
 */
const { chromium } = require(process.env.PLAYWRIGHT_CORE || 'playwright-core')
const fs = require('fs')
const path = require('path')

const CHROME = process.env.CHROME_PATH || 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe'
const BASE = process.env.WEB_BASE_URL || 'http://localhost:8080'
const OUT_DIR = process.env.OUT_DIR || path.join(process.env.TEMP, 't11-demo-frames')
const TOTAL_MS = Number(process.env.DEMO_TOTAL_MS || 60000)

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function main() {
  fs.rmSync(OUT_DIR, { recursive: true, force: true })
  fs.mkdirSync(OUT_DIR, { recursive: true })
  const meta = { base: BASE, started_at: new Date().toISOString(), viewport: { width: 1440, height: 900 }, actions: [], frames: [], console_errors: [], page_errors: [], request_failures: [] }

  const browser = await chromium.launch({ executablePath: CHROME, headless: true, args: ['--no-sandbox', '--disable-gpu', '--force-device-scale-factor=1'] })
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 })
  const page = await context.newPage()
  page.setDefaultTimeout(25000)
  page.on('console', (m) => { if (m.type() === 'error') meta.console_errors.push(m.text().slice(0, 300)) })
  page.on('pageerror', (e) => meta.page_errors.push(String(e).slice(0, 300)))
  page.on('requestfailed', (r) => meta.request_failures.push(`${r.method()} ${r.url()} :: ${r.failure()?.errorText}`))

  let capturing = true
  let frameIndex = 0
  const t0 = Date.now()
  const elapsed = () => Date.now() - t0
  const at = async (sec) => { const wait = sec * 1000 - elapsed(); if (wait > 0) await sleep(wait) }
  const log = (name) => meta.actions.push({ name, t_ms: elapsed() })
  const scrollToText = async (text, block = 'start') => {
    const loc = page.getByText(text, { exact: false }).first()
    await loc.evaluate((el, b) => el.scrollIntoView({ behavior: 'smooth', block: b }), block).catch(() => {})
  }

  const captureLoop = (async () => {
    while (capturing && elapsed() < TOTAL_MS) {
      const ts = elapsed()
      try {
        const buf = await page.screenshot({ type: 'jpeg', quality: 82 })
        const file = `frame_${String(frameIndex).padStart(4, '0')}.jpg`
        fs.writeFileSync(path.join(OUT_DIR, file), buf)
        meta.frames.push({ file, t_ms: ts })
        frameIndex += 1
      } catch (e) {
        // page may be mid-navigation; skip this tick
      }
      const spent = elapsed() - ts
      const wait = Math.max(0, 700 - spent)
      if (wait > 0) await sleep(wait)
    }
  })()

  // ---- timeline (seconds) ----
  await page.goto(BASE + '/', { waitUntil: 'networkidle', timeout: 45000 })
  await page.waitForSelector('text=多源 ETL 调度面板', { timeout: 15000 })
  log('initial_load')
  await at(5.0)

  await scrollToText('数据质量六维雷达'); log('scroll_quality'); await at(9.5)
  await scrollToText('日分区趋势与 Spark 调优对比'); log('scroll_trend_spark'); await at(14.0)
  await scrollToText('AI 异动归因摘要'); log('scroll_rca'); await at(17.0)

  // trigger live RCA analyze on anomaly date 2026-11-24 (DRILL, front-end run_id t10-ui-*)
  await page.getByRole('button', { name: /2026-11-24/ }).first().click()
  await page.waitForTimeout(300)
  const [analyzeResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/rca/analyze') && r.request().method() === 'POST', { timeout: 25000 }),
    page.getByRole('button', { name: '触发 RCA 诊断' }).click(),
  ])
  const analyzeJson = await analyzeResp.json()
  meta.analyze = { status: analyzeResp.status(), report_id: analyzeJson.report_id, mode: analyzeJson.mode, guardrail_status: analyzeJson.guardrail_status, dt: analyzeJson.dt, table: analyzeJson.table }
  log('rca_analyze_done')
  await page.waitForTimeout(800)
  await at(21.5)

  await scrollToText('TreeSHAP 因子贡献 Top3'); log('scroll_treeshap'); await at(26.0)

  // open attribution drawer
  await page.getByRole('button', { name: '打开归因抽屉' }).click()
  await page.waitForSelector('.el-drawer', { timeout: 10000 })
  log('drawer_open'); await at(28.5)
  await page.locator('.el-drawer').evaluate((el) => { el.scrollTop = el.scrollHeight }).catch(() => {})
  await page.waitForTimeout(600)
  log('drawer_scrolled'); await at(33.0)
  const chip = page.locator('.el-drawer .summary-md .cite-chip').first()
  if (await chip.count()) {
    await chip.click().catch(() => {})
    await page.waitForTimeout(500)
    log('citation_chip_clicked')
  }
  await at(35.5)
  await page.locator('.el-drawer__close-btn').click().catch(() => {})
  await page.waitForTimeout(700)
  log('drawer_closed'); await at(37.0)

  // demo fallback switch ON
  await page.evaluate(() => window.scrollTo({ top: 0, behavior: 'smooth' }))
  await page.waitForTimeout(600)
  const demoSwitch = page.locator('[data-testid="demo-switch"]').first()
  const [demoOnResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/demo/simulate-fallback') && r.request().method() === 'POST', { timeout: 20000 }),
    demoSwitch.click(),
  ])
  const demoOn = await demoOnResp.json()
  meta.demo_on = { status: demoOnResp.status(), report_id: demoOn.report_id, demo_fallback_active: demoOn.demo_fallback_active, fallback_reason: demoOn.evidence?.guardrail?.fallback_reason }
  await page.waitForFunction(() => document.body.innerText.includes('降级演示中（DRILL）'), { timeout: 8000 }).catch(() => {})
  log('demo_switch_on'); await at(40.0)
  await scrollToText('AI 异动归因摘要'); log('scroll_rca_demo'); await at(45.0)

  // demo fallback switch OFF
  await page.evaluate(() => window.scrollTo({ top: 0, behavior: 'smooth' }))
  await page.waitForTimeout(600)
  const [demoOffResp] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/demo/simulate-fallback') && r.request().method() === 'POST', { timeout: 20000 }),
    demoSwitch.click(),
  ])
  const demoOff = await demoOffResp.json()
  meta.demo_off = { status: demoOffResp.status(), report_id: demoOff.report_id, demo_fallback_active: demoOff.demo_fallback_active }
  await page.waitForFunction(() => !document.body.innerText.includes('降级演示中（DRILL）'), { timeout: 8000 }).catch(() => {})
  log('demo_switch_off'); await at(47.5)

  // dt switch: 2026-12-17 (anomaly day without gate snapshot) then back to 2026-12-21
  try {
    await page.locator('.topbar .el-select').first().click()
    await page.waitForTimeout(400)
    const opt1 = page.locator('.el-select-dropdown__item', { hasText: '2026-12-17' }).first()
    const [ovResp] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/api/dashboard/overview') && r.url().includes('dt=2026-12-17'), { timeout: 20000 }),
      opt1.click(),
    ])
    meta.dt_switch_1 = { status: ovResp.status(), dt: '2026-12-17' }
    log('dt_switch_2026_12_17')
  } catch (e) { meta.dt_switch_1_error = String(e).slice(0, 200) }
  await at(51.0)
  try {
    await page.locator('.topbar .el-select').first().click()
    await page.waitForTimeout(400)
    const opt2 = page.locator('.el-select-dropdown__item', { hasText: '2026-12-21' }).first()
    const [ovResp2] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/api/dashboard/overview') && r.url().includes('dt=2026-12-21'), { timeout: 20000 }),
      opt2.click(),
    ])
    meta.dt_switch_2 = { status: ovResp2.status(), dt: '2026-12-21' }
    log('dt_switch_2026_12_21')
  } catch (e) { meta.dt_switch_2_error = String(e).slice(0, 200) }
  await at(53.0)

  await scrollToText('口径与数据来源脚注'); log('scroll_footnotes'); await at(56.5)
  await page.evaluate(() => window.scrollTo({ top: 0, behavior: 'smooth' }))
  log('scroll_top_final')
  await at(60.0)

  capturing = false
  await captureLoop
  await browser.close()
  meta.duration_ms = elapsed()
  meta.frame_count = meta.frames.length
  meta.finished_at = new Date().toISOString()
  fs.writeFileSync(path.join(OUT_DIR, 'meta.json'), JSON.stringify(meta, null, 2))
  console.log(JSON.stringify({ out_dir: OUT_DIR, duration_ms: meta.duration_ms, frame_count: meta.frame_count, analyze: meta.analyze, demo_on: meta.demo_on, demo_off: meta.demo_off, dt_switch_1: meta.dt_switch_1, dt_switch_2: meta.dt_switch_2, console_errors: meta.console_errors, page_errors: meta.page_errors, request_failures: meta.request_failures }, null, 2))
}

main().catch((err) => { console.error(String(err && err.stack ? err.stack : err)); process.exit(1) })