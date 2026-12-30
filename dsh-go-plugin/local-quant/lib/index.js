// local-quant —— 只保留「量化状态条」（点按 = 打开监控的量化页）。
// 量化页面/持仓/交易历史已合并进缠论监控（/m/ 的「量化」tab）；
// DSH Go 里不再重复面板，避免两套 UI 和两套轮询。
// 「打开监控」胶囊已移除（与 local-chanlun 的「缠论」入口重叠）；
// 打开监控页的按钮移到 local-chanlun 的原生面板里。
import { spawn } from 'node:child_process'
import { request as httpRequest } from 'node:http'
import { appendFileSync, existsSync, readFileSync, statSync } from 'node:fs'

export const name = 'local-quant'

const BASE = '/root/workspace/chanlun-quant'
const SERVICE = `${BASE}/scripts/paper_service.sh`
const STATUS = `${BASE}/state/status.json`
const LOG = `${BASE}/state/plugin.log`
const MONITOR_URL = 'http://127.0.0.1:8765/m/#/quant'

function log(msg) {
  try { appendFileSync(LOG, `${new Date().toISOString()} [plugin] ${msg}\n`) } catch (_) {}
}

function spawnDetached(bin, args) {
  try {
    const child = spawn(bin, args, { detached: true, stdio: 'ignore', cwd: BASE, env: { ...process.env } })
    child.unref()
    return true
  } catch (err) {
    log(`spawn 失败 ${bin} ${args.join(' ')}: ${err}`)
    return false
  }
}

function readStatus() {
  try {
    const st = JSON.parse(readFileSync(STATUS, 'utf8'))
    st.age = (Date.now() - statSync(STATUS).mtimeMs) / 1000
    return st
  } catch (_) {
    return null
  }
}

function signedPct(v) {
  const n = Number(v)
  if (!Number.isFinite(n)) return '—'
  return `${n >= 0 ? '+' : ''}${n.toFixed(2)}%`
}

// 点「量化」状态条 → 发一条 localhost 通知，点通知由 App 打开监控的量化页。
// DSH 插件 effect 没有「打开任意本地 URL」，这是现有可用的直达路径。
function pushMonitorNotice() {
  return new Promise((resolve) => {
    const payload = JSON.stringify({
      title: '📊 打开量化页',
      text: '点这条通知打开监控的「量化」页（持仓/权益曲线/统计/调整）',
      url: MONITOR_URL,
      ts: Date.now(),
    })
    const req = httpRequest({
      host: '127.0.0.1', port: 8899, path: '/notify', method: 'POST',
      headers: { 'content-type': 'application/json; charset=utf-8',
                 'content-length': Buffer.byteLength(payload) },
      timeout: 2500,
    }, (res) => {
      res.resume()
      resolve(res.statusCode === 200)
    })
    req.on('error', () => resolve(false))
    req.on('timeout', () => { try { req.destroy() } catch (_) {} resolve(false) })
    req.end(payload)
  })
}

export function apply(ctx) {
  if (existsSync(BASE) && existsSync(SERVICE)) {
    spawnDetached('/bin/bash', [SERVICE, 'start'])
    log('引擎启动：已触发 paper_service.sh start')
  }

  ctx.inject(['dshGo'], (ctx) => {
    // 输入框上方状态条：权益 / 仓位数
    ctx.dshGo.strip('equity', (scope, emit) => {
      let alive = true
      const tick = () => {
        if (!alive) return
        const st = readStatus()
        if (!st) { emit({ text: '量化 ○ 未启动', tone: 'bad', icon: 'chart' }); return }
        if (st.age > 180) { emit({ text: '量化 ○ 已停', tone: 'bad', icon: 'chart' }); return }
        if (st.halted) {
          emit({ text: `量化 ⏸ ${signedPct(st.return_pct)}`, tone: 'warn', icon: 'chart' })
          return
        }
        const pos = (st.positions || []).length
        emit({
          text: `量化 ${signedPct(st.return_pct)} · ${pos}仓`,
          tone: Number(st.return_pct) >= 0 ? 'good' : 'bad',
          icon: 'chart',
        })
      }
      tick()
      const timer = setInterval(tick, 30000)
      return () => { alive = false; clearInterval(timer) }
    })

    // 状态条点按：发通知直达监控量化页（「打开监控」胶囊已移除）
    const openMonitor = () => {
      pushMonitorNotice()
      return { toast: '已发通知，点通知打开量化页' }
    }
    ctx.dshGo.on('equity', openMonitor)
  })
}
