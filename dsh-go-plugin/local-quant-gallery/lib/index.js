// local-quant-gallery —— 独立的“交易图谱”原生面板：直接看图，不依赖网页。
import { appendFileSync, copyFileSync, existsSync, mkdirSync, readFileSync, statSync } from 'node:fs'
import { basename, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

export const name = 'local-quant-gallery'

const BASE = '/root/workspace/chanlun-quant'
const STATE = `${BASE}/state/state.json`
const GALLERY = 'http://127.0.0.1:8779/trades/'
const LOG = `${BASE}/state/gallery-plugin.log`
const PLUGIN_DIR = dirname(dirname(fileURLToPath(import.meta.url)))
const ASSET_DIR = `${PLUGIN_DIR}/assets/trades`

function log(msg) {
  try {
    appendFileSync(LOG, `${new Date().toISOString()} [gallery] ${msg}\n`)
  } catch (_) {}
}

function readState() {
  try {
    return JSON.parse(readFileSync(STATE, 'utf8'))
  } catch (_) {
    return null
  }
}

function cst(ts) {
  const n = Number(ts)
  if (!Number.isFinite(n) || n <= 0) return '—'
  return new Date((n + 8 * 3600) * 1000).toISOString().slice(5, 16).replace('T', ' ')
}

function money(v) {
  const n = Number(v)
  if (!Number.isFinite(n)) return '—'
  return n.toLocaleString('en-US', { maximumFractionDigits: 2 })
}

function syncChart(chartPath) {
  if (!chartPath) return null
  const rel = String(chartPath).replace(/^\/+/, '')
  const src = `${BASE}/reports/${rel}`
  const name = basename(rel)
  if (!name || !existsSync(src)) return null
  try {
    mkdirSync(ASSET_DIR, { recursive: true })
    const dest = `${ASSET_DIR}/${name}`
    const s = statSync(src)
    const d = existsSync(dest) ? statSync(dest) : null
    if (!d || d.size !== s.size || d.mtimeMs < s.mtimeMs) copyFileSync(src, dest)
    return `asset:trades/${name}`
  } catch (_) {
    return null
  }
}

export function apply(ctx) {
  log('apply')
  ctx.inject(['dshGo'], (ctx) => {
    ctx.dshGo.panel('qhistory', {
      view: () => ({
        type: 'stack',
        v: 2,
        title: '交易图谱',
        children: [
          {
            type: 'metric',
            label: '已平仓',
            value: { $: 'data.count' },
            tone: { $: 'data.tone' },
            caption: { $: 'data.caption' },
          },
          { type: 'gallery', items: { $: 'data.items' }, columns: 2, aspect: 1.6 },
          { type: 'callout', text: { $: 'data.note' }, tone: 'info' },
          {
            type: 'actions',
            items: [
              { label: '刷新', action: 'refresh' },
              { label: '复制画廊链接', action: 'copy_gallery', style: 'primary' },
            ],
          },
        ],
      }),
      data: (scope, emit) => {
        let alive = true
        const push = () => {
          if (!alive) return
          const state = readState()
          const trades = (state?.trades || [])
            .filter((t) => t && typeof t === 'object')
            .sort((a, b) => Number(b.exit_ts || 0) - Number(a.exit_ts || 0))
          const pnl = trades.reduce((sum, t) => sum + Number(t.pnl || 0), 0)
          const incomplete = trades.filter((t) => !t.snapshot_complete).length
          const items = []
          for (const t of trades.slice(0, 24)) {
            const src = syncChart(t.chart_path)
            if (!src) continue
            const short = String(t.symbol || '').replace(/USDT$/, '')
            const status = t.snapshot_complete ? '' : ' · 待补全'
            items.push({
              src,
              alt: `${t.symbol || ''} ${cst(t.exit_ts)}`,
              caption: `${cst(t.exit_ts)} ${short} ${Number(t.pnl) >= 0 ? '+' : ''}${money(t.pnl)}${status}`,
            })
          }
          emit({
            count: String(trades.length),
            tone: pnl >= 0 ? 'good' : 'bad',
            caption: `累计 ${pnl >= 0 ? '+' : ''}${money(pnl)} USDT · 共 ${trades.length} 笔`,
            items,
            note: items.length
              ? '点任意图片全屏查看，长按可保存；图片随平仓自动加入。' +
                (incomplete ? ` 另有 ${incomplete} 张待补全（离场满 90 根自动重绘）。` : '')
              : '还没有可显示的 K 线图。',
          })
        }
        push()
        const timer = setInterval(push, 20000)
        return () => {
          alive = false
          clearInterval(timer)
        }
      },
      actions: {
        refresh: () => ({ refresh: true }),
        copy_gallery: () => ({ copy: GALLERY, toast: '画廊链接已复制' }),
      },
    })
  })
}
