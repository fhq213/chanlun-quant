"""每笔交易的 K 线快照：PNG 图 + 原始 K 线 JSON + 可浏览的 index.html。

设计
----
- 平仓时由 Engine 调用 `TradeSnapshotter.capture(trade)`；
- 自动补开仓前/平仓后的上下文 K 线（默认各 30/20 根），保证“交易全程”可视化；
- 图上标注：入场/出场、止损/止盈线、持仓区间阴影、MA5/10/20、成交量；
- 同时落一份 JSON（trade + bars + 当时的参数），以后可以重新渲染或做复盘；
- 所有图汇总到 `reports/trades/index.html`，手机浏览器直接翻看。

依赖：Pillow（仅渲染用；未安装时干净跳过，不影响交易）。
"""
from __future__ import annotations

import csv
import html
import json
import logging
import math
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from .config import Config
from .indicators import sma
from .market import Market
from .models import Trade
from .timeutil import fmt_cst, floor_bar, interval_seconds

log = logging.getLogger("cqt.snapshots")

try:  # 可选依赖：缺失时快照功能自动关闭
    from PIL import Image, ImageDraw, ImageFont
    HAS_PIL = True
except Exception:  # noqa: BLE001
    HAS_PIL = False

FONT_CANDIDATES = [
    "/system/fonts/NotoSansCJK-Regular.ttc",
    "/system/fonts/NotoSansSC-Regular.otf",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
]

BG = "#0f141c"
PANEL = "#141b25"
GRID = "#26303d"
TEXT = "#dbe4f0"
MUTED = "#8fa0b5"
UP = "#ef5350"        # A 股/国内习惯：红涨
DOWN = "#26a69a"      # 绿跌
ENTRY = "#4fc3f7"
EXIT = "#ffb74d"
STOP = "#ef5350"
TP = "#66bb6a"
MA_COLORS = {5: "#ffd54f", 10: "#4fc3f7", 20: "#b39ddb"}


def _val(trade: Trade | dict[str, Any], key: str, default: Any = 0) -> Any:
    if isinstance(trade, dict):
        return trade.get(key, default)
    return getattr(trade, key, default)


def _fmt_price(price: float) -> str:
    if not math.isfinite(price):
        return "—"
    p = abs(price)
    if p >= 1000:
        return f"{price:,.2f}"
    if p >= 10:
        return f"{price:.3f}"
    if p >= 1:
        return f"{price:.4f}"
    return f"{price:.6f}"


def _fmt_vol(v: float) -> str:
    if v >= 1e8:
        return f"{v / 1e8:.2f}亿"
    if v >= 1e4:
        return f"{v / 1e4:.2f}万"
    return f"{v:.2f}"


class TradeSnapshotter:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.out_dir = (cfg.root / cfg.snapshots.dir).resolve()
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.market = Market(db_path=cfg.root / "data" / "qt.db",
                             timeout=6.0, retries=1)
        self._fonts: dict[tuple[int, bool], Any] = {}
        self._warned = False
        self._structure_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        self._structure_script = Path(
            "/root/.dsh/skills/chanlun-case-extract/scripts/chanlun_frame.py")

    # ------------------------------------------------------------------ 对外
    def capture(self, trade: Trade | dict[str, Any]) -> str | None:
        """生成一笔交易的快照；失败返回 None（绝不影响交易主流程）。"""
        if not HAS_PIL:
            if not self._warned:
                self._warned = True
                log.warning("Pillow 未安装，跳过 K 线快照（pip install pillow 可开启）")
            return None
        try:
            bars = self._load_bars(trade)
            if len(bars) < 10:
                log.warning("K线快照跳过：%s %s 可用K线不足（%d 根）",
                            _val(trade, "symbol"), _val(trade, "interval"), len(bars))
                return None
            trade_id = self._trade_id(trade)
            png_path = self.out_dir / f"{trade_id}.png"
            structure, audit = self._load_structure(trade, bars)
            structure_png = self.out_dir / f"{trade_id}_structure.png"
            trade_dict = trade.to_dict() if isinstance(trade, Trade) else dict(trade)
            trade_dict.setdefault("chart_path", "")
            interval = str(_val(trade, "interval") or "15m")
            sec = interval_seconds(interval)
            entry_bar = floor_bar(int(_val(trade, "entry_ts") or 0), interval)
            exit_bar = floor_bar(int(_val(trade, "exit_ts") or 0), interval)
            pre_expected = int(self.cfg.snapshots.pre_bars)
            post_expected = int(self.cfg.snapshots.post_bars)
            pre_available = sum(1 for b in bars if int(b["t"]) < entry_bar)
            post_available = sum(1 for b in bars if int(b["t"]) > exit_bar)
            complete = (pre_available >= pre_expected
                        and post_available >= post_expected)
            if isinstance(trade, Trade):
                trade.snapshot_complete = complete
            trade_dict["snapshot_complete"] = complete
            meta = {
                "trade_id": trade_id,
                "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "pre_bars": self.cfg.snapshots.pre_bars,
                "post_bars": self.cfg.snapshots.post_bars,
                "settings": {
                    "atr_period": self.cfg.risk.atr_period,
                    "atr_stop_mult": self.cfg.risk.atr_stop_mult,
                    "take_profit_rr": self.cfg.risk.take_profit_rr,
                    "trailing": self.cfg.risk.trailing,
                    "fee_rate": self.cfg.execution.fee_rate,
                    "mode": self.cfg.mode,
                },
                "trade": trade_dict,
                "context": {
                    "pre_expected": pre_expected,
                    "post_expected": post_expected,
                    "pre_available": pre_available,
                    "post_available": post_available,
                    "trade_bars": sum(1 for b in bars if entry_bar <= int(b["t"]) <= exit_bar),
                    "complete": complete,
                    "interval_seconds": sec,
                },
                "bars": bars,
                "structure": {
                    "source": "monitor /api/structures",
                    "audit": audit,
                    "near": structure.get("near", {}),
                },
            }
            json_path = self.out_dir / f"{trade_id}.json"
            # 先落原始数据：即使渲染失败，K 线快照也不会丢
            json_path.write_text(json.dumps(meta, ensure_ascii=False, indent=1),
                                 encoding="utf-8")
            self._render_png(bars, trade, png_path, structure)
            rel = self._rel_to_reports(png_path)
            trade_dict["chart_path"] = rel
            # 结构图：监控自己的笔/段/中枢/分型/买卖点，不手绘
            structure_rel = self._render_structure(trade, structure_png, audit)
            if structure_rel:
                trade_dict["structure_chart"] = structure_rel
                meta["structure_chart"] = structure_rel
                meta["structure"]["chart"] = structure_rel
            meta["trade"] = trade_dict
            json_path.write_text(json.dumps(meta, ensure_ascii=False, indent=1),
                                 encoding="utf-8")
            self.write_gallery()
            log.info("K线快照已保存: %s", png_path.name)
            return rel
        except Exception as exc:  # noqa: BLE001 - 快照失败不能影响交易
            log.warning("K线快照生成失败 %s: %s", _val(trade, "symbol"), exc)
            return None

    def write_gallery(self) -> None:
        """重建 reports/trades/index.html（按平仓时间倒序）。"""
        items: list[dict[str, Any]] = []
        for jp in sorted(self.out_dir.glob("*.json")):
            try:
                data = json.loads(jp.read_text(encoding="utf-8"))
                tr = data.get("trade") or {}
                img = jp.with_suffix(".png")
                if not img.exists():
                    continue
                ctx = data.get("context") or {}
                items.append({
                    "trade": tr, "json": jp.name, "img": img.name,
                    "struct": data.get("structure_chart") or "",
                    "fx_found": bool(((data.get("structure") or {}).get("audit") or {}).get("found")),
                    "fx_checked": bool(((data.get("structure") or {}).get("audit") or {}).get("checked")),
                    "complete": bool(ctx.get("complete")),
                    "pre_available": int(ctx.get("pre_available") or 0),
                    "post_available": int(ctx.get("post_available") or 0),
                })
            except (OSError, json.JSONDecodeError):
                continue
        items.sort(key=lambda x: int(x["trade"].get("exit_ts") or 0), reverse=True)
        all_items = items
        items = items[: self.cfg.snapshots.gallery_limit]
        total_pnl = sum(float(x["trade"].get("pnl") or 0) for x in all_items)
        wins = sum(1 for x in all_items if float(x["trade"].get("pnl") or 0) > 0)
        cards: list[str] = []
        for it in items:
            tr = it["trade"]
            pnl = float(tr.get("pnl") or 0)
            color = "#ef5350" if pnl >= 0 else "#26a69a"
            status = "完整" if it["complete"] else "待补全"
            status_cls = "ok" if it["complete"] else "warn"
            cards.append(f"""
      <article class="card">
        <a class="shot" href="{html.escape(it['img'])}" target="_blank">
          <img loading="lazy" src="{html.escape(it['img'])}" alt="{html.escape(str(tr.get('symbol','')))}">
          <span class="tag in">进场 {_fmt_price(float(tr.get('entry_price') or 0))}</span>
          <span class="tag out">离场 {_fmt_price(float(tr.get('exit_price') or 0))}</span>
        </a>
        <div class="meta">
          <b>{html.escape(str(tr.get('symbol','—')))}</b>
          <span>{html.escape(str(tr.get('interval','')))} · {html.escape(str(tr.get('kind','')))}</span>
          <span style="color:{color};font-weight:700">{pnl:+.2f} USDT</span>
          <span>{float(tr.get('r_multiple') or 0):+.2f}R · {html.escape(str(tr.get('reason','')))}</span>
          <span class="muted">{fmt_cst(int(tr.get('entry_ts') or 0), '%m-%d %H:%M')}
            → {fmt_cst(int(tr.get('exit_ts') or 0), '%m-%d %H:%M')}</span>
          <span class="badge {status_cls}">{status} {it['pre_available']}/{it['post_available']}</span>
          {('<span class="badge ok">有监控分型</span>' if it.get('fx_found') else
            ('<span class="badge bad">无监控分型</span>' if it.get('fx_checked') else ''))}
          <a class="raw" href="{html.escape(it['json'])}">原始数据</a>
          {('<a class="raw" style="margin-left:8px;color:#66bb6a" href="' + html.escape(it['struct']) + '" target="_blank">结构图</a>') if it.get('struct') else ''}
        </div>
      </article>""")
        page = f"""<!doctype html>
<html lang="zh-CN"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>交易 K 线快照</title>
<style>
  :root {{ color-scheme: dark; }}
  body {{ margin:0; background:#0b0f14; color:#dbe4f0;
         font-family: -apple-system, "Noto Sans CJK SC", sans-serif; }}
  header {{ padding:18px 16px 8px; }}
  h1 {{ font-size:20px; margin:0 0 6px; }}
  .sum {{ color:#8fa0b5; font-size:13px; }}
  .grid {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(340px,1fr));
           gap:14px; padding:12px 16px 30px; }}
  .card {{ background:#141b25; border:1px solid #26303d; border-radius:12px;
           overflow:hidden; }}
  .card img {{ width:100%; display:block; background:#0f141c; }}
  .shot {{ position:relative; display:block; }}
  .tag {{ position:absolute; bottom:8px; z-index:2; font-size:13px; font-weight:700;
          padding:4px 8px; border-radius:6px; letter-spacing:.3px; }}
  .tag.in {{ left:8px; color:#04121b; background:#4fc3f7; }}
  .tag.out {{ right:8px; color:#241200; background:#ffb74d; }}
  .meta {{ display:flex; flex-wrap:wrap; gap:8px 12px; padding:10px 12px;
           font-size:13px; align-items:baseline; }}
  .meta b {{ font-size:15px; }}
  .muted {{ color:#8fa0b5; }}
  .raw {{ margin-left:auto; color:#4fc3f7; text-decoration:none; }}
  .badge {{ font-size:11px; padding:1px 6px; border-radius:999px;
            border:1px solid #52637a; color:#b9c7d8; }}
  .badge.ok {{ color:#66bb6a; border-color:#2e7d32; }}
  .badge.warn {{ color:#ffb74d; border-color:#8d6e63; }}
  .badge.bad {{ color:#ef5350; border-color:#b71c1c; }}
  .empty {{ color:#8fa0b5; padding:20px 16px; }}
</style></head>
<body>
<header>
  <h1>交易 K 线快照</h1>
  <div class="sum">共 {len(all_items)} 笔（本页展示 {len(items)} 笔，CSV 含全部） · 合计 {total_pnl:+.2f} USDT · 胜 {wins} 笔
    · 待补全 {sum(1 for x in all_items if not x['complete'])} 笔
    · 更新 {time.strftime('%Y-%m-%d %H:%M:%S')}</div>
</header>
<div class="grid">
{''.join(cards) if cards else '<div class="empty">还没有已平仓交易。产生第一笔交易后这里会自动出现 K 线图。</div>'}
</div>
</body></html>
"""
        (self.out_dir / "index.html").write_text(page, encoding="utf-8")
        # CSV 台账始终包含全部交易，不受画廊首页展示上限影响
        self._write_csv(all_items)

    def _write_csv(self, items: list[dict[str, Any]]) -> None:
        """按交易时间倒序的交易台账，方便 Excel/手机表格复盘。"""
        try:
            with (self.out_dir / "trades.csv").open("w", newline="",
                                                     encoding="utf-8-sig") as fh:
                writer = csv.writer(fh)
                writer.writerow(["离场时间(CST)", "入场时间(CST)", "品种", "周期",
                                 "方向", "杠杆", "保证金", "信号类型", "出场原因",
                                 "盈亏USDT", "收益率%", "R倍数",
                                 "持仓分钟", "上下文完整", "入场前K线", "离场后K线",
                                 "图", "结构图", "监控分型", "原始数据", "进场来源"])
                for it in items:
                    tr = it["trade"]
                    writer.writerow([
                        fmt_cst(int(tr.get("exit_ts") or 0), "%Y-%m-%d %H:%M:%S"),
                        fmt_cst(int(tr.get("entry_ts") or 0), "%Y-%m-%d %H:%M:%S"),
                        tr.get("symbol", ""), tr.get("interval", ""),
                        tr.get("side", "long"), tr.get("leverage", 1),
                        f"{float(tr.get('margin') or 0):.4f}",
                        tr.get("kind", ""), tr.get("reason", ""),
                        f"{float(tr.get('pnl') or 0):.4f}",
                        f"{float(tr.get('pnl_pct') or 0):.4f}",
                        f"{float(tr.get('r_multiple') or 0):.4f}",
                        f"{float(tr.get('hold_seconds') or 0) / 60:.1f}",
                        "是" if it["complete"] else "否",
                        it["pre_available"], it["post_available"],
                        tr.get("chart_path") or it["img"], it.get("struct", ""),
                        "有" if it.get("fx_found") else ("无" if it.get("fx_checked") else "—"),
                        it["json"], tr.get("origin", "signal"),
                    ])
        except OSError as exc:
            log.warning("trades.csv 写入失败: %s", exc)

    # ------------------------------------------------------------------ 数据
    def _trade_id(self, trade: Trade | dict[str, Any]) -> str:
        sym = "".join(ch for ch in str(_val(trade, "symbol", "X")) if ch.isalnum()) or "X"
        entry = int(_val(trade, "entry_ts") or 0)
        exit_ts = int(_val(trade, "exit_ts") or 0)
        return f"{sym}_{entry}_{exit_ts}"

    def _rel_to_reports(self, path: Path) -> str:
        try:
            return str(path.relative_to((self.cfg.root / "reports").resolve()))
        except ValueError:
            return str(path)

    # ------------------------------------------------------------------ 缠论结构
    def _load_structure(self, trade: Trade | dict[str, Any],
                        bars: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
        """取监控 /api/structures，并审计「入场时有没有监控认可的分型」。

        注意：这是**事后**取当前结构树，历史笔/段可能已被后续走势重算；
        因此 JSON 里明确标 `source=monitor /api/structures`、`hindsight=True`。
        真正的实时证据是引擎开仓时记录的 entry_fx_* 字段（新交易才有）。
        """
        symbol = str(_val(trade, "symbol") or "")
        interval = str(_val(trade, "interval") or "15m")
        entry_ts = int(_val(trade, "entry_ts") or 0)
        audit: dict[str, Any] = {"checked": False, "found": False,
                                 "expected": "", "nearest": []}
        empty = {"near": {}, "hindsight": True}
        if not symbol or entry_ts <= 0:
            return empty, audit
        key = (symbol, interval)
        now = time.time()
        hit = self._structure_cache.get(key)
        if hit and now - hit[0] < 120:
            st = hit[1]
        else:
            url = (self.cfg.chanlun.api.rstrip("/") + "/api/structures?"
                   + urllib.parse.urlencode({"symbol": symbol, "interval": interval}))
            try:
                req = urllib.request.Request(
                    url, headers={"User-Agent": "chanlun-quant/snapshot"})
                with urllib.request.urlopen(req, timeout=30) as r:
                    st = json.loads(r.read().decode("utf-8"))
                self._structure_cache[key] = (now, st)
            except (urllib.error.URLError, TimeoutError, OSError,
                    json.JSONDecodeError) as exc:
                log.warning("结构快照取数失败 %s: %s", symbol, exc)
                audit["error"] = str(exc)[:160]
                return empty, audit

        sec = interval_seconds(interval)
        t0, t1 = int(bars[0]["t"]), int(bars[-1]["t"])
        exit_ts = int(_val(trade, "exit_ts") or 0)
        # 复盘结构只取到离场那根：之后的结构是未来数据，不能画进当时的图
        struct_t1 = min(t1, exit_ts) if exit_ts > 0 else t1
        fx_all = [f for f in (st.get("fx") or [])
                  if isinstance(f, dict) and t0 - sec <= int(f.get("t") or 0) <= struct_t1]
        # 入场附近的分型（供图/JSON 证据）
        all_near = sorted(fx_all, key=lambda f: abs(int(f.get("t") or 0) - entry_ts))[:3]
        audit["nearest"] = [{"type": f.get("type"), "t": int(f["t"]),
                             "dt": fmt_cst(int(f["t"]), "%m-%d %H:%M"),
                             "p": float(f.get("p") or 0)} for f in all_near]

        side = str(_val(trade, "side") or "long")
        expected = "top" if side == "short" else "bot"
        audit["expected"] = expected
        ref_ts = int(_val(trade, "signal_bar_ts") or 0) or entry_ts
        ref_price = float(_val(trade, "signal_price") or 0) or float(_val(trade, "entry_price") or 0)
        max_age = max(1, int(self.cfg.tentative.fractal_max_age_bars))
        tol = ref_price * max(1.0, float(self.cfg.tentative.fractal_price_tol_pct)) / 100.0
        cands = []
        for f in fx_all:
            try:
                ft, fp = int(f["t"]), float(f["p"])
            except (KeyError, TypeError, ValueError):
                continue
            if str(f.get("type")) not in (expected, "bottom" if expected == "bot" else "top"):
                continue
            if ft > entry_ts:  # 只看到入场前
                continue
            if abs(ft - ref_ts) > sec * max_age:
                continue
            if abs(fp - ref_price) > tol:
                continue
            cands.append(f)
        if cands:
            best = min(cands, key=lambda f: abs(int(f["t"]) - ref_ts))
            audit.update(checked=True, found=True,
                         fx={"type": best.get("type"), "t": int(best["t"]),
                             "dt": fmt_cst(int(best["t"]), "%m-%d %H:%M"),
                             "p": float(best.get("p") or 0)})
        else:
            audit["checked"] = True

        def near_points(seq: list[dict], limit: int = 6) -> list[dict]:
            """与画面时间窗有重叠的中枢（不要求起点落在窗内）。"""
            out = []
            for x in seq:
                try:
                    a = int(x.get("t0") or x.get("t") or 0)
                    b = int(x.get("t1") or a)
                except (TypeError, ValueError):
                    continue
                if b < t0 or a > struct_t1:
                    continue
                out.append(x)
            return out[-limit:]

        seg_near = []
        for x in (st.get("seg") or []):
            try:
                ta = int((x.get("a") or {}).get("t") or 0)
                tb = int((x.get("b") or {}).get("t") or 0)
            except (TypeError, ValueError):
                continue
            # 只保留“截至离场仍在进行或已完成”的段；
            # 结束点晚于离场的段，画的时候在离场处截断，不用未来端点。
            if ta > struct_t1 or tb < t0:
                continue
            seg_near.append(x)
        near = {
            "fx": all_near,
            "seg": seg_near[-8:],
            "segZs": near_points(st.get("segZs") or [], 4),
            "zs": near_points(st.get("zs") or [], 3),
            "signals": [x for x in (st.get("signals") or [])
                        if int(x.get("t") or x.get("bar_ts") or 0) <= struct_t1][-5:],
        }
        return {"near": near, "hindsight": True,
                "counts": {"fx": len(fx_all), "bi": len(st.get("bi") or []),
                           "seg": len(st.get("seg") or []),
                           "segZs": len(st.get("segZs") or [])}}, audit

    def _render_structure(self, trade: Trade | dict[str, Any], out: Path,
                          audit: dict[str, Any]) -> str | None:
        """用缠论案例取帧脚本渲染「结构图」（真实监控结构，不手绘）。"""
        if not self._structure_script.exists():
            return None
        symbol = str(_val(trade, "symbol") or "")
        interval = str(_val(trade, "interval") or "15m")
        entry_ts = int(_val(trade, "entry_ts") or 0)
        if not symbol or entry_ts <= 0:
            return None
        fx = audit.get("fx") or {}
        if audit.get("found"):
            note = (f"监控分型：{'顶' if fx.get('type') == 'top' else '底'}分型 "
                    f"{fx.get('dt')} @ {_fmt_price(float(fx.get('p') or 0))}")
        else:
            note = "监控分型：未找到（该入场在结构上不成立）"
        title = (f"{symbol} · {interval} · 入场 "
                 f"{fmt_cst(entry_ts, '%m-%d %H:%M')}")
        cmd = ["python3", str(self._structure_script),
               "--symbol", symbol, "--interval", interval,
               "--limit", "5000", "--around-ts", str(entry_ts), "--pad", "90",
               "--show", "kline,seg,segzs",
               "--title", title, "--note", note,
               "--sub", "画面中心=入场时间 · 结构为监控项目实时口径（事后取树）",
               "--out", str(out)]
        try:
            r = subprocess.run(cmd, capture_output=True, timeout=180)
        except (OSError, subprocess.SubprocessError) as exc:
            log.warning("结构图渲染失败 %s: %s", symbol, exc)
            return None
        if r.returncode != 0 or not out.exists():
            log.warning("结构图渲染失败 %s: %s", symbol,
                        (r.stderr or b"").decode("utf-8", "replace")[-200:])
            return None
        return self._rel_to_reports(out)

    def _load_bars(self, trade: Trade | dict[str, Any]) -> list[dict[str, Any]]:
        symbol = str(_val(trade, "symbol") or "")
        interval = str(_val(trade, "interval") or "15m")
        if not symbol:
            return []
        sec = interval_seconds(interval)
        entry_ts = int(_val(trade, "entry_ts") or 0)
        exit_ts = int(_val(trade, "exit_ts") or 0)
        if entry_ts <= 0 or exit_ts <= 0:
            return []
        entry_bar = floor_bar(entry_ts, interval)
        exit_bar = floor_bar(max(entry_ts, exit_ts), interval)
        pre = int(self.cfg.snapshots.pre_bars)
        post = int(self.cfg.snapshots.post_bars)
        start = entry_bar - pre * sec
        end = exit_bar + post * sec
        need = max(1, (exit_bar - entry_bar) // sec + 1) + pre + post
        limit = min(1000, max(60, need + 10))

        bars: list[dict[str, Any]] = []
        try:
            bars = self.market.klines(symbol, interval, limit=limit, end_ts=end)
        except Exception as exc:  # noqa: BLE001
            log.warning("快照拉取K线失败 %s %s: %s（尝试本地缓存）", symbol, interval, exc)
        if not bars:
            try:
                bars = self.market.cache_range(symbol, interval, start, end)
            except Exception:  # noqa: BLE001
                bars = []
        # 若 klines 截断导致入场前上下文不足，再按区间补一次
        if bars and (bars[0]["t"] > start or bars[-1]["t"] < exit_bar):
            try:
                bars = self.market.kline_range(symbol, interval, start, end) or bars
            except Exception:  # noqa: BLE001
                pass
        bars = [b for b in bars if start <= int(b["t"]) <= end]
        bars.sort(key=lambda b: int(b["t"]))
        return bars

    # ------------------------------------------------------------------ 绘图
    def _font(self, size: int, bold: bool = False) -> Any:
        key = (size, bold)
        if key in self._fonts:
            return self._fonts[key]
        font = None
        for path in FONT_CANDIDATES:
            try:
                font = ImageFont.truetype(path, size)
                break
            except Exception:  # noqa: BLE001
                continue
        if font is None:
            font = ImageFont.load_default()
        self._fonts[key] = font
        return font

    def _render_png(self, bars: list[dict[str, Any]], trade: Trade | dict[str, Any],
                    path: Path, structure: dict[str, Any] | None = None) -> None:
        n = len(bars)
        width = max(1100, min(4000, n * 7 + 180))
        height = 900
        left, right = 74, width - 92
        top, bottom = 108, 600
        vol_top, vol_bottom = 636, 744
        img = Image.new("RGB", (width, height), BG)
        d = ImageDraw.Draw(img)
        d.rectangle([0, 0, width, 6], fill=ENTRY)

        symbol = str(_val(trade, "symbol") or "—")
        interval = str(_val(trade, "interval") or "")
        kind = str(_val(trade, "kind") or "")
        reason = str(_val(trade, "reason") or "")
        entry = float(_val(trade, "entry_price") or 0)
        exit_price = float(_val(trade, "exit_price") or 0)
        stop = float(_val(trade, "stop") or 0)
        tp = float(_val(trade, "take_profit") or 0)
        pnl = float(_val(trade, "pnl") or 0)
        pnl_pct = float(_val(trade, "pnl_pct") or 0)
        r_mult = float(_val(trade, "r_multiple") or 0)
        fee = float(_val(trade, "fee") or 0)
        hold_s = int(_val(trade, "hold_seconds") or 0)
        entry_ts = int(_val(trade, "entry_ts") or 0)
        exit_ts = int(_val(trade, "exit_ts") or 0)
        # 复盘结构截至离场；离场后的段/中枢属于未来数据
        struct_t1 = exit_ts if exit_ts > 0 else int(bars[-1]["t"])

        # ---- 标题与结果
        side_text = "做空" if str(_val(trade, "side") or "long") == "short" else "做多"
        lev = float(_val(trade, "leverage") or 1)
        lev_text = f" · {lev:g}x" if lev > 1 else ""
        title = f"{symbol}  {interval}  {kind}  {side_text}{lev_text}"
        d.text((left, 22), title, fill=TEXT, font=self._font(26))
        pnl_color = UP if pnl >= 0 else DOWN
        d.text((left, 57),
               f"{pnl:+.2f} USDT   {pnl_pct:+.2f}%   {r_mult:+.2f}R   离场={reason}",
               fill=pnl_color, font=self._font(20))
        right_text = f"{self.cfg.mode} · 持仓 {self._fmt_duration(hold_s)} · 手续费 {fee:.2f}"
        tw = d.textlength(right_text, font=self._font(13))
        d.text((right - tw, 30), right_text, fill=MUTED, font=self._font(13))
        d.text((right - d.textlength("交易复盘 · K线全程快照", font=self._font(13)), 52),
               "交易复盘 · K线全程快照", fill=MUTED, font=self._font(13))

        # ---- 价格范围
        prices = [float(b["h"]) for b in bars] + [float(b["l"]) for b in bars]
        for line in (entry, exit_price, stop, tp):
            if line > 0:
                prices.append(line)
        pmin, pmax = min(prices), max(prices)
        if pmax <= pmin:
            pmax = pmin + 1.0
        pad = (pmax - pmin) * 0.06
        pmin -= pad
        pmax += pad
        step_x = (right - left) / max(1, n)

        def x_at(i: int) -> float:
            return left + (i + 0.5) * step_x

        def y_at(price: float) -> float:
            return bottom - (price - pmin) / (pmax - pmin) * (bottom - top)

        # 持仓区间阴影
        entry_idx = self._bar_index(bars, entry_ts)
        exit_idx = self._bar_index(bars, exit_ts)
        if entry_idx is not None and exit_idx is not None:
            x0 = x_at(entry_idx) - step_x / 2
            x1 = x_at(exit_idx) + step_x / 2
            d.rectangle([x0, top, x1, bottom], fill="#142b40")

        # ---- 网格 + 价格轴
        for i in range(6):
            price = pmin + (pmax - pmin) * i / 5
            y = y_at(price)
            d.line([(left, y), (right, y)], fill=GRID, width=1)
            label = _fmt_price(price)
            d.text((right + 10, y - 7), label, fill=MUTED, font=self._font(11))

        # ---- 缠论结构：段中枢（用户口径：只要段和中枢）
        near = (structure or {}).get("near") or {}
        for z in (near.get("segZs") or []):
            try:
                x0 = x_at(self._bar_index(bars, int(z["t0"])) or 0) - step_x / 2
                x1 = x_at(self._bar_index(bars, int(z["t1"])) or n - 1) + step_x / 2
                y0, y1 = y_at(float(z["zg"])), y_at(float(z["zd"]))
            except (KeyError, TypeError, ValueError):
                continue
            x0, x1 = max(left, x0), min(right, x1)
            if x1 <= x0:
                continue
            top_y, bot_y = min(y0, y1), max(y0, y1)
            d.rectangle([x0, top_y, x1, bot_y], fill="#12281c", outline="#3fbf7f")
            d.text((x0 + 4, top_y + 2), f"段ZS {float(z['zg']):.2f}~{float(z['zd']):.2f}",
                   fill="#6fe0a0", font=self._font(9))

        # ---- K 线
        body_w = max(1, min(16, int(step_x * 0.66)))
        for i, b in enumerate(bars):
            x = x_at(i)
            o, h, l, c = float(b["o"]), float(b["h"]), float(b["l"]), float(b["c"])
            color = UP if c >= o else DOWN
            yh, yl = y_at(h), y_at(l)
            yo, yc = y_at(o), y_at(c)
            d.line([(x, yh), (x, yl)], fill=color, width=1)
            y1, y2 = min(yo, yc), max(yo, yc)
            if y2 - y1 < 1:
                y2 = y1 + 1
            d.rectangle([x - body_w / 2, y1, x + body_w / 2, y2], fill=color)

        # ---- 均线
        closes = [float(b["c"]) for b in bars]
        for period, color in MA_COLORS.items():
            series = sma(closes, period)
            pts = [(x_at(i), y_at(v)) for i, v in enumerate(series) if v is not None]
            if len(pts) >= 2:
                d.line(pts, fill=color, width=2)
        for idx, (period, color) in enumerate(MA_COLORS.items()):
            d.text((left + idx * 66, 84), f"MA{period}", fill=color, font=self._font(12))

        # ---- 缠论结构：段（蓝线）
        for seg in (near.get("seg") or []):
            try:
                a, b = seg.get("a") or {}, seg.get("b") or {}
                ta, tb = int(a["t"]), int(b["t"])
                ya, yb = float(a["p"]), float(b["p"])
                ia = self._bar_index(bars, ta)
                if ia is None:
                    continue
                clipped = tb > struct_t1
                if clipped:
                    # 离场时这段还没走完：按时间比例插值到离场那根，不用未来端点
                    span = max(1, tb - ta)
                    frac = min(1.0, max(0.0, (struct_t1 - ta) / span))
                    yb = ya + (yb - ya) * frac
                    ib = self._bar_index(bars, struct_t1) or (n - 1)
                else:
                    ib = self._bar_index(bars, tb)
                if ib is None:
                    continue
                if not (pmin <= ya <= pmax and pmin <= yb <= pmax):
                    continue
                d.line([(x_at(ia), y_at(ya)), (x_at(ib), y_at(yb))],
                       fill="#4C8DFF", width=3 if seg.get("confirmed") else 2)
                if clipped:
                    d.text((x_at(ib) - 22, y_at(yb) + 4), "进行中",
                           fill="#4C8DFF", font=self._font(9))
            except (KeyError, TypeError, ValueError):
                continue

        # ---- 关键价位线
        def hline(price: float, color: str, label: str) -> None:
            if price <= 0:
                return
            y = y_at(price)
            if y < top - 2 or y > bottom + 2:
                return
            self._dashed(d, left, right, y, color)
            font = self._font(11)
            tw = d.textlength(label, font=font)
            label_y = max(top + 1, min(bottom - 18, y - 16))
            d.rectangle([right - tw - 10, label_y, right - 1, label_y + 17],
                        fill="#0b0f14", outline=color)
            d.text((right - tw - 6, label_y + 2), label, fill=color, font=font)

        hline(stop, STOP, f"止损 {_fmt_price(stop)}")
        hline(tp, TP, f"止盈 {_fmt_price(tp)}")
        hline(entry, "#b0bec5", f"入场 {_fmt_price(entry)}")

        # ---- 入场/出场标记（大号、带竖线，缩略图也看得清）
        bounds = (left, top, right, bottom)
        if entry_idx is not None:
            x, y = x_at(entry_idx), y_at(entry)
            d.line([(x, top), (x, bottom)], fill=ENTRY, width=2)
            d.ellipse([x - 7, y - 7, x + 7, y + 7], fill=ENTRY, outline="#ffffff", width=2)
            self._marker_tag(d, x, y, "进场", _fmt_price(entry), ENTRY, bounds, above=True)
        if exit_idx is not None:
            x, y = x_at(exit_idx), y_at(exit_price)
            self._dashed_vertical(d, x, top, bottom, EXIT, width=2, dash=7)
            d.ellipse([x - 7, y - 7, x + 7, y + 7], fill=EXIT, outline="#ffffff", width=2)
            self._marker_tag(d, x, y, "离场", _fmt_price(exit_price), EXIT, bounds, above=False)
            # 从入场到出场的连线
            if entry_idx is not None:
                d.line([(x_at(entry_idx), y_at(entry)), (x, y)], fill="#ffcc80", width=2)

        # ---- 成交量
        d.text((left, vol_top + 4), "VOL", fill=MUTED, font=self._font(11))
        d.rectangle([left, vol_top, right, vol_bottom], outline=GRID, width=1)
        vmax = max((float(b["v"]) for b in bars), default=0.0) or 1.0
        for i, b in enumerate(bars):
            v = float(b["v"])
            x = x_at(i)
            h = (v / vmax) * (vol_bottom - vol_top - 4)
            color = UP if float(b["c"]) >= float(b["o"]) else DOWN
            d.rectangle([x - body_w / 2, vol_bottom - h, x + body_w / 2, vol_bottom], fill=color)
        vlabel = _fmt_vol(vmax)
        d.text((right - d.textlength(vlabel, font=self._font(11)) - 4, vol_top - 20),
               vlabel, fill=MUTED, font=self._font(11))

        # ---- 时间轴
        d.line([(left, bottom), (right, bottom)], fill=GRID, width=1)
        ticks = 6
        for k in range(ticks):
            idx = int(round(k * (n - 1) / (ticks - 1))) if n > 1 else 0
            x = x_at(idx)
            d.line([(x, bottom), (x, bottom + 5)], fill=GRID, width=1)
            label = fmt_cst(int(bars[idx]["t"]), "%m-%d\n%H:%M")
            lines = label.split("\n")
            tw = max(d.textlength(line, font=self._font(10)) for line in lines)
            text_x = min(max(x - tw / 2, left), right - tw)
            d.multiline_text((text_x, bottom + 9), label, fill=MUTED,
                             font=self._font(10), spacing=2)

        # ---- 页脚
        d.line([(0, 800), (width, 800)], fill=GRID, width=1)
        d.text((left, 818), f"入场 {fmt_cst(entry_ts)}  →  出场 {fmt_cst(exit_ts)}"
                            f"   ·   信号 #{int(_val(trade, 'entry_signal_id') or 0)}"
                            f" / #{int(_val(trade, 'exit_signal_id') or 0)}",
               fill=TEXT, font=self._font(12))
        if stop > 0 and tp > 0:
            params_line = (f"止损 {_fmt_price(stop)} · 止盈 {_fmt_price(tp)}"
                           f" · 移动保护 {self.cfg.risk.trailing}")
        else:
            params_line = ("该笔未记录止损/止盈（旧数据）· 当前配置 "
                           f"ATR×{self.cfg.risk.atr_stop_mult:g} / "
                           f"{self.cfg.risk.take_profit_rr:g}R / {self.cfg.risk.trailing}")
        d.text((left, 842), f"{params_line} · 生成 "
                            f"{time.strftime('%Y-%m-%d %H:%M:%S')} · chanlun-quant",
               fill=MUTED, font=self._font(11))
        # 上下文完整度：前/后各 90 根；离场后不足 90 根时先出初版，稍后自动重绘
        interval = str(_val(trade, "interval") or "15m")
        sec = interval_seconds(interval)
        entry_bar = floor_bar(int(_val(trade, "entry_ts") or 0), interval)
        exit_bar = floor_bar(int(_val(trade, "exit_ts") or 0), interval)
        pre_expected = int(self.cfg.snapshots.pre_bars)
        post_expected = int(self.cfg.snapshots.post_bars)
        pre_n = sum(1 for b in bars if int(b["t"]) < entry_bar)
        post_n = sum(1 for b in bars if int(b["t"]) > exit_bar)
        if pre_n >= pre_expected and post_n >= post_expected:
            ctx_line = f"K线上下文：前 {pre_n}/{pre_expected} · 后 {post_n}/{post_expected}（完整）"
        else:
            ctx_line = (f"K线上下文：前 {pre_n}/{pre_expected} · 后 {post_n}/{post_expected}"
                        f"（离场后满 {post_expected} 根自动补全重绘）")
        d.text((left, 866), ctx_line, fill=MUTED, font=self._font(10))
        d.text((left, 886), "结构：段（蓝线）· 段中枢（绿框）· 截至离场 · 监控 /api/structures 口径",
               fill=MUTED, font=self._font(10))
        img.save(path, "PNG", optimize=True)

    @staticmethod
    def _bar_index(bars: list[dict[str, Any]], ts: int) -> int | None:
        if not bars or ts <= 0:
            return None
        idx = 0
        for i, b in enumerate(bars):
            if int(b["t"]) <= ts:
                idx = i
            else:
                break
        return idx

    @staticmethod
    def _dashed(d: Any, x0: float, x1: float, y: float, color: str,
                dash: int = 6) -> None:
        x = x0
        while x < x1:
            d.line([(x, y), (min(x + dash, x1), y)], fill=color, width=1)
            x += dash * 2

    @staticmethod
    def _tag(d: Any, x: float, y: float, text: str, color: str,
             above: bool = True, font: Any = None) -> None:
        # 标签位置过界时向里收
        tw = d.textlength(text, font=font)
        box = [x - tw / 2 - 5, y - 9, x + tw / 2 + 5, y + 9]
        d.rectangle(box, fill="#0b0f14", outline=color)
        d.text((x - tw / 2, y - 7), text, fill=color, font=font)

    def _marker_tag(self, d: Any, x: float, y: float, title: str, price: str,
                    color: str, bounds: tuple[float, float, float, float],
                    above: bool = True) -> None:
        """大号进场/离场标签：标题 + 价格，带指向价格的箭头。"""
        left, top, right, bottom = bounds
        f1 = self._font(15, True)
        f2 = self._font(12)
        w = max(d.textlength(title, font=f1), d.textlength(price, font=f2)) + 16
        h = 40
        bx = min(max(x - w / 2, left + 2), right - w - 2)
        by = (y - h - 16) if above else (y + 16)
        by = min(max(by, top + 2), bottom - h - 2)
        d.rectangle([bx, by, bx + w, by + h], fill="#08111d", outline=color, width=2)
        d.text((bx + 8, by + 4), title, fill=color, font=f1)
        d.text((bx + 8, by + 22), price, fill="#eaf2ff", font=f2)
        if above:
            d.polygon([(x, y - 6), (x - 6, y - 16), (x + 6, y - 16)], fill=color)
        else:
            d.polygon([(x, y + 6), (x - 6, y + 16), (x + 6, y + 16)], fill=color)

    @staticmethod
    def _dashed_vertical(d: Any, x: float, y0: float, y1: float, color: str,
                         width: int = 2, dash: int = 8) -> None:
        y = min(y0, y1)
        end = max(y0, y1)
        while y < end:
            d.line([(x, y), (x, min(end, y + dash))], fill=color, width=width)
            y += dash * 2

    @staticmethod
    def _fmt_duration(seconds: int) -> str:
        seconds = max(0, int(seconds))
        if seconds < 3600:
            return f"{seconds // 60}m"
        if seconds < 86400:
            return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"
        return f"{seconds // 86400}d{(seconds % 86400) // 3600:02d}h"
