#!/usr/bin/env python3
"""2 周 paper 运行报告：净值 / 回撤 / 交易 / 信号漏斗。

数据全部来自本项目的追加日志与状态文件：
    state/state.json      账户与持仓
    state/equity.jsonl    每分钟净值快照（engine 写）
    state/signals.jsonl   每条新信号及处理结果（engine 写）
    state/events.jsonl    开平仓等事件

用法：
    python3 scripts/paper_report.py
    python3 scripts/paper_report.py --out reports/paper.md --print
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cqt.chanlun import label_for_kind  # noqa: E402
from cqt.config import Config  # noqa: E402
from cqt.timeutil import fmt_cst  # noqa: E402

CST = timezone(timedelta(hours=8))


def trigger_label(t: dict[str, Any]) -> str:
    kind = str(t.get("trigger_kind") or t.get("kind") or "")
    return str(t.get("trigger_label") or "") or label_for_kind(kind)


def exit_trigger_label(t: dict[str, Any]) -> str:
    kind = str(t.get("exit_trigger_kind") or "")
    return str(t.get("exit_trigger_label") or "") or (label_for_kind(kind) if kind else "")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                item = json.loads(line)
                if isinstance(item, dict):
                    rows.append(item)
            except json.JSONDecodeError:
                continue
    except OSError:
        pass
    return rows


def money(value: Any) -> str:
    try:
        return f"{float(value):,.2f}"
    except (TypeError, ValueError):
        return "—"


def pct(value: Any) -> str:
    try:
        return f"{float(value):+.2f}%"
    except (TypeError, ValueError):
        return "—"


def max_drawdown(curve: list[tuple[int, float]]) -> tuple[float, float, int, int, int]:
    """返回 (最大回撤金额, 最大回撤%, 峰时间, 谷时间, 结束时权益)。"""
    if not curve:
        return 0.0, 0.0, 0, 0, 0.0
    peak = -math.inf
    peak_ts = curve[0][0]
    mdd = 0.0
    mdd_pct = 0.0
    mdd_peak_ts = curve[0][0]
    mdd_trough_ts = curve[0][0]
    for ts, equity in curve:
        if equity > peak:
            peak = equity
            peak_ts = ts
        dd = peak - equity
        dd_pct = dd / peak * 100.0 if peak > 0 else 0.0
        if dd > mdd:
            mdd, mdd_pct = dd, dd_pct
            mdd_peak_ts, mdd_trough_ts = peak_ts, ts
    return mdd, mdd_pct, mdd_peak_ts, mdd_trough_ts, curve[-1][1]


def daily_closes(curve: list[tuple[int, float]], initial: float) -> list[tuple[str, float, float]]:
    """按 UTC 天取最后一条净值，计算日收益。返回 [(日期, 收盘权益, 当日%)]。"""
    last: dict[str, float] = {}
    order: list[str] = []
    for ts, equity in curve:
        day = datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")
        if day not in last:
            order.append(day)
        last[day] = equity
    out = []
    prev = initial
    for day in order:
        eq = last[day]
        out.append((day, eq, (eq / prev - 1) * 100.0 if prev else 0.0))
        prev = eq
    return out


def trade_stats(trades: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    wins = [t for t in trades if float(t.get("pnl") or 0) > 0]
    losses = [t for t in trades if float(t.get("pnl") or 0) < 0]
    gross_win = sum(float(t.get("pnl") or 0) for t in wins)
    gross_loss = -sum(float(t.get("pnl") or 0) for t in losses)
    return {
        "n": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": len(wins) / n * 100.0 if n else 0.0,
        "pnl": sum(float(t.get("pnl") or 0) for t in trades),
        "pf": gross_win / gross_loss if gross_loss > 0 else (999.0 if gross_win > 0 else 0.0),
        "avg_r": sum(float(t.get("r_multiple") or 0) for t in trades) / n if n else 0.0,
        "fees": sum(float(t.get("fee") or 0) for t in trades),
        "avg_hold_h": sum(float(t.get("hold_seconds") or 0) for t in trades) / n / 3600 if n else 0.0,
    }


def breakdown(trades: list[dict[str, Any]], key: str) -> list[tuple[str, int, float, float]]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for t in trades:
        groups[str(t.get(key) or "—")].append(t)
    out = []
    for name, items in groups.items():
        s = trade_stats(items)
        out.append((name, s["n"], s["win_rate"], s["pnl"]))
    return sorted(out, key=lambda row: row[3])


def load_state(cfg: Config) -> dict[str, Any]:
    try:
        data = json.loads(cfg.state_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def build_report(cfg: Config) -> tuple[str, dict[str, Any]]:
    state = load_state(cfg)
    status: dict[str, Any] = {}
    try:
        status = json.loads(cfg.status_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        pass
    equity_rows = read_jsonl(cfg.state_path.parent / "equity.jsonl")
    signal_rows = read_jsonl(cfg.state_path.parent / "signals.jsonl")
    event_rows = read_jsonl(cfg.state_path.parent / "events.jsonl")

    initial = float(state.get("initial_cash") or cfg.initial_cash)
    trades = [t for t in (state.get("trades") or []) if isinstance(t, dict)]
    positions = state.get("positions") or {}
    now = datetime.now(CST)
    started = int(state.get("created_ts") or 0)

    curve: list[tuple[int, float]] = []
    for row in equity_rows:
        try:
            curve.append((int(row["ts"]), float(row["equity"])))
        except (KeyError, TypeError, ValueError):
            continue
    curve.sort(key=lambda x: x[0])
    equity_now = float(status.get("equity") or (curve[-1][1] if curve else initial))
    ret_pct = (equity_now / initial - 1) * 100.0 if initial else 0.0
    mdd, mdd_pct, peak_ts, trough_ts, _ = max_drawdown(curve)
    stats = trade_stats(trades)
    signals = [r.get("signal") or {} for r in signal_rows]
    outcomes = Counter(str(r.get("outcome") or "?") for r in signal_rows)
    kinds = Counter(str(s.get("kind") or "?") for s in signal_rows)
    sig_days: Counter[str] = Counter()
    for r in signal_rows:
        try:
            ts = int((r.get("signal") or {}).get("created_ts") or r.get("ts") or 0)
            if ts:
                sig_days[datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")] += 1
        except (TypeError, ValueError):
            continue

    lines: list[str] = []
    lines.append("# paper 运行报告（2 周样本收集）")
    lines.append("")
    lines.append(f"> 生成时间：{now.strftime('%Y-%m-%d %H:%M:%S')}（北京时间）  ")
    lines.append(f"> 模式：{cfg.mode} ｜ 账户起点：{fmt_cst(started) if started else '—'}  ")
    lines.append(f"> 数据：净值 {len(curve)} 条、信号 {len(signal_rows)} 条、成交 {len(trades)} 笔")
    lines.append("")
    lines.append("## 0. 速览")
    lines.append("")
    lines.append("| 指标 | 数值 |")
    lines.append("| --- | ---: |")
    lines.append(f"| 当前权益 | {money(equity_now)} USDT |")
    lines.append(f"| 累计收益 | {pct(ret_pct)} |")
    lines.append(f"| 最大回撤 | {money(mdd)} USDT（{mdd_pct:.2f}%） |")
    lines.append(f"| 累计成交 | {stats['n']} 笔 |")
    lines.append(f"| 胜率 | {stats['win_rate']:.1f}% |")
    lines.append(f"| 盈亏比 PF | {stats['pf']:.2f} |")
    lines.append(f"| 平均 R | {stats['avg_r']:+.2f} |")
    lines.append(f"| 累计手续费 | {money(stats['fees'])} USDT |")
    lines.append(f"| 今日已实现 | {money(state.get('realized_pnl_today'))} USDT |")
    lines.append(f"| 当前持仓 | {len(positions)} 个 |")
    if status.get("halted"):
        lines.append(f"| 状态 | ⚠️ 已暂停：{status.get('halt_reason')} |")
    else:
        lines.append("| 状态 | 运行中 |")
    lines.append("")

    lines.append("## 1. 净值与回撤")
    lines.append("")
    if curve:
        lines.append(f"- 净值区间：{fmt_cst(curve[0][0], '%m-%d %H:%M')} → "
                     f"{fmt_cst(curve[-1][0], '%m-%d %H:%M')}")
        lines.append(f"- 最大回撤：{money(mdd)} USDT（{mdd_pct:.2f}%），"
                     f"{fmt_cst(peak_ts, '%m-%d %H:%M')} → {fmt_cst(trough_ts, '%m-%d %H:%M')}")
        daily = daily_closes(curve, initial)
        if daily:
            lines.append("")
            lines.append("| 日期（UTC） | 收盘权益 | 当日收益 |")
            lines.append("| --- | ---: | ---: |")
            for day, eq, day_ret in daily:
                lines.append(f"| {day} | {money(eq)} | {pct(day_ret)} |")
    else:
        lines.append("还没有净值快照（引擎跑满 1 分钟后开始记录）。")
    lines.append("")

    lines.append("## 2. 交易统计")
    lines.append("")
    if trades:
        lines.append(f"- 共 {stats['n']} 笔：盈 {stats['wins']} / 亏 {stats['losses']}，"
                     f"胜率 {stats['win_rate']:.1f}%，PF {stats['pf']:.2f}，"
                     f"平均持仓 {stats['avg_hold_h']:.1f}h")
        lines.append("")
        lines.append("| 维度 | 分组 | 笔数 | 胜率 | 净盈亏 |")
        lines.append("| --- | --- | ---: | ---: | ---: |")
        for name, n, wr, pnl in breakdown(trades, "kind"):
            lines.append(f"| 信号 | {name} | {n} | {wr:.1f}% | {money(pnl)} |")
        for name, n, wr, pnl in breakdown(trades, "symbol"):
            lines.append(f"| 品种 | {name} | {n} | {wr:.1f}% | {money(pnl)} |")
        lines.append("")
        lines.append(f"全部 {len(trades)} 笔：")
        lines.append("")
        lines.append("| 时间 | 品种 | 触发买卖点 | 出场原因 | R | 盈亏 |")
        lines.append("| --- | --- | --- | --- | ---: | ---: |")
        for t in trades:
            tl = trigger_label(t)
            etl = exit_trigger_label(t)
            reason = str(t.get("reason") or "")
            exit_info = f"{reason}（{etl}）" if etl else reason
            lines.append(
                f"| {fmt_cst(int(t.get('exit_ts') or 0), '%m-%d %H:%M')} | "
                f"{t.get('symbol')} | {tl} | {exit_info} | "
                f"{float(t.get('r_multiple') or 0):+.2f} | {money(t.get('pnl'))} |")
    else:
        lines.append("还没有成交。paper 引擎只在**新信号**出现时开仓；等待即可，"
                     "也可以在面板里确认服务在跑。")
    lines.append("")

    lines.append("## 2b. 交易 K 线快照")
    lines.append("")
    snap_dir = cfg.root / "reports" / "trades"
    charts = [t for t in trades if t.get("chart_path")
              and (cfg.root / "reports" / str(t.get("chart_path"))).exists()]
    if charts:
        lines.append(f"- 共 {len(charts)} 张；全部快照：[trades/index.html](trades/index.html)")
        lines.append("- 每张图包含入场前/出场后上下文、入场/出场标记、止损/止盈线与成交量；"
                 "旧成交若未记录 stop/tp，图上会注明。")
        lines.append("")
        for t in charts[-8:]:
            path = str(t.get("chart_path"))
            lines.append(f"### {t.get('symbol')} {t.get('interval')} · "
                         f"{trigger_label(t)} · {float(t.get('pnl') or 0):+.2f} USDT")
            lines.append("")
            lines.append(f"![{t.get('symbol')} {t.get('interval')}]({path})")
            lines.append("")
    elif snap_dir.exists():
        lines.append("- 还没有带图的已平仓交易（快照在下次平仓后自动生成）。")
    else:
        lines.append("- 快照目录尚未建立；装上 Pillow 后，第一笔平仓会自动生成。")
    lines.append("")

    lines.append("## 3. 信号漏斗")
    lines.append("")
    if signal_rows:
        lines.append(f"- 收到新信号 {len(signal_rows)} 条；成交 {stats['n']} 笔。")
        lines.append("- 处理结果分布：" + "、".join(
            f"`{k}` {v}" for k, v in outcomes.most_common(12)))
        lines.append("- 信号类型分布：" + "、".join(
            f"`{k}` {v}" for k, v in kinds.most_common(12)))
        if sig_days:
            lines.append("")
            lines.append("| 日期（UTC） | 新信号数 |")
            lines.append("| --- | ---: |")
            for day in sorted(sig_days):
                lines.append(f"| {day} | {sig_days[day]} |")
    else:
        lines.append("还没有信号记录。")
    lines.append("")

    lines.append("## 4. 当前持仓")
    lines.append("")
    if positions:
        lines.append("| 品种 | 周期 | 数量 | 成本 | 止损 | 止盈 |")
        lines.append("| --- | --- | ---: | ---: | ---: | ---: |")
        for sym, p in positions.items():
            if not isinstance(p, dict):
                continue
            lines.append(
                f"| {sym} | {p.get('interval')} | {p.get('qty')} | "
                f"{money(p.get('entry_price'))} | {money(p.get('stop'))} | "
                f"{money(p.get('take_profit'))} |")
    else:
        lines.append("空仓。")
    lines.append("")

    lines.append("## 5. 结论与下一步")
    lines.append("")
    if stats["n"] < 20:
        lines.append(f"- 当前仅 {stats['n']} 笔成交，**样本不足以判断策略优劣**；继续 paper 收集。")
    else:
        lines.append(f"- 已累积 {stats['n']} 笔成交，可做首轮样本外观察，但仍需更长周期。")
    if len(curve) < 24 * 60 * 7:
        lines.append(f"- 净值快照仅 {len(curve)} 条（< 1 周），回撤/夏普暂不可靠。")
    lines.append("- 提醒：回测（2026-11 样本）显示当前信号集没有正期望；paper 的目的是收集"
                 "样本外数据，不是证明它会赚钱。")
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("复现：`python3 scripts/paper_report.py` ｜ 引擎状态：`python3 run.py status` ｜ "
                 "服务控制：`bash scripts/paper_service.sh status|start|stop`")
    lines.append("")

    # 机器可读摘要
    summary = {
        "generated_at": now.isoformat(),
        "mode": cfg.mode,
        "equity": equity_now,
        "return_pct": round(ret_pct, 4),
        "max_drawdown": round(mdd, 4),
        "max_drawdown_pct": round(mdd_pct, 4),
        "trades": stats["n"],
        "win_rate": round(stats["win_rate"], 2),
        "profit_factor": round(stats["pf"], 3),
        "avg_r": round(stats["avg_r"], 3),
        "signals": len(signal_rows),
        "equity_points": len(curve),
        "positions": len(positions),
        "events": len(event_rows),
    }
    return "\n".join(lines), summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="2 周 paper 运行报告")
    parser.add_argument("--config", default=None)
    parser.add_argument("--out", default=None)
    parser.add_argument("--print", action="store_true", dest="do_print")
    args = parser.parse_args(argv)
    cfg = Config.load(args.config)
    text, summary = build_report(cfg)
    out = Path(args.out) if args.out else (
        cfg.root / "reports" / f"paper-{datetime.now(CST):%Y%m%d}.md")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    print(f"报告已写入 {out}")
    if args.do_print:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
