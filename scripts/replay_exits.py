#!/usr/bin/env python3
"""离线回放：固定历史入场，比较止盈/止损/移动保护规则。

口径（v1）：
- 入场、方向、数量、初始止损、手续费率都取自已平仓交易，不重新择时。
- 用本地监测服务 1m K 线（`/api/klines`）从入场后的下一根完整 K 线开始回放。
- 每根 K 线只用 high/low/open/close；同一根内止损和止盈都命中时先判止损。
- 止损/止盈一律按触发价加减固定滑点成交；24h 窗口未退出按最后完整 K 线收盘价平仓。
- `gated` 模式保留非人工、非价格的系统退出（void/flip/invalid_structure/cancel/
  kill/daily_stop）：如果候选规则没有更早退出，就在原退出时间/价格退出。
- `pure` 模式忽略所有实际退出，只比较纯价格退出规则。
- 两种模式都不模拟人工调整/人工平仓。
- 手续费按实际交易的双边费率还原；滑点默认为每边 2 bps。
- `partial` 止盈允许先平一部分，剩余仓位继续按保本/移动止损和最终目标管理。

用法：
    python3 scripts/replay_exits.py --cache /tmp/exit_replay_bars_1m.json \
        --mode gated --horizon-hours 24 --out reports/exit-replay-v1.json
    python3 scripts/replay_exits.py --self-test

注意：本脚本只做离线分析，不修改 config.json、state 或实盘规则。
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
CST = ZoneInfo("Asia/Shanghai")
PRICE_EXIT_REASONS = {"stop", "trailing", "take_profit"}
BAR_SECONDS = 60


# --------------------------------------------------------------------------- data


@dataclass
class TradeCase:
    symbol: str
    interval: str
    side: str
    entry_ts: int
    entry_price: float
    qty: float
    initial_stop: float
    fee_rate: float
    actual_reason: str
    actual_exit_ts: int
    actual_exit_price: float
    actual_pnl: float
    actual_r: float
    manual_close: bool
    has_user_ops: bool
    gate: tuple[int, float, str] | None
    bars: list[dict] = field(default_factory=list)

    @property
    def direction(self) -> int:
        return 1 if self.side == "long" else -1

    @property
    def risk_unit(self) -> float:
        return abs(self.entry_price - self.initial_stop)


@dataclass(frozen=True)
class Rule:
    key: str
    label: str
    tp_r: float = 3.0
    be_trigger_r: float | None = 1.0
    be_mode: str = "entry"          # entry | net | none
    trail_mode: str = "none"        # none | legacy | dynamic
    trail_start_r: float = 1.0
    trail_distance_r: float = 0.75
    partials: tuple[tuple[float, float], ...] = ()  # (trigger R, fraction of original qty)
    be_buffer_bps: float = 0.0
    tp_r: float | None = 3.0
    # 以下字段用于“K 线在成本线上运行数量”的追踪条件；bar_count_n=0 表示不用。
    bar_count_interval_min: int = 0   # 0 = 用该笔入场周期；>0 = 固定分钟数
    bar_count_n: int = 0              # 连续站上成本线的 K 线数量门槛
    bar_count_tighten_n: int = 0      # 数量达到该值时收紧 trail
    trail_distance_r_tight: float = 0.5


def _load_json(path: str | Path) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _load_ops(path: str | Path) -> list[dict]:
    p = Path(path)
    if not p.exists():
        return []
    return [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines()
            if line.strip()]


def load_cases(
    state_path: str | Path,
    events_path: str | Path,
    ops_path: str | Path,
    bars_path: str | Path,
    cutoff: int,
    horizon_seconds: int,
    mode: str = "gated",
) -> tuple[list[TradeCase], dict]:
    """构建样本，仅保留有完整 24h/窗口后续行情的已平仓交易。"""
    state = _load_json(state_path)
    trades = state.get("trades") or []
    events = [json.loads(line) for line in Path(events_path).read_text(encoding="utf-8").splitlines()
              if line.strip()]
    open_by_order = {e["fill"]["order_id"]: e for e in events if e.get("type") == "open"}
    cache = _load_json(bars_path)
    cache_by_key = {(it["symbol"], int(it["entry_ts"])): it for it in cache["items"]}

    # 人工平仓：用 user_ops 里 applied close，按符号 + 最近平仓时间(60s内)匹配。
    applied_ops = [op for op in _load_ops(ops_path)
                   if op.get("status") == "applied"
                   and float(op.get("applied_ts") or 0) > 0]
    manual_keys: set[tuple[str, int]] = set()
    ops_keys: set[tuple[str, int]] = set()
    for op in applied_ops:
        op_ts = float(op["applied_ts"])
        # 任何一次生效操作都落入某个持仓的持有区间；同标的重叠时取最新入场。
        cand_ops = [t for t in trades if t["symbol"] == op.get("symbol")
                    and t["entry_ts"] - 5 <= op_ts <= t["exit_ts"] + 60]
        if cand_ops:
            t = max(cand_ops, key=lambda x: x["entry_ts"])
            ops_keys.add((t["symbol"], int(t["entry_ts"])))
        if op.get("action") != "close":
            continue
        applied = op_ts
        cands = [t for t in trades if t["symbol"] == op.get("symbol")
                 and abs(float(t["exit_ts"]) - applied) <= 60]
        if cands:
            t = min(cands, key=lambda x: abs(float(x["exit_ts"]) - applied))
            manual_keys.add((t["symbol"], int(t["entry_ts"])))

    cases: list[TradeCase] = []
    excluded: list[dict] = []
    for t in trades:
        et = int(t["entry_ts"])
        if et >= cutoff:
            continue
        if et + horizon_seconds > cutoff:
            excluded.append({"symbol": t["symbol"], "entry_ts": et,
                             "reason": "insufficient_followup"})
            continue
        open_event = open_by_order.get(t.get("entry_order_id"))
        if open_event is None:
            excluded.append({"symbol": t["symbol"], "entry_ts": et, "reason": "no_open_event"})
            continue
        stop = float(open_event.get("stop") or 0)
        entry = float(t["entry_price"])
        if stop <= 0 or abs(entry - stop) <= 0:
            excluded.append({"symbol": t["symbol"], "entry_ts": et, "reason": "bad_initial_stop"})
            continue
        bar_item = cache_by_key.get((t["symbol"], et))
        if bar_item is None:
            excluded.append({"symbol": t["symbol"], "entry_ts": et, "reason": "missing_bars"})
            continue
        expected_bars = max(0, int(((et + horizon_seconds) - _first_full_bar(et)) // BAR_SECONDS))
        got_bars = sum(1 for b in bar_item["bars"]
                       if _first_full_bar(et) <= int(b["t"]) and int(b["t"]) + BAR_SECONDS <= et + horizon_seconds)
        if got_bars < max(1, int(expected_bars * 0.98)):
            excluded.append({"symbol": t["symbol"], "entry_ts": et,
                             "reason": f"bar_gap({got_bars}/{expected_bars})"})
            continue
        qty = float(t["qty"])
        fee_rate = float(t["fee"]) / (qty * (entry + float(t["exit_price"]))) if t["fee"] else 0.0
        if not (0 < fee_rate < 0.01):
            excluded.append({"symbol": t["symbol"], "entry_ts": et, "reason": "bad_fee_rate"})
            continue
        manual = (t["symbol"], et) in manual_keys
        has_ops = (t["symbol"], et) in ops_keys
        reason = str(t.get("reason") or "")
        gate: tuple[int, float, str] | None = None
        if mode == "gated" and not manual and reason not in PRICE_EXIT_REASONS and reason != "manual":
            gate = (int(t["exit_ts"]), float(t["exit_price"]), reason)
        cases.append(TradeCase(
            symbol=t["symbol"], interval=str(t.get("interval") or "1m"),
            side=str(t.get("side") or "long"), entry_ts=et,
            entry_price=entry, qty=qty, initial_stop=stop, fee_rate=fee_rate,
            actual_reason=reason, actual_exit_ts=int(t["exit_ts"]),
            actual_exit_price=float(t["exit_price"]), actual_pnl=float(t["pnl"]),
            actual_r=float(t["r_multiple"]), manual_close=manual,
            has_user_ops=has_ops, gate=gate,
            bars=bar_item["bars"],
        ))
    meta = {"cutoff": cutoff, "horizon_seconds": horizon_seconds, "mode": mode,
            "closed_trades": len(trades), "included_cases": len(cases),
            "excluded": excluded, "manual_close_keys": len(manual_keys),
            "cache_cutoff": cache.get("cutoff")}
    return cases, meta


def _first_full_bar(entry_ts: int) -> int:
    """入场分钟丢弃，从下一根完整 1m K 线开始。"""
    return (int(entry_ts) // BAR_SECONDS + 1) * BAR_SECONDS


def _interval_seconds(interval: str) -> int:
    """把 '5m'/'15m'/'1h' 等入场周期转成秒；无法识别时返回 0。"""
    text = interval.strip().lower()
    if not text:
        return 0
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
    try:
        if text[-1] in units:
            return max(0, int(float(text[:-1]) * units[text[-1]]))
        return max(0, int(float(text) * 60))
    except ValueError:
        return 0


# --------------------------------------------------------------------------- engine


def _fill_exit(price: float, direction: int, slip: float) -> float:
    """卖出(多)价向下、买入(空)价向上，加 2bps 不利滑点。"""
    return price * (1.0 - direction * slip)


def _net_be_price(entry: float, direction: int, fee_rate: float, slip: float,
                  buffer_bps: float = 0.0) -> float:
    """算上双边手续费与退出滑点后，净盈亏约为 0 的止损触发价。"""
    return entry * (1.0 + direction * (2.0 * fee_rate + slip + buffer_bps / 10000.0))


def simulate_case(case: TradeCase, rule: Rule, horizon_seconds: int, slip: float) -> dict:
    direction = case.direction
    entry = case.entry_price
    risk = case.risk_unit
    qty = case.qty
    if risk <= 0 or qty <= 0:
        raise ValueError("invalid risk/qty")
    stop = case.initial_stop
    first_full = _first_full_bar(case.entry_ts)
    horizon_ts = case.entry_ts + horizon_seconds
    bar_interval = (rule.bar_count_interval_min * 60 if rule.bar_count_interval_min > 0
                    else _interval_seconds(case.interval))
    if not bar_interval or rule.bar_count_n <= 0:
        bar_interval = 0
    cost_line = (_net_be_price(entry, direction, case.fee_rate, slip, rule.be_buffer_bps)
                 if rule.be_mode == "net" else entry)
    bars_above_cost = 0

    gate = case.gate
    if gate is not None and int(gate[0]) >= horizon_ts:
        gate = None
    if gate is not None:
        end_ts = int(gate[0])
        terminal_kind = "gate"
        terminal_price = float(gate[1])
    else:
        end_ts = horizon_ts
        terminal_kind = "time"
        terminal_price = None

    bars = [b for b in case.bars
            if first_full <= int(b["t"]) and int(b["t"]) + BAR_SECONDS <= end_ts]
    # 止盈阶梯：先部分止盈，最后一档是剩余仓位的最终目标。
    assert 0.0 <= sum(f for _, f in rule.partials) < 1.0
    targets: list[tuple[float, float]] = [(r, frac) for r, frac in rule.partials]
    rem_partial = sum(f for _, f in rule.partials)
    if rule.tp_r is not None:
        targets.append((rule.tp_r, 1.0 - rem_partial))
    target_idx = 0
    remaining = 1.0
    legs: list[dict] = []
    stop_moved = False
    trail_active = False
    partial_taken = False
    highwater = entry
    exit_kind = None
    final_ts: int | None = None

    def add_leg(kind: str, raw_price: float, frac: float, ts: int, apply_slip: bool) -> None:
        nonlocal remaining
        f = min(frac, remaining)
        if f <= 1e-12:
            return
        fill = _fill_exit(raw_price, direction, slip) if apply_slip else raw_price
        q = qty * f
        gross = direction * (fill - entry) * q
        fee = case.fee_rate * (entry + fill) * q
        legs.append({"kind": kind, "price": fill, "raw_price": raw_price,
                     "fraction": f, "ts": ts, "gross": gross, "fee": fee,
                     "net": gross - fee})
        remaining -= f

    for bar in bars:
        t = int(bar["t"])
        o, h, l, c = float(bar["o"]), float(bar["h"]), float(bar["l"]), float(bar["c"])

        # 1) 止损优先；跳空穿越按更差的 open 成交。
        if (direction > 0 and l <= stop) or (direction < 0 and h >= stop):
            raw = min(o, stop) if direction > 0 else max(o, stop)
            if trail_active:
                kind = "trail"
            elif stop_moved:
                kind = "be"
            else:
                kind = "stop"
            add_leg(kind, raw, remaining, t + BAR_SECONDS, True)
            exit_kind = kind
            final_ts = t + BAR_SECONDS
            break

        # 2) 止盈：同一根内按阶梯顺序，若剩余仓位全部成交则结束。
        while target_idx < len(targets) and remaining > 1e-12:
            trig_r, frac = targets[target_idx]
            tp = entry + direction * trig_r * risk
            hit = h >= tp if direction > 0 else l <= tp
            if not hit:
                break
            add_leg("tp", tp, frac, t + BAR_SECONDS, True)
            if target_idx < len(rule.partials):
                partial_taken = True
            target_idx += 1
            if remaining <= 1e-12:
                exit_kind = "tp"
                final_ts = t + BAR_SECONDS
                break
        if remaining <= 1e-12:
            break

        # 3) 用本根 K 线的极值更新高水位，再从下一根开始生效。
        ext = h if direction > 0 else l
        highwater = max(highwater, ext) if direction > 0 else min(highwater, ext)
        mfe_r = direction * (highwater - entry) / risk
        # 统计完整 K 线（按该笔入场周期或固定周期）连续收盘在成本线上方的数量。
        # 入场后的第一个周期 K 线从 first_full 之后的完整周期开始算，避免半根 K 线。
        if bar_interval and (t + BAR_SECONDS) % bar_interval == 0 and \
                (t + BAR_SECONDS - bar_interval) >= first_full:
            if c > cost_line:
                bars_above_cost += 1
            else:
                bars_above_cost = 0
        new_stop = stop
        if rule.be_trigger_r is not None and rule.be_mode != "none" and mfe_r >= rule.be_trigger_r:
            if rule.be_mode == "net":
                be = _net_be_price(entry, direction, case.fee_rate, slip, rule.be_buffer_bps)
            else:
                be = entry
            new_stop = max(new_stop, be) if direction > 0 else min(new_stop, be)
        count_ok = (rule.bar_count_n <= 0 or
                    (bar_interval > 0 and bars_above_cost >= rule.bar_count_n))
        if rule.trail_mode == "dynamic" and mfe_r >= rule.trail_start_r and count_ok:
            distance = rule.trail_distance_r
            if rule.bar_count_tighten_n > 0 and bars_above_cost >= rule.bar_count_tighten_n:
                distance = rule.trail_distance_r_tight
            cand = highwater - direction * distance * risk
            improved = cand > new_stop if direction > 0 else cand < new_stop
            if improved:
                new_stop = cand
                trail_active = True
        elif rule.trail_mode == "legacy" and mfe_r >= 1.5:
            cand = entry + direction * 0.5 * risk
            improved = cand > new_stop if direction > 0 else cand < new_stop
            if improved:
                new_stop = cand
                trail_active = True
        if (new_stop > stop + 1e-12) if direction > 0 else (new_stop < stop - 1e-12):
            stop = new_stop
            stop_moved = True

    if remaining > 1e-12:
        if terminal_kind == "gate":
            add_leg("gate", float(terminal_price), remaining, end_ts, False)
            exit_kind = "gate"
            final_ts = end_ts
        else:
            if bars:
                raw = float(bars[-1]["c"])
                ts = int(bars[-1]["t"]) + BAR_SECONDS
            else:
                raw = entry
                ts = case.entry_ts
            add_leg("time", raw, remaining, ts, True)
            exit_kind = "time"
            final_ts = ts

    total_net = sum(l["net"] for l in legs)
    total_fee = sum(l["fee"] for l in legs)
    risk_amount = risk * qty
    return {
        "symbol": case.symbol, "side": case.side, "entry_ts": case.entry_ts,
        "entry_price": entry, "exit_ts": final_ts, "exit_kind": exit_kind,
        "pnl": total_net, "r_multiple": total_net / risk_amount,
        "risk_amount": risk_amount,
        "fee": total_fee, "legs": legs, "trail_active": trail_active,
        "stop_moved": stop_moved, "partial_filled": partial_taken,
        "bars_above_cost": bars_above_cost,
    }


def run_rules(cases: list[TradeCase], rules: list[Rule], horizon_seconds: int,
              slip: float) -> list[dict]:
    out = []
    for rule in rules:
        per_trade = []
        for c in cases:
            res = simulate_case(c, rule, horizon_seconds, slip)
            res.update({"rule": rule.key, "actual_reason": c.actual_reason,
                        "manual_close": c.manual_close,
                        "has_user_ops": c.has_user_ops,
                        "actual_r": c.actual_r, "actual_pnl": c.actual_pnl})
            per_trade.append(res)
        out.append({"rule": rule.key, "label": rule.label,
                    "summary": _summarize(per_trade), "trades": per_trade})
    return out


def _summarize(rows: list[dict]) -> dict:
    n = len(rows)
    net = [r["pnl"] for r in rows]
    wins = [x for x in net if x > 0]
    losses = [x for x in net if x < 0]
    total_net = sum(net)
    gross_win = sum(wins)
    gross_loss = -sum(losses)
    # 按最终退出时间排序，计算已实现权益回撤（初始 10000，同原始 paper 账户）。
    equity = 10000.0
    peak = equity
    max_dd = 0.0
    max_dd_pct = 0.0
    for r in sorted(rows, key=lambda x: (x["exit_ts"] or 0, x["entry_ts"])):
        equity += r["pnl"]
        peak = max(peak, equity)
        max_dd = max(max_dd, peak - equity)
        if peak > 0:
            max_dd_pct = max(max_dd_pct, (peak - equity) / peak)
    exit_counts = Counter(r["exit_kind"] for r in rows)
    r_sum = sum(r["r_multiple"] for r in rows)
    # 累计 R 曲线回撤，便于和实盘 R 口径对照。
    cum_r = 0.0
    peak_r = 0.0
    max_dd_r = 0.0
    for r in sorted(rows, key=lambda x: (x["exit_ts"] or 0, x["entry_ts"])):
        cum_r += r["r_multiple"]
        peak_r = max(peak_r, cum_r)
        max_dd_r = max(max_dd_r, peak_r - cum_r)
    return {
        "n": n, "wins": len(wins), "losses": len(losses),
        "win_rate": len(wins) / n if n else 0.0,
        "win_rate_pct": (len(wins) / n * 100) if n else 0.0,
        "win_ge_01r": sum(1 for r in rows if r["r_multiple"] >= 0.1),
        "win_ge_01r_pct": (sum(1 for r in rows if r["r_multiple"] >= 0.1) / n * 100) if n else 0.0,
        "near_zero": sum(1 for r in rows if abs(r["r_multiple"]) <= 0.05),
        "avg_r": r_sum / n if n else 0.0, "sum_r": r_sum,
        "total_risk": sum(r["risk_amount"] for r in rows),
        "risk_weighted_r": total_net / sum(r["risk_amount"] for r in rows)
        if sum(r["risk_amount"] for r in rows) > 0 else 0.0,
        "avg_win": (gross_win / len(wins)) if wins else 0.0,
        "avg_loss": (gross_loss / len(losses)) if losses else 0.0,
        "avg_win_r": (sum(r["r_multiple"] for r in rows if r["pnl"] > 0) / len(wins)) if wins else 0.0,
        "avg_loss_r": (sum(r["r_multiple"] for r in rows if r["pnl"] < 0) / len(losses)) if losses else 0.0,
        "net_pnl": total_net, "profit_factor": (gross_win / gross_loss) if gross_loss > 0 else math.inf,
        "gross_win": gross_win, "gross_loss": gross_loss,
        "max_dd_usd": max_dd, "max_dd_pct": max_dd_pct * 100,
        "max_dd_r": max_dd_r,
        "avg_hold_h": (sum(max(0, (r["exit_ts"] or 0) - r["entry_ts"]) for r in rows) / n / 3600) if n else 0.0,
        "exit_counts": dict(exit_counts),
        "partial_trades": sum(1 for r in rows if r.get("partial_filled")),
    }


def _actual_summary(cases: list[TradeCase]) -> dict:
    """样本原始结果（含实际人工操作），用于和回放基线核对。"""
    n = len(cases)
    wins = sum(1 for c in cases if c.actual_pnl > 0)
    risk_sum = sum(c.risk_unit * c.qty for c in cases)
    pnl = sum(c.actual_pnl for c in cases)
    return {
        "n": n, "wins": wins, "win_rate_pct": (wins / n * 100) if n else 0.0,
        "net_pnl": pnl, "sum_r": sum(c.actual_r for c in cases),
        "risk_weighted_r": pnl / risk_sum if risk_sum > 0 else 0.0,
    }


def _subset_payload(cases: list[TradeCase], results: list[dict]) -> dict:
    defs = {
        "no_ops": lambda x: not x["has_user_ops"],
        "ops_adjust_only": lambda x: x["has_user_ops"] and not x["manual_close"],
        "manual_close": lambda x: x["manual_close"],
    }
    out: dict[str, Any] = {}
    for name, pred in defs.items():
        sub_cases = [c for c in cases
                     if pred({"has_user_ops": c.has_user_ops,
                              "manual_close": c.manual_close})]
        out[name] = {
            "n": len(sub_cases),
            "actual": _actual_summary(sub_cases),
            "rules": {r["rule"]: _summarize(
                [t for t in r["trades"]
                 if pred({"has_user_ops": t["has_user_ops"],
                          "manual_close": t["manual_close"]})])
                for r in results},
        }
    return out


# --------------------------------------------------------------------------- rules

RULES: list[Rule] = [
    Rule("current", "当前：3R止盈 + 1R保本(开仓价)", 3.0, 1.0, "entry"),
    Rule("be1_net", "1R 净保本（成本+双边费+滑点）", 3.0, 1.0, "net"),
    Rule("be075_net", "0.75R 净保本", 3.0, 0.75, "net"),
    Rule("be05_net", "0.5R 净保本", 3.0, 0.5, "net"),
    Rule("legacy_trail", "现 trail 模式：1R保本，1.5R→+0.5R", 3.0, 1.0, "entry", "legacy"),
    Rule("dyn05", "1R净保本 + 棘轮 0.5R（最高价-0.5R）", 3.0, 1.0, "net", "dynamic", 1.0, 0.5),
    Rule("dyn075", "1R净保本 + 棘轮 0.75R", 3.0, 1.0, "net", "dynamic", 1.0, 0.75),
    Rule("dyn10", "1R净保本 + 棘轮 1.0R", 3.0, 1.0, "net", "dynamic", 1.0, 1.0),
    Rule("tp2_dyn075", "2R止盈 + 1R净保本 + 棘轮0.75R", 2.0, 1.0, "net", "dynamic", 1.0, 0.75),
    Rule("tp15_dyn075", "1.5R止盈 + 1R净保本 + 棘轮0.75R", 1.5, 1.0, "net", "dynamic", 1.0, 0.75),
    Rule("partial1_dyn075", "1R卖50% + 剩余棘轮0.75R/3R目标", 3.0, 1.0, "net", "dynamic", 1.0, 0.75,
         ((1.0, 0.5),)),
    Rule("partial15_dyn075", "1.5R卖50% + 剩余棘轮0.75R/3R目标", 3.0, 1.0, "net", "dynamic", 1.0, 0.75,
         ((1.5, 0.5),)),
]

# 胜率优先 / “先保本、盈利扩大再追踪”的候选。
# be_buffer_bps=1 表示保本止损放在净成本上方 1bp，避免保本单被几毛钱费用算成亏损；
# 否则严格胜率会被 ±0.005R 的舍入噪声左右。
WINRATE_RULES: list[Rule] = [
    Rule("cur", "当前：3R止盈+1R保本(开仓价)", tp_r=3.0,
         be_trigger_r=1.0, be_mode="entry"),
    Rule("be1buf", "1R净保本+1bp（只有保本，无追踪）", tp_r=3.0,
         be_trigger_r=1.0, be_mode="net", be_buffer_bps=1.0),
    Rule("be05_ts15_d05_tp2", "0.5R净保本 + 1.5R启动棘轮0.5R + 2R目标", tp_r=2.0,
         be_trigger_r=0.5, be_mode="net", trail_mode="dynamic", trail_start_r=1.5,
         trail_distance_r=0.5, be_buffer_bps=1.0),
    Rule("be05_ts1_d075_tp2", "0.5R净保本 + 1R启动棘轮0.75R + 2R目标", tp_r=2.0,
         be_trigger_r=0.5, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0),
    Rule("be075_ts1_d075_tp2", "0.75R净保本 + 1R启动棘轮0.75R + 2R目标", tp_r=2.0,
         be_trigger_r=0.75, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0),
    Rule("be075_ts15_d075_tp2", "0.75R净保本 + 1.5R启动棘轮0.75R + 2R目标", tp_r=2.0,
         be_trigger_r=0.75, be_mode="net", trail_mode="dynamic", trail_start_r=1.5,
         trail_distance_r=0.75, be_buffer_bps=1.0),
    Rule("be075_ts15_d075_tp3", "0.75R净保本 + 1.5R启动棘轮0.75R + 3R目标", tp_r=3.0,
         be_trigger_r=0.75, be_mode="net", trail_mode="dynamic", trail_start_r=1.5,
         trail_distance_r=0.75, be_buffer_bps=1.0),
    Rule("be1_ts15_d075_tp2", "1R净保本 + 1.5R启动棘轮0.75R + 2R目标", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.5,
         trail_distance_r=0.75, be_buffer_bps=1.0),
    Rule("ts1_d075_tp2", "1R净保本 + 1R启动棘轮0.75R + 2R目标", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0),
    Rule("bc_entry_N3", "1R净保本；入场周期连续3根收在成本上才棘轮0.75R + 2R", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0,
         bar_count_n=3),
    Rule("bc_entry_N5", "1R净保本；入场周期连续5根收在成本上才棘轮0.75R + 2R", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0,
         bar_count_n=5),
    Rule("bc_entry_N3_step", "1R净保本；连续3根后棘轮0.75R，6根后收紧0.5R + 2R", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0,
         bar_count_n=3, bar_count_tighten_n=6, trail_distance_r_tight=0.5),
    Rule("bc_5m_N3", "1R净保本；5m连续3根收在成本上才棘轮0.75R + 2R", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0,
         bar_count_interval_min=5, bar_count_n=3),
    Rule("bc_1m_N10", "1R净保本；1m连续10根收在成本上才棘轮0.75R + 2R", tp_r=2.0,
         be_trigger_r=1.0, be_mode="net", trail_mode="dynamic", trail_start_r=1.0,
         trail_distance_r=0.75, be_buffer_bps=1.0,
         bar_count_interval_min=1, bar_count_n=10),
]

RULE_SETS = {"current": RULES, "winrate": WINRATE_RULES}


# --------------------------------------------------------------------------- fetch/main


def _fetch_bars(symbol: str, entry_ts: int, end_ts: int, api: str) -> dict:
    limit = 1700
    q = urllib.parse.urlencode({"symbol": symbol, "interval": "1m",
                               "limit": limit, "end": int(end_ts)})
    last: Exception | None = None
    for attempt in range(4):
        try:
            with urllib.request.urlopen(f"{api}/api/klines?{q}", timeout=45) as r:
                d = json.load(r)
            if not d.get("bars"):
                raise RuntimeError("empty bars")
            return d
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + 2 * attempt)
    raise RuntimeError(f"fetch bars failed {symbol}@{entry_ts}: {last}")


def fetch_cache(state_path: str | Path, cache_path: str | Path, cutoff: int,
                horizon_seconds: int, api: str) -> dict:
    """从本地监测服务抓取 1m K 线（24h 约 1440 根；一次性取 1700 根）。"""
    trades = _load_json(state_path).get("trades") or []
    items = []
    for i, t in enumerate(trades):
        et = int(t["entry_ts"])
        if et >= cutoff:
            continue
        end = min(et + horizon_seconds + 180, cutoff)
        d = _fetch_bars(t["symbol"], et, end, api)
        items.append({"symbol": t["symbol"], "entry_ts": et, "exit_ts": t["exit_ts"],
                      "end": end, "bars": d["bars"], "live": d.get("live")})
        if (i + 1) % 10 == 0:
            print(f"fetched {i + 1}/{len(trades)}", flush=True)
    payload = {"source": f"{api}/api/klines", "interval": "1m",
               "horizon_seconds": horizon_seconds, "cutoff": cutoff, "items": items}
    Path(cache_path).write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return payload


def _ensure_cache(args: argparse.Namespace, cutoff: int, horizon_seconds: int) -> None:
    p = Path(args.cache)
    if p.exists() and not args.refresh:
        cache = _load_json(p)
        if int(cache.get("horizon_seconds") or 0) >= horizon_seconds and \
                int(cache.get("cutoff") or 0) >= cutoff:
            return
    print(f"fetching 1m bars -> {p}", flush=True)
    fetch_cache(args.state, p, cutoff, horizon_seconds, args.api)


def _default_cutoff() -> int:
    state = _load_json(ROOT / "state/state.json")
    return int(state.get("updated_ts") or time.time())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--state", default=str(ROOT / "state/state.json"))
    ap.add_argument("--events", default=str(ROOT / "state/events.jsonl"))
    ap.add_argument("--ops", default=str(ROOT / "data/user_ops/dataset.jsonl"))
    ap.add_argument("--cache", default="/tmp/exit_replay_bars_1m.json")
    ap.add_argument("--api", default="http://127.0.0.1:8765")
    ap.add_argument("--cutoff", type=int, default=0,
                    help="Unix 秒；默认取 state.updated_ts。若 cache 已存在，优先用 cache.cutoff")
    ap.add_argument("--horizon-hours", type=float, default=24.0)
    ap.add_argument("--mode", choices=("gated", "pure"), default="gated")
    ap.add_argument("--rule-set", choices=tuple(RULE_SETS), default="current",
                    help="current=原 v1 候选；winrate=胜率优先/保本后追踪候选")
    ap.add_argument("--slippage-bps", type=float, default=2.0)
    ap.add_argument("--out", default=str(ROOT / "reports/exit-replay-v1.json"))
    ap.add_argument("--refresh", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)

    if args.self_test:
        return _self_test()

    horizon_seconds = int(args.horizon_hours * 3600)
    if horizon_seconds <= 0 or horizon_seconds > 24 * 3600:
        ap.error("v1 只支持 0 < horizon <= 24h（缓存一次性 1700 根 1m）")
    cutoff = args.cutoff
    if cutoff <= 0:
        if Path(args.cache).exists() and not args.refresh:
            cutoff = int(_load_json(args.cache).get("cutoff") or 0)
        if cutoff <= 0:
            cutoff = _default_cutoff()
    _ensure_cache(args, cutoff, horizon_seconds)
    cache = _load_json(args.cache)
    cutoff = int(cache.get("cutoff") or cutoff)
    cases, meta = load_cases(args.state, args.events, args.ops, args.cache, cutoff,
                             horizon_seconds, args.mode)
    if not cases:
        print("没有可用样本", file=sys.stderr)
        return 2
    slip = args.slippage_bps / 10000.0
    rules = RULE_SETS[args.rule_set]
    results = run_rules(cases, rules, horizon_seconds, slip)
    meta.update({"cases": [{"symbol": c.symbol, "entry_ts": c.entry_ts,
                            "manual_close": c.manual_close,
                            "has_user_ops": c.has_user_ops,
                            "interval": c.interval,
                            "actual_reason": c.actual_reason,
                            "actual_pnl": c.actual_pnl, "actual_r": c.actual_r,
                            "risk_amount": c.risk_unit * c.qty,
                            "gate": c.gate} for c in cases],
                 "actual": _actual_summary(cases),
                 "subsets": _subset_payload(cases, results),
                 "rule_set": args.rule_set,
                 "rules": [asdict(r) for r in rules]})
    payload = {"meta": meta, "results": results}
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    _print_summary(payload)
    return 0


def _print_summary(payload: dict) -> None:
    meta = payload["meta"]
    print(f"\n样本 {meta['included_cases']} 笔（{meta['closed_trades']} 笔已平仓，"
          f"剔除 {len(meta['excluded'])} 笔）；mode={meta['mode']}，"
          f"窗口={meta['horizon_seconds'] / 3600:g}h，"
          f"人工平仓匹配 {meta['manual_close_keys']} 笔")
    print(f"{'规则':<34} {'胜率':>6} {'胜/负':>7} {'净R':>7} {'PF':>6} {'均R':>6} {'净USDT':>9} {'回撤R':>6}")
    for r in payload["results"]:
        s = r["summary"]
        pf = "inf" if s["profit_factor"] == math.inf else f"{s['profit_factor']:.2f}"
        print(f"{r['label']:<34} {s['win_rate_pct']:>5.1f}% {s['wins']:>3}/{s['losses']:<3} "
              f"{s['sum_r']:>7.2f} {pf:>6} {s['avg_r']:>6.2f} {s['net_pnl']:>9.2f} {s['max_dd_r']:>6.2f}")
        print(f"  退出: {s['exit_counts']}")
        print(f"  风险加权R: {s['risk_weighted_r']:+.3f} | 平均盈利 ${s['avg_win']:.1f} | "
              f"平均亏损 ${s['avg_loss']:.1f} | 平均持仓 {s['avg_hold_h']:.1f}h | "
              f"≥0.1R胜率 {s['win_ge_01r_pct']:.1f}%")


# --------------------------------------------------------------------------- self-test


def _bar(t: int, o: float, h: float, l: float, c: float) -> dict:
    return {"t": t, "o": o, "h": h, "l": l, "c": c}


def _case(bars: list[dict], **kw: Any) -> TradeCase:
    base = dict(symbol="TESTUSDT", side="long", entry_ts=600, entry_price=100.0,
                interval="5m",
                qty=1.0, initial_stop=99.0, fee_rate=0.0005,
                actual_reason="time", actual_exit_ts=0, actual_exit_price=100.0,
                actual_pnl=0.0, actual_r=0.0, manual_close=False,
                has_user_ops=False, gate=None, bars=bars)
    base.update(kw)
    return TradeCase(**base)


def _self_test() -> int:
    import unittest

    class T(unittest.TestCase):
        def test_initial_stop(self) -> None:
            c = _case([_bar(660, 100, 101, 98.9, 99), _bar(720, 100, 101, 99.5, 100)])
            r = simulate_case(c, Rule("x", "x", tp_r=3.0, be_trigger_r=1.0, be_mode="entry"),
                              24 * 3600, 0.0002)
            self.assertEqual(r["exit_kind"], "stop")
            self.assertLess(r["r_multiple"], -1.0)  # 止损 + 费用 + 滑点

        def test_be_fee_net(self) -> None:
            bars = [_bar(660, 100, 101, 100.5, 100.8),  # 触及 1R
                    _bar(720, 100.8, 100.9, 99.8, 100.0)]
            c = _case(bars)
            r = simulate_case(c, Rule("x", "x", be_trigger_r=1.0, be_mode="net"),
                              24 * 3600, 0.0002)
            self.assertEqual(r["exit_kind"], "be")
            self.assertGreaterEqual(r["r_multiple"], -0.02)
            self.assertLessEqual(r["r_multiple"], 0.02)

        def test_short_trail_moves_down_only(self) -> None:
            bars = [_bar(660, 100, 100.5, 97.5, 97.8),  # 到 2.5R，未到 3R 止盈
                    _bar(720, 97.7, 98.6, 97.6, 98.4),   # 回踩到 trail 止损
                    _bar(780, 98.4, 99.5, 98.0, 99.0)]
            c = _case(bars, side="short", initial_stop=101.0)
            r = simulate_case(c, Rule("x", "x", be_trigger_r=1.0, be_mode="net",
                                      trail_mode="dynamic", trail_start_r=1.0,
                                      trail_distance_r=0.75), 24 * 3600, 0.0002)
            # 最低 97.5（2.5R）-> 空头 trail stop = 97.5 + 0.75 = 98.25
            self.assertEqual(r["exit_kind"], "trail")
            self.assertGreater(r["r_multiple"], 1.5)

        def test_same_bar_stop_priority(self) -> None:
            bars = [_bar(660, 100, 104, 98.5, 100)]  # 同时到 stop 与 3R TP
            c = _case(bars)
            r = simulate_case(c, Rule("x", "x", be_trigger_r=None, be_mode="none"),
                              24 * 3600, 0.0002)
            self.assertEqual(r["exit_kind"], "stop")
            self.assertLess(r["r_multiple"], 0)
            self.assertEqual(r["legs"][0]["kind"], "stop")

        def test_partial_ladder(self) -> None:
            bars = [_bar(660, 100, 101.2, 100.5, 101.0),  # 1R 部分
                    _bar(720, 101.0, 103.2, 100.8, 103.0), # 3R 剩余
                    _bar(780, 103, 103, 100, 100)]
            c = _case(bars)
            rule = Rule("x", "x", tp_r=3.0, be_trigger_r=1.0, be_mode="net",
                        trail_mode="dynamic", trail_start_r=1.0,
                        trail_distance_r=0.75, partials=((1.0, 0.5),))
            r = simulate_case(c, rule, 24 * 3600, 0.0002)
            self.assertEqual(r["exit_kind"], "tp")
            self.assertTrue(r["partial_filled"])
            self.assertEqual(len(r["legs"]), 2)
            self.assertAlmostEqual(sum(l["fraction"] for l in r["legs"]), 1.0)
            self.assertAlmostEqual(r["legs"][0]["fraction"], 0.5)

        def test_gate_before_horizon(self) -> None:
            bars = [_bar(660, 100, 100.5, 99.5, 100)]  # 不触发
            c = _case(bars, gate=(720, 100.2, "void"))
            r = simulate_case(c, Rule("x", "x", be_trigger_r=None, be_mode="none"),
                              24 * 3600, 0.0002)
            self.assertEqual(r["exit_kind"], "gate")
            self.assertAlmostEqual(r["legs"][0]["raw_price"], 100.2)

        def test_bar_count_gate(self) -> None:
            bars = [_bar(660, 100, 101.0, 100.5, 101.0),   # 成本上方第 1 根
                    _bar(720, 101, 102.0, 100.2, 101.8),   # 第 2 根，未到 3 根
                    _bar(780, 101, 102.5, 100.0, 100.5)]   # 回到成本下方，触发保本止损
            c = _case(bars, interval="1m")
            common = dict(tp_r=3.0, be_trigger_r=1.0, be_mode="net",
                          trail_mode="dynamic", trail_start_r=1.0,
                          trail_distance_r=0.75, be_buffer_bps=1.0)
            r3 = simulate_case(c, Rule("x3", "x3", bar_count_n=3, **common),
                               24 * 3600, 0.0002)
            self.assertEqual(r3["exit_kind"], "be")
            self.assertEqual(r3["bars_above_cost"], 2)
            r2 = simulate_case(c, Rule("x2", "x2", bar_count_n=2, **common),
                               24 * 3600, 0.0002)
            self.assertEqual(r2["exit_kind"], "trail")
            self.assertEqual(r2["bars_above_cost"], 2)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(T)
    res = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if res.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
