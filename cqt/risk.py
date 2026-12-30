"""仓位与风控：所有“能不能开 / 开多大 / 何时必须走”的硬规则都在这里。

口径与缠论项目 `scripts/backtest_trade_rules.py` 对齐：
- 止损 = 入场价 - ATR(14) × atr_stop_mult（结构位不可得时的兜底）；
- 止盈 = 入场价 + RR × 风险距离；
- 移动保护：1R 保本，1.5R 后 trail；与 `protect=be/trail` 同口径。
- stage075（2026-12-27 起 paper 使用）：0.75R 移到含费净保本+1bp，
  1R 后按最高水位回撤 0.75R 追踪，止盈由 `take_profit_rr` 控制（本次为 2R）。
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from .config import Config
from .indicators import atr as atr_series
from .indicators import last_valid
from .models import Position, SymbolInfo

MIN_STOP_PCT = 0.002      # 止损距离至少 0.2%，避免异常 ATR 导致仓位过大
MAX_STOP_PCT = 0.15       # 止损距离最多 15%，避免仓位被压到无意义
STAGE075_BE_TRIGGER_R = 0.75
STAGE075_TRAIL_START_R = 1.0
STAGE075_TRAIL_DISTANCE_R = 0.75


@dataclass
class PositionPlan:
    qty: float
    notional: float
    entry: float
    stop: float
    take_profit: float
    atr: float
    risk_amount: float


def floor_to_step(value: float, step: float) -> float:
    if step <= 0:
        return round(float(value), 12)
    return round(math.floor(float(value) / step + 1e-9) * step, 12)


def compute_stop(bars: list[dict], entry: float, atr_period: int,
                 atr_mult: float, side: str = "long") -> tuple[float, float] | None:
    """返回 (stop, atr_value)。bars 为信号周期最近若干根（升序）。"""
    if not bars or entry <= 0:
        return None
    atr_value = last_valid(atr_series(bars, atr_period))
    if not atr_value or atr_value <= 0:
        return None
    distance = atr_value * atr_mult
    distance = min(max(distance, entry * MIN_STOP_PCT), entry * MAX_STOP_PCT)
    stop = entry - distance if side != "short" else entry + distance
    if stop <= 0:
        return None
    if side != "short" and stop >= entry:
        return None
    if side == "short" and stop <= entry:
        return None
    return stop, float(atr_value)


def plan_position(equity: float, cash: float, entry: float, stop: float,
                  cfg: Config, info: SymbolInfo, atr_value: float,
                  weight: float = 1.0) -> PositionPlan | None:
    """按风险百分比定仓，同时受单仓上限、现金、交易所精度/最小名义额约束。"""
    risk_cfg = cfg.risk
    if entry <= 0 or stop <= 0 or stop >= entry or equity <= 0 or cash <= 0:
        return None
    risk_per_unit = entry - stop
    risk_budget = (equity * risk_cfg.risk_per_trade_pct / 100.0
                   * max(0.0, float(weight)))
    qty_risk = risk_budget / risk_per_unit
    qty_pos = equity * risk_cfg.max_position_pct / 100.0 / entry
    qty_cash = cash / (entry * (1.0 + cfg.execution.fee_rate))
    qty = min(qty_risk, qty_pos, qty_cash)
    if info.step_size > 0:
        qty = floor_to_step(qty, info.step_size)
    if qty < info.min_qty or qty <= 0:
        return None
    notional = qty * entry
    min_notional = max(float(info.min_notional or 0.0), risk_cfg.min_order_quote)
    if notional < min_notional:
        return None
    tp_rr = float(risk_cfg.take_profit_rr)
    take_profit = entry + tp_rr * risk_per_unit if tp_rr > 0 else 0.0
    return PositionPlan(qty=qty, notional=notional, entry=entry, stop=stop,
                        take_profit=take_profit, atr=atr_value,
                        risk_amount=qty * risk_per_unit)


@dataclass
class FuturesPlan:
    qty: float
    notional: float
    margin: float
    entry: float
    stop: float
    take_profit: float
    atr: float
    risk_amount: float


def plan_futures_position(equity: float, cash: float, entry: float, stop: float,
                          side: str, cfg: Config, info: SymbolInfo,
                          atr_value: float, weight: float = 1.0) -> FuturesPlan | None:
    """合约定仓：风险预算 → 单仓保证金上限 → 可用保证金 → 精度。"""
    if entry <= 0 or stop <= 0 or equity <= 0 or cash <= 0:
        return None
    risk_per_unit = abs(entry - stop)
    if risk_per_unit <= 0:
        return None
    risk_cfg = cfg.risk
    lev = max(1.0, float(cfg.futures.leverage))
    risk_budget = (equity * risk_cfg.risk_per_trade_pct / 100.0
                   * max(0.0, float(weight)))
    # 成交价常与计划价有偏差（滑点/行情跳动），风险距离留 buffer，
    # 否则实际风险会略超预算（实测 ETH 曾 0.537% vs 目标 0.5%）。
    _buf = 1.0 + max(0.0, float(getattr(risk_cfg, 'risk_buffer_pct', 0.0))) / 100.0
    qty_risk = risk_budget / (risk_per_unit * _buf)
    max_margin = equity * risk_cfg.max_position_pct / 100.0
    qty_margin = max_margin * lev / entry
    # 预留手续费，避免开仓后现金为负
    qty_cash = max(0.0, cash * 0.98) * lev / entry
    qty = min(qty_risk, qty_margin, qty_cash)
    if info.step_size > 0:
        qty = floor_to_step(qty, info.step_size)
    if qty < info.min_qty or qty <= 0:
        return None
    notional = qty * entry
    min_notional = max(float(info.min_notional or 0.0), risk_cfg.min_order_quote)
    if notional < min_notional:
        return None
    margin = notional / lev
    if margin > max_margin * 1.000001 or margin > cash:
        return None
    tp_rr = float(risk_cfg.take_profit_rr)
    tp = ((entry + tp_rr * risk_per_unit if side != "short"
           else entry - risk_cfg.take_profit_rr * risk_per_unit) if tp_rr > 0 else 0.0)
    return FuturesPlan(qty=qty, notional=notional, margin=margin, entry=entry,
                       stop=stop, take_profit=tp, atr=atr_value,
                       risk_amount=qty * risk_per_unit)


def plan_add_position(equity: float, cash: float, entry: float, stop: float,
                      cfg: Config, info: SymbolInfo, atr_value: float,
                      weight: float, existing_notional: float = 0.0) -> PositionPlan | None:
    """现货加仓：只占用剩余单仓名义额，不重复计算已有仓位。"""
    risk_cfg = cfg.risk
    if entry <= 0 or stop <= 0 or stop >= entry or equity <= 0 or cash <= 0:
        return None
    risk_per_unit = entry - stop
    risk_budget = (equity * risk_cfg.risk_per_trade_pct / 100.0
                   * max(0.0, float(weight)))
    qty_risk = risk_budget / risk_per_unit
    max_notional = equity * risk_cfg.max_position_pct / 100.0
    qty_pos = max(0.0, max_notional - max(0.0, float(existing_notional))) / entry
    qty_cash = cash / (entry * (1.0 + cfg.execution.fee_rate))
    qty = min(qty_risk, qty_pos, qty_cash)
    if info.step_size > 0:
        qty = floor_to_step(qty, info.step_size)
    if qty < info.min_qty or qty <= 0:
        return None
    notional = qty * entry
    min_notional = max(float(info.min_notional or 0.0), risk_cfg.min_order_quote)
    if notional < min_notional:
        return None
    tp_rr = float(risk_cfg.take_profit_rr)
    tp = entry + tp_rr * risk_per_unit if tp_rr > 0 else 0.0
    return PositionPlan(qty=qty, notional=notional, entry=entry, stop=stop,
                        take_profit=tp, atr=atr_value,
                        risk_amount=qty * risk_per_unit)


def plan_add_futures_position(equity: float, cash: float, entry: float, stop: float,
                              side: str, cfg: Config, info: SymbolInfo,
                              atr_value: float, weight: float,
                              existing_margin: float = 0.0) -> FuturesPlan | None:
    """合约加仓：风险预算 × 权重，并受剩余单仓保证金/现金约束。"""
    if entry <= 0 or stop <= 0 or equity <= 0 or cash <= 0:
        return None
    risk_per_unit = abs(entry - stop)
    if risk_per_unit <= 0:
        return None
    risk_cfg = cfg.risk
    lev = max(1.0, float(cfg.futures.leverage))
    risk_budget = (equity * risk_cfg.risk_per_trade_pct / 100.0
                   * max(0.0, float(weight)))
    buf = 1.0 + max(0.0, float(getattr(risk_cfg, "risk_buffer_pct", 0.0))) / 100.0
    qty_risk = risk_budget / (risk_per_unit * buf)
    max_margin = equity * risk_cfg.max_position_pct / 100.0
    remaining_margin = max(0.0, max_margin - max(0.0, float(existing_margin)))
    qty_margin = remaining_margin * lev / entry
    qty_cash = max(0.0, cash * 0.98) * lev / entry
    qty = min(qty_risk, qty_margin, qty_cash)
    if info.step_size > 0:
        qty = floor_to_step(qty, info.step_size)
    if qty < info.min_qty or qty <= 0:
        return None
    notional = qty * entry
    min_notional = max(float(info.min_notional or 0.0), risk_cfg.min_order_quote)
    if notional < min_notional:
        return None
    margin = notional / lev
    if margin > remaining_margin * 1.000001 or margin > cash:
        return None
    tp_rr = float(risk_cfg.take_profit_rr)
    tp = ((entry + tp_rr * risk_per_unit if side != "short"
           else entry - risk_cfg.take_profit_rr * risk_per_unit) if tp_rr > 0 else 0.0)
    return FuturesPlan(qty=qty, notional=notional, margin=margin, entry=entry,
                       stop=stop, take_profit=tp, atr=atr_value,
                       risk_amount=qty * risk_per_unit)


def kind_weight(kind: str, cfg: Config) -> float:
    """信号类型 → 风险预算倍数；未知类型用 default_kind_weight。"""
    weights = getattr(cfg.risk, "kind_weights", {}) or {}
    try:
        value = weights.get(str(kind), None)
        if value is None:
            value = getattr(cfg.risk, "default_kind_weight", 0.5)
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return 0.0


def position_open_risk(pos: Position, price: float, stop: float,
                       cfg: Config) -> float:
    """单个持仓从现价到指定止损的剩余风险 + 预估平仓费/滑点。"""
    fee_rate = (float(cfg.futures.fee_rate)
                if cfg.market_type == "futures"
                else float(cfg.execution.fee_rate))
    slip = float(cfg.execution.slippage_bps) / 10000.0
    direction = 1.0 if pos.side != "short" else -1.0
    adverse = max(0.0, (float(price) - float(stop)) * direction)
    qty = max(0.0, float(pos.qty))
    return qty * adverse + qty * float(price) * (fee_rate + slip)


def open_risk_for(qty: float, price: float, stop: float, side: str,
                  cfg: Config) -> float:
    """给定数量的新开/加仓风险（现价到止损 + 预估平仓费/滑点）。"""
    fee_rate = (float(cfg.futures.fee_rate)
                if cfg.market_type == "futures"
                else float(cfg.execution.fee_rate))
    slip = float(cfg.execution.slippage_bps) / 10000.0
    direction = 1.0 if side != "short" else -1.0
    adverse = max(0.0, (float(price) - float(stop)) * direction)
    q = max(0.0, float(qty))
    return q * adverse + q * float(price) * (fee_rate + slip)


def total_open_risk(positions: dict[str, Position],
                    prices: dict[str, float], cfg: Config) -> float:
    """所有持仓从现价到止损的剩余风险 + 预估平仓费/滑点。

    价格走强后风险下降，才允许继续加仓；不是用开仓价到止损算。
    """
    total = 0.0
    for sym, pos in positions.items():
        price = float(prices.get(sym) or pos.entry_price)
        total += position_open_risk(pos, price, float(pos.stop), cfg)
    return total


def opposite_reduce_fraction(signal_weight: float, pos_weight: float,
                             cfg: Config) -> float:
    """反向信号应减仓的比例；默认一次最多减 opposite_reduce_max_pct。"""
    if signal_weight <= 0 or pos_weight <= 0:
        return 0.0
    cap = max(0.0, min(1.0, float(cfg.risk.opposite_reduce_max_pct)))
    return min(cap, float(signal_weight) / float(pos_weight))


def scale_out_triggers(pos: Position, hi: float, lo: float,
                       cfg: Config) -> list[tuple[str, float, float]]:
    """返回当前 K 线 high/low 已触发、尚未执行的分批止盈阶段。

    每项为 (stage_key, reduce_frac, at_r)；stage_key 写入 pos.scale_out_done。
    阈值基于首次开仓锚点，加仓不重置。
    """
    direction = 1.0 if pos.side != "short" else -1.0
    entry = float(getattr(pos, "anchor_entry", 0.0) or pos.entry_price)
    risk = float(getattr(pos, "anchor_risk_per_unit", 0.0)
                 or (pos.meta or {}).get("risk_per_unit") or 0.0)
    if entry <= 0 or risk <= 0:
        return []
    extreme = hi if direction > 0 else lo
    mfe_r = direction * (float(extreme) - entry) / risk
    done = set(getattr(pos, "scale_out_done", []) or [])
    out: list[tuple[str, float, float]] = []
    for stage in (cfg.risk.scale_out or []):
        try:
            at_r = float(stage.get("at_r"))
            frac = float(stage.get("reduce_frac"))
        except (TypeError, ValueError):
            continue
        key = f"{at_r:g}"
        if key in done or at_r <= 0 or frac <= 0:
            continue
        if mfe_r + 1e-12 >= at_r:
            out.append((key, frac, at_r))
    return out


def gross_margin(positions: dict[str, Position]) -> float:
    return sum(float(p.margin or 0.0) for p in positions.values())


def futures_can_open(now_ts: int, symbol: str, positions: dict[str, Position],
                     equity: float, new_margin: float, entries_today: int,
                     cooldowns: dict[str, int], cfg: Config, kill_switch: bool,
                     halted: bool, ignore_cooldown: bool = False,
                     side: str = "") -> tuple[bool, str]:
    if halted:
        return False, "halted"
    if kill_switch:
        return False, "kill_switch"
    if len(positions) >= cfg.risk.max_positions:
        return False, "max_positions"
    cap = int(getattr(cfg.risk, "max_same_direction", 0) or 0)
    if cap > 0 and side:
        same = sum(1 for p in positions.values() if getattr(p, "side", "long") == side)
        if same >= cap:
            return False, "max_same_direction"
    if entries_today >= cfg.signals.max_entries_per_day:
        return False, "max_entries_per_day"
    if not ignore_cooldown and int(cooldowns.get(symbol, 0)) > now_ts:
        return False, "cooldown"
    gross_cap = equity * cfg.risk.max_gross_exposure_pct / 100.0
    if gross_margin(positions) + new_margin > gross_cap * 1.000001:
        return False, "max_gross_margin"
    return True, "ok"


def gross_exposure(positions: dict[str, Position], prices: dict[str, float]) -> float:
    total = 0.0
    for sym, pos in positions.items():
        price = float(prices.get(sym) or pos.entry_price)
        total += pos.qty * price
    return total


def exposure_ok(positions: dict[str, Position], prices: dict[str, float],
                equity: float, new_notional: float, cfg: Config) -> bool:
    if equity <= 0:
        return False
    current = gross_exposure(positions, prices)
    return (current + new_notional) <= equity * cfg.risk.max_gross_exposure_pct / 100.0 * 1.000001


def update_trailing(pos: Position, price: float, cfg: Config) -> None:
    """更新保护性止损（只上移/下移向好，不倒退）。

    - be：1R 移到开仓价；
    - trail：1R 移到开仓价，1.5R 移到 +0.5R（旧口径，兼容回测和旧持仓）；
    - stage075：0.75R 移到含费净保本+1bp；1R 后按最高水位回撤 0.75R 追踪。
    """
    risk_unit = float(getattr(pos, "anchor_risk_per_unit", 0.0)
                      or pos.meta.get("risk_per_unit") or 0.0)
    if risk_unit <= 0:
        return
    mode = cfg.risk.trailing
    if mode not in ("be", "trail", "stage075"):
        return
    direction = 1.0 if pos.side != "short" else -1.0
    anchor = float(getattr(pos, "anchor_entry", 0.0) or pos.entry_price)
    gain_r = (price - anchor) * direction / risk_unit
    new_stop = pos.stop
    if mode == "stage075":
        if gain_r >= STAGE075_BE_TRIGGER_R:
            be = net_breakeven_price(pos, cfg)
            new_stop = max(new_stop, be) if direction > 0 else min(new_stop, be)
        if gain_r >= STAGE075_TRAIL_START_R:
            water = (max(float(pos.high_water or price), price) if direction > 0
                     else min(float(pos.low_water or price), price))
            target = water - direction * STAGE075_TRAIL_DISTANCE_R * risk_unit
            new_stop = max(new_stop, target) if direction > 0 else min(new_stop, target)
    elif gain_r >= 1.0:
        be = pos.entry_price
        new_stop = max(new_stop, be) if direction > 0 else min(new_stop, be)
        if mode == "trail" and gain_r >= 1.5:
            target = pos.entry_price + direction * 0.5 * risk_unit
            new_stop = max(new_stop, target) if direction > 0 else min(new_stop, target)
    if (direction > 0 and new_stop > pos.stop) or (direction < 0 and new_stop < pos.stop):
        pos.stop = round(float(new_stop), 12)
        pos.trail_stop = pos.stop


def net_breakeven_price(pos: Position, cfg: Config) -> float:
    """算上已发生的开仓手续费、平仓手续费与平仓滑点后，净盈亏为 0 的止损触发价。

    在净保本价基础上再向有利方向留 ``risk.be_buffer_bps`` 的缓冲。
    回测、paper 和实盘统一使用该函数，避免“保本”因双边费用实际仍亏。
    """
    qty = float(pos.qty or 0.0)
    if qty <= 0 or pos.entry_price <= 0:
        return float(pos.entry_price or 0.0)
    short = pos.side == "short"
    fee_rate = (float(cfg.futures.fee_rate)
                if cfg.market_type == "futures"
                else float(cfg.execution.fee_rate))
    slip = float(cfg.execution.slippage_bps) / 10000.0
    buffer = float(cfg.risk.be_buffer_bps) / 10000.0
    entry_fee_per_unit = float(pos.entry_fee or 0.0) / qty
    if short:
        # 空单平仓是买入：fill = trigger×(1+滑点)，再扣平仓手续费。
        exit_fill = (pos.entry_price - entry_fee_per_unit) / (1.0 + fee_rate)
        return exit_fill / (1.0 + slip) * (1.0 - buffer)
    # 多单平仓是卖出：fill = trigger×(1-滑点)，再扣平仓手续费。
    exit_fill = (pos.entry_price + entry_fee_per_unit) / (1.0 - fee_rate)
    return exit_fill / (1.0 - slip) * (1.0 + buffer)


def exit_reason(pos: Position, price: float, now_ts: int) -> str | None:
    """止损/止盈/超时的判定；信号离场由引擎处理。"""
    if price <= 0:
        return None
    short = pos.side == "short"
    hit_stop = price >= pos.stop if short else price <= pos.stop
    tp_level = float(pos.take_profit or 0.0)
    hit_tp = tp_level > 0 and (price <= tp_level if short else price >= tp_level)
    if hit_stop:
        initial_stop = float(pos.meta.get("initial_stop") or 0.0)
        if pos.trail_stop is not None and initial_stop > 0:
            # 止损被移动过（保本/跟踪）就记 trailing；
            # 移到成本价时 stop == entry，不能用 > entry 判断。
            moved = abs(pos.stop - initial_stop) > 1e-9
        else:
            moved = (pos.trail_stop is not None and
                     ((not short and pos.stop > pos.entry_price) or
                      (short and pos.stop < pos.entry_price)))
        return "trailing" if moved else "stop"
    if hit_tp:
        return "take_profit"
    # max_hold_seconds <= 0 表示「不设最长持仓」，只靠止损/止盈离场
    if int(pos.max_hold_seconds or 0) > 0 and now_ts >= pos.entry_ts + int(pos.max_hold_seconds):
        return "timeout"
    return None


def daily_loss_breached(equity: float, day_start_equity: float, cfg: Config) -> bool:
    if day_start_equity <= 0:
        return False
    drawdown_pct = (day_start_equity - equity) / day_start_equity * 100.0
    return drawdown_pct >= cfg.risk.daily_loss_limit_pct


def can_open(now_ts: int, symbol: str, positions: dict[str, Position],
             prices: dict[str, float], equity: float, notional: float,
             entries_today: int, cooldowns: dict[str, int], cfg: Config,
             kill_switch: bool, halted: bool) -> tuple[bool, str]:
    """开仓前的组合级检查；返回 (是否允许, 原因)。"""
    if halted:
        return False, "halted"
    if kill_switch:
        return False, "kill_switch"
    if symbol in positions:
        return False, "already_long"
    if len(positions) >= cfg.risk.max_positions:
        return False, "max_positions"
    if entries_today >= cfg.signals.max_entries_per_day:
        return False, "max_entries_per_day"
    until = int(cooldowns.get(symbol, 0))
    if until > now_ts:
        return False, "cooldown"
    if not exposure_ok(positions, prices, equity, notional, cfg):
        return False, "max_gross_exposure"
    return True, "ok"
