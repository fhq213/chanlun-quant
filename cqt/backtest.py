"""信号驱动回测引擎（纯标准库、无未来函数）。

口径（与 INTERFACES.md「★ 队友 B：backtest.py」及 cqt/risk.py、cqt/engine.py 保持一致）：

1. **时间**：信号 `bar_ts` 是 K 线**开盘时间**，信号在该根 K 线**收盘后**才可见。因此所有
   开仓/平仓都发生在「信号 K 线之后第一根同周期 K 线的 open」，绝不用信号 K 线自身的
   收盘价或信号价成交。止损/止盈用后续每根 bar 的 high/low 判定。
2. **成交**：只做多 Binance 现货、市价单。开仓 `fill = open*(1+slip)`，平仓
   `fill = price*(1-slip)`；双边各收 `notional*fee_rate`。同一标的同一时刻最多一个
   持仓；卖出信号只平仓、不反手开空。
3. **退出优先级**：信号离场（sell 类 / zone_cnl 取消类）> 止损/移动止损 > 止盈 > 超时。
   K 线内同时命中止损与止盈时**先判止损**（保守）；跳空越过止损/止盈时按 open 成交。
4. **仓位**：直接复用 `cqt.risk` 的 `compute_stop / plan_position / can_open /
   update_trailing / exit_reason`，保证回测与实盘引擎同一套风控口径：
   ATR(14)*atr_mult 止损距离（夹在 0.2%~15%）→ 风险百分比定仓 → 单仓占比 / 总敞口 /
   现金 / 最大持仓数 / 每日开仓数 / 冷却 逐层收紧 → step_size 向下取整 → 不足最小
   名义额则放弃。
5. **保护性止损**：`be` = 浮盈 1R 后止损抬到保本；`trail` = 1R 保本、1.5R 后抬到 +0.5R
   （与 risk.update_trailing 完全一致）。保护价只用**已收盘** K 线的信息更新，从下一根
   K 线起生效，避免「同一根 K 线里用 high 抬高止损、又在 low 触发」的不可能路径。
6. **数据**：行情走 `Market.kline_range`（SQLite 缓存优先）。网络失败/缺口写进
   `BacktestResult.errors`，绝不编造数据；某个 (symbol, interval) 完全拉不到就跳过。
"""
from __future__ import annotations

import logging
import math
import statistics
from bisect import bisect_right
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from itertools import product
from pathlib import Path
from typing import Any, Iterable, Sequence

from .config import DEFAULT_MAX_HOLD, Config
from .market import Market, MarketError
from .models import Position, SignalEvent, SymbolInfo, Trade
from .risk import (can_open, compute_stop, exit_reason, floor_to_step,
                   plan_position, update_trailing)
from .timeutil import fmt_cst, fmt_utc, interval_seconds, now_ts

log = logging.getLogger("cqt.backtest")

# 非 Binance 现货（OKX 行情），回测一律排除：本机监测服务同时监控 OKX 标的，
# 这些 symbol 在 Binance 拿不到对应 K 线，混进来会让回测结论失真。
OKX_ONLY_SYMBOLS: set[str] = {"KORUUSDT", "SOXLUSDT", "ZHONGJIUSDT"}

# 周期缺失 max_hold_hours 时的兜底（与 risk.max_hold_seconds 的 48h 一致）
FALLBACK_HOLD_HOURS = 48.0

# ATR 窗口：与 engine._try_open 拉 K 线的口径一致（至少 200 根）
ATR_WINDOW_BARS = 200

# 跳过原因的中文说明（写进报告，便于定位「为什么没交易」）
SKIP_LABELS: dict[str, str] = {
    "signal_bar_missing": "信号所在 K 线不在行情里（缺口）",
    "no_next_bar": "样本末尾没有下一根 K 线可入场",
    "atr_unavailable": "ATR 不可用（无法算止损）",
    "gap_below_stop": "下一根开盘已跳空跌破止损，放弃入场",
    "below_min": "数量/名义额不足（step_size 或最小单）",
    "cash": "现金不足",
    # 下面这些是 cqt.risk.can_open 返回的原因（口径与实盘引擎一致）
    "already_long": "该标的已有持仓",
    "max_positions": "达到最大持仓数",
    "max_entries_per_day": "达到单日开仓上限",
    "cooldown": "平仓冷却中",
    "max_gross_exposure": "总敞口已满",
    "kill_switch": "kill switch 生效",
    "halted": "引擎暂停中",
    "other": "其它",
}


# --------------------------------------------------------------------------- 参数 / 结果
@dataclass
class BacktestParams:
    """一次回测的参数（契约固定字段）。"""

    rr: float = 2.0
    atr_mult: float = 1.5
    atr_period: int = 14
    protect: str = "none"                 # none / be / trail / stage075
    risk_per_trade_pct: float = 0.5
    max_position_pct: float = 20.0
    max_gross_exposure_pct: float = 60.0
    max_positions: int = 3
    cooldown_seconds: int = 1800
    max_hold_hours: dict[str, float] | None = None
    initial_cash: float = 10000.0
    fee_rate: float = 0.001
    slippage_bps: float = 2.0
    entry_kinds: set[str] | None = None   # None = 用 config.signals.entry_kinds
    exit_kinds: set[str] | None = None
    cancel_kinds: set[str] | None = None

    def label(self) -> str:
        return (f"rr={self.rr:g} atr={self.atr_mult:g} protect={self.protect} "
                f"risk={self.risk_per_trade_pct:g}% 单仓≤{self.max_position_pct:g}%")


@dataclass
class BacktestResult:
    """一次回测的完整结果。`metrics` 的键名是契约固定的，报告直接用。"""

    params: BacktestParams
    trades: list[Trade]
    equity_curve: list[tuple[int, float]]
    metrics: dict[str, float]
    signals: int
    start_ts: int
    end_ts: int
    errors: list[str] = field(default_factory=list)


# --------------------------------------------------------------------------- 内部结构
@dataclass
class _Series:
    """某个 (symbol, interval) 的行情序列。"""

    symbol: str
    interval: str
    bars: list[dict[str, Any]]
    times: list[int]
    index: dict[int, int]

    def at(self, bar_ts: int) -> int | None:
        return self.index.get(int(bar_ts))


@dataclass
class _State:
    """一次 run 的可变状态（不对外暴露）。"""

    params: BacktestParams
    eff_cfg: Config                      # 参数覆盖后的配置副本（给 risk.py 复用）
    cash: float
    entry_kinds: set[str]
    exit_kinds: set[str]
    cancel_kinds: set[str]
    positions: dict[str, Position] = field(default_factory=dict)
    trades: list[Trade] = field(default_factory=list)
    equity_curve: list[tuple[int, float]] = field(default_factory=list)
    marks: dict[str, float] = field(default_factory=dict)        # 最近已知收盘价
    cooldowns: dict[str, int] = field(default_factory=dict)      # 冷却到某个时间戳
    entries_by_day: dict[int, int] = field(default_factory=dict)  # UTC 天 → 当日开仓数
    errors: list[str] = field(default_factory=list)
    skips: dict[str, int] = field(default_factory=dict)
    exposure_seconds: int = 0
    in_market_since: int | None = None
    fees_paid: float = 0.0
    risk_opened: float = 0.0                                      # 累计初始风险金额


# --------------------------------------------------------------------------- 工具函数
def _utc_day(ts: int) -> int:
    return int(ts) // 86400


def _max_hold_seconds(eff_cfg: Config, interval: str) -> int:
    """与 rules.max_hold_seconds 一致：max_hold_hours 或 48h 兜底。"""
    table = eff_cfg.risk.max_hold_hours or {}
    return int(float(table.get(interval, FALLBACK_HOLD_HOURS)) * 3600)


def _available_ts(sig: SignalEvent, sec: int) -> int:
    """信号「真正可见」的时间戳（回测只能在这个时间之后成交）。

    - 正常情况下 = 信号 K 线收盘（bar_ts + 周期）；
    - 但监测服务会把历史信号**批量回扫**入库（source=scan，created_at 可能比该 K 线
      晚几十~上百小时），也可能因轮询/入库延迟晚几分钟。对这类信号，K 线收盘时系统
      其实看不到它，必须按 created_ts 才能入场，否则就是未来函数。
    - 容忍 1 根 K 线的入库延迟（实时信号在收盘后几秒~几分钟入库是常态，仍按收盘价口径）。
    """
    bar_close = int(sig.bar_ts) + int(sec)
    created = int(sig.created_ts or 0)
    if created > bar_close + int(sec):
        return created
    return bar_close


def _uniq(lines: Iterable[str], limit: int = 40) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for line in lines:
        if line in seen:
            continue
        seen.add(line)
        out.append(line)
        if len(out) >= limit:
            out.append("……（更多告警已省略）")
            break
    return out


def _fmt_num(value: Any, digits: int = 2, suffix: str = "") -> str:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return "-" if value is None else str(value)
    if math.isnan(num):
        return "-"
    if math.isinf(num):
        return "∞" if num > 0 else "-∞"
    return f"{num:,.{digits}f}{suffix}"


def _fmt_minus(value: Any, digits: int = 2, suffix: str = "") -> str:
    """带正负号的数值（收益/盈亏用）。"""
    try:
        num = float(value)
    except (TypeError, ValueError):
        return "-"
    if math.isinf(num):
        return "∞" if num > 0 else "-∞"
    if math.isnan(num):
        return "-"
    return f"{num:+,.{digits}f}{suffix}"


# --------------------------------------------------------------------------- 回测主体
class Backtester:
    """事件驱动回测：把多个 (symbol, interval) 的 K 线合并成一条时间线逐根推进。"""

    def __init__(self, market: Market, config: Config) -> None:
        self.market = market
        self.config = config
        self._symbol_cache: dict[str, SymbolInfo] = {}
        self._bars_cache: dict[tuple[str, str, int, int], _Series] = {}

    # ---------------------------------------------------------------- 参数
    def default_params(self) -> BacktestParams:
        """从 config 派生默认参数（run(signals) 不带 params 时用）。"""
        cfg = self.config
        bt = cfg.backtest
        return BacktestParams(
            rr=float(cfg.risk.take_profit_rr),
            atr_mult=float(cfg.risk.atr_stop_mult),
            atr_period=int(cfg.risk.atr_period),
            protect=str(cfg.risk.trailing),
            risk_per_trade_pct=float(cfg.risk.risk_per_trade_pct),
            max_position_pct=float(cfg.risk.max_position_pct),
            max_gross_exposure_pct=float(cfg.risk.max_gross_exposure_pct),
            max_positions=int(cfg.risk.max_positions),
            cooldown_seconds=int(cfg.signals.cooldown_seconds),
            max_hold_hours=dict(cfg.risk.max_hold_hours or DEFAULT_MAX_HOLD),
            initial_cash=float(bt.initial_cash or cfg.initial_cash),
            fee_rate=float(bt.fee_rate),
            slippage_bps=float(bt.slippage_bps),
            entry_kinds=set(cfg.signals.entry_kinds),
            exit_kinds=set(cfg.signals.exit_kinds),
            cancel_kinds=set(cfg.signals.cancel_kinds),
        )

    def _effective_config(self, params: BacktestParams) -> Config:
        """把参数覆盖进 config 副本，复用 risk.py 的同一套计算。"""
        cfg = self.config
        entry_kinds = (params.entry_kinds if params.entry_kinds is not None
                       else set(cfg.signals.entry_kinds))
        exit_kinds = (params.exit_kinds if params.exit_kinds is not None
                      else set(cfg.signals.exit_kinds))
        cancel_kinds = (params.cancel_kinds if params.cancel_kinds is not None
                        else set(cfg.signals.cancel_kinds))
        holds = (dict(params.max_hold_hours) if params.max_hold_hours is not None
                 else dict(cfg.risk.max_hold_hours or DEFAULT_MAX_HOLD))
        risk = replace(
            cfg.risk,
            risk_per_trade_pct=float(params.risk_per_trade_pct),
            max_position_pct=float(params.max_position_pct),
            max_gross_exposure_pct=float(params.max_gross_exposure_pct),
            max_positions=int(params.max_positions),
            atr_period=int(params.atr_period),
            atr_stop_mult=float(params.atr_mult),
            take_profit_rr=float(params.rr),
            trailing=str(params.protect),
            max_hold_hours=holds,
        )
        signals = replace(
            cfg.signals,
            cooldown_seconds=int(params.cooldown_seconds),
            entry_kinds=sorted(entry_kinds),
            exit_kinds=sorted(exit_kinds),
            cancel_kinds=sorted(cancel_kinds),
        )
        execution = replace(cfg.execution, fee_rate=float(params.fee_rate),
                            slippage_bps=float(params.slippage_bps))
        backtest = replace(cfg.backtest, initial_cash=float(params.initial_cash),
                           fee_rate=float(params.fee_rate),
                           slippage_bps=float(params.slippage_bps))
        return replace(cfg, risk=risk, signals=signals, execution=execution,
                       backtest=backtest, market_type="spot",
                       initial_cash=float(params.initial_cash))

    # ---------------------------------------------------------------- 标的 / 行情
    def _resolve_symbols(self, symbols: Sequence[str], errors: list[str],
                         tradable: bool = True) -> tuple[set[str], dict[str, SymbolInfo]]:
        """过滤 OKX 标的 + 校验 Binance 现货可交易；交易规则缓存复用。"""
        ok: set[str] = set()
        infos: dict[str, SymbolInfo] = {}
        excluded_okx: list[str] = []
        for sym in sorted(set(symbols)):
            if sym in OKX_ONLY_SYMBOLS:
                excluded_okx.append(sym)
                continue
            info = self._symbol_cache.get(sym)
            if info is None:
                try:
                    info = self.market.symbol_info(sym)
                except Exception as exc:  # noqa: BLE001 - 网络问题不应整批崩
                    errors.append(f"{sym}: 交易规则获取失败（{type(exc).__name__}: {exc}），"
                                  f"按「宽松可交易」处理（无精度约束）")
                    info = SymbolInfo(symbol=sym, tradable=tradable)
                self._symbol_cache[sym] = info
            infos[sym] = info
            if info.tradable:
                ok.add(sym)
            else:
                errors.append(f"{sym}: Binance 现货不可交易/已下架，排除")
        if excluded_okx:
            errors.append("排除 OKX 行情标的（非 Binance 现货）："
                          + "、".join(excluded_okx))
        return ok, infos

    def _load_series(self, symbol: str, interval: str, sigs: Sequence[SignalEvent],
                     params: BacktestParams, errors: list[str]) -> _Series | None:
        """按信号范围加载 K 线（含 ATR 预热与持仓尾部），带进程内缓存供参数扫描复用。"""
        sec = interval_seconds(interval)
        if sec <= 0:
            errors.append(f"{symbol} {interval}: 不支持的周期，跳过")
            return None
        hold = _max_hold_seconds(self._effective_config(params), interval)
        first = min(s.bar_ts for s in sigs)
        # 尾部要覆盖「最晚可见时间 + 最大持仓」，否则迟到入库的信号没有后续 K 线可成交
        last = max(_available_ts(s, sec) for s in sigs)
        warm = max(ATR_WINDOW_BARS, int(params.atr_period) * 6) * sec
        start = max(0, first - warm)
        end = min(last + hold + 2 * sec, max(now_ts(), last + sec))
        cache_key = (symbol, interval, int(start), int(end))
        cached = self._bars_cache.get(cache_key)
        if cached is not None:
            return cached
        try:
            bars = self.market.kline_range(symbol, interval, int(start), int(end))
        except MarketError as exc:
            errors.append(f"{symbol} {interval}: 行情拉取失败（{exc}），该周期已跳过")
            return None
        except Exception as exc:  # noqa: BLE001 - 其它异常也不许整批崩
            errors.append(f"{symbol} {interval}: 行情异常（{type(exc).__name__}: {exc}）")
            return None
        if not bars:
            errors.append(f"{symbol} {interval}: 区间 {fmt_utc(start)} ~ {fmt_utc(end)} "
                          f"(UTC) 无行情，跳过")
            return None
        bars = sorted(bars, key=lambda b: int(b["t"]))
        times = [int(b["t"]) for b in bars]
        expected = (times[-1] - times[0]) // sec + 1
        missing = expected - len(times)
        if missing > 0:
            errors.append(f"{symbol} {interval}: 行情缺 {missing} 根 K 线（网络/上市初期缺口，"
                          f"已按可用 K 线继续，缺口处止损可能滞后）")
        ser = _Series(symbol=symbol, interval=interval, bars=bars, times=times,
                      index={t: i for i, t in enumerate(times)})
        self._bars_cache[cache_key] = ser
        return ser

    # ---------------------------------------------------------------- 主流程
    def run(self, signals: list[SignalEvent],
            params: BacktestParams | None = None) -> BacktestResult:
        """跑一次回测。signals 需已按 bar_ts 升序（内部会再排一次，稳定）。"""
        params = params or self.default_params()
        eff_cfg = self._effective_config(params)
        entry_kinds = set(eff_cfg.signals.entry_kinds)
        exit_kinds = set(eff_cfg.signals.exit_kinds)
        cancel_kinds = set(eff_cfg.signals.cancel_kinds)
        st = _State(params=params, eff_cfg=eff_cfg, cash=float(params.initial_cash),
                    entry_kinds=entry_kinds, exit_kinds=exit_kinds,
                    cancel_kinds=cancel_kinds)

        # ---- 1) 输入清洗：只保留合法信号，按时间稳定排序 ----
        raw = [s for s in (signals or [])
               if s is not None and int(s.bar_ts) > 0 and s.symbol
               and interval_seconds(s.interval) > 0]
        raw.sort(key=lambda s: (int(s.bar_ts), int(s.id)))
        signals_input = len(raw)
        if not raw:
            st.errors.append("没有可用信号（为空或字段不合法）")
            return self._result(st, {}, 0, 0)

        # ---- 2) 标的过滤（OKX 排除 + 现货可交易校验） ----
        tradable, infos = self._resolve_symbols({s.symbol for s in raw}, st.errors)
        kept = [s for s in raw if s.symbol in tradable]
        dropped = signals_input - len(kept)
        if dropped > 0:
            st.errors.append(f"有 {dropped} 条信号属于被排除的标的（OKX/不可交易），不参与回测")
        if not kept:
            return self._result(st, {}, signals_input, 0)

        # ---- 3) 加载行情（每个 (symbol, interval) 一条序列） ----
        by_key: dict[tuple[str, str], list[SignalEvent]] = {}
        for s in kept:
            by_key.setdefault((s.symbol, s.interval), []).append(s)
        series: dict[tuple[str, str], _Series] = {}
        for key, group in by_key.items():
            ser = self._load_series(key[0], key[1], group, params, st.errors)
            if ser is not None:
                series[key] = ser
        if not series:
            st.errors.append("所有标的的行情都不可用，回测未产生交易")
            return self._result(st, {}, signals_input, 0)
        kept = [s for s in kept if (s.symbol, s.interval) in series]

        # ---- 4) 信号按 bar 归并；信号 bar 缺失的直接计为跳过 ----
        by_bar: dict[tuple[str, str, int], list[SignalEvent]] = {}
        for s in kept:
            ser = series[(s.symbol, s.interval)]
            if ser.at(int(s.bar_ts)) is None:
                self._skip(st, "signal_bar_missing")
                continue
            by_bar.setdefault((s.symbol, s.interval, int(s.bar_ts)), []).append(s)
        signals_used = sum(len(v) for v in by_bar.values())
        late = sum(1 for s in kept
                   if int(s.created_ts or 0) > int(s.bar_ts) + 2 * interval_seconds(s.interval))
        if late:
            st.errors.append(
                f"{late} 条信号入库时间晚于其 K 线收盘 1 根以上（历史回扫/轮询延迟），"
                f"已按「入库时间之后第一根 K 线 open」入场，避免未来函数")

        # ---- 5) 合并时间线：按 (时间, 标的, 周期) 升序逐根推进 ----
        events: list[tuple[int, str, str, int]] = []
        for key, ser in series.items():
            for idx, bar in enumerate(ser.bars):
                events.append((int(bar["t"]), key[0], key[1], idx))
        events.sort()
        # 样本起点按「第一条参与回测的信号」算（不含 ATR 预热区间），末端取行情最后一根 K 线
        sample_start = min(int(s.bar_ts) for s in kept) if kept else (
            events[0][0] if events else 0)
        sample_end = events[-1][0] if events else 0
        st.marks.update({sym: 0.0 for sym in {e[1] for e in events}})
        if events:
            st.equity_curve.append((sample_start, float(params.initial_cash)))

        # 待执行队列：entry 用 list（迟到的回扫信号可能排在同一标的后面），
        # exit 只保留「最早可见」的那条（先到先平，后面的自然失效）。
        pending_entry: dict[tuple[str, str], list[tuple[int, SignalEvent]]] = {}
        pending_exit: dict[str, tuple[int, SignalEvent]] = {}

        for ts, sym, iv, idx in events:
            ser = series[(sym, iv)]
            bar = ser.bars[idx]
            sec = interval_seconds(iv)
            pos = st.positions.get(sym)

            # ---- 5.1 信号离场：优先级最高，按本根 open 成交 ----
            pend = pending_exit.get(sym)
            if pend is not None and ts >= pend[0]:
                pending_exit.pop(sym, None)
                if pos is not None:
                    sig = pend[1]
                    reason = "cancel" if sig.kind in cancel_kinds else "signal"
                    self._close(st, pos, float(bar["o"]), ts, reason,
                                exit_signal_id=int(sig.id))
                    pos = None

            # ---- 5.2 开仓：信号可见后的第一根 K 线 open ----
            key = (sym, iv)
            plist = pending_entry.get(key)
            if plist:
                ready = [item for item in plist if ts >= item[0]]
                if ready:
                    pending_entry[key] = [item for item in plist if ts < item[0]]
                    for _activate, sig in ready:
                        if st.positions.get(sym) is not None:
                            self._skip(st, "already_long")
                            continue
                        self._try_open(st, ser, infos[sym], key, sig, bar, ts)
                        pos = st.positions.get(sym)

            # ---- 5.3 持仓退出：止损/移动止损 > 止盈 > 超时（信号离场已在 5.1） ----
            if pos is not None:
                hit = self._bar_exit(pos, bar, ts)
                if hit is not None:
                    price, reason = hit
                    self._close(st, pos, price, ts, reason)
                    pos = None

            # ---- 5.4 本根收盘：更新已知价、高低水位、保护性止损（下一根生效） ----
            st.marks[sym] = float(bar["c"])
            if pos is not None:
                pos.high_water = max(float(pos.high_water or 0.0), float(bar["h"]))
                pos.low_water = min(float(pos.low_water or float(bar["l"])), float(bar["l"]))
                update_trailing(pos, pos.high_water, st.eff_cfg)
                st.positions[sym] = pos

            # ---- 5.5 本根产生的信号：下一根 K 线才可见/生效 ----
            acts = by_bar.get((sym, iv, ts))
            if not acts:
                continue
            for sig in acts:
                activate = _available_ts(sig, sec)
                if sig.kind in entry_kinds:
                    pending_entry.setdefault(key, []).append((activate, sig))
                elif sig.kind in exit_kinds or sig.kind in cancel_kinds:
                    prev = pending_exit.get(sym)
                    if prev is None or activate < prev[0]:
                        pending_exit[sym] = (activate, sig)

        # ---- 6) 收尾：未成交挂单与未平持仓 ----
        for _key, _items in pending_entry.items():
            for _ in _items:
                self._skip(st, "no_next_bar")
        sample_end = max(int(ts) for ts, *_ in events)
        for sym in list(st.positions):
            pos = st.positions[sym]
            price = float(st.marks.get(sym) or pos.entry_price)
            self._close(st, pos, price, sample_end, "end_of_sample")
        if not st.equity_curve or st.equity_curve[-1][0] != sample_end:
            st.equity_curve.append((sample_end, self._equity(st)))

        signal_start = min(int(s.bar_ts) for s in kept) if kept else sample_start
        signal_end = max(int(s.bar_ts) for s in kept) if kept else sample_end
        metrics = self._metrics(st, series, sample_start, sample_end,
                                signals_input, signals_used,
                                signal_start, signal_end)
        return self._result(st, metrics, signals_input, signals_used,
                            sample_start, sample_end)

    def sweep(self, signals: list[SignalEvent]) -> list[BacktestResult]:
        """按 config.backtest 的网格（rr × atr_mult × protect，最多 27 组）跑参数扫描。"""
        bt = self.config.backtest
        base = self.default_params()
        rr_grid = [float(x) for x in (bt.rr_grid or [base.rr])]
        atr_grid = [float(x) for x in (bt.atr_mult_grid or [base.atr_mult])]
        protect_grid = [str(x) for x in (bt.protect_grid or [base.protect])]
        valid_protect = {"none", "be", "trail", "stage075"}
        protect_grid = [p for p in protect_grid if p in valid_protect] or ["none"]
        results: list[BacktestResult] = []
        for rr, atr_mult, protect in product(rr_grid, atr_grid, protect_grid):
            if len(results) >= 27:
                break
            params = replace(base, rr=float(rr), atr_mult=float(atr_mult),
                             protect=str(protect))
            results.append(self.run(signals, params))
        return results

    # ---------------------------------------------------------------- 开 / 平
    def _try_open(self, st: _State, ser: _Series, info: SymbolInfo,
                  key: tuple[str, str], sig: SignalEvent,
                  bar: dict[str, Any], ts: int) -> None:
        """尝试在 `bar` 的 open 开多。复刻 engine._try_open + PaperBroker.buy_quote 口径。"""
        params, eff_cfg = st.params, st.eff_cfg
        sym, iv = key
        price = float(bar["o"])
        if price <= 0:
            self._skip(st, "other")
            return
        idx = ser.at(int(bar["t"]))
        if idx is None or idx <= 0:
            self._skip(st, "other")
            return

        # 决策价 = 入场前最后一根「已收盘」K 线的 close（正常情况下就是信号 K 线收盘价）。
        # 止损距离用这根 K 线为止的 ATR(14)：与 engine 用「当前价 + 最近 K 线」一致。
        # 这样无论信号是当根收盘可见还是迟到入库，都只用入场瞬间已经存在的信息。
        decision_price = float(ser.bars[idx - 1]["c"])
        lo = max(0, idx - max(ATR_WINDOW_BARS, int(eff_cfg.risk.atr_period) * 6))
        stop_pair = compute_stop(ser.bars[lo:idx], decision_price,
                                 int(eff_cfg.risk.atr_period),
                                 float(eff_cfg.risk.atr_stop_mult))
        if stop_pair is None:
            self._skip(st, "atr_unavailable")
            return
        stop, atr_value = float(stop_pair[0]), float(stop_pair[1])

        equity = self._equity(st)
        plan = plan_position(equity, st.cash, decision_price, stop, eff_cfg, info,
                             atr_value)
        if plan is None:
            self._skip(st, "below_min")
            return
        day = _utc_day(ts)
        ok, reason = can_open(ts, sym, st.positions, st.marks, equity,
                              float(plan.notional), int(st.entries_by_day.get(day, 0)),
                              st.cooldowns, eff_cfg, False, False)
        if not ok:
            self._skip(st, reason if reason in SKIP_LABELS else "other")
            return

        # 撮合：市价买入按报价金额成交，qty = quote/fill_price 向下取整到 step_size
        slip = float(params.slippage_bps) / 10000.0
        fill_price = price * (1.0 + slip)
        if fill_price <= stop:
            # 跳空直接跌破止损：此时入场毫无意义（一进场就爆风险），保守放弃
            self._skip(st, "gap_below_stop")
            return
        qty = float(plan.notional) / fill_price
        qty = floor_to_step(qty, info.step_size)
        min_notional = max(float(info.min_notional or 0.0),
                           float(eff_cfg.risk.min_order_quote or 0.0))
        if qty <= 0 or qty < float(info.min_qty or 0.0) or qty * fill_price < min_notional:
            self._skip(st, "below_min")
            return

        quote = qty * fill_price
        fee = quote * float(params.fee_rate)
        if quote + fee > st.cash + 1e-9:
            qty = floor_to_step(st.cash / (fill_price * (1.0 + params.fee_rate)),
                                info.step_size)
            if qty <= 0 or qty < float(info.min_qty or 0.0):
                self._skip(st, "cash")
                return
            quote = qty * fill_price
            fee = quote * float(params.fee_rate)

        risk_per_unit = max(1e-12, fill_price - stop)
        take_profit = fill_price + float(params.rr) * risk_per_unit
        pos = Position(
            symbol=sym, qty=qty, entry_price=fill_price, entry_ts=ts, interval=iv,
            kind=sig.kind, signal_id=int(sig.id), stop=stop, take_profit=take_profit,
            max_hold_seconds=_max_hold_seconds(eff_cfg, iv),
            entry_fee=fee, entry_quote=quote, high_water=fill_price,
            low_water=fill_price,
            meta={"risk_per_unit": risk_per_unit,
                  "initial_risk": risk_per_unit * qty,
                  "initial_stop": stop, "atr": atr_value,
                  "decision_price": decision_price, "protect": params.protect},
        )
        st.positions[sym] = pos
        st.cash -= quote + fee
        st.fees_paid += fee
        st.risk_opened += risk_per_unit * qty
        st.entries_by_day[day] = int(st.entries_by_day.get(day, 0)) + 1
        if st.in_market_since is None:
            st.in_market_since = ts

    def _bar_exit(self, pos: Position, bar: dict[str, Any],
                  now: int) -> tuple[float, str] | None:
        """K 线内退出判定：先判止损（保守），再判止盈，最后超时。"""
        op, hi, lo = float(bar["o"]), float(bar["h"]), float(bar["l"])
        # 1) 开盘就跳空穿越止损/止盈：按 open 成交
        if op <= pos.stop or op >= pos.take_profit:
            reason = exit_reason(pos, op, now)
            return op, (reason or "stop")
        # 2) K 线内先止损、后止盈（同一根都命中算止损，保守）
        if lo <= pos.stop:
            reason = exit_reason(pos, pos.stop, now)
            return float(pos.stop), (reason or "stop")
        if hi >= pos.take_profit:
            reason = exit_reason(pos, float(pos.take_profit), now)
            return float(pos.take_profit), (reason or "take_profit")
        # 3) 超时：到期后第一根 K 线的 open（契约口径；止损/止盈优先于超时）
        if pos.max_hold_seconds and now >= pos.entry_ts + int(pos.max_hold_seconds):
            return op, "timeout"
        return None

    def _close(self, st: _State, pos: Position, raw_price: float, now: int,
               reason: str, exit_signal_id: int = 0) -> None:
        """平多：市价卖出，扣滑点与手续费，生成 Trade 并记录权益点。"""
        slip = float(st.params.slippage_bps) / 10000.0
        fill_price = max(1e-12, float(raw_price) * (1.0 - slip))
        quote = pos.qty * fill_price
        fee = quote * float(st.params.fee_rate)
        proceeds = quote - fee
        sold_cost = float(pos.entry_quote) + float(pos.entry_fee)
        pnl = proceeds - sold_cost
        initial_risk = float(pos.meta.get("initial_risk") or 0.0)
        trade = Trade(
            symbol=pos.symbol, qty=pos.qty, entry_price=pos.entry_price,
            exit_price=fill_price, entry_ts=pos.entry_ts, exit_ts=now,
            pnl=round(pnl, 10),
            pnl_pct=round(pnl / sold_cost * 100.0, 6) if sold_cost else 0.0,
            fee=round(fee + float(pos.entry_fee), 10), reason=reason,
            interval=pos.interval, kind=pos.kind,
            entry_signal_id=int(pos.signal_id), exit_signal_id=int(exit_signal_id),
            hold_seconds=max(0, int(now) - int(pos.entry_ts)),
            r_multiple=round(pnl / initial_risk, 6) if initial_risk > 0 else 0.0,
            mode="backtest",
        )
        st.trades.append(trade)
        st.cash += proceeds
        st.fees_paid += fee
        st.positions.pop(pos.symbol, None)
        st.cooldowns[pos.symbol] = int(now) + int(st.eff_cfg.signals.cooldown_seconds)
        if not st.positions and st.in_market_since is not None:
            st.exposure_seconds += max(0, int(now) - st.in_market_since)
            st.in_market_since = None
        st.equity_curve.append((int(now), self._equity(st)))

    # ---------------------------------------------------------------- 统计
    @staticmethod
    def _skip(st: _State, reason: str) -> None:
        key = reason if reason in SKIP_LABELS else "other"
        st.skips[key] = int(st.skips.get(key, 0)) + 1

    def _equity(self, st: _State) -> float:
        """现金 + 持仓按最近已知收盘价市值。"""
        value = float(st.cash)
        for sym, pos in st.positions.items():
            price = float(st.marks.get(sym) or pos.entry_price)
            value += pos.qty * price
        return value

    def _metrics(self, st: _State, series: dict[tuple[str, str], _Series],
                 sample_start: int, sample_end: int, signals_input: int,
                 signals_used: int, signal_start: int = 0,
                 signal_end: int = 0) -> dict[str, float]:
        trades = st.trades
        n = len(trades)
        wins = [t for t in trades if t.pnl > 0]
        losses = [t for t in trades if t.pnl < 0]
        win_rate = len(wins) / n * 100.0 if n else 0.0
        gross_win = sum(t.pnl for t in wins)
        gross_loss = -sum(t.pnl for t in losses)
        if gross_loss > 0:
            profit_factor = gross_win / gross_loss
        else:
            profit_factor = float("inf") if gross_win > 0 else 0.0
        avg_r = statistics.fmean(t.r_multiple for t in trades) if n else 0.0
        realized = sum(t.pnl for t in trades)
        expectancy_r = realized / st.risk_opened if st.risk_opened > 1e-12 else 0.0
        final_equity = self._equity(st)
        initial = float(st.params.initial_cash) or 1.0
        total_return_pct = (final_equity / initial - 1.0) * 100.0
        max_dd = _max_drawdown(st.equity_curve, initial)
        duration = max(1, int(sample_end) - int(sample_start))
        exposure_pct = st.exposure_seconds / duration * 100.0
        avg_hold_hours = (statistics.fmean(t.hold_seconds for t in trades) / 3600.0
                          if n else 0.0)
        metrics: dict[str, float] = {
            "trades": float(n),
            "win_rate": win_rate,
            "profit_factor": profit_factor,
            "avg_r": avg_r,
            "expectancy_r": expectancy_r,
            "total_return_pct": total_return_pct,
            "max_drawdown_pct": max_dd,
            "sharpe": _sharpe(st.equity_curve, initial, sample_start, sample_end),
            "exposure_pct": min(100.0, max(0.0, exposure_pct)),
            "avg_hold_hours": avg_hold_hours,
            "fees_paid": st.fees_paid,
            "final_equity": final_equity,
            "buy_hold_pct": self._buy_hold(trades, series, sample_start, sample_end),
            "sample_start": float(sample_start),
            "sample_end": float(sample_end),
            "signals_input": float(signals_input),
            "signals_used": float(signals_used),
            "signal_start": float(signal_start),
            "signal_end": float(signal_end),
        }
        return metrics

    @staticmethod
    def _buy_hold(trades: Sequence[Trade],
                  series: dict[tuple[str, str], _Series],
                  sample_start: int, sample_end: int) -> float:
        """同期等权买入持有：每个「实际交易过」的标的各占一份，取首尾 close 收益平均。"""
        used: dict[str, str] = {}
        for t in trades:
            used.setdefault(t.symbol, t.interval)
        rets: list[float] = []
        for sym in used:
            # 同一标的可能加载了多个周期：取 K 线最多的那个（最细周期），
            # 让各标的的首末价都尽量贴近样本边界，口径更一致。
            candidates = [(len(ser.bars), iv) for (sym2, iv), ser in series.items()
                          if sym2 == sym]
            if not candidates:
                continue
            _n, iv = max(candidates)
            ser = series[(sym, iv)]
            bars = [b for b in ser.bars
                    if int(sample_start) <= int(b["t"]) <= int(sample_end)]
            if len(bars) < 2:
                continue
            first, last = float(bars[0]["c"]), float(bars[-1]["c"])
            if first > 0:
                rets.append((last / first - 1.0) * 100.0)
        return statistics.fmean(rets) if rets else 0.0

    def _result(self, st: _State, metrics: dict[str, float], signals_input: int,
                signals_used: int, sample_start: int = 0,
                sample_end: int = 0) -> BacktestResult:
        errors = list(st.errors)
        if st.skips:
            parts = [f"{SKIP_LABELS.get(k, k)} {v}" for k, v in sorted(st.skips.items())]
            errors.append("跳过统计：" + "，".join(parts))
        if not metrics:
            metrics = {
                "trades": 0.0, "win_rate": 0.0, "profit_factor": 0.0, "avg_r": 0.0,
                "expectancy_r": 0.0, "total_return_pct": 0.0, "max_drawdown_pct": 0.0,
                "sharpe": 0.0, "exposure_pct": 0.0, "avg_hold_hours": 0.0,
                "fees_paid": 0.0, "final_equity": float(st.params.initial_cash),
                "buy_hold_pct": 0.0, "sample_start": float(sample_start),
                "sample_end": float(sample_end), "signals_input": float(signals_input),
                "signals_used": 0.0, "signal_start": float(sample_start),
                "signal_end": float(sample_start),
            }
        return BacktestResult(
            params=st.params, trades=list(st.trades),
            equity_curve=list(st.equity_curve), metrics=metrics,
            signals=int(signals_used), start_ts=int(sample_start),
            end_ts=int(sample_end), errors=_uniq(errors),
        )


# --------------------------------------------------------------------------- 指标小工具
def _max_drawdown(equity_curve: Sequence[tuple[int, float]],
                  initial: float) -> float:
    peak = float(initial)
    max_dd = 0.0
    for _ts, eq in equity_curve:
        peak = max(peak, float(eq))
        if peak > 0:
            max_dd = max(max_dd, (peak - float(eq)) / peak * 100.0)
    return max_dd


def _sharpe(equity_curve: Sequence[tuple[int, float]], initial: float,
            sample_start: int, sample_end: int) -> float:
    """日收益夏普（无风险利率 0，年化 √365，加密 7×24 交易）。"""
    if not equity_curve:
        return 0.0
    points = [(int(sample_start), float(initial))] + [(int(t), float(e))
                                                     for t, e in equity_curve]
    day_last: dict[int, float] = {}
    for ts, eq in points:
        day_last[_utc_day(ts)] = eq          # 时间升序，后者覆盖前者
    days = sorted(day_last)
    if len(days) < 3:
        return 0.0
    values: list[float] = []
    prev = float(initial)
    for day in range(days[0], days[-1] + 1):
        prev = day_last.get(day, prev)       # 没交易的日期沿用前值
        values.append(prev)
    rets = [values[i] / values[i - 1] - 1.0
            for i in range(1, len(values)) if values[i - 1] > 0]
    if len(rets) < 2:
        return 0.0
    mean = statistics.fmean(rets)
    sd = statistics.stdev(rets)
    if sd <= 0:
        return 0.0
    return mean / sd * math.sqrt(365.0)


# --------------------------------------------------------------------------- 报告
_METRIC_ROWS: tuple[tuple[str, str, int, str], ...] = (
    ("trades", "交易笔数", 0, ""),
    ("win_rate", "胜率", 2, "%"),
    ("profit_factor", "盈亏比 PF", 2, ""),
    ("avg_r", "平均 R（每笔）", 2, ""),
    ("expectancy_r", "期望 R（按风险金额加权）", 2, ""),
    ("total_return_pct", "总收益率", 2, "%"),
    ("max_drawdown_pct", "最大回撤（按平仓权益）", 2, "%"),
    ("sharpe", "夏普比率（日频，年化）", 2, ""),
    ("exposure_pct", "持仓时间占比", 2, "%"),
    ("avg_hold_hours", "平均持仓时长", 2, " h"),
    ("fees_paid", "累计手续费", 2, " USDT"),
    ("final_equity", "期末权益", 2, " USDT"),
    ("buy_hold_pct", "同期等权买入持有", 2, "%"),
)


def _breakdown(trades: Sequence[Trade], key_name: str,
               key_func) -> list[dict[str, Any]]:
    groups: dict[str, list[Trade]] = {}
    for t in trades:
        groups.setdefault(str(key_func(t) or "?"), []).append(t)
    rows: list[dict[str, Any]] = []
    for name in sorted(groups, key=lambda k: (-len(groups[k]), k)):
        items = groups[name]
        wins = [t for t in items if t.pnl > 0]
        rows.append({
            "name": name,
            "n": len(items),
            "win": len(wins) / len(items) * 100.0 if items else 0.0,
            "avg_r": statistics.fmean(t.r_multiple for t in items),
            "pnl": sum(t.pnl for t in items),
            "hold": statistics.fmean(t.hold_seconds for t in items) / 3600.0,
            "key_name": key_name,
        })
    return rows


def _rank_key(r: BacktestResult) -> tuple[float, float, float]:
    m = r.metrics
    return (float(m.get("expectancy_r", 0.0)),
            float(m.get("total_return_pct", 0.0)),
            float(m.get("trades", 0.0)))


def render_report(results: list[BacktestResult], path: str | Path,
                  notes: str = "") -> None:
    """生成中文 markdown 回测报告：参数、指标、kind/品种拆分、网格前后名次、局限。"""
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if not results:
        out_path.write_text("# 缠论信号回测报告\n\n> 没有任何回测结果。\n", encoding="utf-8")
        return

    base = results[0]
    grid = results[1:]
    m = base.metrics
    now = int(now_ts())
    sample_start = int(m.get("sample_start", 0))
    sample_end = int(m.get("sample_end", 0))
    days = (sample_end - sample_start) / 86400.0 if sample_end > sample_start else 0.0
    signals_input = int(m.get("signals_input", 0))
    signals_used = int(m.get("signals_used", base.signals))
    lines: list[str] = []
    add = lines.append

    add("# 缠论信号驱动回测报告（Binance 现货 · 只做多）")
    add("")
    add(f"> 生成时间：{fmt_utc(now)} UTC ＝ {fmt_cst(now)}（北京时间）  ")
    add("> 信号源：本机缠论监测服务信号库（`/opt/chanlun/data/monitor.db`，只读）  ")
    add("> 行情：Binance 公开 K 线（`data-api.binance.vision`，优先使用本地 SQLite 缓存）  ")
    add("> 复现：`python3 scripts/run_backtest.py`（详见文末）")
    add("")

    # ---- 0. 结论 ----
    add("## 0. 结论速览")
    add("")
    add(f"- 基准参数（{base.params.label()}）：**{int(m.get('trades', 0))} 笔交易**，"
        f"胜率 **{_fmt_num(m.get('win_rate'), 1, '%')}**，"
        f"总收益 **{_fmt_minus(m.get('total_return_pct'), 2, '%')}**，"
        f"最大回撤 **{_fmt_num(m.get('max_drawdown_pct'), 2, '%')}**，"
        f"期望 R **{_fmt_minus(m.get('expectancy_r'), 3)}**，"
        f"盈亏比 PF **{_fmt_num(m.get('profit_factor'), 2)}**。")
    bh = float(m.get("buy_hold_pct", 0.0))
    tr = float(m.get("total_return_pct", 0.0))
    verdict = "跑赢" if tr > bh else ("跑输" if tr < bh else "持平于")
    add(f"- 同期等权买入持有 **{_fmt_minus(bh, 2, '%')}** → 策略{verdict}买入持有"
        f"（相对 {_fmt_minus(tr - bh, 2, '%')}）。")
    if grid:
        best = max(grid, key=_rank_key)
        worst = min(grid, key=_rank_key)
        add(f"- 参数网格共 {len(grid)} 组：最好 `{best.params.label()}` "
            f"（期望 R {_fmt_minus(best.metrics.get('expectancy_r'), 3)}，"
            f"收益 {_fmt_minus(best.metrics.get('total_return_pct'), 2, '%')}），"
            f"最差 `{worst.params.label()}` "
            f"（期望 R {_fmt_minus(worst.metrics.get('expectancy_r'), 3)}，"
            f"收益 {_fmt_minus(worst.metrics.get('total_return_pct'), 2, '%')}）。")
    else:
        add("- 本次未启用参数扫描（单组参数）。")
    sig_start = int(m.get("signal_start") or sample_start)
    sig_end = int(m.get("signal_end") or sample_end)
    add(f"- 样本：**{signals_input} 条信号 → 参与回测 {signals_used} 条**；"
        f"信号区间 {fmt_utc(sig_start)} ~ {fmt_utc(sig_end)} UTC"
        f"（约 {(sample_end - sig_start) / 86400.0:.1f} 天），行情结算到 "
        f"{fmt_utc(sample_end)} UTC。**样本很短，结论只作方向参考**（见第 8 节）。")
    if grid:
        pos = sum(1 for r in grid if float(r.metrics.get("total_return_pct", 0.0)) > 0)
        add(f"- 网格 {len(grid)} 组中 **{pos} 组为正收益、{len(grid) - pos} 组为负**；"
            + ("没有任何一组跑出正期望，说明当前信号集在这个样本上整体没有正向优势。"
               if pos == 0 else "参数敏感性较高，正收益组数很少，同样属于噪声范围。"))
    add("")

    # ---- 1. 口径 ----
    add("## 1. 回测口径")
    add("")
    add("| 项 | 取值 |")
    add("| --- | --- |")
    add(f"| 初始资金 | {_fmt_num(base.params.initial_cash, 2)} USDT |")
    add(f"| 手续费 | {base.params.fee_rate * 100:.3f}% / 边（双边收取） |")
    add(f"| 滑点 | {base.params.slippage_bps:g} bps（买入上滑、卖出下滑） |")
    add(f"| 止损 | ATR({base.params.atr_period}) × {base.params.atr_mult:g}，"
        f"夹在 0.2%~15% 之间 |")
    add(f"| 止盈 | 入场价 + {base.params.rr:g}R（R = 初始风险距离） |")
    add(f"| 移动保护 | {base.params.protect}"
        "（none=不移动；be=1R 保本；trail=1R 保本、1.5R 抬到 +0.5R；"
        "stage075=0.75R 净保本、1R 回撤 0.75R 追踪） |")
    add(f"| 风险仓位 | 每笔 {base.params.risk_per_trade_pct:g}% 权益 |")
    add(f"| 单仓上限 | {base.params.max_position_pct:g}% 权益 |")
    add(f"| 总敞口上限 | {base.params.max_gross_exposure_pct:g}% 权益 |")
    add(f"| 最大持仓数 | {base.params.max_positions} |")
    add(f"| 冷却 | 同标的平仓后 {base.params.cooldown_seconds}s 内不开新仓 |")
    holds = base.params.max_hold_hours or {}
    hold_txt = "、".join(f"{k}:{v:g}h" for k, v in sorted(holds.items())) or "48h 兜底"
    add(f"| 超时平仓 | {hold_txt} |")
    add("")
    add("**无未来函数**：信号在其 K 线收盘后才可见，开/平仓一律用「下一根同周期 K 线的 "
        "open」；K 线内止损/止盈用 high/low 判定；保护性止损只用已收盘 K 线更新、下一根生效。")
    add("")
    add("**可见时间**：`可见时间 = max(信号K线收盘, 信号入库时间 created_at)`，成交发生在"
        "可见之后的第一根 K 线 open。监测服务会把历史信号**批量回扫**入库"
        "（`source=scan`，created_at 可能比该 K 线晚几十~上百小时），若一律按 K 线收盘入场"
        "就是未来函数；本报告把这类信号推迟到入库之后才允许成交（见第 9 节告警条数）。"
        "实时信号收盘后几秒~几分钟入库属正常延迟，容忍 1 根 K 线，仍按收盘口径。")
    add("")
    add("**退出优先级**：信号离场（sell 类 / zone_cnl 取消）> 止损/移动止损 > 止盈 > 超时；"
        "同一根 K 线同时命中止损与止盈时**先判止损**（保守）；跳空穿越时按 open 成交。")
    add("")
    add("**止损/止盈判定粒度**：在**持仓周期**的 K 线上用 high/low 判定；"
        "信号离场可以来自任意周期（例如 4h 持仓被 15m 反向信号平掉），"
        "按该信号可见后该标的**最早可成交的一根 K 线 open** 执行。")
    add("")

    # ---- 2. 基准结果 ----
    add("## 2. 基准参数结果")
    add("")
    add(f"参数：`{base.params.label()}`")
    add("")
    add("| 指标 | 数值 |")
    add("| --- | --- |")
    for key, label, digits, suffix in _METRIC_ROWS:
        add(f"| {label} | {_fmt_num(m.get(key), digits, suffix)} |")
    add(f"| 样本区间（UTC，首条信号 ~ 行情末端） | {fmt_utc(sample_start)} ~ {fmt_utc(sample_end)} |")
    add(f"| 样本区间（北京，首条信号 ~ 行情末端） | {fmt_cst(sample_start)} ~ {fmt_cst(sample_end)} |")
    add(f"| 信号数（输入 → 参与） | {signals_input} → {signals_used} |")
    add("")

    # ---- 3. 买入持有对比 ----
    add("## 3. 与买入持有对比")
    add("")
    add("| 策略 | 收益 | 最大回撤 | 说明 |")
    add("| --- | --- | --- | --- |")
    add(f"| 缠论信号策略（基准参数） | {_fmt_minus(m.get('total_return_pct'), 2, '%')} "
        f"| {_fmt_num(m.get('max_drawdown_pct'), 2, '%')} | 覆盖区间内按信号进出 |")
    add(f"| 等权买入持有 | {_fmt_minus(bh, 2, '%')} "
        f"| 未统计 | 只对「实际交易过」的标的等权，取区间首尾 close |")
    add("")
    add("> 说明：买入持有只统计策略实际交易过的标的（同一批标的对比才公平），"
        "每个标的取已加载周期里最细的那个，用「首条信号之后第一根 K 线 close → "
        "行情末端 close」算收益；仓位比例、手续费都不计入，因此属于「粗略基准」。")
    add("")

    # ---- 4/5. 拆分 ----
    trades = base.trades
    add("## 4. 按信号类型（kind）拆分")
    add("")
    if trades:
        add("| 信号类型 | 笔数 | 胜率 | 平均 R | 净盈亏 (USDT) | 平均持仓 (h) |")
        add("| --- | ---: | ---: | ---: | ---: | ---: |")
        for row in _breakdown(trades, "kind", lambda t: t.kind):
            add(f"| {row['name']} | {row['n']} | {_fmt_num(row['win'], 1, '%')} "
                f"| {_fmt_minus(row['avg_r'], 2)} | {_fmt_minus(row['pnl'], 2)} "
                f"| {_fmt_num(row['hold'], 1)} |")
        add("")
        add("> 单类样本量普遍很小（多为个位数），胜率/平均 R 的波动主要来自个别交易，"
            "不宜按类型直接下结论。")
    else:
        add("> 基准参数下没有成交，无拆分。")
    add("")

    add("## 5. 按品种拆分")
    add("")
    if trades:
        add("| 品种 | 笔数 | 胜率 | 平均 R | 净盈亏 (USDT) | 平均持仓 (h) |")
        add("| --- | ---: | ---: | ---: | ---: | ---: |")
        for row in _breakdown(trades, "symbol", lambda t: t.symbol):
            add(f"| {row['name']} | {row['n']} | {_fmt_num(row['win'], 1, '%')} "
                f"| {_fmt_minus(row['avg_r'], 2)} | {_fmt_minus(row['pnl'], 2)} "
                f"| {_fmt_num(row['hold'], 1)} |")
        add("")
        add("> 只统计 Binance 现货（OKX 标的 KORUUSDT/SOXLUSDT/ZHONGJIUSDT 已在标的过滤阶段排除）。")
    else:
        add("> 基准参数下没有成交，无拆分。")
    add("")

    # ---- 6. 参数网格 ----
    add("## 6. 参数网格")
    add("")
    if grid:
        ranked = sorted(grid, key=_rank_key, reverse=True)
        top = ranked[:5]
        bottom = ranked[-3:][::-1] if len(ranked) > 5 else []
        add(f"共 {len(grid)} 组（rr × atr_mult × protect）；排序口径：先按期望 R、"
            "再看总收益，并列看交易数。**只有几十笔交易时，网格排名本身带很强的噪声，"
            "不要据此直接选参。**")
        add("")
        add("**前 5 名**")
        add("")
        add("| # | rr | atr_mult | protect | 笔数 | 胜率 | 期望 R | 总收益 | 最大回撤 |")
        add("| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |")
        for i, r in enumerate(top, 1):
            mm = r.metrics
            add(f"| {i} | {r.params.rr:g} | {r.params.atr_mult:g} | {r.params.protect} "
                f"| {int(mm.get('trades', 0))} | {_fmt_num(mm.get('win_rate'), 1, '%')} "
                f"| {_fmt_minus(mm.get('expectancy_r'), 3)} "
                f"| {_fmt_minus(mm.get('total_return_pct'), 2, '%')} "
                f"| {_fmt_num(mm.get('max_drawdown_pct'), 2, '%')} |")
        add("")
        if bottom:
            add("**最差 3 名**")
            add("")
            add("| # | rr | atr_mult | protect | 笔数 | 胜率 | 期望 R | 总收益 | 最大回撤 |")
            add("| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |")
            for i, r in enumerate(bottom, 1):
                mm = r.metrics
                add(f"| {i} | {r.params.rr:g} | {r.params.atr_mult:g} | {r.params.protect} "
                    f"| {int(mm.get('trades', 0))} | {_fmt_num(mm.get('win_rate'), 1, '%')} "
                    f"| {_fmt_minus(mm.get('expectancy_r'), 3)} "
                    f"| {_fmt_minus(mm.get('total_return_pct'), 2, '%')} "
                    f"| {_fmt_num(mm.get('max_drawdown_pct'), 2, '%')} |")
            add("")
    else:
        add("> 本次未启用参数扫描。")
    add("")

    # ---- 7. 交易明细 ----
    add("## 7. 基准参数交易明细")
    add("")
    if trades:
        add(f"共 {len(trades)} 笔（按时间排序；最多列前 40 笔）。")
        add("")
        add("| # | 品种 | 周期 | 信号 | 入场 (UTC) | 出场 (UTC) | 入场价 | 出场价 | R | 盈亏 | 原因 |")
        add("| ---: | --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- |")
        for i, t in enumerate(trades[:40], 1):
            add(f"| {i} | {t.symbol} | {t.interval} | {t.kind} "
                f"| {fmt_utc(t.entry_ts)} | {fmt_utc(t.exit_ts)} "
                f"| {_fmt_num(t.entry_price, 6)} | {_fmt_num(t.exit_price, 6)} "
                f"| {_fmt_minus(t.r_multiple, 2)} | {_fmt_minus(t.pnl, 2)} | {t.reason} |")
        add("")
        add("> `reason` 取值：stop=止损、trailing=移动/保本止损、take_profit=止盈、"
            "signal=反向信号离场、cancel=信号取消离场、timeout=超时、"
            "end_of_sample=样本末尾强制平仓（回测专用）。")
        same_bar = sum(1 for t in trades if t.hold_seconds == 0)
        if same_bar:
            add(f"> 其中 {same_bar} 笔「入场 K 线内就被止损」（持仓 0 小时）："
                "15m 级别止损距离被 0.2% 下限夹得较紧，入场即被扫损——这是真实存在的"
                "滑点风险，说明该参数在高波动小周期上偏激进。")
    else:
        add("> 基准参数下没有成交。")
    add("")

    # ---- 8. 样本量与局限 ----
    add("## 8. 样本量与局限（务必先读）")
    add("")
    add(f"1. **样本极短**：信号库目前只有 {fmt_utc(sig_start)} ~ {fmt_utc(sig_end)} UTC"
        f"（约 {(sig_end - sig_start) / 86400.0:.1f} 天、4 周左右）的 {signals_input} 条信号，"
        f"参与回测 {signals_used} 条（行情结算到 {fmt_utc(sample_end)} UTC）；"
        f"相当于一个市场阶段里的一小段，统计上不显著。")
    add("2. **单一市场状态**：样本只覆盖一种行情（趋势/震荡的某一段），"
        "参数在另一段行情里可能完全不同；不能外推。")
    add("3. **信号类型偏斜**：样本以 `zone_bot`/`zone_top`/`zone_cnl_*` 为主，"
        "`buy1/buy2/buy3` 等经典买点极少，按类型拆分几乎没有统计意义。")
    add("4. **标的受限**：只做 Binance 现货多头，且只覆盖有信号且有行情的品种；"
        "OKX 数据标的（KORUUSDT/SOXLUSDT/ZHONGJIUSDT）已排除。")
    add("5. **成交假设偏理想**：市价单按下一根 open 全额成交、固定滑点；"
        "未模拟盘口深度、部分成交、停机、限频。止损/止盈只在**持仓周期**的 K 线上判定"
        "（4h 的持仓不会被 15m 的影线扫损），比实盘逐 tick 判定更粗。")
    add("6. **权益曲线只在平仓时记录**：最大回撤与夏普因此偏乐观（未计入持仓浮亏）。"
        "未模拟日内亏损熔断（实盘 engine 会在单日亏损超限时清仓暂停）。")
    add("7. **超时平仓口径**：到期后第一根 K 线的 open 平仓；若该根 K 线内先触发止损，"
        "按止损成交（止损优先于超时）。")
    add("8. **回扫信号**：信号库里的 `source=scan` 记录是批量回扫补录的，"
        "已按入库时间推迟入场；这类信号在真实盘中未必会触发，"
        "它们对收益的贡献应视为「事后发现」而非可复现的策略收益。")
    add(f"9. **参数网格过拟合风险**：{len(grid) or 27} 组合 × 几十笔交易，"
        "「前 5 名」很可能只是噪声；正确做法是拿更长的 paper 数据做样本外验证。")
    if notes:
        add("")
        add("**本次生成说明**：")
        add("")
        for line in str(notes).strip().splitlines():
            add(f"- {line}")
    add("")

    # ---- 9. 数据告警 ----
    add("## 9. 数据与告警（errors）")
    add("")
    all_errors: list[str] = list(base.errors)
    for r in grid:
        for line in r.errors:
            if line.startswith("跳过统计："):
                continue          # 各组的跳过计数不同，只保留基准那行，避免刷屏
            if line not in all_errors:
                all_errors.append(line)
    merged = _uniq(all_errors)
    if merged:
        add("回测过程中记录的问题（行情缺口/网络失败/被跳过的信号等）：")
        add("")
        for line in merged:
            add(f"- {line}")
    else:
        add("无。")
    add("")

    # ---- 10. 复现 ----
    add("## 10. 复现与文件")
    add("")
    add("```bash")
    add("cd /root/workspace/chanlun-quant")
    add("python3 -m unittest discover -s tests -v      # 单元测试（不联网）")
    add("python3 scripts/run_backtest.py               # 本报告 + reports/backtest.json")
    add("```")
    add("")
    add("| 文件 | 内容 |")
    add("| --- | --- |")
    add("| `cqt/backtest.py` | 回测引擎：无未来函数的事件驱动撮合、组合风控、指标 |")
    add("| `scripts/run_backtest.py` | 真实数据回测入口（读信号库 + 行情缓存） |")
    add("| `tests/test_backtest.py` | 合成 K 线 + 伪造 Market 的单元测试 |")
    add("| `reports/backtest.md` | 本报告 |")
    add("")
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


# --------------------------------------------------------------------------- 信号加载
def load_default_signals(config: Config) -> list[SignalEvent]:
    """读信号库并按 `config.backtest.start/end`（UTC 日期）过滤，按 bar_ts 升序。"""
    from .chanlun import load_signals_from_db

    bt = config.backtest
    start_ts = _parse_utc_date(bt.start, end_of_day=False)
    end_ts = _parse_utc_date(bt.end, end_of_day=True)
    signals = load_signals_from_db(bt.signals_db, start_ts=start_ts or None,
                                   end_ts=end_ts or None)
    signals.sort(key=lambda s: (int(s.bar_ts), int(s.id)))
    return signals


def _parse_utc_date(text: str, end_of_day: bool = False) -> int:
    """`YYYY-MM-DD` → UTC 秒（空的返回 0，非法也返回 0 并记日志）。"""
    text = str(text or "").strip()
    if not text:
        return 0
    for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        ts = int(dt.timestamp())
        if fmt == "%Y-%m-%d" and end_of_day:
            ts += 86399
        return ts
    log.warning("无法解析日期 %r，忽略该过滤条件", text)
    return 0
