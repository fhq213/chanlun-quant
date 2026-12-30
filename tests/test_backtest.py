"""cqt/backtest.py 单元测试：合成 K 线 + 伪造 Market，**全程不联网**。

覆盖点（对应任务要求）：
- 无未来函数：信号 K 线收盘后才可见、入场=下一根 bar 的 open、ATR 用信号 bar 的值；
- 止损/止盈优先级：同一根 K 线都命中时先判止损；跳空按 open 成交；
- 仓位与敞口上限：风险百分比定仓、单仓占比、总敞口、最大持仓数；
- 冷却；双边手续费与滑点；信号离场/取消离场/超时离场/样本末尾强平；
- 移动保护：be 保本、trail 抬到 +0.5R、stage075 回撤 0.75R 追踪；
- 指标键名与数值（胜率/PF/期望 R/回撤/买持对比）、报告渲染、信号库加载。
"""
from __future__ import annotations

import math
import sqlite3
import tempfile
import unittest
from pathlib import Path

from cqt.backtest import (OKX_ONLY_SYMBOLS, BacktestParams, Backtester,
                          _max_drawdown, load_default_signals, render_report)
from cqt.config import Config
from cqt.indicators import atr as atr_series
from cqt.models import SignalEvent, SymbolInfo

# 2023-11-15 00:00:00 UTC，且能被 900 整除（15m 对齐），远早于当前时间，
# 保证 _load_series 的 end 不会被 now_ts() 截断。
T0 = 1_699_999_200
SEC = 900
INTERVAL = "15m"


# --------------------------------------------------------------------------- 测试工具
def make_bars(rows, start: int = T0, sec: int = SEC) -> list[dict]:
    """(o, h, l, c) 序列 → K 线 list。"""
    return [{"t": int(start) + i * sec, "o": float(o), "h": float(h),
             "l": float(l), "c": float(c), "v": 1.0}
            for i, (o, h, l, c) in enumerate(rows)]


def flat(n: int, price: float = 100.0, band: float = 0.5):
    """n 根完全走平的 K 线：TR 恒等于 2*band，便于精确算出 ATR。"""
    return [(price, price + band, price - band, price)] * n


def make_signal(sid: int, bar_ts: int, kind: str = "buy1",
                symbol: str = "BTCUSDT", interval: str = INTERVAL,
                price: float = 100.0) -> SignalEvent:
    side = "buy" if kind.startswith(("buy", "bot", "seg_bot", "seg_buy", "zone_bot",
                                     "seg_fill_buy", "seg_win_bot")) else "sell"
    return SignalEvent(id=sid, symbol=symbol, interval=interval, kind=kind,
                       side=side, price=price, bar_ts=int(bar_ts),
                       created_ts=int(bar_ts) + SEC)


class FakeMarket:
    """只实现回测用到的两个方法；记录调用便于断言「缓存/范围」行为。"""

    def __init__(self, series: dict[tuple[str, str], list[dict]] | None = None,
                 infos: dict[str, SymbolInfo] | None = None,
                 fail: dict[tuple[str, str], Exception] | None = None) -> None:
        self.series = series or {}
        self.infos = infos or {}
        self.fail = fail or {}
        self.calls: list[tuple[str, str, int, int]] = []

    def kline_range(self, symbol: str, interval: str, start_ts: int,
                    end_ts: int) -> list[dict]:
        self.calls.append((symbol, interval, int(start_ts), int(end_ts)))
        exc = self.fail.get((symbol, interval))
        if exc is not None:
            raise exc
        return [b for b in self.series.get((symbol, interval), [])
                if int(start_ts) <= b["t"] <= int(end_ts)]

    def symbol_info(self, symbol: str) -> SymbolInfo:
        return self.infos.get(
            symbol,
            SymbolInfo(symbol=symbol, base=symbol[:-4], quote="USDT", tradable=True,
                       step_size=0.001, min_qty=0.0, min_notional=5.0))


def make_config() -> Config:
    cfg = Config()
    cfg.root = Path(tempfile.mkdtemp(prefix="cqt-backtest-test-"))
    cfg.risk.min_order_quote = 0.0          # 测试里不用最小下单额卡住
    cfg.signals.max_entries_per_day = 999   # 单元测试聚焦单笔逻辑
    cfg.backtest.fee_rate = 0.001
    cfg.backtest.slippage_bps = 0.0
    cfg.backtest.initial_cash = 10000.0
    return cfg


def base_params(**overrides) -> BacktestParams:
    params = BacktestParams(
        rr=2.0, atr_mult=1.5, atr_period=14, protect="none",
        risk_per_trade_pct=0.5, max_position_pct=20.0,
        max_gross_exposure_pct=60.0, max_positions=3, cooldown_seconds=1800,
        max_hold_hours={"15m": 48.0}, initial_cash=10000.0,
        fee_rate=0.001, slippage_bps=0.0,
    )
    for key, value in overrides.items():
        setattr(params, key, value)
    return params


def run_case(series, signals, params=None, infos=None, cfg=None, fail=None):
    market = FakeMarket(series, infos, fail)
    bt = Backtester(market, cfg or make_config())
    result = bt.run(signals, params or base_params())
    return result, market


def single_series(rows, symbol="BTCUSDT", interval=INTERVAL):
    return {(symbol, interval): make_bars(rows)}


class _Base(unittest.TestCase):
    def assertSkip(self, result, key: str):
        text = " ".join(result.errors)
        self.assertIn(key, text, f"errors 里应有跳过原因 {key}: {result.errors}")


# --------------------------------------------------------------------------- 无未来函数
class TestNoLookahead(_Base):
    def test_entry_fills_next_bar_open_not_signal_bar(self):
        """入场价必须是信号 K 线之后下一根 bar 的 open，而不是信号 bar 的收盘/信号价。"""
        rows = flat(16) + [(110.0, 110.5, 109.5, 110.0)] + flat(3, 110.0)
        bars = make_bars(rows)
        sig = make_signal(1, bar_ts=T0 + 15 * SEC, price=1.0)  # 故意给个离谱的 signal.price
        result, market = run_case(single_series(rows), [sig])
        self.assertEqual(len(result.trades), 1)
        trade = result.trades[0]
        self.assertAlmostEqual(trade.entry_price, 110.0, places=9)
        self.assertEqual(trade.entry_ts, bars[16]["t"])
        # 信号 bar 收盘价是 100，入场必须用下一根 open=110（证明没有用信号 bar 收盘价）
        self.assertNotAlmostEqual(trade.entry_price, bars[15]["c"])

    def test_signal_at_last_bar_has_no_next_bar(self):
        rows = flat(20)
        sig = make_signal(1, bar_ts=T0 + 19 * SEC)
        result, _ = run_case(single_series(rows), [sig])
        self.assertEqual(result.trades, [])
        self.assertSkip(result, "样本末尾没有下一根 K 线")

    def test_stop_uses_atr_of_signal_bar_not_later_bars(self):
        """止损距离用信号 bar 为止的 ATR：用下一根 bar 的 ATR 会得到不同（错误）结果。"""
        rows = flat(15) + [(100.0, 120.0, 80.0, 100.0)]   # 信号 bar：TR=40，ATR 被拉高
        rows += [(100.0, 100.5, 99.5, 100.0)]             # 入场 bar
        rows += [(100.0, 100.5, 90.0, 100.0)]             # 触发止损
        rows += flat(2)
        bars = make_bars(rows)
        sig = make_signal(1, bar_ts=T0 + 15 * SEC)
        result, _ = run_case(single_series(rows), [sig])
        self.assertEqual(len(result.trades), 1)
        # 独立口径重算：信号 bar 为止的 ATR(14)
        atr_val = atr_series(bars[:16], 14)[-1]
        self.assertIsNotNone(atr_val)
        expected_stop = 100.0 - min(max(atr_val * 1.5, 100.0 * 0.002), 100.0 * 0.15)
        self.assertAlmostEqual(result.trades[0].exit_price, expected_stop, places=6)
        # 若误用入场 bar 的 ATR，止损会明显不同——确认两者确有差异
        atr_next = atr_series(bars[:17], 14)[-1]
        wrong_stop = 100.0 - min(max(atr_next * 1.5, 0.2), 15.0)
        self.assertGreater(abs(expected_stop - wrong_stop), 0.05)

    def test_late_discovered_signal_enters_after_created_ts(self):
        """历史回扫入库的信号（created_at 远晚于 K 线收盘）必须等到入库后才可入场。"""
        rows = flat(30) + [(110.0, 110.5, 109.5, 110.0)] + flat(3, 110.0)
        bars = make_bars(rows)
        sig = make_signal(1, bar_ts=T0 + 15 * SEC)
        sig.created_ts = T0 + 30 * SEC          # 晚了 15 根 K 线才入库
        result, _ = run_case(single_series(rows), [sig])
        self.assertEqual(len(result.trades), 1)
        self.assertEqual(result.trades[0].entry_ts, bars[30]["t"])
        self.assertAlmostEqual(result.trades[0].entry_price, 110.0, places=9)
        self.assertTrue(any("入库时间" in e for e in result.errors))

    def test_late_discovered_exit_signal_waits_for_created_ts(self):
        """反向信号迟到入库时，也只能在入库之后的第一根 K 线 open 平仓。"""
        rows = flat(16) + [(100.0, 100.5, 99.5, 100.0)] + flat(20, 100.0)
        bars = make_bars(rows)
        buy = make_signal(1, bar_ts=T0 + 15 * SEC)
        sell = make_signal(2, bar_ts=T0 + 18 * SEC, kind="sell1")
        sell.created_ts = T0 + 25 * SEC
        result, _ = run_case(single_series(rows), [buy, sell])
        trade = result.trades[0]
        self.assertEqual(trade.reason, "signal")
        self.assertEqual(trade.exit_ts, bars[25]["t"])

    def test_small_ingest_delay_still_uses_bar_close(self):
        """收盘后 1 根以内的入库延迟属正常，仍按契约用下一根 open 成交。"""
        rows = flat(16) + [(110.0, 110.5, 109.5, 110.0)] + flat(3, 110.0)
        bars = make_bars(rows)
        sig = make_signal(1, bar_ts=T0 + 15 * SEC)
        sig.created_ts = bars[15]["t"] + SEC + 60     # 收盘后 1 分钟
        result, _ = run_case(single_series(rows), [sig])
        self.assertEqual(result.trades[0].entry_ts, bars[16]["t"])

    def test_signal_exit_next_bar_open(self):
        """反向卖出信号同样只能在信号 bar 收盘后、下一根 open 成交。"""
        rows = flat(16) + flat(1, 110.0) + [(111.0, 111.5, 110.5, 111.0)] + flat(2, 111.0)
        bars = make_bars(rows)
        sigs = [make_signal(1, T0 + 15 * SEC, "buy1"),
                make_signal(2, T0 + 17 * SEC, "sell1")]
        result, _ = run_case(single_series(rows), sigs)
        self.assertEqual(len(result.trades), 1)
        trade = result.trades[0]
        self.assertEqual(trade.reason, "signal")
        self.assertEqual(trade.exit_ts, bars[18]["t"])       # 信号 bar+1，不是信号 bar
        self.assertAlmostEqual(trade.exit_price, 111.0)


# --------------------------------------------------------------------------- 止损 / 止盈
class TestStopsAndTargets(_Base):
    def _entry_rows(self):
        # 0..15 走平 100（ATR=1.0）；16 根开盘 110 入场；17 起由子类决定
        return flat(16) + [(110.0, 110.5, 109.5, 110.0)]

    def test_stop_wins_when_both_hit_in_one_bar(self):
        """同一根 K 线同时命中止损与止盈 → 先判止损（保守）。"""
        rows = self._entry_rows() + [(110.0, 140.0, 90.0, 110.0)] + flat(2, 110.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        trade = result.trades[0]
        self.assertEqual(trade.reason, "stop")
        # 决策价 100，ATR=1.0，atr_mult=1.5 → stop = 98.5（入场 110 后 risk_per_unit=11.5）
        self.assertAlmostEqual(trade.exit_price, 98.5, places=9)

    def test_take_profit_when_only_target_hit(self):
        rows = self._entry_rows() + [(110.0, 140.0, 109.0, 135.0)] + flat(2, 135.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        trade = result.trades[0]
        self.assertEqual(trade.reason, "take_profit")
        # tp = 110 + 2 * (110 - 98.5) = 133
        self.assertAlmostEqual(trade.exit_price, 133.0, places=9)

    def test_gap_through_stop_fills_at_open(self):
        rows = self._entry_rows() + [(95.0, 96.0, 94.0, 95.0)] + flat(2, 95.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        trade = result.trades[0]
        self.assertEqual(trade.reason, "stop")
        self.assertAlmostEqual(trade.exit_price, 95.0, places=9)

    def test_gap_down_through_stop_skips_entry(self):
        """下一根 open 已跌到止损价之下：放弃入场并记跳过原因。"""
        rows = flat(16) + [(90.0, 90.5, 89.5, 90.0)] + flat(3, 90.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        self.assertEqual(result.trades, [])
        self.assertSkip(result, "跳空跌破止损")

    def test_timeout_exit_at_first_bar_after_expiry(self):
        rows = flat(16) + flat(6, 110.0)
        params = base_params(max_hold_hours={"15m": 1.0})
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)], params)
        trade = result.trades[0]
        self.assertEqual(trade.reason, "timeout")
        self.assertEqual(trade.exit_ts, T0 + 20 * SEC)   # 入场 + 4 根 = 1 小时
        self.assertAlmostEqual(trade.exit_price, 110.0)


# --------------------------------------------------------------------------- 移动保护
class TestProtection(_Base):
    def _rows(self):
        # 入场 100；随后冲高到 103 再回落
        return flat(16) + flat(1, 100.0) + [(100.0, 103.0, 99.0, 102.0),
                                            (101.0, 101.5, 99.5, 100.0)] + flat(2, 100.0)

    def test_protect_none_keeps_initial_stop(self):
        result, _ = run_case(single_series(self._rows()),
                             [make_signal(1, T0 + 15 * SEC)],
                             base_params(rr=5.0, protect="none"))
        # 初始止损 98.5，回落到 99.5 不触发；持有到样本末尾强平
        self.assertEqual(result.trades[0].reason, "end_of_sample")

    def test_protect_trail_moves_stop_to_half_r(self):
        result, _ = run_case(single_series(self._rows()),
                             [make_signal(1, T0 + 15 * SEC)],
                             base_params(rr=5.0, protect="trail"))
        trade = result.trades[0]
        self.assertEqual(trade.reason, "trailing")
        self.assertAlmostEqual(trade.exit_price, 100.75, places=9)   # 入场 + 0.5R
        self.assertGreater(trade.exit_price, trade.entry_price)

    def test_protect_be_moves_stop_to_breakeven(self):
        result, _ = run_case(single_series(self._rows()),
                             [make_signal(1, T0 + 15 * SEC)],
                             base_params(rr=5.0, protect="be"))
        trade = result.trades[0]
        self.assertIn(trade.reason, ("stop", "trailing"))
        self.assertAlmostEqual(trade.exit_price, 100.0, places=9)    # 1R 后保本
        self.assertAlmostEqual(trade.pnl, -(trade.fee), places=6)

    def test_protect_stage075_trails_from_high_water(self):
        rows = (flat(16) + flat(1, 100.0)
                + [(100.0, 103.0, 99.0, 102.0), (102.0, 102.5, 99.5, 100.0)]
                + flat(2, 100.0))
        result, _ = run_case(single_series(rows),
                             [make_signal(1, T0 + 15 * SEC)],
                             base_params(rr=5.0, protect="stage075"))
        trade = result.trades[0]
        self.assertEqual(trade.reason, "trailing")
        # 入场 100，初始风险 1.5；冲高 103 后回撤 0.75R = 1.125
        self.assertAlmostEqual(trade.exit_price, 101.875, places=9)
        self.assertGreater(trade.exit_price, trade.entry_price)


# --------------------------------------------------------------------------- 仓位 / 敞口
class TestPositionSizing(_Base):
    def _case(self, **overrides):
        rows = flat(16) + flat(5, 100.0)
        params = base_params(**overrides)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)], params)
        self.assertEqual(len(result.trades), 1)
        return result.trades[0]

    def test_risk_based_size(self):
        """0.5% 风险 / 1.5 止损距离 = 33.33 单位（单仓上限放到 100%）。"""
        trade = self._case(max_position_pct=100.0, max_gross_exposure_pct=100.0)
        self.assertAlmostEqual(trade.qty, 33.333, places=3)
        # 初始风险金额 ≈ 50 USDT = 权益 10000 * 0.5%
        self.assertAlmostEqual(trade.qty * 1.5, 50.0, delta=0.01)

    def test_single_position_cap(self):
        """单仓占比 10% → 名义额 ≤ 1000 USDT，数量被压到 10。"""
        trade = self._case(max_position_pct=10.0)
        self.assertAlmostEqual(trade.qty, 10.0, places=3)
        self.assertLessEqual(trade.qty * trade.entry_price, 1000.0 + 1e-6)

    def test_max_positions_blocks_second_entry(self):
        rows = flat(16) + flat(5, 100.0)
        bars = make_bars(rows)
        signals = [make_signal(1, T0 + 15 * SEC, symbol="AAAUSDT"),
                   make_signal(2, T0 + 15 * SEC, symbol="BBBUSDT")]
        series = {("AAAUSDT", INTERVAL): bars, ("BBBUSDT", INTERVAL): bars}
        result, _ = run_case(series, signals, base_params(max_positions=1))
        self.assertEqual(len(result.trades), 1)
        self.assertEqual(result.trades[0].symbol, "AAAUSDT")   # 时间线按 code 排序
        self.assertSkip(result, "最大持仓数")

    def test_gross_exposure_cap(self):
        rows = flat(16) + flat(5, 100.0)
        bars = make_bars(rows)
        signals = [make_signal(1, T0 + 15 * SEC, symbol="AAAUSDT"),
                   make_signal(2, T0 + 15 * SEC, symbol="BBBUSDT")]
        series = {("AAAUSDT", INTERVAL): bars, ("BBBUSDT", INTERVAL): bars}
        # 每笔名义额 2000；总敞口上限 20% = 2000 → 第二笔必然被拒
        result, _ = run_case(series, signals,
                             base_params(max_gross_exposure_pct=20.0))
        self.assertEqual(len(result.trades), 1)
        self.assertSkip(result, "总敞口")

    def test_cooldown_blocks_reentry_after_exit(self):
        # 16 入场；17 触发止损平仓；同一根 17 再出买点 → 下一根 18 被冷却拦住
        rows = flat(16) + [(100.0, 100.5, 99.5, 100.0)] + [(95.0, 96.0, 94.0, 95.0)]
        rows += flat(4, 95.0)
        signals = [make_signal(1, T0 + 15 * SEC, "buy1"),
                   make_signal(2, T0 + 17 * SEC, "buy1")]
        result, _ = run_case(single_series(rows), signals,
                             base_params(cooldown_seconds=1800))
        self.assertEqual(len(result.trades), 1)
        self.assertEqual(result.trades[0].reason, "stop")
        self.assertSkip(result, "冷却")

    def test_min_notional_rejection(self):
        rows = flat(16) + flat(5, 100.0)
        infos = {"BTCUSDT": SymbolInfo(symbol="BTCUSDT", tradable=True,
                                       step_size=0.001, min_qty=0.0,
                                       min_notional=10_000_000.0)}
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)],
                             base_params(), infos=infos)
        self.assertEqual(result.trades, [])
        self.assertSkip(result, "数量/名义额不足")


# --------------------------------------------------------------------------- 手续费 / 滑点
class TestFeesAndSlippage(_Base):
    def test_round_trip_fees_and_pnl(self):
        """入场 100、止盈 103；双边 0.1%；逐项核对 pnl / 手续费 / R。"""
        rows = flat(16) + flat(1, 100.0) + [(100.0, 104.0, 99.5, 103.0)] + flat(2, 103.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        trade = result.trades[0]
        self.assertEqual(trade.reason, "take_profit")
        qty = trade.qty
        self.assertAlmostEqual(qty, 20.0, places=6)                 # 单仓 20% = 2000 USDT
        entry_fee = qty * 100.0 * 0.001
        exit_fee = qty * 103.0 * 0.001
        expected_pnl = (103.0 - 100.0) * qty - entry_fee - exit_fee
        self.assertAlmostEqual(trade.pnl, expected_pnl, places=6)
        self.assertAlmostEqual(trade.fee, entry_fee + exit_fee, places=6)
        self.assertAlmostEqual(result.metrics["fees_paid"], entry_fee + exit_fee, places=6)
        # initial_risk = qty * 1.5（stop=98.5）
        self.assertAlmostEqual(trade.r_multiple, expected_pnl / (qty * 1.5), places=5)
        self.assertAlmostEqual(result.metrics["final_equity"],
                               10000.0 + expected_pnl, places=6)

    def test_slippage_applied_both_sides(self):
        rows = flat(16) + flat(1, 100.0) + [(100.0, 104.0, 99.5, 103.0)] + flat(2, 103.0)
        params = base_params(slippage_bps=2.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)], params)
        trade = result.trades[0]
        self.assertAlmostEqual(trade.entry_price, 100.0 * 1.0002, places=9)
        # tp 由成交价 + 2R 推出：fill=100.02、stop=98.5 → tp=100.02+2*1.52=103.06
        expected_tp = (100.0 * 1.0002) + 2.0 * (100.0 * 1.0002 - 98.5)
        self.assertAlmostEqual(trade.exit_price, expected_tp * 0.9998, places=9)


# --------------------------------------------------------------------------- 离场原因
class TestExitReasons(_Base):
    def _rows(self):
        return flat(16) + flat(8, 100.0)

    def test_cancel_kind_closes_position(self):
        signals = [make_signal(1, T0 + 15 * SEC, "buy1"),
                   make_signal(2, T0 + 18 * SEC, "zone_cnl_bot")]
        result, _ = run_case(single_series(self._rows()), signals)
        trade = result.trades[0]
        self.assertEqual(trade.reason, "cancel")
        self.assertEqual(trade.exit_ts, T0 + 19 * SEC)
        self.assertEqual(trade.exit_signal_id, 2)

    def test_unknown_kind_is_ignored(self):
        # 既不是入场也不是离场的 kind：不应产生交易，也不应报错崩掉
        result, _ = run_case(single_series(self._rows()),
                             [make_signal(1, T0 + 15 * SEC, "seg_fill_sell")])
        self.assertEqual(result.trades, [])

    def test_end_of_sample_force_close(self):
        rows = flat(16) + flat(4, 100.0)
        bars = make_bars(rows)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        trade = result.trades[0]
        self.assertEqual(trade.reason, "end_of_sample")
        self.assertEqual(trade.exit_ts, bars[-1]["t"])
        self.assertEqual(result.equity_curve[-1][0], bars[-1]["t"])


# --------------------------------------------------------------------------- 标的过滤
class TestUniverse(_Base):
    def test_okx_symbols_excluded(self):
        self.assertIn("KORUUSDT", OKX_ONLY_SYMBOLS)
        rows = flat(16) + flat(5, 100.0)
        bars = make_bars(rows)
        series = {("KORUUSDT", INTERVAL): bars, ("BTCUSDT", INTERVAL): bars}
        signals = [make_signal(1, T0 + 15 * SEC, symbol="KORUUSDT"),
                   make_signal(2, T0 + 15 * SEC, symbol="BTCUSDT")]
        result, _ = run_case(series, signals)
        self.assertEqual([t.symbol for t in result.trades], ["BTCUSDT"])
        self.assertTrue(any("OKX" in e for e in result.errors))

    def test_untradable_symbol_excluded(self):
        rows = flat(16) + flat(5, 100.0)
        infos = {"FAKEUSDT": SymbolInfo(symbol="FAKEUSDT", tradable=False)}
        series = {("FAKEUSDT", INTERVAL): make_bars(rows)}
        result, _ = run_case(series, [make_signal(1, T0 + 15 * SEC, symbol="FAKEUSDT")],
                             infos=infos)
        self.assertEqual(result.trades, [])
        self.assertTrue(any("不可交易" in e for e in result.errors))

    def test_market_failure_recorded_not_raised(self):
        from cqt.market import MarketError

        rows = flat(16) + flat(5, 100.0)
        fail = {("BTCUSDT", INTERVAL): MarketError("网络失败: boom")}
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)],
                             fail=fail)
        self.assertEqual(result.trades, [])
        self.assertTrue(any("行情拉取失败" in e for e in result.errors))


# --------------------------------------------------------------------------- 指标
REQUIRED_METRIC_KEYS = (
    "trades", "win_rate", "profit_factor", "avg_r", "expectancy_r",
    "total_return_pct", "max_drawdown_pct", "sharpe", "exposure_pct",
    "avg_hold_hours", "fees_paid", "final_equity", "buy_hold_pct",
    "sample_start", "sample_end",
)


class TestMetrics(_Base):
    def _winner_result(self):
        rows = flat(16) + flat(1, 100.0) + [(100.0, 104.0, 99.5, 103.0)] + flat(2, 103.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        return result

    def test_metric_keys_are_contract_fixed(self):
        metrics = self._winner_result().metrics
        for key in REQUIRED_METRIC_KEYS:
            self.assertIn(key, metrics, f"缺少契约要求的指标 {key}")
            self.assertIsInstance(float(metrics[key]), float)
        # 报告额外需要的信号区间
        for key in ("signals_input", "signals_used", "signal_start", "signal_end"):
            self.assertIn(key, metrics)
        self.assertLessEqual(metrics["signal_start"], metrics["signal_end"])

    def test_single_winner_metrics(self):
        metrics = self._winner_result().metrics
        self.assertEqual(metrics["trades"], 1)
        self.assertAlmostEqual(metrics["win_rate"], 100.0)
        self.assertTrue(math.isinf(metrics["profit_factor"]))
        self.assertGreater(metrics["avg_r"], 1.0)
        self.assertGreater(metrics["expectancy_r"], 0.0)
        self.assertGreater(metrics["total_return_pct"], 0.0)
        self.assertGreaterEqual(metrics["max_drawdown_pct"], 0.0)
        self.assertGreater(metrics["exposure_pct"], 0.0)
        self.assertLessEqual(metrics["exposure_pct"], 100.0)
        self.assertGreater(metrics["avg_hold_hours"], 0.0)
        self.assertGreater(metrics["fees_paid"], 0.0)
        # 同一批标的（仅 BTCUSDT 15m）从首根 close=100 到末根 close=103 → +3%
        self.assertAlmostEqual(metrics["buy_hold_pct"], 3.0, places=6)
        self.assertFalse(math.isnan(metrics["sharpe"]))

    def test_losing_trade_metrics(self):
        rows = flat(16) + flat(1, 100.0) + [(100.0, 100.5, 97.0, 98.0)] + flat(2, 98.0)
        result, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        metrics = result.metrics
        self.assertEqual(metrics["trades"], 1)
        self.assertAlmostEqual(metrics["win_rate"], 0.0)
        self.assertLess(metrics["total_return_pct"], 0.0)
        self.assertGreater(metrics["max_drawdown_pct"], 0.0)
        self.assertLess(metrics["expectancy_r"], 0.0)

    def test_equity_curve_is_sorted_and_complete(self):
        result = self._winner_result()
        curve = result.equity_curve
        self.assertGreaterEqual(len(curve), 2)
        self.assertEqual(curve, sorted(curve, key=lambda x: x[0]))
        self.assertEqual(curve[-1][0], result.end_ts)
        self.assertEqual(curve[0][0], result.start_ts)
        self.assertAlmostEqual(curve[0][1], 10000.0)

    def test_max_drawdown_helper(self):
        curve = [(0, 10000.0), (1, 11000.0), (2, 8800.0), (3, 9500.0)]
        self.assertAlmostEqual(_max_drawdown(curve, 10000.0), 20.0, places=6)

    def test_no_signals_returns_empty_result_without_raising(self):
        market = FakeMarket({})
        bt = Backtester(market, make_config())
        result = bt.run([])
        self.assertEqual(result.trades, [])
        for key in REQUIRED_METRIC_KEYS:
            self.assertIn(key, result.metrics)
        self.assertTrue(result.errors)

    def test_sweep_produces_full_grid(self):
        rows = flat(16) + flat(5, 100.0)
        cfg = make_config()
        market = FakeMarket(single_series(rows))
        bt = Backtester(market, cfg)
        results = bt.sweep([make_signal(1, T0 + 15 * SEC)])
        self.assertEqual(len(results), 27)      # 3 × 3 × 3 网格
        combos = {(r.params.rr, r.params.atr_mult, r.params.protect) for r in results}
        self.assertEqual(len(combos), 27)
        # 行情只应被真正拉取一次（同一 (symbol, interval, 区间) 走进程内缓存）
        self.assertEqual(len(market.calls), 1)


# --------------------------------------------------------------------------- 报告
class TestReport(_Base):
    def test_render_report_markdown(self):
        rows = flat(16) + flat(1, 100.0) + [(100.0, 104.0, 99.5, 103.0)] + flat(2, 103.0)
        base, _ = run_case(single_series(rows), [make_signal(1, T0 + 15 * SEC)])
        out = Path(tempfile.mkdtemp(prefix="cqt-report-")) / "backtest.md"
        render_report([base], out, notes="单元测试")
        text = out.read_text(encoding="utf-8")
        for section in ("# 缠论信号驱动回测报告", "## 1. 回测口径", "## 2. 基准参数结果",
                        "## 3. 与买入持有对比", "## 4. 按信号类型（kind）拆分",
                        "## 5. 按品种拆分", "## 8. 样本量与局限",
                        "## 9. 数据与告警", "## 10. 复现与文件"):
            self.assertIn(section, text)
        self.assertIn("未启用参数扫描", text)
        self.assertIn("BTCUSDT", text)

    def test_render_report_with_grid_ranks(self):
        rows = flat(16) + flat(5, 100.0)
        cfg = make_config()
        market = FakeMarket(single_series(rows))
        bt = Backtester(market, cfg)
        signals = [make_signal(1, T0 + 15 * SEC)]
        base = bt.run(signals)
        grid = bt.sweep(signals)
        out = Path(tempfile.mkdtemp(prefix="cqt-report-")) / "grid.md"
        render_report([base] + grid, out, notes="网格")
        text = out.read_text(encoding="utf-8")
        self.assertIn("参数网格", text)
        self.assertIn("前 5 名", text)
        self.assertIn("最差 3 名", text)
        self.assertIn("样本极短", text)

    def test_render_report_empty(self):
        out = Path(tempfile.mkdtemp(prefix="cqt-report-")) / "empty.md"
        render_report([], out)
        self.assertIn("没有任何回测结果", out.read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- 信号库加载
class TestLoadSignals(_Base):
    def _make_db(self, rows) -> Path:
        path = Path(tempfile.mkdtemp(prefix="cqt-db-")) / "monitor.db"
        conn = sqlite3.connect(str(path))
        conn.execute(
            "CREATE TABLE signals(id INTEGER PRIMARY KEY AUTOINCREMENT,"
            " bar_dt TEXT NOT NULL, created_at TEXT NOT NULL, symbol TEXT NOT NULL,"
            " interval TEXT NOT NULL, div_type TEXT NOT NULL, div_level TEXT,"
            " price REAL, ratio REAL, pushed INTEGER DEFAULT 0,"
            " source TEXT DEFAULT 'realtime', message TEXT)")
        conn.executemany(
            "INSERT INTO signals(bar_dt, created_at, symbol, interval, div_type,"
            " price, pushed, source) VALUES(?,?,?,?,?,?,?,?)", rows)
        conn.commit()
        conn.close()
        return path

    def test_load_filters_by_date_and_orders(self):
        db = self._make_db([
            ("2026-11-02 10:00:00", "2026-11-02 10:01:00", "BTCUSDT", "15m", "buy1",
             100.0, 1, "realtime"),
            ("2026-11-01 09:00:00", "2026-11-01 09:01:00", "BTCUSDT", "15m", "zone_bot",
             90.0, 0, "realtime"),
            ("2026-11-20 09:00:00", "2026-11-20 09:01:00", "ETHUSDT", "15m", "sell1",
             2000.0, 1, "realtime"),
        ])
        cfg = make_config()
        cfg.backtest.signals_db = str(db)
        cfg.backtest.start = "2026-11-01"
        cfg.backtest.end = "2026-11-10"
        signals = load_default_signals(cfg)
        self.assertEqual(len(signals), 2)
        self.assertEqual([s.kind for s in signals], ["zone_bot", "buy1"])  # 按 bar_ts 升序
        self.assertEqual(signals[0].side, "buy")
        self.assertEqual(signals[1].bar_ts, 1_793_613_600)  # 2026-11-02 10:00 UTC

    def test_load_without_date_filter_keeps_all(self):
        db = self._make_db([
            ("2026-11-02 10:00:00", "2026-11-02 10:01:00", "BTCUSDT", "15m", "buy1",
             100.0, 1, "realtime"),
            ("2026-11-20 09:00:00", "2026-11-20 09:01:00", "ETHUSDT", "15m", "sell1",
             2000.0, 1, "realtime"),
        ])
        cfg = make_config()
        cfg.backtest.signals_db = str(db)
        cfg.backtest.start = ""
        cfg.backtest.end = ""
        self.assertEqual(len(load_default_signals(cfg)), 2)


# --------------------------------------------------------------------------- 端到端小场景
class TestEndToEndScenario(_Base):
    def test_multi_symbol_multi_interval_timeline(self):
        """两个标的 × 两个周期混跑：时间线合并、各自独立持仓、互不干扰。"""
        rows15 = flat(16) + flat(1, 100.0) + [(100.0, 104.0, 99.5, 103.0)] + flat(3, 103.0)
        bars15 = make_bars(rows15)
        # 1h 数据：16 根走平 50（喂饱 ATR14），第 17 根开盘跳到 54
        rows1h = flat(16, 50.0) + [(54.0, 55.0, 53.5, 54.5)] + flat(3, 54.5)
        bars1h = make_bars(rows1h, sec=3600)
        series = {("BTCUSDT", "15m"): bars15, ("ETHUSDT", "1h"): bars1h}
        signals = [
            make_signal(1, T0 + 15 * SEC, "buy1", symbol="BTCUSDT", interval="15m"),
            make_signal(2, T0 + 15 * 3600, "buy2", symbol="ETHUSDT", interval="1h"),
        ]
        params = base_params(max_hold_hours={"15m": 48.0, "1h": 96.0})
        result, market = run_case(series, signals, params)
        self.assertEqual(len(result.trades), 2)
        self.assertEqual({t.symbol for t in result.trades}, {"BTCUSDT", "ETHUSDT"})
        self.assertEqual(len(market.calls), 2)
        # 两个周期各自入场在「信号 bar 的下一根 open」
        eth = [t for t in result.trades if t.symbol == "ETHUSDT"][0]
        self.assertEqual(eth.entry_ts, T0 + 16 * 3600)
        self.assertAlmostEqual(eth.entry_price, 54.0, places=9)


if __name__ == "__main__":
    unittest.main()
