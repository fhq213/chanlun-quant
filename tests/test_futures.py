import time
import unittest

from cqt.config import Config
from cqt.engine import Engine
from cqt.models import Fill, SignalEvent, SymbolInfo
from cqt.notify import Notifier


class FakeFuturesBroker:
    mode = "paper"

    def __init__(self) -> None:
        self.prices = {"BTCUSDT": 100.0}
        self.buy_calls = []
        self.sell_calls = []
        self.buy_qty_calls = []

    def price(self, symbol: str) -> float:
        return self.prices[symbol]

    def symbol_info(self, symbol: str) -> SymbolInfo:
        return SymbolInfo(symbol, step_size=0.001, min_qty=0.001,
                          min_notional=5.0, quote="USDT", tradable=True)

    def _fill(self, symbol: str, side: str, qty: float, client_id: str) -> Fill:
        price = self.prices[symbol]
        quote = qty * price
        return Fill(symbol, side, price, qty, quote, quote * 0.0005,
                    ts=int(time.time()), simulated=True, order_id=client_id)

    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill:
        self.buy_calls.append((symbol, quote, client_id))
        return self._fill(symbol, "buy", quote / self.prices[symbol], client_id)

    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        self.sell_calls.append((symbol, qty, client_id))
        return self._fill(symbol, "sell", qty, client_id)

    def buy_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        self.buy_qty_calls.append((symbol, qty, client_id))
        return self._fill(symbol, "buy", qty, client_id)


class FakeMarket:
    def klines(self, symbol: str, interval: str, limit: int = 500) -> list[dict]:
        bars = []
        for i in range(100):
            p = 100.0 + i * 0.05
            bars.append({"t": i * 900, "o": p, "h": p + 1.0,
                         "l": p - 1.0, "c": p + 0.01, "v": 10.0})
        return bars


class FakeClient:
    def __init__(self) -> None:
        self.items: list[SignalEvent] = []

    def signals(self, limit: int = 100) -> list[SignalEvent]:
        return list(self.items)

    def targets(self) -> list[dict]:
        return [{"symbol": "BTCUSDT", "interval": "15m"}]


def signal(kind: str, side: str, sig_id: int) -> SignalEvent:
    now = int(time.time())
    return SignalEvent(id=sig_id, symbol="BTCUSDT", interval="15m", kind=kind,
                       side=side, price=100.0, bar_ts=now - 1800,
                       created_ts=now - 60, pushed=True, label=kind)


class FuturesEngineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.cfg.market_type = "futures"
        self.cfg.mode = "paper"
        self.cfg.initial_cash = 10000.0
        self.cfg.universe.symbols = ["BTCUSDT"]
        self.cfg.universe.intervals = ["15m"]
        self.cfg.signals.entry_kinds = ["seg_buy1", "seg_buy2", "seg_buy3"]
        self.cfg.signals.exit_kinds = ["seg_sell1", "seg_sell2", "seg_sell3"]
        self.cfg.signals.cancel_kinds = []
        self.cfg.signals.cooldown_seconds = 1800
        self.cfg.signals.max_entries_per_day = 10
        self.cfg.risk.risk_per_trade_pct = 1.0
        self.cfg.risk.max_position_pct = 50.0
        self.cfg.risk.max_gross_exposure_pct = 80.0
        self.cfg.risk.max_positions = 3
        self.cfg.risk.daily_loss_limit_pct = 20.0
        self.cfg.risk.take_profit_rr = 2.0
        self.cfg.risk.trailing = "none"
        self.cfg.futures.leverage = 3
        self.cfg.chanlun.skip_history_on_start = False
        self.cfg.chanlun.signal_max_age_seconds = 900
        self.cfg.notify.enabled = False
        self.cfg.snapshots.enabled = False
        self.cfg.tentative.enabled = False
        import tempfile
        from pathlib import Path
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg.root = Path(self.tmp.name)
        self.broker = FakeFuturesBroker()
        self.client = FakeClient()
        self.engine = Engine(self.cfg, self.broker, market=FakeMarket(),
                             client=self.client, notifier=Notifier(self.cfg))
        self.engine.load_or_init()

    def test_long_open(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.side, "long")
        self.assertEqual(pos.leverage, 3)
        self.assertLess(pos.stop, pos.entry_price)
        self.assertGreater(pos.take_profit, pos.entry_price)
        self.assertGreater(pos.margin, 0)
        self.assertLess(self.engine.state.cash, 10000.0)
        self.assertEqual(len(self.broker.buy_calls), 1)

    def test_short_open_and_close(self) -> None:
        self.client.items = [signal("seg_sell1", "sell", 2)]
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.side, "short")
        self.assertGreater(pos.stop, pos.entry_price)
        self.assertLess(pos.take_profit, pos.entry_price)
        self.assertEqual(len(self.broker.sell_calls), 1)
        # 向上突破止损 → 买回平空
        self.broker.prices["BTCUSDT"] = 120.0
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        trade = self.engine.state.trades[0]
        self.assertEqual(trade.side, "short")
        self.assertLess(trade.pnl, 0)
        self.assertEqual(len(self.broker.buy_qty_calls), 1)

    def test_opposite_signal_reduces_without_flip(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        before_qty = self.engine.state.positions["BTCUSDT"].qty
        self.client.items = [signal("seg_sell1", "sell", 2)]
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.side, "long")
        self.assertAlmostEqual(pos.qty, before_qty * 0.5, places=8)
        self.assertEqual(self.engine.state.trades[-1].reason, "signal_reduce")
        self.assertTrue(self.engine.state.trades[-1].partial)
        self.assertEqual(len(self.engine.state.trades), 1)

    def test_flip_when_enabled(self) -> None:
        self.engine.cfg.risk.allow_flip = True
        self.engine.cfg.risk.opposite_reduce_max_pct = 1.0
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        self.client.items = [signal("seg_sell2", "sell", 2)]
        self.engine.run_once()
        self.assertEqual(self.engine.state.trades[-1].reason, "flip")
        self.assertEqual(self.engine.state.positions["BTCUSDT"].side, "short")
        self.assertEqual(len(self.engine.state.trades), 1)
        self.assertGreater(self.engine.state.cash, 0)

    def test_pen_signal_ignored(self) -> None:
        self.client.items = [signal("buy2", "buy", 3)]
        self.engine.run_once()
        self.assertEqual(self.engine.state.positions, {})


if __name__ == "__main__":
    unittest.main()


class VoidExitTest(FuturesEngineTest):
    """已开仓后点位被作废 → 应该立即离场（config.tentative.exit_on_void）。"""

    def test_void_closes_open_position(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        self.assertEqual(self.engine.state.positions["BTCUSDT"].side, "long")

        pos = self.engine.state.positions["BTCUSDT"]

        class FakeWatcher:
            def __init__(self):
                self.voids = []
                self.pending = {}

            def poll(self, now, universe, kinds, exit_kinds=None):
                self.voids = [{
                    "type": "void", "kind": "seg_buy1", "symbol": "BTCUSDT",
                    "interval": "15m", "price": pos.entry_price,
                    "title": "⚠️【段系统·段一买·已作废】",
                }]
                return []

        self.engine.cfg.tentative.exit_on_void = True
        self.engine._tentative = FakeWatcher()
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "void")


class NoTimeoutTest(unittest.TestCase):
    def test_max_hold_zero_means_no_timeout(self) -> None:
        from cqt.config import Config
        from cqt.models import Position
        from cqt.risk import exit_reason
        cfg = Config()
        cfg.risk.max_hold_hours = {}
        pos = Position(symbol="X", qty=1, entry_price=100, entry_ts=0,
                       interval="15m", kind="seg_buy1", signal_id=1,
                       stop=90, take_profit=130, max_hold_seconds=0,
                       side="long")
        # 一年后也不该因为超时离场
        self.assertIsNone(exit_reason(pos, 100.5, 365 * 86400))
        # 止损/止盈照常
        self.assertEqual(exit_reason(pos, 89.0, 60), "stop")
        self.assertEqual(exit_reason(pos, 131.0, 60), "take_profit")


class ManualCloseTest(FuturesEngineTest):
    def test_manual_close_file(self) -> None:
        import json
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        self.assertIn("BTCUSDT", self.engine.state.positions)
        cmd = self.cfg.state_path.parent / "manual.json"
        cmd.write_text(json.dumps({"symbols": ["BTCUSDT"], "reason": "void"}),
                       encoding="utf-8")
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "void")
        self.assertFalse(cmd.exists())


class ManualAdjustTest(FuturesEngineTest):
    def _adjust(self, payload: dict) -> None:
        import json
        path = self.engine.state_path.parent / "adjust.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        self.engine.run_once()
        self.assertFalse(path.exists())

    def test_adjust_long_stop_and_tp(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self._adjust({"symbol": "BTCUSDT", "stop": 95.0, "take_profit": 120.0})
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos.stop, 95.0)
        self.assertAlmostEqual(pos.take_profit, 120.0)
        self.assertEqual(pos.meta["manual_adjustments"][-1]["stop"], 95.0)

    def test_adjust_long_rejects_stop_above_price(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        old = self.engine.state.positions["BTCUSDT"].stop
        self._adjust({"symbol": "BTCUSDT", "stop": 105.0})
        self.assertAlmostEqual(self.engine.state.positions["BTCUSDT"].stop, old)

    def test_adjust_short(self) -> None:
        self.client.items = [signal("seg_sell1", "sell", 2)]
        self.engine.run_once()
        self._adjust({"symbol": "BTCUSDT", "stop": 105.0, "take_profit": 90.0})
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos.stop, 105.0)
        self.assertAlmostEqual(pos.take_profit, 90.0)

    def test_adjust_requires_position(self) -> None:
        self._adjust({"symbol": "ETHUSDT", "stop": 90.0})


class TentativeFlipTest(FuturesEngineTest):
    """显式开启反手时，暂定卖点必须先平多，不能覆盖旧仓保证金。"""

    def test_tentative_sell_flips_long_without_losing_margin(self) -> None:
        from cqt.tentative import Candidate
        self.engine.cfg.risk.allow_flip = True
        self.engine.cfg.risk.opposite_reduce_max_pct = 1.0
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        long_pos = self.engine.state.positions["BTCUSDT"]
        cash_after_long = self.engine.state.cash
        self.assertEqual(long_pos.side, "long")

        now = int(time.time())
        cand = Candidate(key="k2", symbol="BTCUSDT", interval="15m",
                         kind="seg_sell2", price=100.0,
                         signal_bar_ts=now - 1800, confirm_at=now - 1,
                         deadline=now + 3600, created_ts=now - 60,
                         side="sell")

        class FakeWatcher:
            pending = {}
            voids = []

            def poll(self, now, universe, entry_kinds, exit_kinds=None):
                return [cand]

        self.cfg.tentative.require_monitor_fx = False
        self.cfg.tentative.exit_on_void = False
        self.engine._tentative = FakeWatcher()
        self.engine.run_once()
        self.assertEqual(len(self.engine.state.trades), 1)
        self.assertEqual(self.engine.state.trades[0].symbol, "BTCUSDT")
        self.assertEqual(self.engine.state.trades[0].reason, "flip")
        self.assertIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.positions["BTCUSDT"].side, "short")
        # 旧仓保证金必须回到现金，而不是被新仓覆盖吞掉
        self.assertGreater(self.engine.state.cash, 0)


class BackgroundSignalTest(FuturesEngineTest):
    def test_signal_background_returns_cache_without_blocking(self) -> None:
        import time
        class SlowClient:
            def __init__(self):
                self.calls = 0
            def signals(self, limit=100):
                self.calls += 1
                time.sleep(0.15)
                return [signal("seg_buy1", "buy", 99)]
        slow = SlowClient()
        self.engine.client = slow
        t0 = time.time()
        first = self.engine._poll_signals_background(int(time.time()))
        self.assertLess(time.time() - t0, 0.08)
        self.assertIsNone(first)  # 第一轮只提交，不阻塞
        deadline = time.time() + 2
        got = None
        while time.time() < deadline and got is None:
            got = self.engine._poll_signals_background(int(time.time()))
            time.sleep(0.01)
        self.assertIsNotNone(got)
        self.assertEqual(got[0].id, 99)
        self.assertGreaterEqual(slow.calls, 1)


class PriceFallbackTest(FuturesEngineTest):
    def test_price_failure_uses_last_price(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        self.broker.prices["BTCUSDT"] = 101.0
        self.engine._last_prices["BTCUSDT"] = 101.0
        def fail(sym):
            raise RuntimeError("network down")
        self.broker.price = fail
        prices = self.engine._mark_prices()
        self.assertEqual(prices["BTCUSDT"], 101.0)


class SameDirectionCapTest(unittest.TestCase):
    def test_blocks_fourth_same_direction(self) -> None:
        from cqt.config import Config
        from cqt.models import Position
        from cqt.risk import futures_can_open
        cfg = Config()
        cfg.market_type = "futures"
        cfg.risk.max_positions = 5
        cfg.risk.max_same_direction = 3
        cfg.risk.max_gross_exposure_pct = 100.0
        positions = {}
        for i, sym in enumerate(("AUSDT", "BUSDT", "CUSDT")):
            positions[sym] = Position(symbol=sym, qty=1, entry_price=100,
                                      entry_ts=0, interval="15m", kind="seg_buy1",
                                      signal_id=i, stop=90, take_profit=130,
                                      max_hold_seconds=0, side="long", leverage=3,
                                      margin=100)
        ok, why = futures_can_open(1000, "DUSDT", positions, 10000, 100, 0, {},
                                   cfg, False, False, side="long")
        self.assertFalse(ok)
        self.assertEqual(why, "max_same_direction")
        ok2, why2 = futures_can_open(1000, "DUSDT", positions, 10000, 100, 0, {},
                                     cfg, False, False, side="short")
        self.assertTrue(ok2, why2)


class FuturesIntradayWickTest(FuturesEngineTest):
    def test_short_upper_wick_hits_stop_and_lower_wick_hits_tp(self) -> None:
        from cqt.risk import exit_reason
        self.client.items = [signal("seg_sell1", "sell", 1)]
        self.engine.run_once()
        self.assertEqual(self.engine.state.positions["BTCUSDT"].side, "short")
        pos = self.engine.state.positions["BTCUSDT"]
        t_bar = int(pos.entry_ts) // 60 * 60 + 60

        state_box = {"bars": []}
        self.engine.market.intraday_range = lambda sym, interval="1m", limit=6: state_box["bars"]

        # 上影线打掉空单止损，现价仍在下方
        state_box["bars"] = [
            {"t": t_bar, "h": pos.stop + 1.0, "l": pos.entry_price, "o": pos.entry_price, "c": pos.entry_price}
        ]
        self.engine._prices["BTCUSDT"] = pos.entry_price
        self.engine._manage_positions(int(time.time()))
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "stop")

        # 重开一笔空单，下影线打到止盈
        self.engine.state.cooldowns.clear()
        s2 = signal("seg_sell1", "sell", 2)
        s2.bar_ts += 900
        self.client.items = [s2]
        self.broker.prices["BTCUSDT"] = pos.entry_price
        self.engine.run_once()
        pos2 = self.engine.state.positions["BTCUSDT"]
        t2 = int(pos2.entry_ts) // 60 * 60 + 60
        state_box["bars"] = [
            {"t": t2, "h": pos2.entry_price + 1.0, "l": pos2.take_profit - 0.5,
             "o": pos2.entry_price, "c": pos2.entry_price - 0.5}
        ]
        self.engine._prices["BTCUSDT"] = pos2.entry_price
        self.engine._wick_bars.clear()
        self.engine._manage_positions(int(time.time()))
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "take_profit")
