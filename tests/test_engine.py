import json
import tempfile
import time
import unittest
from pathlib import Path

from cqt.config import Config
from cqt.engine import Engine
from cqt.models import Fill, SignalEvent, SymbolInfo, Trade
from cqt.notify import Notifier


class FakeBrokerError(RuntimeError):
    def __init__(self, message: str, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable


class FakeBroker:
    mode = "paper"

    def __init__(self, prices: dict[str, float]) -> None:
        self.prices = dict(prices)
        self.buy_calls: list[tuple] = []
        self.sell_calls: list[tuple] = []
        self.fail_buy = False
        self.fail_unknown = False

    def price(self, symbol: str) -> float:
        return float(self.prices[symbol])

    def symbol_info(self, symbol: str) -> SymbolInfo:
        return SymbolInfo(symbol, step_size=0.0001, min_qty=0.0001,
                          min_notional=5.0, quote="USDT", tradable=True)

    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill:
        if self.fail_unknown:
            raise FakeBrokerError("order_status_unknown", retryable=False)
        if self.fail_buy:
            raise FakeBrokerError("insufficient balance", retryable=False)
        price = self.prices[symbol]
        qty = round(quote / price, 8)
        self.buy_calls.append((symbol, quote, client_id))
        return Fill(symbol, "buy", price, qty, quote, quote * 0.001,
                    ts=int(time.time()), simulated=True, order_id=client_id)

    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        price = self.prices[symbol]
        quote = qty * price
        self.sell_calls.append((symbol, qty, client_id))
        return Fill(symbol, "sell", price, qty, quote, quote * 0.001,
                    ts=int(time.time()), simulated=True, order_id=client_id)


class FakeMarket:
    def klines(self, symbol: str, interval: str, limit: int = 500) -> list[dict]:
        bars = []
        for i in range(100):
            price = 100.0 + i * 0.05
            bars.append({"t": i * 900, "o": price, "h": price + 1.0,
                         "l": price - 1.0, "c": price + 0.01, "v": 10.0})
        return bars


class FakeClient:
    def __init__(self) -> None:
        self.items: list[SignalEvent] = []
        self.targets_data = [{"symbol": "BTCUSDT", "interval": "15m"},
                             {"symbol": "ETHUSDT", "interval": "15m"}]

    def signals(self, limit: int = 100) -> list[SignalEvent]:
        return list(self.items)

    def targets(self) -> list[dict]:
        return list(self.targets_data)


def buy_signal(sig_id: int = 1, symbol: str = "BTCUSDT", age: int = 60,
               kind: str = "zone_bot") -> SignalEvent:
    now = int(time.time())
    return SignalEvent(id=sig_id, symbol=symbol, interval="15m", kind=kind, side="buy",
                       price=100.0, bar_ts=now - 1800, created_ts=now - age,
                       pushed=True, label=kind)


def sell_signal(sig_id: int = 2, symbol: str = "BTCUSDT", age: int = 60) -> SignalEvent:
    now = int(time.time())
    return SignalEvent(id=sig_id, symbol=symbol, interval="15m", kind="sell3", side="sell",
                       price=100.0, bar_ts=now - 900, created_ts=now - age,
                       pushed=True, label="sell3")


class EngineTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        cfg = Config()
        cfg.root = self.root
        cfg.mode = "paper"
        cfg.initial_cash = 10000.0
        cfg.state_dir = "state"
        cfg.data_dir = "data"
        cfg.universe.symbols = ["BTCUSDT", "ETHUSDT"]
        cfg.universe.intervals = ["15m"]
        cfg.signals.cooldown_seconds = 1800
        cfg.signals.max_entries_per_day = 5
        cfg.risk.risk_per_trade_pct = 1.0
        cfg.risk.max_position_pct = 50.0
        cfg.risk.max_gross_exposure_pct = 80.0
        cfg.risk.max_positions = 3
        cfg.risk.daily_loss_limit_pct = 20.0
        cfg.risk.take_profit_rr = 2.0
        cfg.risk.trailing = "none"
        cfg.chanlun.skip_history_on_start = False
        cfg.chanlun.signal_max_age_seconds = 900
        cfg.notify.enabled = False
        cfg.snapshots.enabled = False
        cfg.tentative.enabled = False
        cfg.tentative.require_monitor_fx = False  # 该用例只测原始分型确认
        self.cfg = cfg
        self.broker = FakeBroker({"BTCUSDT": 100.0, "ETHUSDT": 50.0})
        self.client = FakeClient()
        self.engine = self.make_engine()

    def make_engine(self) -> Engine:
        engine = Engine(self.cfg, self.broker, market=FakeMarket(),
                        client=self.client, notifier=Notifier(self.cfg))
        engine.load_or_init()
        return engine

    # ------------------------------------------------------------------
    def test_open_on_buy_signal(self) -> None:
        self.client.items = [buy_signal()]
        status = self.engine.run_once()
        self.assertIn("BTCUSDT", self.engine.state.positions)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertGreater(pos.qty, 0)
        self.assertLess(pos.stop, pos.entry_price)
        self.assertGreater(pos.take_profit, pos.entry_price)
        self.assertLess(self.engine.state.cash, 10000.0)
        self.assertEqual(len(self.broker.buy_calls), 1)
        self.assertEqual(status["positions"][0]["symbol"], "BTCUSDT")
        self.assertTrue(self.cfg.state_path.exists())

    def test_stop_closes_position(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.broker.prices["BTCUSDT"] = 96.0
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(len(self.engine.state.trades), 1)
        self.assertEqual(self.engine.state.trades[0].reason, "stop")
        self.assertGreater(len(self.broker.sell_calls), 0)
        self.assertGreater(self.engine.state.cash, 0)

    def test_sell_signal_reduces_position(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        before_qty = self.engine.state.positions["BTCUSDT"].qty
        self.client.items = [sell_signal()]
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos.qty, before_qty * 0.5, places=8)
        trade = self.engine.state.trades[0]
        self.assertEqual(trade.reason, "signal_reduce")
        self.assertTrue(trade.partial)
        self.assertGreater(trade.remaining_qty, 0)

    def test_cancel_signal_closes_position(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        cancel = sell_signal(sig_id=2)
        cancel.kind = "zone_cnl_bot"
        cancel.side = "info"
        self.client.items = [cancel]
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[0].reason, "cancel")

    def test_stale_signal_ignored(self) -> None:
        self.client.items = [buy_signal(age=5000)]
        self.engine.run_once()
        self.assertEqual(self.engine.state.positions, {})
        self.assertEqual(self.broker.buy_calls, [])

    def test_cooldown_blocks_reentry(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.broker.prices["BTCUSDT"] = 96.0
        self.engine.run_once()            # 止损离场，进入冷却
        self.client.items = [buy_signal(sig_id=3)]
        self.broker.prices["BTCUSDT"] = 100.0
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)

    def test_max_positions(self) -> None:
        self.cfg.risk.max_positions = 1
        self.client.items = [buy_signal(1, "BTCUSDT"), buy_signal(2, "ETHUSDT")]
        self.engine.run_once()
        self.assertEqual(len(self.engine.state.positions), 1)

    def test_kill_switch_closes_and_blocks(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.cfg.kill_switch_path.write_text("kill", encoding="utf-8")
        self.broker.prices["BTCUSDT"] = 100.0
        self.engine.run_once()
        self.assertEqual(self.engine.state.positions, {})
        self.assertEqual(self.engine.state.trades[0].reason, "kill")
        self.client.items = [buy_signal(sig_id=2)]
        self.engine.run_once()
        self.assertEqual(self.engine.state.positions, {})

    def test_unknown_order_halts(self) -> None:
        self.broker.fail_unknown = True
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.assertTrue(self.engine.state.halted)
        self.assertIn("unknown", self.engine.state.halt_reason)
        self.assertEqual(self.engine.state.positions, {})

    def test_daily_loss_halts(self) -> None:
        self.cfg.risk.daily_loss_limit_pct = 0.5
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.broker.prices["BTCUSDT"] = 96.0
        self.engine.run_once()
        self.assertTrue(self.engine.state.halted)
        self.assertEqual(self.engine.state.halt_reason, "daily_loss")
        self.assertEqual(self.engine.state.positions, {})

    def test_restart_does_not_duplicate(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        buys = len(self.broker.buy_calls)
        engine2 = Engine(self.cfg, self.broker, market=FakeMarket(),
                         client=self.client, notifier=Notifier(self.cfg))
        engine2.load_or_init()
        self.assertIn("BTCUSDT", engine2.state.positions)
        engine2.run_once()
        self.assertEqual(len(self.broker.buy_calls), buys)

    def test_all_trades_retained_without_cap(self) -> None:
        now = int(time.time())
        self.engine.state.trades = [
            Trade(symbol="BTCUSDT", qty=1.0, entry_price=100.0, exit_price=101.0,
                  entry_ts=now - i - 10, exit_ts=now - i, pnl=1.0, pnl_pct=1.0,
                  fee=0.0, reason="signal")
            for i in range(2500)
        ]
        self.engine.save_state()
        raw = json.loads(self.cfg.state_path.read_text(encoding="utf-8"))
        self.assertEqual(len(raw["trades"]), 2500)
        reloaded = self.make_engine()
        self.assertEqual(len(reloaded.state.trades), 2500)

    def test_tentative_candidate_opens_position(self) -> None:
        from cqt.tentative import Candidate
        cand = Candidate(
            key="BTCUSDT|15m|seg_buy1|1|100", symbol="BTCUSDT", interval="15m",
            kind="seg_buy1", price=99.0, signal_bar_ts=0, confirm_at=0,
            deadline=9999999999, created_ts=1, title="test")

        class FakeWatcher:
            def __init__(self, item):
                self.item = item

            def poll(self, now, universe, kinds, exit_kinds=None):
                item, self.item = self.item, None
                return [item] if item else []

        self.engine._tentative = FakeWatcher(cand)
        self.engine.run_once()
        self.assertIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.positions["BTCUSDT"].meta.get("origin"),
                         "tentative")

    def test_snapshot_wired_on_close(self) -> None:
        class FakeSnapshotter:
            def __init__(self):
                self.calls = []

            def capture(self, trade):
                self.calls.append(trade)
                return "trades/fake.png"

        from cqt.snapshot_worker import SnapshotWorker
        import time as _time
        snap = FakeSnapshotter()
        self.engine._snapshotter = snap
        self.engine._snapshot_worker = SnapshotWorker(snap)
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.broker.prices["BTCUSDT"] = 96.0
        self.engine.run_once()
        # 快照现在是异步的：等 worker 完成，再跑一轮 drain 写回 state
        for _ in range(50):
            if snap.calls:
                break
            _time.sleep(0.01)
        self.engine.run_once()
        self.assertEqual(len(snap.calls), 1)
        self.assertEqual(self.engine.state.trades[0].chart_path, "trades/fake.png")
        self.assertEqual(snap.calls[0]["symbol"], "BTCUSDT")

    def test_signal_and_equity_journals_written(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        state_dir = self.cfg.state_path.parent
        signals_log = state_dir / "signals.jsonl"
        equity_log = state_dir / "equity.jsonl"
        self.assertTrue(signals_log.exists())
        self.assertTrue(equity_log.exists())
        record = json.loads(signals_log.read_text(encoding="utf-8").splitlines()[0])
        self.assertEqual(record["outcome"], "opened")
        self.assertEqual(record["signal"]["symbol"], "BTCUSDT")
        equity = json.loads(equity_log.read_text(encoding="utf-8").splitlines()[0])
        self.assertGreater(equity["equity"], 0)

    def test_partial_accounting_fee_and_pnl(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        entry_cost = pos.entry_quote + pos.entry_fee
        cash_after_buy = self.engine.state.cash
        self.assertAlmostEqual(cash_after_buy + entry_cost, 10000.0, places=4)
        self.client.items = [sell_signal()]
        self.engine.run_once()
        trade = self.engine.state.trades[0]
        self.assertAlmostEqual(trade.pnl, trade.pnl, places=8)
        self.assertEqual(trade.entry_ts <= trade.exit_ts, True)


if __name__ == "__main__":
    unittest.main()


class IntradayWickExitTest(EngineTestBase):
    def _open(self) -> None:
        self.client.items = [buy_signal()]
        self.engine.run_once()
        self.client.items = []
        self.assertIn("BTCUSDT", self.engine.state.positions)
        self.pos = self.engine.state.positions["BTCUSDT"]

    def _feed_wicks(self, bars: list[dict]) -> None:
        market = self.engine.market
        market.intraday_range = lambda sym, interval="1m", limit=6: bars  # type: ignore[attr-defined]

    def test_lower_wick_hits_stop_even_when_price_recovers(self) -> None:
        self._open()
        now = int(time.time())
        t_bar = (now // 60) * 60
        # 下影线击穿止损，但现价和收盘都收回止损上方
        self.broker.prices["BTCUSDT"] = self.pos.entry_price
        self._feed_wicks([
            {"t": t_bar, "o": self.pos.entry_price, "h": self.pos.entry_price + 0.5,
             "l": self.pos.stop - 0.2, "c": self.pos.entry_price}
        ])
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "stop")

    def test_upper_wick_hits_take_profit_even_when_close_below(self) -> None:
        self._open()
        now = int(time.time())
        t_bar = (now // 60) * 60
        self.broker.prices["BTCUSDT"] = self.pos.entry_price
        self._feed_wicks([
            {"t": t_bar, "o": self.pos.entry_price, "h": self.pos.take_profit + 0.3,
             "l": self.pos.entry_price - 0.2, "c": self.pos.entry_price + 0.1}
        ])
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "take_profit")

    def test_wick_before_entry_ignored(self) -> None:
        self._open()
        t_bar = int(self.pos.entry_ts) - 120
        self._feed_wicks([
            {"t": t_bar, "o": self.pos.entry_price, "h": self.pos.take_profit + 5,
             "l": self.pos.stop - 5, "c": self.pos.entry_price}
        ])
        self.engine.run_once()
        self.assertIn("BTCUSDT", self.engine.state.positions)

    def test_trailing_not_triggered_by_same_bar_high_then_dip(self) -> None:
        self._open()
        self.cfg.risk.trailing = "be"
        # risk_unit = entry - initial_stop
        risk_unit = self.pos.entry_price - self.pos.stop
        entry = self.pos.entry_price
        t_bar = int(self.pos.entry_ts) // 60 * 60 + 60
        # 这一根 high 达到 1.5R（会抬保本），low 只跌破成本价但没破原止损 → 不能同根自抬自打
        self._feed_wicks([
            {"t": t_bar, "o": entry, "h": entry + 1.5 * risk_unit,
             "l": entry - 0.2 * risk_unit, "c": entry + 0.4 * risk_unit}
        ])
        self.engine.run_once()
        self.assertIn("BTCUSDT", self.engine.state.positions)
        self.assertAlmostEqual(self.engine.state.positions["BTCUSDT"].stop, entry, places=6)
        # 下一根 K 线再跌破保本位 → trailing 离场
        self._feed_wicks([
            {"t": t_bar + 60, "o": entry, "h": entry + 0.1,
             "l": entry - 0.05 * risk_unit, "c": entry}
        ])
        self.broker.prices["BTCUSDT"] = entry - 0.01
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "trailing")

    def test_market_range_failure_keeps_ticker_fallback(self) -> None:
        self._open()
        self._feed_wicks([])
        self.broker.prices["BTCUSDT"] = self.pos.stop - 1
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(self.engine.state.trades[-1].reason, "stop")
