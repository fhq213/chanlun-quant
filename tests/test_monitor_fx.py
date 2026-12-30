import time
import unittest

from cqt.config import Config
from cqt.chanlun import ChanlunClient
from cqt.tentative import Candidate
from cqt.engine import Engine
from cqt.engine import FX_RETRY_WINDOW_S
from cqt.models import SymbolInfo, Fill
from cqt.notify import Notifier
from tests.test_futures import FakeFuturesBroker, FakeMarket, FakeClient


class MonitorFxGateTest(unittest.TestCase):
    def setUp(self) -> None:
        import tempfile
        from pathlib import Path
        self.cfg = Config()
        self.cfg.market_type = "futures"
        self.cfg.mode = "paper"
        self.cfg.universe.symbols = ["BTCUSDT"]
        self.cfg.universe.intervals = ["15m"]
        self.cfg.tentative.enabled = False
        self.cfg.tentative.require_monitor_fx = True
        self.cfg.notify.enabled = False
        self.cfg.snapshots.enabled = False
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg.root = Path(self.tmp.name)
        self.client = FakeClient()
        self.client.structures = lambda symbol, interval: {"fx": []}
        self.engine = Engine(self.cfg, FakeFuturesBroker(), market=FakeMarket(),
                             client=self.client, notifier=Notifier(self.cfg))
        self.engine.load_or_init()

    def _cand(self, side="buy", bar=None, price=100.0):
        now = int(time.time())
        bar = bar or now - 3 * 900
        return Candidate(key="k", symbol="BTCUSDT", interval="15m",
                         kind="seg_buy1" if side == "buy" else "seg_sell1",
                         price=price, signal_bar_ts=bar, confirm_at=bar,
                         deadline=bar + 8 * 900, created_ts=now, side=side)

    def test_rejects_without_monitor_fx(self) -> None:
        ok, fx = self.engine._monitor_fx(self._cand())
        self.assertFalse(ok)
        self.assertIsNone(fx)

    def test_accepts_matching_bottom_fx(self) -> None:
        now = int(time.time())
        bar = now - 3 * 900
        self.client.structures = lambda s, i: {"fx": [
            {"type": "bot", "t": bar, "p": 100.0}]}
        ok, fx = self.engine._monitor_fx(self._cand(bar=bar))
        self.assertTrue(ok)
        self.assertEqual(fx["type"], "bot")

    def test_accepts_matching_top_fx_for_short(self) -> None:
        now = int(time.time())
        bar = now - 3 * 900
        self.client.structures = lambda s, i: {"fx": [
            {"type": "top", "t": bar, "p": 100.0}]}
        ok, fx = self.engine._monitor_fx(self._cand(side="sell", bar=bar))
        self.assertTrue(ok)
        self.assertEqual(fx["type"], "top")

    def test_rejects_fx_too_old_or_wrong_price(self) -> None:
        now = int(time.time())
        bar = now - 3 * 900
        self.client.structures = lambda s, i: {"fx": [
            {"type": "bot", "t": bar - 20 * 900, "p": 100.0},
            {"type": "bot", "t": bar, "p": 130.0}]}
        ok, _ = self.engine._monitor_fx(self._cand(bar=bar))
        self.assertFalse(ok)

    def test_retries_past_three_checks_until_window(self) -> None:
        now = int(time.time())
        cand = self._cand(bar=now - 900)
        cand.deadline = now + 3600

        class FakeTentative:
            def __init__(self) -> None:
                self.pending = {}
                self._dirty = False
                self.unparsed = []
                self.ignored = []
                self.rejected = []
                self.voids = []
                self.cand = cand

            def poll(self, *args, **kwargs):
                c, self.cand = self.cand, None
                if c is not None:
                    self.pending.pop(c.key, None)
                return [c] if c else []

            def _save(self, force=False) -> None:
                pass

        fake = FakeTentative()
        self.engine._tentative = fake
        self.engine._universe = ["BTCUSDT"]
        self.engine._monitor_fx = lambda c, force_refresh=False: (False, None)
        self.engine._journal_signal = lambda *a, **k: None
        self.engine._event = lambda *a, **k: None
        self.engine._fx_retry_started.clear()

        for offset in (0, 20, 40, 60):
            fake.cand = cand
            self.engine._poll_tentative(now + offset)
            self.assertIn(cand.key, fake.pending)
        self.assertEqual(cand.fx_retries, 4)

        fake.cand = cand
        self.engine._poll_tentative(now + int(FX_RETRY_WINDOW_S) + 1)
        self.assertNotIn(cand.key, fake.pending)


class StructuresClientTest(unittest.TestCase):
    def test_structures_refresh_param(self) -> None:
        client = ChanlunClient()
        calls = []
        client._get = lambda path, params=None: calls.append((path, params)) or {"fx": []}
        client.structures("BTCUSDT", "15m", refresh=True)
        self.assertEqual(calls[0], (
            "/api/structures",
            {"symbol": "BTCUSDT", "interval": "15m", "refresh": "true"},
        ))
        client.structures("BTCUSDT", "15m")
        self.assertEqual(calls[1], (
            "/api/structures",
            {"symbol": "BTCUSDT", "interval": "15m"},
        ))

    def test_candidate_fetch_forces_refresh_with_throttle(self) -> None:
        cfg = Config()
        cfg.market_type = "futures"
        cfg.mode = "paper"
        cfg.universe.symbols = ["BTCUSDT"]
        cfg.universe.intervals = ["1m"]
        cfg.tentative.enabled = False
        cfg.tentative.require_monitor_fx = True
        cfg.notify.enabled = False
        cfg.snapshots.enabled = False
        import tempfile
        from pathlib import Path
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cfg.root = Path(tmp.name)
        client = ChanlunClient()
        calls = []
        client._get = lambda path, params=None: calls.append(params) or {"fx": []}
        engine = Engine(cfg, FakeFuturesBroker(), market=FakeMarket(),
                        client=client, notifier=Notifier(cfg))
        engine.load_or_init()
        calls.clear()
        now = int(time.time())
        cand = Candidate(key="force", symbol="BTCUSDT", interval="1m",
                         kind="seg_buy1", price=100.0,
                         signal_bar_ts=now - 60, confirm_at=now,
                         deadline=now + 600, created_ts=now, side="buy")
        key = ("BTCUSDT", "1m")
        engine._monitor_fx(cand, force_refresh=True)
        fut = engine._structure_futures[key]
        fut.result(timeout=2)
        engine._monitor_fx(cand, force_refresh=True)  # consume result; no match -> pop
        self.assertEqual(calls[0].get("refresh"), "true")
        engine._monitor_fx(cand, force_refresh=True)  # schedule again within throttle
        fut = engine._structure_futures[key]
        fut.result(timeout=2)
        self.assertNotIn("refresh", calls[1])


if __name__ == "__main__":
    unittest.main()
