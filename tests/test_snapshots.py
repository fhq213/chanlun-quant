import json
import tempfile
import time
import unittest
from pathlib import Path

from cqt.config import Config
from cqt.models import Trade
from cqt.snapshots import HAS_PIL, TradeSnapshotter


def make_bars(n: int = 90, start: int | None = None) -> list[dict]:
    start = start or (int(time.time()) // 900 * 900 - n * 900)
    bars = []
    for i in range(n):
        o = 100.0 + i * 0.15 + (i % 5 - 2) * 0.1
        c = o + (i % 7 - 3) * 0.12
        bars.append({"t": start + i * 900, "o": o, "h": max(o, c) + 0.3,
                     "l": min(o, c) - 0.3, "c": c, "v": 1000.0 + i * 13})
    return bars


class FakeMarket:
    def __init__(self, bars: list[dict]) -> None:
        self.bars = bars

    def klines(self, symbol, interval, limit=500, end_ts=None):
        return list(self.bars)

    def cache_range(self, symbol, interval, start, end):
        return [b for b in self.bars if start <= b["t"] <= end]

    def kline_range(self, symbol, interval, start, end):
        return self.cache_range(symbol, interval, start, end)


class SnapshotTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        cfg = Config()
        cfg.root = self.root
        cfg.snapshots.dir = "reports/trades"
        cfg.risk.atr_stop_mult = 2.5
        cfg.risk.take_profit_rr = 3.0
        cfg.risk.trailing = "be"
        self.cfg = cfg
        self.bars = make_bars()
        self.snapshotter = TradeSnapshotter(cfg)
        self.snapshotter.market = FakeMarket(self.bars)

    def make_trade(self) -> Trade:
        entry_i, exit_i = 30, 55
        return Trade(
            symbol="TESTUSDT", qty=10.0,
            entry_price=self.bars[entry_i]["c"], exit_price=self.bars[exit_i]["c"],
            entry_ts=self.bars[entry_i]["t"] + 60, exit_ts=self.bars[exit_i]["t"] + 60,
            pnl=12.34, pnl_pct=1.23, fee=0.5, reason="take_profit",
            interval="15m", kind="zone_bot", entry_signal_id=11, exit_signal_id=12,
            hold_seconds=(exit_i - entry_i) * 900, r_multiple=1.2, mode="paper",
            stop=self.bars[entry_i]["c"] - 2.0,
            take_profit=self.bars[entry_i]["c"] + 6.0,
        )


@unittest.skipUnless(HAS_PIL, "Pillow 未安装")
class TestTradeSnapshot(SnapshotTestBase):
    def test_capture_creates_png_json_and_gallery(self) -> None:
        rel = self.snapshotter.capture(self.make_trade())
        self.assertIsNotNone(rel)
        assert rel is not None
        self.assertTrue(rel.startswith("trades/"))
        png = self.root / "reports" / rel
        self.assertTrue(png.exists())
        self.assertGreater(png.stat().st_size, 10_000)
        trade_id = png.stem
        meta = json.loads((png.parent / f"{trade_id}.json").read_text(encoding="utf-8"))
        self.assertEqual(meta["trade"]["symbol"], "TESTUSDT")
        self.assertEqual(len(meta["bars"]), 90)  # 数据只有 90 根，前后都未满 90
        self.assertFalse(meta["context"]["complete"])
        self.assertFalse(meta["trade"]["snapshot_complete"])
        self.assertIn("atr_stop_mult", meta["settings"])
        index = (png.parent / "index.html").read_text(encoding="utf-8")
        self.assertIn("TESTUSDT", index)
        self.assertIn("交易 K 线快照", index)

    def test_complete_context_90_before_and_after(self) -> None:
        bars = make_bars(240)
        self.snapshotter = TradeSnapshotter(self.cfg)
        self.snapshotter.market = FakeMarket(bars)
        trade = self.make_trade()
        trade.entry_ts = bars[120]["t"] + 60
        trade.entry_price = bars[120]["c"]
        trade.exit_ts = bars[140]["t"] + 60
        trade.exit_price = bars[140]["c"]
        rel = self.snapshotter.capture(trade)
        self.assertIsNotNone(rel)
        png = self.root / "reports" / str(rel)
        meta = json.loads((png.parent / f"{png.stem}.json").read_text(encoding="utf-8"))
        self.assertEqual(meta["context"]["pre_available"], 90)
        self.assertEqual(meta["context"]["post_available"], 90)
        self.assertTrue(meta["context"]["complete"])
        self.assertTrue(trade.snapshot_complete)

    def test_capture_without_bars_returns_none(self) -> None:
        self.snapshotter.market = FakeMarket([])
        self.assertIsNone(self.snapshotter.capture(self.make_trade()))

    def test_capture_twice_updates_gallery(self) -> None:
        first = self.make_trade()
        rel1 = self.snapshotter.capture(first)
        second = self.make_trade()
        second.symbol = "TEST2USDT"
        rel2 = self.snapshotter.capture(second)
        self.assertIsNotNone(rel1)
        self.assertIsNotNone(rel2)
        index = (self.root / "reports" / "trades" / "index.html").read_text(encoding="utf-8")
        self.assertIn("TESTUSDT", index)
        self.assertIn("TEST2USDT", index)
        self.assertIn("共 2 笔", index)

    def test_gallery_limit_keeps_all_trades_in_csv(self) -> None:
        self.cfg.snapshots.gallery_limit = 1
        first = self.make_trade()
        first.symbol = "OLDUSDT"
        first.exit_ts -= 3600
        second = self.make_trade()
        second.symbol = "NEWUSDT"
        self.assertIsNotNone(self.snapshotter.capture(first))
        self.assertIsNotNone(self.snapshotter.capture(second))
        folder = self.root / "reports" / "trades"
        index = (folder / "index.html").read_text(encoding="utf-8")
        self.assertIn("共 2 笔", index)
        self.assertIn("NEWUSDT", index)
        self.assertNotIn("OLDUSDT", index)
        rows = (folder / "trades.csv").read_text(encoding="utf-8-sig").splitlines()
        self.assertEqual(len(rows), 3)  # 表头 + 2 笔
        self.assertIn("NEWUSDT", rows[1])
        self.assertIn("OLDUSDT", rows[2])


if __name__ == "__main__":
    unittest.main()
