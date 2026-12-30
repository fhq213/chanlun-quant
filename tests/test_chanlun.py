import time
import unittest

from cqt.chanlun import (ChanlunError, label_for_kind, load_signals_from_db,
                         side_for_kind, signal_from_api_item)


class TestChanlunParsing(unittest.TestCase):
    def test_signal_from_api_item(self) -> None:
        item = {
            "id": 1314, "t": 1795700700, "t_str": "2026-11-26 13:45:00",
            "created_at": "2026-11-26 13:59:57", "symbol": "BABABUSDT",
            "interval": "15m", "kind": "zone_bot", "label": "片区底背离",
            "side": "buy", "price": 84.72, "ratio": 0.66, "level": "zone",
            "pushed": True, "source": "realtime", "message": "test",
        }
        sig = signal_from_api_item(item)
        self.assertEqual(sig.id, 1314)
        self.assertEqual(sig.symbol, "BABABUSDT")
        self.assertEqual(sig.side, "buy")
        self.assertEqual(sig.bar_ts, 1795700700)
        self.assertGreater(sig.created_ts, sig.bar_ts)
        self.assertAlmostEqual(sig.ratio, 0.66)
        self.assertEqual(sig.key, "BABABUSDT|15m|zone_bot|1795700700")

    def test_side_and_label_mapping(self) -> None:
        self.assertEqual(side_for_kind("zone_bot"), "buy")
        self.assertEqual(side_for_kind("seg_sell2"), "sell")
        self.assertEqual(side_for_kind("zone_cnl_top"), "info")
        self.assertEqual(side_for_kind("nope"), "info")
        self.assertEqual(label_for_kind("buy3"), "三买")
        self.assertEqual(label_for_kind("nope"), "nope")

    def test_load_signals_from_db(self) -> None:
        try:
            sigs = load_signals_from_db("/opt/chanlun/data/monitor.db")
        except ChanlunError as exc:
            self.skipTest(f"信号库不可用: {exc}")
        self.assertGreater(len(sigs), 0)
        # 按 bar_ts 升序
        ts = [s.bar_ts for s in sigs]
        self.assertEqual(ts, sorted(ts))
        self.assertTrue(all(s.side in ("buy", "sell", "info") for s in sigs))

    def test_missing_db_raises(self) -> None:
        with self.assertRaises(ChanlunError):
            load_signals_from_db("/nonexistent/db.sqlite")


if __name__ == "__main__":
    unittest.main()
