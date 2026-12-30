import tempfile
import unittest
from pathlib import Path

from cqt.market import Market, parse_kline


class TestMarketCache(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.market = Market(db_path=Path(self.tmp.name) / "qt.db", legacy_db=None)
        self.bars = [{"t": i * 900, "o": 100 + i, "h": 101 + i, "l": 99 + i,
                      "c": 100.5 + i, "v": 10} for i in range(10)]

    def test_parse_kline(self) -> None:
        row = [1794423420000, "74462.01", "74494.01", "74462.00", "74478.01",
               9.08, 1794423479999, "676359", 2830, "3.7", "279952", "0"]
        bar = parse_kline(row)
        assert bar is not None
        self.assertEqual(bar["t"], 1794423420)
        self.assertAlmostEqual(bar["c"], 74478.01)
        self.assertIsNone(parse_kline([1, "x"]))

    def test_cache_put_and_range(self) -> None:
        n = self.market.cache_put("BTCUSDT", "15m", self.bars)
        self.assertEqual(n, 10)
        rows = self.market.cache_range("BTCUSDT", "15m", 0, 900 * 9)
        self.assertEqual(len(rows), 10)
        self.assertEqual(rows[0]["t"], 0)
        self.assertEqual(rows[-1]["t"], 900 * 9)

    def test_cache_deduplicates(self) -> None:
        self.market.cache_put("BTCUSDT", "15m", self.bars)
        self.market.cache_put("BTCUSDT", "15m", self.bars)
        rows = self.market.cache_range("BTCUSDT", "15m", 0, 900 * 9)
        self.assertEqual(len(rows), 10)

    def test_cache_count(self) -> None:
        self.market.cache_put("BTCUSDT", "15m", self.bars)
        self.assertGreaterEqual(self.market.cache_count(), 10)


if __name__ == "__main__":
    unittest.main()


class TestIntradayRange(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.m = Market(db_path=Path(self.tmp.name) / "qt.db", legacy_db=None)

    def test_binance_klines_used_for_spot_symbol(self) -> None:
        self.m._spot_symbols = {"BTCUSDT"}
        self.m._spot_symbols_at = __import__("time").time()
        rows = [
            [1798088100000, "100", "101", "99", "100.5", "2", 0, 0, 1, 0, 0, "0"],
            [1798088160000, "100.5", "106", "99", "105", "2", 0, 0, 1, 0, 0, "0"],
        ]
        self.m._pool_get_json = lambda host, path, timeout=4.0: rows  # type: ignore
        bars = self.m.intraday_range("BTCUSDT")
        self.assertEqual(len(bars), 2)
        self.assertEqual(bars[-1]["h"], 106.0)

    def test_chartapi_live_bar_fallback(self) -> None:
        self.m._spot_symbols = {"KORUUSDT"}
        self.m._spot_symbols_at = __import__("time").time()
        # 模拟 Binance 与 OKX 都失败 → 回退 chartapi（bars + live）
        def boom(host, path, timeout=4.0):
            raise RuntimeError("network")
        self.m._pool_get_json = boom  # type: ignore
        self.m._chart_json = lambda path, params: {  # type: ignore
            "bars": [{"t": 1798088100, "o": 10, "h": 10.5, "l": 9.8, "c": 10.2}],
            "live": {"t": 1798088160, "o": 10.2, "h": 11.5, "l": 10.1, "c": 10.3},
        }
        bars = self.m.intraday_range("KORUUSDT")
        self.assertEqual(len(bars), 2)
        self.assertEqual(bars[-1]["h"], 11.5)
