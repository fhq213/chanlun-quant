import time
import unittest

from cqt.tentative import Candidate, parse_payload, side_of_kind


def payload(title, body):
    return {"title": title, "body": body}


SELL_BODY = """🔴【段系统·段一卖·暂定预警】

BTCUSDT 触发段卖点（线段级别），当前价格 62000
📊 交易对: BTCUSDT
⏱ 周期: 15m
🎯 信号价: 62500.0
📍 信号K线: 2026-12-08 10:00:00（北京时间）
🕐 触发时间: 2026-12-08 10:15:00（北京时间）"""

BUY_BODY = """🔵【段系统·段一买·暂定预警】

ETHUSDT 触发段买点（线段级别），当前价格 3000
📊 交易对: ETHUSDT
⏱ 周期: 15m
🎯 信号价: 2980.0
📍 信号K线: 2026-12-08 10:00:00（北京时间）"""


class ParseSellTest(unittest.TestCase):
    def test_sell_kind_and_side(self):
        p = parse_payload(payload("🔴【段系统·段一卖·暂定预警】", SELL_BODY))
        self.assertEqual(p["type"], "tentative")
        self.assertEqual(p["kind"], "seg_sell1")
        self.assertEqual(p["side"], "sell")
        self.assertEqual(p["symbol"], "BTCUSDT")
        self.assertAlmostEqual(p["price"], 62500.0)

    def test_buy_kind_and_side(self):
        p = parse_payload(payload("🔵【段系统·段一买·暂定预警】", BUY_BODY))
        self.assertEqual(p["kind"], "seg_buy1")
        self.assertEqual(p["side"], "buy")

    def test_sell_void(self):
        p = parse_payload(payload(
            "⚠️【段系统·段一卖·已作废】",
            "BTCUSDT 此前标注的「段一卖」所锚定的价位已被价格越过\n"
            "📊 交易对: BTCUSDT\n⏱ 周期: 15m\n🎯 原信号价: 62500.0"))
        self.assertEqual(p["type"], "void")
        self.assertEqual(p["kind"], "seg_sell1")

    def test_side_of_kind(self):
        self.assertEqual(side_of_kind("seg_sell3"), "sell")
        self.assertEqual(side_of_kind("sell2"), "sell")
        self.assertEqual(side_of_kind("seg_buy2"), "buy")
        self.assertEqual(side_of_kind(""), "buy")

    def test_candidate_default_side_buy(self):
        c = Candidate(key="k", symbol="X", interval="15m", kind="seg_buy1",
                      price=1.0, signal_bar_ts=0, confirm_at=0, deadline=0,
                      created_ts=0)
        self.assertEqual(c.side, "buy")


class FractalDirectionTest(unittest.TestCase):
    def _watcher(self):
        import tempfile
        from pathlib import Path
        from cqt.config import Config
        from cqt.tentative import TentativeWatcher

        root = Path(tempfile.mkdtemp())
        cfg = Config()
        cfg.root = root
        cfg.state_dir = "state"
        cfg.notify.queue_dir = str(root / "notify")

        class M:
            def klines(self, *a, **k):
                return []
        return TentativeWatcher(cfg, M())

    def _bars(self, base, kind="bottom"):
        now = int(time.time()) // 900 * 900
        out = []
        for i in range(6):
            t = now - (5 - i) * 900
            if kind == "bottom":
                lo = 99.0 if i == 3 else 100.5
                hi = 101.0
            else:
                hi = 101.0 if i == 3 else 100.5
                lo = 99.5
            out.append({"t": t, "o": 100, "h": hi, "l": lo, "c": 100, "v": 1})
        return out

    def test_buy_needs_bottom_fractal(self):
        w = self._watcher()
        bars = self._bars(0, "bottom")
        cand = Candidate(key="k", symbol="X", interval="15m", kind="seg_buy1",
                         price=99.0, signal_bar_ts=bars[0]["t"], confirm_at=0,
                         deadline=0, created_ts=0, side="buy")
        self.assertTrue(w._has_fractal(bars, cand))

    def test_sell_needs_top_fractal(self):
        w = self._watcher()
        bars = self._bars(0, "top")
        cand = Candidate(key="k", symbol="X", interval="15m", kind="seg_sell1",
                         price=101.0, signal_bar_ts=bars[0]["t"], confirm_at=0,
                         deadline=0, created_ts=0, side="sell")
        self.assertTrue(w._has_fractal(bars, cand))

    def test_sell_rejects_bottom_fractal(self):
        w = self._watcher()
        bars = self._bars(0, "bottom")
        cand = Candidate(key="k", symbol="X", interval="15m", kind="seg_sell1",
                         price=101.0, signal_bar_ts=bars[0]["t"], confirm_at=0,
                         deadline=0, created_ts=0, side="sell")
        self.assertFalse(w._has_fractal(bars, cand))


if __name__ == "__main__":
    unittest.main()
