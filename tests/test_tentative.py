import json
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cqt.config import Config
from cqt.tentative import Candidate, TentativeWatcher, parse_payload

CST = timezone(timedelta(hours=8))


def cst_text(ts: int) -> str:
    return datetime.fromtimestamp(ts, CST).strftime("%Y-%m-%d %H:%M:%S")


def notification(symbol: str, interval: str, kind_cn: str, price: float,
                 bar_ts: int, *, title_prefix: str = "🔵【段系统·",
                 suffix: str = "·暂定预警】") -> dict:
    return {
        "title": f"{title_prefix}{kind_cn}{suffix}",
        "body": (f"{symbol} 触发段买点\n"
                 f"📊 交易对: {symbol}\n"
                 f"⏱ 周期: {interval}\n"
                 f"🎯 信号价: {price:.4f}\n"
                 f"📍 信号K线: {cst_text(bar_ts)}（北京时间）\n"
                 f"⚠️ 未确认·可能重绘"),
    }


class FakeMarket:
    def __init__(self, bars: list[dict]) -> None:
        self.bars = bars

    def klines(self, symbol, interval, limit=240, end_ts=None):
        return list(self.bars)


class TentativeTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        cfg = Config()
        cfg.root = self.root
        cfg.state_dir = "state"
        cfg.notify.queue_dir = str(self.root / "bridge" / "notify")
        cfg.universe.intervals = ["15m"]
        cfg.tentative.enabled = True
        cfg.tentative.confirm_bars = 2
        cfg.tentative.min_break_pct = 0.1
        cfg.tentative.break_tol_pct = 0.0
        cfg.tentative.require_monitor_fx = False  # 本文件只测原始分型/价格确认
        self.cfg = cfg
        self.queue = Path(cfg.notify.queue_dir)
        self.sent = self.queue.parent / "sent"
        self.queue.mkdir(parents=True)
        self.sent.mkdir(parents=True)
        self.bars: list[dict] = []
        self.market = FakeMarket(self.bars)
        # 先建 watcher：基线把现有文件标记为已读
        self.watcher = TentativeWatcher(cfg, self.market)

    def write(self, payload: dict, name: str) -> None:
        (self.sent / name).write_text(json.dumps(payload, ensure_ascii=False),
                                      encoding="utf-8")
        # 确保 mtime 稳定
        ts = time.time()
        import os
        os.utime(self.sent / name, (ts, ts))

    def make_bars(self, signal_bar: int, price: float = 100.0,
                  broken: bool = False) -> list[dict]:
        # 信号 K 线做成底分型：低点低于左邻，也低于右邻
        return [
            {"t": signal_bar - 900, "o": 100, "h": 100.8, "l": 100.1, "c": 100, "v": 1},
            {"t": signal_bar, "o": 100.2, "h": 100.9, "l": 100.02, "c": 100.4, "v": 1},
            {"t": signal_bar + 900, "o": 100.4, "h": 101.2,
             "l": (99.5 if broken else 100.3), "c": 101.0, "v": 1},
            {"t": signal_bar + 1800, "o": 101.0, "h": 102.0,
             "l": (99.4 if broken else 101.0), "c": 101.8, "v": 1},
        ]


class TestParser(unittest.TestCase):
    def test_parse_tentative_buy(self) -> None:
        bar_ts = 1796200000
        parsed = parse_payload(notification("TESTUSDT", "15m", "段一买", 100.0, bar_ts))
        assert parsed is not None
        self.assertEqual(parsed["type"], "tentative")
        self.assertEqual(parsed["kind"], "seg_buy1")
        self.assertEqual(parsed["symbol"], "TESTUSDT")
        self.assertEqual(parsed["interval"], "15m")
        self.assertAlmostEqual(parsed["price"], 100.0)
        self.assertEqual(parsed["signal_bar_ts"], bar_ts)

    def test_pen_buy_without_signal_bar_uses_trigger_time(self) -> None:
        payload = {
            "title": "🟣【笔系统·三买·暂定预警】",
            "body": ("NEARUSDT 触发第三类买点\n"
                     "📊 交易对: NEARUSDT\n"
                     "⏱ 周期: 15m\n"
                     "🎯 信号价: 3.1850\n"
                     "🕐 触发时间: 2026-12-02 00:29:59（北京时间）"),
        }
        parsed = parse_payload(payload, file_ts=1796142599)
        assert parsed is not None
        self.assertEqual(parsed["kind"], "buy3")
        self.assertTrue(parsed["bar_estimated"])
        # 00:29:59 触发 → 信号 K 线按 00:15 开盘估算
        self.assertEqual(parsed["signal_bar_ts"], 1796141700)

    def test_sell_title_with_buy_word_in_body_is_not_buy(self) -> None:
        payload = {
            "title": "🔴【段系统·段一卖·暂定预警】",
            "body": ("KORUUSDT 触发段卖点 ... 笔级三买 ... "
                     "📊 交易对: KORUUSDT ⏱ 周期: 15m 🎯 信号价: 8.1"),
        }
        self.assertIsNone(parse_payload(payload))

    def test_void_parse(self) -> None:
        payload = {
            "title": "⚠️【段系统·段一买·已作废】",
            "body": ("LINKUSDT 此前标注的段一买已作废\n"
                     "📊 交易对: LINKUSDT\n⏱ 周期: 15m\n🎯 原信号价: 8.8600"),
        }
        parsed = parse_payload(payload)
        assert parsed is not None
        self.assertEqual(parsed["type"], "void")
        self.assertEqual(parsed["kind"], "seg_buy1")
        self.assertEqual(parsed["symbol"], "LINKUSDT")

    def test_other_titles_ignored(self) -> None:
        self.assertIsNone(parse_payload({"title": "KORUUSDT 一买预警", "body": ""}))
        self.assertIsNone(parse_payload({"title": "【段系统·段一买·已确认】", "body": ""}))


class TestWatcher(TentativeTestBase):
    def test_confirm_success(self) -> None:
        signal_bar = int(time.time()) // 900 * 900 - 3 * 900
        self.bars = self.make_bars(signal_bar)
        self.market.bars = self.bars
        self.write(notification("TESTUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        now = signal_bar + 3 * 900
        confirmed = self.watcher.poll(now, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(len(confirmed), 1)
        self.assertEqual(confirmed[0].symbol, "TESTUSDT")
        self.assertEqual(confirmed[0].kind, "seg_buy1")
        self.assertEqual(self.watcher.pending, {})

    def test_zero_confirm_bars_enters_at_signal_bar_close(self) -> None:
        """confirm_bars=0：触发K线一收盘就确认，不等后续K线。"""
        self.cfg.tentative.confirm_bars = 0
        signal_bar = int(time.time()) // 900 * 900 - 3 * 900
        self.bars = self.make_bars(signal_bar, broken=True)
        self.market.bars = self.bars
        self.write(notification("TESTUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        # 触发K线尚未收盘：不能提前入场
        self.assertEqual(
            self.watcher.poll(signal_bar + 450, {"TESTUSDT"}, {"seg_buy1"}), [])
        self.assertEqual(len(self.watcher.pending), 1)
        # 触发K线收盘即确认（即使之后的K线已跌破信号价）
        confirmed = self.watcher.poll(signal_bar + 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(len(confirmed), 1)
        self.assertEqual(confirmed[0].symbol, "TESTUSDT")
        self.assertEqual(self.watcher.pending, {})

    def test_zero_confirm_bars_late_alert_ignores_post_trigger_checks(self) -> None:
        """confirm_bars=0：预警晚到时不补等2根，也不再用不破价/0.1%筛。"""
        self.cfg.tentative.confirm_bars = 0
        signal_bar = int(time.time()) // 900 * 900 - 3 * 900
        self.bars = self.make_bars(signal_bar, broken=True)
        self.market.bars = self.bars
        self.write(notification("TESTUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        confirmed = self.watcher.poll(signal_bar + 3 * 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(len(confirmed), 1)
        self.assertEqual(self.watcher.pending, {})

    def test_break_below_signal_price_rejected(self) -> None:
        signal_bar = int(time.time()) // 900 * 900 - 3 * 900
        self.bars = self.make_bars(signal_bar, broken=True)
        self.market.bars = self.bars
        self.write(notification("TESTUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        now = signal_bar + 3 * 900
        self.assertEqual(self.watcher.poll(now, {"TESTUSDT"}, {"seg_buy1"}), [])
        self.assertEqual(self.watcher.pending, {})

    def test_direction_conflict_skipped(self) -> None:
        signal_bar = int(time.time()) // 900 * 900 - 2 * 900
        payload = notification("TESTUSDT", "15m", "段三买", 100.0, signal_bar)
        payload["title"] = "🟣【段系统·⚠方向冲突·段三买·暂定预警】"
        self.write(payload, "n1.json")
        self.watcher.poll(signal_bar + 3 * 900, {"TESTUSDT"}, {"seg_buy3"})
        self.assertEqual(self.watcher.pending, {})

    def test_void_removes_pending(self) -> None:
        signal_bar = int(time.time()) // 900 * 900 - 2 * 900
        self.bars = self.make_bars(signal_bar)
        self.market.bars = self.bars
        self.write(notification("TESTUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        self.watcher.poll(signal_bar + 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(len(self.watcher.pending), 1)
        void = {
            "title": "⛔【段系统·段一买·暂定 已撤销】",
            "body": ("TESTUSDT 此前标注的段一买（暂定）被否证\n"
                     "📊 交易对: TESTUSDT\n⏱ 周期: 15m\n🎯 原信号价: 100.0"),
        }
        self.write(void, "n2.json")
        self.watcher.poll(signal_bar + 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(self.watcher.pending, {})

    def test_stale_fractal_is_not_used(self) -> None:
        # 信号价的分型发生在很久以前：不能拿来当本次入场依据
        signal_bar = int(time.time()) // 900 * 900 - 20 * 900
        self.bars = []
        for i in range(24):
            price = 100.0
            low = 99.0 if i == 2 else 100.0
            self.bars.append({"t": signal_bar - 2 * 900 + i * 900, "o": price,
                              "h": price + 0.5, "l": low, "c": price + 0.2, "v": 1})
        self.market.bars = self.bars
        cand = Candidate(key="x", symbol="TESTUSDT", interval="15m",
                         kind="seg_buy1", price=100.0,
                         signal_bar_ts=signal_bar, confirm_at=signal_bar + 3 * 900,
                         deadline=signal_bar + 8 * 900, created_ts=signal_bar)
        self.assertFalse(self.watcher._has_bottom_fractal(self.bars, cand))

    def test_fractal_price_far_from_signal_price_rejected(self) -> None:
        signal_bar = int(time.time()) // 900 * 900 - 3 * 900
        self.bars = self.make_bars(signal_bar)
        self.market.bars = self.bars
        cand = Candidate(key="x", symbol="TESTUSDT", interval="15m",
                         kind="seg_buy1", price=99.0,
                         signal_bar_ts=signal_bar, confirm_at=signal_bar + 3 * 900,
                         deadline=signal_bar + 8 * 900, created_ts=signal_bar)
        self.assertFalse(self.watcher._has_bottom_fractal(self.bars, cand))

    def test_no_fractal_not_confirmed(self) -> None:
        signal_bar = int(time.time()) // 900 * 900 - 3 * 900
        self.bars = self.make_bars(signal_bar)
        # 信号低点不低左邻 → 不是底分型
        self.bars[1]["l"] = 100.2
        self.bars[0]["l"] = 100.1
        self.market.bars = self.bars
        self.write(notification("TESTUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        confirmed = self.watcher.poll(signal_bar + 3 * 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(confirmed, [])
        self.assertEqual(len(self.watcher.pending), 1)  # 还在等分型
        # 超过 max_age 后放弃
        self.watcher.poll(signal_bar + 9 * 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(self.watcher.pending, {})

    def test_unknown_kind_or_universe_ignored(self) -> None:
        signal_bar = int(time.time()) // 900 * 900
        self.write(notification("OTHERUSDT", "15m", "段一买", 100.0, signal_bar), "n1.json")
        self.write(notification("TESTUSDT", "5m", "段一买", 100.0, signal_bar), "n2.json")
        self.watcher.poll(signal_bar + 3 * 900, {"TESTUSDT"}, {"seg_buy1"})
        self.assertEqual(self.watcher.pending, {})


if __name__ == "__main__":
    unittest.main()


class DivergenceAlertTest(TentativeTestBase):
    def test_segment_divergence_uses_current_price(self) -> None:
        payload = {
            "title": "【段系统·段顶背驰（=段一卖）·暂定预警】🔔",
            "body": (
                "BTCUSDT 触发段顶背驰（=段一卖）·暂定（盘整背驰），当前价格 48662.4100\n"
                "📊 交易对: BTCUSDT\n⏱ 周期: 15m\n"
                "💰 当前价: 48662.4100\n🎯 类型: 盘整背驰\n"
                "📍 信号K线: 2026-12-10 13:30:00（北京时间）\n"
                "🕐 触发时间: 2026-12-10 14:00:01（北京时间）"),
        }
        parsed = parse_payload(payload, file_ts=1796882401)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        # 2026-12-19：段顶背驰是 divergence 预警，不是 seg_sell1 点；量化应忽略。
        self.assertEqual(parsed["kind"], "seg_top")
        self.assertEqual(parsed["type"], "ignored")
        self.assertEqual(parsed["symbol"], "BTCUSDT")
        self.assertEqual(parsed["price"], 48662.41)
        self.assertEqual(parsed["price_source"], "current")


class ConsolidationAlertTest(TentativeTestBase):
    def test_parse_consolidation_alert(self) -> None:
        from cqt.tentative import parse_payload, side_of_kind
        payload = {
            "title": "🔵【段系统·盘整背驰·卖(候选)】",
            "body": ("XRPUSDT 触发盘整背驰（单中枢，非一卖），当前价格 0.7398\n"
                     "📊 交易对: XRPUSDT\n⏱ 周期: 1m\n"
                     "🎯 信号价: 0.7398\n"
                     "📍 信号K线: 2026-12-17 09:00:00（北京时间）\n"),
        }
        parsed = parse_payload(payload, file_ts=1797469500)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["kind"], "seg_cons_sell")
        self.assertEqual(parsed["side"], "sell")
        self.assertEqual(parsed["type"], "ignored")
        self.assertEqual(side_of_kind("seg_cons_sell"), "sell")
        self.assertEqual(side_of_kind("seg_cons_buy"), "buy")

    def test_watcher_ignores_consolidation(self) -> None:
        bar = 1797469320
        self.bars = self.make_bars(bar, price=0.7398)
        self.watcher.market = FakeMarket(self.bars)
        self.write({
            "title": "🔵【段系统·盘整背驰·卖(候选)】",
            "body": ("XRPUSDT 触发盘整背驰\n📊 交易对: XRPUSDT\n⏱ 周期: 1m\n"
                     "🎯 信号价: 0.7398\n"
                     "📍 信号K线: 2026-12-17 09:00:00（北京时间）\n"),
        }, "cons.json")
        import time as _time
        out = self.watcher.poll(int(_time.time()), {"XRPUSDT"}, {"seg_buy1"}, {"seg_sell1"})
        self.assertEqual(out, [])
        self.assertEqual(self.watcher.pending, {})
        self.assertEqual(len(self.watcher.ignored), 1)
        self.assertEqual(self.watcher.ignored[0]["kind"], "seg_cons_sell")


class ConsolidationVariantTest(TentativeTestBase):
    def test_old_style_title_remapped_to_consolidation(self) -> None:
        from cqt.tentative import parse_payload
        payload = {
            "title": "【段系统·盘整背驰（=段一卖）·暂定预警】",
            "body": ("XRPUSDT 触发盘整背驰\n"
                     "📊 交易对: XRPUSDT\n⏱ 周期: 1m\n"
                     "🎯 信号价: 0.7398\n"
                     "📍 信号K线: 2026-12-17 09:00:00（北京时间）\n"),
        }
        parsed = parse_payload(payload, file_ts=1797469500)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["kind"], "seg_cons_sell")
        self.assertEqual(parsed["type"], "ignored")


class DivergenceVsPointAlertTest(TentativeTestBase):
    def test_seg_top_divergence_is_not_seg_sell1(self) -> None:
        from cqt.tentative import parse_payload
        payload = {
            "title": "【段系统·段顶背驰（=段一卖）·暂定预警】🔔",
            "body": (
                "LINKUSDT 触发段顶背驰（=段一卖）·暂定（盘整背驰），当前价格 8.0060\n"
                "📊 交易对: LINKUSDT\n⏱ 周期: 15m\n"
                "💰 当前价: 8.0060\n🎯 类型: 盘整背驰\n"
                "📍 信号K线: 2026-12-19 20:15:00（北京时间）\n"
                "🕐 触发时间: 2026-12-19 21:15:01（北京时间）\n"
            ),
        }
        parsed = parse_payload(payload, file_ts=1797686101)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["kind"], "seg_top")
        self.assertEqual(parsed["type"], "ignored")

    def test_true_seg_point_alert_stays_entry_kind(self) -> None:
        from cqt.tentative import parse_payload
        payload = {
            "title": "🟣【段系统·段一卖·暂定预警】",
            "body": (
                "XRPUSDT 触发段卖点（线段级别），当前价格 0.7398\n"
                "📊 交易对: XRPUSDT\n⏱ 周期: 1m\n"
                "🎯 信号价: 0.7398\n"
                "📍 信号K线: 2026-12-17 09:00:00（北京时间）\n"
                "🕐 触发时间: 2026-12-17 09:05:00（北京时间）\n"
            ),
        }
        parsed = parse_payload(payload, file_ts=1797469500)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["kind"], "seg_sell1")
        self.assertEqual(parsed["type"], "tentative")


class MislabeledConsolidationTest(TentativeTestBase):
    def test_point_title_with_consolidation_body_is_ignored(self) -> None:
        from cqt.tentative import parse_payload
        payload = {
            "title": "🟣【段系统·段一卖·暂定预警】",
            "body": (
                "LINKUSDT 触发段卖点，当前价格 8.0060\n"
                "📊 交易对: LINKUSDT\n⏱ 周期: 15m\n"
                "💰 当前价: 8.0060\n🎯 类型: 盘整背驰\n"
                "📍 信号K线: 2026-12-19 20:15:00（北京时间）\n"
                "🕐 触发时间: 2026-12-19 21:15:01（北京时间）\n"
            ),
        }
        parsed = parse_payload(payload, file_ts=1797686101)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["kind"], "seg_cons_sell")
        self.assertEqual(parsed["type"], "ignored")
