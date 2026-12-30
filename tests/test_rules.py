import time
import unittest

from cqt.config import Config
from cqt.models import SignalEvent
from cqt.rules import SignalRules


def make_signal(kind: str = "zone_bot", *, interval: str = "15m", age: int = 60,
                pushed: bool = True) -> SignalEvent:
    now = int(time.time())
    return SignalEvent(id=1, symbol="BTCUSDT", interval=interval, kind=kind,
                       side="buy", price=100.0, bar_ts=now - 900,
                       created_ts=now - age, pushed=pushed, label=kind)


class TestRules(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.cfg.universe.intervals = ["15m", "4h"]
        self.cfg.chanlun.signal_max_age_seconds = 900
        self.rules = SignalRules(self.cfg)

    def test_buy_kind_maps_open(self) -> None:
        intent = self.rules.intent_for(make_signal("zone_bot"), int(time.time()))
        assert intent is not None
        self.assertEqual(intent.action, "open_long")
        self.assertEqual(intent.symbol, "BTCUSDT")

    def test_sell_kind_maps_close(self) -> None:
        intent = self.rules.intent_for(make_signal("sell1", age=3333), int(time.time()))
        assert intent is not None
        self.assertEqual(intent.action, "close_long")

    def test_cancel_kind(self) -> None:
        intent = self.rules.intent_for(make_signal("zone_cnl_bot", age=200), int(time.time()))
        assert intent is not None
        self.assertEqual(intent.action, "cancel")

    def test_structural_only_entry_kinds(self) -> None:
        self.cfg.signals.entry_kinds = ["buy1", "buy2", "buy3",
                                        "seg_buy1", "seg_buy2", "seg_buy3"]
        rules = SignalRules(self.cfg)
        # zone_bot 是预警，不在结构买点白名单 → 不开仓
        self.assertIsNone(rules.intent_for(make_signal("zone_bot"), int(time.time())))
        # buy3 是结构买点 → 开仓
        intent = rules.intent_for(make_signal("buy3"), int(time.time()))
        assert intent is not None
        self.assertEqual(intent.action, "open_long")

    def test_segment_only_points(self) -> None:
        self.cfg.signals.entry_kinds = ["seg_buy1", "seg_buy2", "seg_buy3"]
        self.cfg.signals.exit_kinds = ["seg_sell1", "seg_sell2", "seg_sell3"]
        self.cfg.signals.cancel_kinds = []
        rules = SignalRules(self.cfg)
        now = int(time.time())
        # 段买点开仓
        for kind in ("seg_buy1", "seg_buy2", "seg_buy3"):
            intent = rules.intent_for(make_signal(kind), now)
            assert intent is not None
            self.assertEqual(intent.action, "open_long")
        # 笔买点忽略
        for kind in ("buy1", "buy2", "buy3"):
            self.assertIsNone(rules.intent_for(make_signal(kind), now))
        # 段卖点平仓
        for kind in ("seg_sell1", "seg_sell2", "seg_sell3"):
            intent = rules.intent_for(make_signal(kind), now)
            assert intent is not None
            self.assertEqual(intent.action, "close_long")
        # 笔卖点忽略
        for kind in ("sell1", "sell2", "sell3"):
            self.assertIsNone(rules.intent_for(make_signal(kind), now))

    def test_unknown_kind_ignored(self) -> None:
        self.assertIsNone(self.rules.intent_for(make_signal("resonance_buy"), int(time.time())))

    def test_wrong_interval_ignored(self) -> None:
        self.assertIsNone(self.rules.intent_for(make_signal("zone_bot", interval="5m"),
                                                int(time.time())))

    def test_unpushed_ignored(self) -> None:
        self.assertIsNone(self.rules.intent_for(make_signal("zone_bot", pushed=False),
                                                int(time.time())))

    def test_stale_entry_ignored(self) -> None:
        sig = make_signal("zone_bot", age=5000)
        self.assertIsNone(self.rules.intent_for(sig, int(time.time())))

    def test_max_hold(self) -> None:
        # 2026-12-08 起默认「不设最长持仓」（max_hold_hours 为空 → 0 = 不限）
        self.assertEqual(self.rules.max_hold_seconds("15m"), 0)
        self.cfg.risk.max_hold_hours = {"15m": 48}
        self.assertEqual(self.rules.max_hold_seconds("15m"), 48 * 3600)
        self.cfg.risk.max_hold_hours = {}

    def _legacy_max_hold(self) -> None:
        self.assertEqual(self.rules.max_hold_seconds("15m"), 48 * 3600)
        self.assertEqual(self.rules.max_hold_seconds("4h"), 168 * 3600)
        self.assertEqual(self.rules.max_hold_seconds("1w"), 48 * 3600)  # 未配置的回落默认


if __name__ == "__main__":
    unittest.main()
