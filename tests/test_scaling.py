"""分仓、加减仓、分批止盈与 episode 统计的回归测试。"""
from __future__ import annotations

import copy
import json
import tempfile
import time
import unittest
from pathlib import Path

from cqt.config import Config
from cqt.engine import Engine
from cqt.models import Position, Trade
from cqt.notify import Notifier
from test_futures import FakeClient, FakeFuturesBroker, FakeMarket, signal


class ScalingTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = Config()
        self.cfg.root = Path(self.tmp.name)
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
        self.cfg.segpoints.enabled = False
        self.broker = FakeFuturesBroker()
        self.client = FakeClient()
        self.engine = Engine(self.cfg, self.broker, market=FakeMarket(),
                             client=self.client, notifier=Notifier(self.cfg))
        self.engine.load_or_init()

    def _new_engine(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cfg = copy.deepcopy(self.cfg)
        cfg.root = Path(tmp.name)
        broker = FakeFuturesBroker()
        client = FakeClient()
        engine = Engine(cfg, broker, market=FakeMarket(), client=client,
                        notifier=Notifier(cfg))
        engine.load_or_init()
        return engine, broker, client

    def _open(self, kind: str = "seg_buy1", sig_id: int = 1):
        self.client.items = [signal(kind, "buy", sig_id)]
        self.engine.run_once()
        return self.engine.state.positions["BTCUSDT"]

    def _send(self, kind: str, side: str, sig_id: int) -> None:
        self.client.items = [signal(kind, side, sig_id)]
        self.engine.run_once()

    def _write_manual(self, payload: dict) -> Path:
        path = self.cfg.state_path.parent / "manual.json"
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        return path


class WeightedSizingTest(ScalingTestBase):
    def test_different_kind_weights_size_positions(self) -> None:
        pos1 = self._open("seg_buy1", 1)
        self.assertAlmostEqual(pos1.risk_weight, 0.75)
        q1 = pos1.qty

        engine2, _, client2 = self._new_engine()
        client2.items = [signal("seg_buy2", "buy", 1)]
        engine2.run_once()
        pos2 = engine2.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos2.risk_weight, 1.0)
        self.assertGreater(pos2.qty, q1)
        self.assertAlmostEqual(pos2.qty / q1, 1.0 / 0.75, delta=0.05)

    def test_zero_weight_skips_open(self) -> None:
        self.cfg.risk.kind_weights["seg_buy1"] = 0.0
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)


class AddPositionTest(ScalingTestBase):
    def test_add_requires_profit_and_tightens_stop(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy1", 1)
        anchor = pos.anchor_entry
        risk = pos.anchor_risk_per_unit
        old_qty = pos.qty
        old_stop = pos.stop
        old_weight = pos.risk_weight

        # 亏损时默认不加仓
        self.broker.prices["BTCUSDT"] = anchor - 0.2 * risk
        self._send("seg_buy2", "buy", 2)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 0)
        self.assertEqual(len(pos.legs), 1)
        self.assertAlmostEqual(pos.qty, old_qty)

        # 浮盈 0.7R 时加仓；止损只能收紧
        self.broker.prices["BTCUSDT"] = anchor + 0.7 * risk
        self._send("seg_buy3", "buy", 3)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 1)
        self.assertEqual(len(pos.legs), 2)
        self.assertGreater(pos.qty, old_qty)
        self.assertGreater(pos.stop, old_stop)
        self.assertGreater(pos.risk_weight, old_weight)
        self.assertEqual(len(self.engine.state.trades), 0)

    def test_add_respects_max_adds_and_interval(self) -> None:
        self.cfg.risk.scale_out = []
        self.cfg.risk.max_adds = 1
        self.cfg.risk.add_min_interval_seconds = 0
        pos = self._open("seg_buy1", 1)
        price = pos.anchor_entry + 0.7 * pos.anchor_risk_per_unit
        self.broker.prices["BTCUSDT"] = price
        self._send("seg_buy2", "buy", 2)
        self.assertEqual(self.engine.state.positions["BTCUSDT"].add_count, 1)
        self._send("seg_buy3", "buy", 3)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 1)
        self.assertEqual(len(pos.legs), 2)

    def test_add_respects_min_interval(self) -> None:
        self.cfg.risk.scale_out = []
        self.cfg.risk.max_adds = 2
        self.cfg.risk.add_min_interval_seconds = 300
        pos = self._open("seg_buy1", 1)
        price = pos.anchor_entry + 0.7 * pos.anchor_risk_per_unit
        self.broker.prices["BTCUSDT"] = price
        self._send("seg_buy2", "buy", 2)
        self.assertEqual(self.engine.state.positions["BTCUSDT"].add_count, 1)
        self._send("seg_buy3", "buy", 3)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 1)
        self.assertEqual(len(pos.legs), 2)

    def test_add_respects_position_weight_cap(self) -> None:
        self.cfg.risk.scale_out = []
        self.cfg.risk.max_position_weight = 0.9
        pos = self._open("seg_buy1", 1)
        self.broker.prices["BTCUSDT"] = pos.anchor_entry + 0.7 * pos.anchor_risk_per_unit
        self._send("seg_buy2", "buy", 2)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 0)
        self.assertEqual(len(pos.legs), 1)

    def test_add_respects_total_risk_cap(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy1", 1)
        self.cfg.risk.max_total_risk_pct = 0.5
        self.broker.prices["BTCUSDT"] = pos.anchor_entry + 0.7 * pos.anchor_risk_per_unit
        self._send("seg_buy2", "buy", 2)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 0)
        self.assertEqual(len(pos.legs), 1)


class OppositeReduceTest(ScalingTestBase):
    def test_reduce_is_weight_proportional_below_cap(self) -> None:
        self.cfg.risk.kind_weights["seg_sell3"] = 0.25
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy2", 1)
        before = pos.qty
        self._send("seg_sell3", "sell", 2)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos.qty, before * 0.75, places=8)
        trade = self.engine.state.trades[-1]
        self.assertEqual(trade.reason, "signal_reduce")
        self.assertTrue(trade.partial)
        self.assertGreater(trade.remaining_qty, 0)


class ScaleOutTest(ScalingTestBase):
    def test_scale_out_stages_and_no_repeat(self) -> None:
        pos = self._open("seg_buy1", 1)
        anchor = pos.anchor_entry
        risk = pos.anchor_risk_per_unit
        base = pos.scale_base_qty

        self.broker.prices["BTCUSDT"] = anchor + 1.05 * risk
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos.qty, base * 0.75, places=6)
        self.assertEqual(pos.scale_out_done, ["1"])
        self.assertEqual(len(self.engine.state.trades), 1)
        self.assertEqual(self.engine.state.trades[-1].reason, "scale_out")
        self.assertTrue(self.engine.state.trades[-1].partial)

        self.broker.prices["BTCUSDT"] = anchor + 1.6 * risk
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertAlmostEqual(pos.qty, base * 0.5, places=6)
        self.assertEqual(pos.scale_out_done, ["1", "1.5"])
        self.assertEqual(len(self.engine.state.trades), 2)

        self.engine.run_once()
        self.assertEqual(len(self.engine.state.trades), 2)
        self.assertAlmostEqual(
            self.engine.state.positions["BTCUSDT"].qty, base * 0.5, places=6)

    def test_scale_out_is_based_on_first_entry_not_add(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy1", 1)
        base = pos.scale_base_qty
        anchor = pos.anchor_entry
        risk = pos.anchor_risk_per_unit
        self.broker.prices["BTCUSDT"] = anchor + 0.7 * risk
        self._send("seg_buy2", "buy", 2)
        self.assertGreater(self.engine.state.positions["BTCUSDT"].qty, base)

        self.cfg.risk.scale_out = [{"at_r": 1.0, "reduce_frac": 0.25}]
        qty_before_scale = self.engine.state.positions["BTCUSDT"].qty
        self.broker.prices["BTCUSDT"] = anchor + 1.05 * risk
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        # 减仓基数是首次开仓数量，不是加仓后的聚合数量
        self.assertAlmostEqual(pos.qty, qty_before_scale - base * 0.25, places=6)

    def test_stop_has_priority_over_scale_out_in_same_bar(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy1", 1)
        self.cfg.risk.scale_out = [{"at_r": 1.0, "reduce_frac": 0.25}]
        bar = {
            "t": pos.entry_ts,
            "h": pos.anchor_entry + 1.5 * pos.anchor_risk_per_unit,
            "l": pos.stop,
        }
        self.engine.market.intraday_range = lambda sym, interval, limit: [bar]
        self.engine.run_once()
        self.assertNotIn("BTCUSDT", self.engine.state.positions)
        self.assertEqual(len(self.engine.state.trades), 1)
        self.assertEqual(self.engine.state.trades[0].reason, "stop")


class VoidByLegTest(ScalingTestBase):
    def test_void_closes_only_matching_leg(self) -> None:
        self.cfg.risk.scale_out = []
        self._open("seg_buy1", 1)
        pos = self.engine.state.positions["BTCUSDT"]
        first_price = pos.legs[0].entry_price
        anchor = pos.anchor_entry
        risk = pos.anchor_risk_per_unit
        self.broker.prices["BTCUSDT"] = anchor + 0.7 * risk
        self._send("seg_buy2", "buy", 2)
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(len(pos.legs), 2)
        second_qty = pos.legs[1].qty

        class FakeWatcher:
            pending = {}
            voids = []
            unparsed = []
            ignored = []
            rejected = []

            def poll(self, now, universe, entry_kinds, exit_kinds=None):
                self.voids = [{
                    "type": "void", "kind": "seg_buy1", "symbol": "BTCUSDT",
                    "interval": "15m", "price": first_price,
                    "title": "⚠️【段系统·段一买·已作废】",
                }]
                return []

        self.engine.cfg.tentative.exit_on_void = True
        self.engine._tentative = FakeWatcher()
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(len(pos.legs), 1)
        self.assertAlmostEqual(pos.qty, second_qty, places=8)
        trade = self.engine.state.trades[-1]
        self.assertEqual(trade.reason, "void")
        self.assertEqual(trade.kind, "seg_buy1")
        self.assertTrue(trade.partial)
        self.assertGreater(trade.remaining_qty, 0)


class EpisodeStatsTest(ScalingTestBase):
    @staticmethod
    def _trade(*, pnl: float, risk: float, r: float, episode: str,
               partial: bool, qty: float = 1.0) -> Trade:
        return Trade(
            symbol="BTCUSDT", qty=qty, entry_price=100.0, exit_price=100.0 + pnl,
            entry_ts=1000, exit_ts=2000, pnl=pnl, pnl_pct=pnl, fee=0.0,
            reason="scale_out" if partial else "take_profit", episode_id=episode,
            partial=partial, remaining_qty=qty if partial else 0.0,
            initial_risk=risk, r_multiple=r)

    def test_partial_trades_merge_into_one_episode(self) -> None:
        self.engine.state.trades = [
            self._trade(pnl=10.0, risk=10.0, r=1.0, episode="ep1", partial=True),
            self._trade(pnl=-20.0, risk=10.0, r=-1.0, episode="ep1", partial=False),
            self._trade(pnl=20.0, risk=10.0, r=2.0, episode="ep2", partial=False),
        ]
        stats = self.engine._stats()
        self.assertEqual(stats["trades"], 3)
        self.assertEqual(stats["episodes"], 2)
        self.assertEqual(stats["episode_wins"], 1)
        self.assertEqual(stats["episode_losses"], 1)
        self.assertEqual(stats["episode_win_rate"], 50.0)
        # ep1 净 -10（风险 20），ep2 净 +20（风险 10）→ PF 20/10=2，不是成交级 30/20
        self.assertEqual(stats["episode_profit_factor"], 2.0)
        self.assertAlmostEqual(stats["episode_avg_r"], 0.75, places=3)
        self.assertAlmostEqual(stats["episode_sum_r"], 1.5, places=3)

    def test_legacy_trade_without_episode_id_uses_r_fallback(self) -> None:
        self.engine.state.trades = [Trade(
            symbol="ETHUSDT", qty=1.0, entry_price=10.0, exit_price=11.0,
            entry_ts=1, exit_ts=2, pnl=1.0, pnl_pct=10.0, fee=0.0,
            reason="take_profit", r_multiple=1.5)]
        stats = self.engine._stats()
        self.assertEqual(stats["episodes"], 1)
        self.assertEqual(stats["episode_win_rate"], 100.0)
        self.assertAlmostEqual(stats["episode_avg_r"], 1.5, places=3)


class LegacyPositionTest(ScalingTestBase):
    def test_position_without_legs_migrates_to_one_leg(self) -> None:
        raw = {
            "symbol": "BTCUSDT", "qty": 2.0, "entry_price": 100.0,
            "entry_ts": 123, "interval": "15m", "kind": "seg_buy1",
            "signal_id": 7, "stop": 95.0, "take_profit": 110.0,
            "max_hold_seconds": 0, "entry_fee": 0.2, "entry_quote": 200.0,
            "high_water": 100.0, "low_water": 100.0, "trail_stop": None,
            "side": "long", "leverage": 1.0, "margin": 0.0,
            "meta": {"risk_per_unit": 5.0, "origin": "signal"},
        }
        pos = Position.from_dict(raw)
        self.assertEqual(len(pos.legs), 1)
        leg = pos.legs[0]
        self.assertEqual(leg.qty, 2.0)
        self.assertEqual(leg.weight, 1.0)
        self.assertEqual(leg.signal_id, 7)
        self.assertEqual(pos.anchor_entry, 100.0)
        self.assertEqual(pos.anchor_risk_per_unit, 5.0)
        self.assertEqual(pos.scale_base_qty, 2.0)
        self.assertTrue(pos.episode_id.startswith("BTCUSDT|123|7"))
        self.assertEqual(pos.risk_weight, 1.0)
        self.assertEqual(pos.episode_initial_risk, 10.0)


class ManualScalingTest(ScalingTestBase):
    def test_manual_reduce_then_add(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy1", 1)
        before = pos.qty
        self._write_manual({"symbol": "BTCUSDT", "action": "reduce",
                            "pct": 0.5, "reason": "manual"})
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        # 减仓数量按 0.001 步长向下取整，剩余数量略多于一半。
        self.assertGreaterEqual(pos.qty, before * 0.5)
        self.assertLessEqual(pos.qty, before * 0.5 + 0.001)
        self.assertEqual(self.engine.state.trades[-1].reason, "manual")
        self.assertTrue(self.engine.state.trades[-1].partial)

        stop = pos.stop + 0.1
        self._write_manual({"symbol": "BTCUSDT", "action": "add",
                            "quote": 1000.0, "stop": stop, "reason": "manual"})
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 1)
        self.assertEqual(len(pos.legs), 2)
        self.assertGreater(pos.qty, before * 0.5)
        self.assertAlmostEqual(pos.stop, stop, places=8)
        self.assertEqual(len(self.engine.state.trades), 1)

        results = [json.loads(line) for line in
                   (Path(self.cfg.root) / "data" / "user_ops" /
                    "results.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([r["action"] for r in results], ["reduce", "add"])
        self.assertTrue(all(r["accepted"] for r in results))

    def test_manual_add_rejects_looser_stop(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy1", 1)
        old_stop = pos.stop
        self._write_manual({"symbol": "BTCUSDT", "action": "add",
                            "quote": 1000.0, "stop": old_stop - 1.0})
        self.engine.run_once()
        pos = self.engine.state.positions["BTCUSDT"]
        self.assertEqual(pos.add_count, 0)
        self.assertEqual(len(pos.legs), 1)
        results = [json.loads(line) for line in
                   (Path(self.cfg.root) / "data" / "user_ops" /
                    "results.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(results), 1)
        self.assertFalse(results[0]["accepted"])


class ConfigValidationTest(unittest.TestCase):
    def test_bad_kind_weight_rejected(self) -> None:
        cfg = Config()
        cfg.risk.kind_weights = {"x": -0.1}
        with self.assertRaises(ValueError):
            cfg.validate()

    def test_bad_scale_out_rejected(self) -> None:
        cfg = Config()
        cfg.risk.scale_out = [{"at_r": 2.0, "reduce_frac": 0.1}]
        with self.assertRaises(ValueError):
            cfg.validate()
        cfg = Config()
        cfg.risk.scale_out = [{"at_r": 1.0, "reduce_frac": 0.6},
                              {"at_r": 1.5, "reduce_frac": 0.6}]
        with self.assertRaises(ValueError):
            cfg.validate()

    def test_bad_total_risk_rejected(self) -> None:
        cfg = Config()
        cfg.risk.max_total_risk_pct = 0.0
        with self.assertRaises(ValueError):
            cfg.validate()


if __name__ == "__main__":
    unittest.main()


class TriggerLabelTest(ScalingTestBase):
    """每笔成交都记录入场买卖点，反向信号减仓/平仓额外记录出场信号。"""

    def test_entry_and_exit_trigger_labels(self) -> None:
        self.cfg.risk.scale_out = []
        self._open("seg_buy2", 1)
        self._send("seg_sell3", "sell", 2)
        trade = self.engine.state.trades[-1]
        self.assertEqual(trade.reason, "signal_reduce")
        self.assertEqual(trade.trigger_kind, "seg_buy2")
        self.assertEqual(trade.trigger_label, "段二买")
        self.assertEqual(trade.exit_trigger_kind, "seg_sell3")
        self.assertEqual(trade.exit_trigger_label, "段三卖")

    def test_opposite_reduce_trigger_labels(self) -> None:
        self.cfg.risk.kind_weights["seg_sell3"] = 0.25
        self.cfg.risk.scale_out = []
        self._open("seg_buy1", 1)
        self._send("seg_sell3", "sell", 2)
        trade = self.engine.state.trades[-1]
        self.assertEqual(trade.reason, "signal_reduce")
        self.assertEqual(trade.trigger_label, "段一买")
        self.assertEqual(trade.exit_trigger_label, "段三卖")

    def test_stop_has_no_exit_trigger_and_status_includes_trades(self) -> None:
        self.cfg.risk.scale_out = []
        pos = self._open("seg_buy3", 1)
        self.broker.prices["BTCUSDT"] = pos.stop * 0.99
        self.engine.run_once()
        trade = self.engine.state.trades[-1]
        self.assertEqual(trade.reason, "stop")
        self.assertEqual(trade.trigger_label, "段三买")
        self.assertEqual(trade.exit_trigger_label, "")
        status = json.loads((self.cfg.state_path.parent / "status.json").read_text(encoding="utf-8"))
        self.assertEqual(status["recent_trades"][-1]["trigger_label"], "段三买")

    def test_legacy_trade_status_falls_back_to_kind(self) -> None:
        self.engine.state.trades.append(Trade(
            symbol="ETHUSDT", interval="15m", side="long", kind="zone_bot",
            entry_ts=1, exit_ts=2, entry_price=10, exit_price=11,
            qty=1, margin=10, leverage=1, pnl=1, pnl_pct=10, fee=0,
            reason="cancel"))
        status = self.engine._write_status(int(time.time()), 10000.0)
        self.assertEqual(status["recent_trades"][-1]["trigger_kind"], "zone_bot")
        self.assertEqual(status["recent_trades"][-1]["trigger_label"], "片区底背离")
