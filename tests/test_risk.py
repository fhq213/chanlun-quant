import math
import tempfile
import time
import unittest
from pathlib import Path

from cqt.config import Config
from cqt.models import Position, SymbolInfo
from cqt.risk import (can_open, compute_stop, daily_loss_breached, exit_reason,
                      floor_to_step, net_breakeven_price, plan_position,
                      update_trailing)


def make_bars(n: int = 100, base: float = 100.0, spread: float = 2.0) -> list[dict]:
    bars = []
    for i in range(n):
        price = base + i * 0.05
        bars.append({"t": i * 900, "o": price, "h": price + spread / 2,
                     "l": price - spread / 2, "c": price + 0.01, "v": 10.0})
    return bars


class TestRisk(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.cfg.risk.risk_per_trade_pct = 1.0
        self.cfg.risk.max_position_pct = 50.0
        self.cfg.risk.max_gross_exposure_pct = 80.0
        self.cfg.risk.take_profit_rr = 2.0
        self.cfg.risk.trailing = "none"
        self.info = SymbolInfo("BTCUSDT", step_size=0.0001, min_qty=0.0001,
                               min_notional=5.0, quote="USDT", tradable=True)

    def test_floor_to_step(self) -> None:
        self.assertAlmostEqual(floor_to_step(0.123456, 0.0001), 0.1234)
        self.assertAlmostEqual(floor_to_step(1.9, 1.0), 1.0)
        self.assertAlmostEqual(floor_to_step(1.0, 0.0), 1.0)

    def test_compute_stop_uses_atr(self) -> None:
        bars = make_bars()
        stop, atr = compute_stop(bars, 100.0, 14, 1.5)
        self.assertLess(stop, 100.0)
        self.assertGreater(atr, 0)
        self.assertAlmostEqual(100.0 - stop, atr * 1.5, places=6)

    def test_compute_stop_clamps_distance(self) -> None:
        bars = [{"t": i, "o": 100, "h": 200, "l": 0, "c": 100, "v": 1} for i in range(30)]
        stop, _ = compute_stop(bars, 100.0, 14, 1.5)
        self.assertAlmostEqual(100.0 - stop, 15.0, places=6)  # MAX_STOP_PCT

    def test_plan_position_caps(self) -> None:
        plan = plan_position(10000.0, 10000.0, 100.0, 97.0, self.cfg, self.info, 2.0)
        self.assertIsNotNone(plan)
        assert plan is not None
        # 风险预算 100 USDT / 3 USDT 风险 = 33.33 份；单仓上限 50% = 50 份
        self.assertAlmostEqual(plan.qty, 33.3333, places=3)
        self.assertLessEqual(plan.notional, 10000 * 0.5)
        self.assertGreaterEqual(plan.notional, 5.0)

    def test_plan_position_too_small(self) -> None:
        self.cfg.risk.max_position_pct = 1.0   # 100 USDT 账户单仓上限 1 USDT
        plan = plan_position(100.0, 100.0, 100.0, 99.0, self.cfg, self.info, 0.5)
        self.assertIsNone(plan)  # 名义额 < 最小 5 USDT

    def test_plan_position_respects_cash(self) -> None:
        plan = plan_position(100000.0, 200.0, 100.0, 90.0, self.cfg, self.info, 3.0)
        self.assertIsNotNone(plan)
        assert plan is not None
        self.assertLessEqual(plan.notional, 200.0)

    def test_trailing_be_and_trail(self) -> None:
        pos = Position("BTCUSDT", qty=1, entry_price=100, entry_ts=0, interval="15m",
                       kind="zone_bot", signal_id=1, stop=97, take_profit=106,
                       max_hold_seconds=3600, meta={"risk_per_unit": 3.0})
        self.cfg.risk.trailing = "be"
        update_trailing(pos, 103.0, self.cfg)       # 1R → 保本
        self.assertAlmostEqual(pos.stop, 100.0)
        self.cfg.risk.trailing = "trail"
        update_trailing(pos, 104.5, self.cfg)       # 1.5R → +0.5R
        self.assertAlmostEqual(pos.stop, 101.5)
        update_trailing(pos, 102.0, self.cfg)       # 回落不下移
        self.assertAlmostEqual(pos.stop, 101.5)

    def test_stage075_net_breakeven_and_high_water_trail(self) -> None:
        self.cfg.market_type = "futures"
        self.cfg.futures.fee_rate = 0.0005
        self.cfg.execution.slippage_bps = 2.0
        self.cfg.risk.trailing = "stage075"
        self.cfg.risk.be_buffer_bps = 1.0
        pos = Position("DOGEUSDT", qty=100, entry_price=100, entry_ts=0,
                       interval="15m", kind="seg_buy3", signal_id=1,
                       stop=98, take_profit=104, max_hold_seconds=3600,
                       entry_fee=5.0, high_water=100.0, low_water=100.0,
                       meta={"risk_per_unit": 2.0, "initial_stop": 98.0})
        be = net_breakeven_price(pos, self.cfg)
        self.assertAlmostEqual(be, 100.13008604722444, places=9)
        self.assertGreater(be, pos.entry_price)
        update_trailing(pos, 101.49, self.cfg)   # 0.745R，尚未到 0.75R
        self.assertAlmostEqual(pos.stop, 98.0)
        update_trailing(pos, 101.50, self.cfg)   # 0.75R → 净保本+1bp
        self.assertAlmostEqual(pos.stop, be, places=9)
        update_trailing(pos, 102.0, self.cfg)    # 1R → 最高水位 102 - 0.75R
        self.assertAlmostEqual(pos.stop, 100.5, places=9)
        update_trailing(pos, 103.0, self.cfg)    # 1.5R → 103 - 1.5
        self.assertAlmostEqual(pos.stop, 101.5, places=9)
        update_trailing(pos, 102.0, self.cfg)    # 回落只按已有水位，不下移
        self.assertAlmostEqual(pos.stop, 101.5, places=9)

    def test_stage075_short_symmetry(self) -> None:
        self.cfg.market_type = "futures"
        self.cfg.futures.fee_rate = 0.0005
        self.cfg.execution.slippage_bps = 2.0
        self.cfg.risk.trailing = "stage075"
        self.cfg.risk.be_buffer_bps = 1.0
        pos = Position("DOGEUSDT", qty=100, entry_price=100, entry_ts=0,
                       interval="15m", kind="seg_sell3", signal_id=1,
                       stop=102, take_profit=96, max_hold_seconds=3600,
                       entry_fee=5.0, high_water=100.0, low_water=100.0,
                       side="short",
                       meta={"risk_per_unit": 2.0, "initial_stop": 102.0})
        be = net_breakeven_price(pos, self.cfg)
        self.assertAlmostEqual(be, 99.87008595282445, places=9)
        update_trailing(pos, 98.5, self.cfg)     # 0.75R
        self.assertAlmostEqual(pos.stop, be, places=9)
        update_trailing(pos, 98.0, self.cfg)     # 1R
        self.assertAlmostEqual(pos.stop, 99.5, places=9)
        update_trailing(pos, 97.0, self.cfg)     # 1.5R
        self.assertAlmostEqual(pos.stop, 98.5, places=9)
        update_trailing(pos, 97.8, self.cfg)     # 回升不移回
        self.assertAlmostEqual(pos.stop, 98.5, places=9)

    def test_exit_reason(self) -> None:
        pos = Position("BTCUSDT", qty=1, entry_price=100, entry_ts=1000, interval="15m",
                       kind="zone_bot", signal_id=1, stop=97, take_profit=106,
                       max_hold_seconds=3600)
        self.assertEqual(exit_reason(pos, 96.9, 2000), "stop")
        self.assertEqual(exit_reason(pos, 106.1, 2000), "take_profit")
        self.assertIsNone(exit_reason(pos, 100.0, 2000))
        self.assertEqual(exit_reason(pos, 100.0, 5000), "timeout")

    def test_daily_loss(self) -> None:
        self.cfg.risk.daily_loss_limit_pct = 2.0
        self.assertTrue(daily_loss_breached(9799.0, 10000.0, self.cfg))
        self.assertFalse(daily_loss_breached(9801.0, 10000.0, self.cfg))

    def test_can_open_limits(self) -> None:
        positions: dict[str, Position] = {}
        prices: dict[str, float] = {}
        ok, why = can_open(100, "BTCUSDT", positions, prices, 10000, 1000,
                           0, {}, self.cfg, False, False)
        self.assertTrue(ok, why)
        ok, why = can_open(100, "BTCUSDT", positions, prices, 10000, 1000,
                           0, {"BTCUSDT": 200}, self.cfg, False, False)
        self.assertFalse(ok)
        self.assertEqual(why, "cooldown")
        ok, why = can_open(100, "BTCUSDT", positions, prices, 10000, 1000,
                           0, {}, self.cfg, True, False)
        self.assertEqual(why, "kill_switch")
        ok, why = can_open(100, "BTCUSDT", positions, prices, 10000, 1000,
                           0, {}, self.cfg, False, True)
        self.assertEqual(why, "halted")

    def test_take_profit_zero_means_disabled(self):
        from cqt.risk import plan_futures_position, plan_position, exit_reason, scale_out_triggers
        from cqt.models import SymbolInfo
        self.cfg.risk.take_profit_rr = 0.0
        self.cfg.risk.scale_out = []
        info = SymbolInfo(symbol="BTCUSDT", min_qty=0.001, step_size=0.001, min_notional=10.0)
        fp = plan_futures_position(10000.0, 10000.0, 100.0, 97.0, "long", self.cfg, info, 1.2)
        self.assertIsNotNone(fp)
        self.assertEqual(fp.take_profit, 0.0)
        self.assertGreater(fp.qty, 0)
        pos = Position(symbol="BTCUSDT", qty=1.0, entry_price=100.0, entry_ts=1000,
                       interval="5m", kind="seg_buy3", signal_id=1, max_hold_seconds=3600, side="long", stop=97.0, take_profit=0.0)
        self.assertIsNone(exit_reason(pos, 200.0, 2000))
        pos.stop = 103.0  # trailed above price
        self.assertIn(exit_reason(pos, 102.0, 2000), ("trailing", "stop"))
        self.assertEqual(scale_out_triggers(pos, 110.0, 99.0, self.cfg), [])


if __name__ == "__main__":
    unittest.main()


def test_exit_reason_breakeven_is_trailing() -> None:
    pos = Position("BTCUSDT", qty=1, entry_price=100, entry_ts=1000, interval="15m",
                   kind="zone_bot", signal_id=1, stop=100, take_profit=106,
                   max_hold_seconds=3600,
                   meta={"risk_per_unit": 3.0, "initial_stop": 97})
    pos.trail_stop = 100
    assert exit_reason(pos, 99.9, 2000) == "trailing"
