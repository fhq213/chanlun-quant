import json
import os
import tempfile
import unittest
from pathlib import Path

from cqt.config import Config


class TestConfig(unittest.TestCase):
    def test_defaults_are_safe(self) -> None:
        cfg = Config()
        self.assertEqual(cfg.mode, "paper")
        self.assertFalse(cfg.execution.live_enabled)
        self.assertGreater(cfg.risk.daily_loss_limit_pct, 0)
        self.assertLessEqual(cfg.risk.max_gross_exposure_pct, 100)
        self.assertIn("BTCUSDT", "".join(["BTCUSDT"]))

    def test_load_json_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps({
                "mode": "paper", "initial_cash": 5000,
                "risk": {"risk_per_trade_pct": 0.25, "max_positions": 2},
                "universe": {"symbols": ["BTCUSDT"], "intervals": ["15m"]},
            }), encoding="utf-8")
            cfg = Config.load(path)
            self.assertEqual(cfg.initial_cash, 5000)
            self.assertEqual(cfg.risk.risk_per_trade_pct, 0.25)
            self.assertEqual(cfg.risk.max_positions, 2)
            self.assertEqual(cfg.universe.symbols, ["BTCUSDT"])

    def test_invalid_mode(self) -> None:
        cfg = Config()
        cfg.mode = "yolo"
        with self.assertRaises(ValueError):
            cfg.validate()

    def test_invalid_risk(self) -> None:
        cfg = Config()
        cfg.risk.risk_per_trade_pct = 50
        with self.assertRaises(ValueError):
            cfg.validate()

    def test_live_requires_double_gate(self) -> None:
        cfg = Config()
        cfg.mode = "live"
        with self.assertRaises(ValueError):
            cfg.validate()
        cfg.execution.live_enabled = True
        with tempfile.TemporaryDirectory() as tmp:
            cfg.root = Path(tmp)
            with self.assertRaises(ValueError):
                cfg.validate()
            cfg.live_ack_path.write_text("I UNDERSTAND", encoding="utf-8")
            cfg.validate()  # 三重开关齐全后通过

    def test_testnet_requires_env_keys(self) -> None:
        cfg = Config()
        cfg.mode = "testnet"
        saved = {k: os.environ.pop(k, None) for k in
                 (cfg.execution.testnet_key_env, cfg.execution.testnet_secret_env)}
        try:
            with self.assertRaises(ValueError):
                cfg.validate()
            os.environ[cfg.execution.testnet_key_env] = "dummy"
            os.environ[cfg.execution.testnet_secret_env] = "dummy"
            cfg.validate()
        finally:
            for k, v in saved.items():
                os.environ.pop(k, None)
                if v is not None:
                    os.environ[k] = v

    def test_missing_config_uses_template(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            cfg = Config.load(path)
            self.assertTrue(path.exists())
            # config.example 是结构买点白名单（不是代码里的宽默认）
            self.assertEqual(cfg.signals.entry_kinds,
                             ["seg_buy1", "seg_buy2", "seg_buy3"])

    def test_unknown_fields_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps({"mode": "paper", "whatever": 1}), encoding="utf-8")
            cfg = Config.load(path)
            self.assertEqual(cfg.mode, "paper")

    def test_tentative_confirm_bars_allows_zero(self) -> None:
        cfg = Config()
        cfg.tentative.confirm_bars = 0
        cfg.validate()  # 0=触发K线收盘即入场
        cfg.tentative.confirm_bars = -1
        with self.assertRaises(ValueError):
            cfg.validate()
        cfg.tentative.confirm_bars = 13
        with self.assertRaises(ValueError):
            cfg.validate()

    def test_stage075_and_buffer_validation(self) -> None:
        cfg = Config()
        cfg.risk.trailing = "stage075"
        cfg.risk.be_buffer_bps = 1.0
        cfg.validate()
        cfg.risk.trailing = "bogus"
        with self.assertRaises(ValueError):
            cfg.validate()
        cfg.risk.trailing = "stage075"
        cfg.risk.be_buffer_bps = -0.1
        with self.assertRaises(ValueError):
            cfg.validate()


if __name__ == "__main__":
    unittest.main()
