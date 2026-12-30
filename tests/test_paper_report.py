import json
import tempfile
import time
import unittest
from pathlib import Path

from cqt.config import Config
from scripts import paper_report


class TestPaperReport(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        cfg = Config()
        cfg.root = Path(self.tmp.name)
        cfg.state_dir = "state"
        cfg.data_dir = "data"
        cfg.mode = "paper"
        cfg.initial_cash = 10000.0
        self.cfg = cfg
        self.state_dir = cfg.state_path.parent
        self.state_dir.mkdir(parents=True, exist_ok=True)
        now = int(time.time())
        state = {
            "mode": "paper", "initial_cash": 10000.0, "cash": 9800.0,
            "created_ts": now - 86400, "positions": {},
            "realized_pnl_today": 12.5,
            "trades": [
                {"symbol": "BTCUSDT", "kind": "zone_bot", "pnl": 100.0,
                 "r_multiple": 1.5, "fee": 2.0, "hold_seconds": 3600,
                 "exit_ts": now - 3600, "reason": "take_profit"},
                {"symbol": "ETHUSDT", "kind": "bot", "pnl": -50.0,
                 "r_multiple": -1.0, "fee": 1.5, "hold_seconds": 1800,
                 "exit_ts": now - 1800, "reason": "stop"},
            ],
        }
        (self.state_dir / "state.json").write_text(json.dumps(state), encoding="utf-8")
        status = {"mode": "paper", "equity": 10050.0, "cash": 9800.0,
                  "return_pct": 0.5, "realized_pnl_today": 12.5,
                  "positions": [], "universe": ["BTCUSDT"], "halted": False,
                  "signal_source": {"ok": True}, "dt": "2026-11-27 01:00:00"}
        (self.state_dir / "status.json").write_text(json.dumps(status), encoding="utf-8")
        rows = []
        ts0 = now - 7200
        for i, eq in enumerate([10000.0, 10050.0, 10020.0, 10080.0]):
            rows.append({"ts": ts0 + i * 60, "equity": eq,
                         "dt": "2026-11-27 00:00:00"})
        (self.state_dir / "equity.jsonl").write_text(
            "\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
        signals = [
            {"ts": now - 300, "signal": {"id": 1, "symbol": "BTCUSDT",
                                         "interval": "15m", "kind": "zone_bot",
                                         "created_ts": now - 300},
             "outcome": "opened"},
            {"ts": now - 200, "signal": {"id": 2, "symbol": "ETHUSDT",
                                         "interval": "15m", "kind": "zone_bot",
                                         "created_ts": now - 200},
             "outcome": "skip:cooldown"},
        ]
        (self.state_dir / "signals.jsonl").write_text(
            "\n".join(json.dumps(s, ensure_ascii=False) for s in signals) + "\n",
            encoding="utf-8")

    def test_build_report_contains_sections(self) -> None:
        text, summary = paper_report.build_report(self.cfg)
        self.assertIn("paper 运行报告", text)
        self.assertIn("交易统计", text)
        self.assertIn("信号漏斗", text)
        self.assertIn("BTCUSDT", text)
        self.assertEqual(summary["trades"], 2)
        self.assertEqual(summary["signals"], 2)
        self.assertEqual(summary["positions"], 0)
        self.assertAlmostEqual(summary["equity"], 10050.0)
        # 最大回撤：10050 → 10020（30）
        self.assertAlmostEqual(summary["max_drawdown"], 30.0, places=4)

    def test_empty_state_does_not_crash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config()
            cfg.root = Path(tmp)
            cfg.state_dir = "state"
            cfg.mode = "paper"
            text, summary = paper_report.build_report(cfg)
            self.assertIn("还没有净值快照", text)
            self.assertEqual(summary["trades"], 0)

    def test_report_lists_all_trades_beyond_twenty(self) -> None:
        path = self.state_dir / "state.json"
        state = json.loads(path.read_text(encoding="utf-8"))
        now = int(time.time())
        state["trades"] = [
            {"symbol": f"S{i:02d}USDT", "kind": "zone_bot", "pnl": 1.0,
             "r_multiple": 0.5, "fee": 0.1, "hold_seconds": 60,
             "exit_ts": now - i * 60, "reason": "signal"}
            for i in range(25)
        ]
        path.write_text(json.dumps(state), encoding="utf-8")
        text, summary = paper_report.build_report(self.cfg)
        self.assertEqual(summary["trades"], 25)
        self.assertIn("全部 25 笔", text)
        for i in range(25):
            self.assertIn(f"S{i:02d}USDT", text)


if __name__ == "__main__":
    unittest.main()
