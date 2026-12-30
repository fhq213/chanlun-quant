"""人工操作留痕：请求、执行结果、行情上下文与 CLI 元数据。"""
from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path

import run as cli
from cqt import oplog
from cqt.config import Config
from test_futures import FuturesEngineTest, signal


class UserOpsEngineTest(FuturesEngineTest):
    def _ops_dir(self) -> Path:
        return oplog.ops_dir_for(self.cfg.root)

    def test_adjust_with_metadata_records_result(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        meta = {"op_id": "op-test-adjust", "requested_ts": time.time(),
                "source": "mobile_adjust",
                "context": {"price": 100.0, "equity": 10000.0,
                            "position": {"symbol": "BTCUSDT"}}}
        path = self.cfg.state_path.parent / "adjust.json"
        path.write_text(json.dumps({"symbol": "BTCUSDT", "stop": 95.0,
                                    "_op": meta}), encoding="utf-8")
        self.engine.run_once()
        results = oplog.read_jsonl(self._ops_dir() / "results.jsonl")
        self.assertEqual(len(results), 1)
        rec = results[0]
        self.assertEqual(rec["op_id"], "op-test-adjust")
        self.assertEqual(rec["source"], "mobile_adjust")
        self.assertTrue(rec["accepted"])
        self.assertAlmostEqual(rec["after"]["stop"], 95.0)
        self.assertNotAlmostEqual(rec["before"]["stop"], rec["after"]["stop"])
        self.assertTrue(rec["position_id"].startswith("BTCUSDT|"))
        self.assertEqual(rec["action"], "adjust")

    def test_close_with_metadata_records_trade(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        meta = {"op_id": "op-test-close", "requested_ts": time.time(),
                "source": "mobile_close", "context": {"price": 100.0}}
        path = self.cfg.state_path.parent / "manual.json"
        path.write_text(json.dumps({
            "symbols": ["BTCUSDT"], "reason": "manual",
            "_ops": {"BTCUSDT": meta}}, ensure_ascii=False), encoding="utf-8")
        self.engine.run_once()
        results = oplog.read_jsonl(self._ops_dir() / "results.jsonl")
        self.assertEqual(len(results), 1)
        rec = results[0]
        self.assertEqual(rec["action"], "close")
        self.assertEqual(rec["source"], "mobile_close")
        self.assertTrue(rec["accepted"])
        self.assertIsInstance(rec["trade"], dict)
        self.assertEqual(rec["trade"]["reason"], "manual")
        self.assertTrue(rec["before"])
        self.assertFalse(rec["after"])
        self.assertTrue(rec["position_id"].startswith("BTCUSDT|"))

    def test_adjust_reject_records_result(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        meta = {"op_id": "op-test-reject", "requested_ts": time.time(),
                "source": "mobile_adjust", "context": {}}
        path = self.cfg.state_path.parent / "adjust.json"
        path.write_text(json.dumps({"symbol": "BTCUSDT", "stop": 105.0,
                                    "_op": meta}), encoding="utf-8")
        self.engine.run_once()
        results = oplog.read_jsonl(self._ops_dir() / "results.jsonl")
        self.assertEqual(len(results), 1)
        rec = results[0]
        self.assertFalse(rec["accepted"])
        self.assertIn("必须低于现价", rec["error"])
        self.assertEqual(rec["error_code"], "validation_failed")
        self.assertTrue(rec["before"])
        self.assertTrue(rec["after"])

    def test_direct_command_fallback_creates_request(self) -> None:
        self.client.items = [signal("seg_buy1", "buy", 1)]
        self.engine.run_once()
        path = self.cfg.state_path.parent / "adjust.json"
        path.write_text(json.dumps({"symbol": "BTCUSDT", "stop": 96.0}),
                        encoding="utf-8")
        self.engine.run_once()
        reqs = oplog.read_jsonl(self._ops_dir() / "requests.jsonl")
        results = oplog.read_jsonl(self._ops_dir() / "results.jsonl")
        self.assertEqual(len(reqs), 1)
        self.assertEqual(reqs[0]["source"], "engine_fallback")
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["op_id"], reqs[0]["op_id"])

    def test_close_missing_position_records_rejection(self) -> None:
        meta = {"op_id": "op-test-missing", "requested_ts": time.time(),
                "source": "mobile_close", "context": {}}
        path = self.cfg.state_path.parent / "manual.json"
        path.write_text(json.dumps({
            "symbols": ["ETHUSDT"], "reason": "manual",
            "_ops": {"ETHUSDT": meta}}, ensure_ascii=False), encoding="utf-8")
        self.engine.run_once()
        results = oplog.read_jsonl(self._ops_dir() / "results.jsonl")
        self.assertEqual(len(results), 1)
        self.assertFalse(results[0]["accepted"])
        self.assertEqual(results[0]["error_code"], "no_position")


class ContextCaptureTest(unittest.TestCase):
    class FakeClient:
        def klines(self, symbol, interval="15m", limit=300, end=None):
            sec = {"1m": 60, "5m": 300, "15m": 900, "3m": 180}.get(interval, 300)
            base = int(end or 0) - sec * 5
            return {"bars": [
                {"t": base + i * sec, "o": 100, "h": 101, "l": 99,
                 "c": 100.5, "v": 1} for i in range(5)]}

        def structures(self, symbol, interval="15m"):
            return {"symbol": symbol, "interval": interval, "fx": [],
                    "macd": {"dif": [1, 2, 3]}}

    def test_capture_context_frames_and_trimmed_structures(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ts = time.time()
            out = oplog.capture_context(
                self.FakeClient(), tmp, "op-ctx", "BTCUSDT", "3m", ts,
                lookahead=False)
            path = Path(tmp) / "contexts" / "op-ctx.json"
            self.assertTrue(path.exists())
            self.assertEqual(set(out["frames"]), {"1m", "5m", "15m", "3m"})
            self.assertIsNotNone(out["structures"])
            self.assertNotIn("macd", out["structures"])
            self.assertTrue(out["structures"].get("macd_omitted"))
            self.assertEqual(out["errors"], [])

    def test_backfill_lookahead_and_frame_subset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ts = time.time() - 3600
            out = oplog.capture_context(
                self.FakeClient(), tmp, "op-ctx2", "BTCUSDT", "15m", ts,
                lookahead=True, structures=False, frames={"5m", "15m"})
            self.assertEqual(set(out["frames"]), {"5m", "15m"})
            self.assertIsNone(out["structures"])
            self.assertGreater(out["frames"]["15m"]["after"], 0)


class CliOpsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = Config()
        self.cfg.root = Path(self.tmp.name)
        self.cfg.notify.enabled = False
        self.cfg.snapshots.enabled = False
        self.cfg.state_path.parent.mkdir(parents=True, exist_ok=True)
        state = {"positions": {
            "BTCUSDT": {"symbol": "BTCUSDT", "qty": 1, "entry_price": 100,
                        "entry_ts": int(time.time()) - 60, "interval": "15m",
                        "kind": "seg_buy1", "stop": 90, "take_profit": 130,
                        "side": "long", "leverage": 3, "margin": 33}}}
        self.cfg.state_path.write_text(json.dumps(state), encoding="utf-8")
        self.cfg.status_path.write_text(json.dumps({
            "equity": 10000, "cash": 9000,
            "positions": [{"symbol": "BTCUSDT", "price": 100,
                           "stop": 90, "take_profit": 130}]}),
            encoding="utf-8")
        self.ops_dir = oplog.ops_dir_for(self.cfg.root)
        self.env = os.environ.pop("CQT_OPS_DIR", None)
        self.addCleanup(lambda: os.environ.__setitem__("CQT_OPS_DIR", self.env)
                        if self.env is not None else None)

    def test_cli_adjust_embeds_meta_and_records_request(self) -> None:
        rc = cli.cmd_adjust(self.cfg, "BTCUSDT", 95.0, None)
        self.assertEqual(rc, 0)
        cmd = json.loads((self.cfg.state_path.parent / "adjust.json").read_text())
        self.assertEqual(cmd["stop"], 95.0)
        self.assertEqual(cmd["_op"]["source"], "cli_adjust")
        reqs = oplog.read_jsonl(self.ops_dir / "requests.jsonl")
        self.assertEqual(len(reqs), 1)
        self.assertTrue(reqs[0]["accepted"])
        self.assertEqual(reqs[0]["op_id"], cmd["_op"]["op_id"])
        self.assertEqual(reqs[0]["context"]["position"]["symbol"], "BTCUSDT")

    def test_cli_adjust_missing_position_records_rejected_request(self) -> None:
        rc = cli.cmd_adjust(self.cfg, "ETHUSDT", 95.0, None)
        self.assertEqual(rc, 2)
        reqs = oplog.read_jsonl(self.ops_dir / "requests.jsonl")
        self.assertEqual(len(reqs), 1)
        self.assertFalse(reqs[0]["accepted"])
        self.assertEqual(reqs[0]["error"], "no_position")
        self.assertFalse((self.cfg.state_path.parent / "adjust.json").exists())

    def test_cli_close_embeds_ops_metadata(self) -> None:
        rc = cli.cmd_close(self.cfg, ["BTCUSDT", "ETHUSDT"], "manual")
        self.assertEqual(rc, 0)
        cmd = json.loads((self.cfg.state_path.parent / "manual.json").read_text())
        self.assertEqual(cmd["symbols"], ["BTCUSDT"])
        self.assertIn("BTCUSDT", cmd["_ops"])
        self.assertEqual(cmd["_ops"]["BTCUSDT"]["source"], "cli_close")
        reqs = oplog.read_jsonl(self.ops_dir / "requests.jsonl")
        self.assertEqual(len(reqs), 2)
        by_sym = {r["symbol"]: r for r in reqs}
        self.assertTrue(by_sym["BTCUSDT"]["accepted"])
        self.assertFalse(by_sym["ETHUSDT"]["accepted"])
        self.assertEqual(by_sym["ETHUSDT"]["error"], "no_position")


if __name__ == "__main__":
    unittest.main()
