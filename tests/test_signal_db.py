"""线上信号源直读 monitor.db 与 chartapi 不可用时的降级行为。"""
import json
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from cqt.chanlun import ChanlunClient, ChanlunError, MonitorSignalReader
from cqt.config import Config
from cqt.engine import Engine
from cqt.notify import Notifier
from tests.test_engine import FakeBroker, FakeMarket


def utc_text(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class SignalDbTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db_path = self.root / "monitor.db"
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            """CREATE TABLE signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bar_dt TEXT, created_at TEXT, symbol TEXT, interval TEXT,
                div_type TEXT, div_level TEXT, price REAL, ratio REAL,
                pushed INTEGER DEFAULT 0, source TEXT, message TEXT)""")
        conn.commit()
        conn.close()
        self.cfg = Config()
        self.cfg.root = self.root
        self.cfg.mode = "paper"
        self.cfg.initial_cash = 10000.0
        self.cfg.state_dir = "state"
        self.cfg.universe.symbols = ["BTCUSDT"]
        self.cfg.universe.intervals = ["15m"]
        self.cfg.signals.max_entries_per_day = 5
        self.cfg.risk.take_profit_rr = 2.0
        self.cfg.risk.trailing = "none"
        self.cfg.chanlun.skip_history_on_start = True
        self.cfg.chanlun.signal_source = "auto"
        self.cfg.chanlun.signals_db = str(self.db_path)
        self.cfg.notify.enabled = False
        self.cfg.snapshots.enabled = False
        self.cfg.tentative.enabled = False
        self.cfg.tentative.require_monitor_fx = False
        self.broker = FakeBroker({"BTCUSDT": 100.0})

    def insert_signal(self, sig_id: int, kind: str, *, bar_ts: int,
                      created_ts: int, pushed: int = 1,
                      symbol: str = "BTCUSDT", interval: str = "15m") -> None:
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            "INSERT INTO signals (id, bar_dt, created_at, symbol, interval,"
            " div_type, div_level, price, ratio, pushed, source, message)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (sig_id, utc_text(bar_ts), utc_text(created_ts), symbol, interval,
             kind, "bi", 100.0, 0.8, pushed, "realtime", "test"))
        conn.commit()
        conn.close()

    def make_engine(self) -> Engine:
        client = ChanlunClient("http://127.0.0.1:9", "yes", 0.1)

        def no_http(*args, **kwargs):
            raise ChanlunError("chartapi 不可用（测试）")

        client.signals = no_http  # type: ignore[method-assign]
        client.targets = no_http  # type: ignore[method-assign]
        engine = Engine(self.cfg, self.broker, market=FakeMarket(),
                        client=client, notifier=Notifier(self.cfg))
        engine.load_or_init()
        return engine

    def poll_until(self, engine: Engine, predicate, timeout: float = 2.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            engine._poll_signals(int(time.time()))
            if predicate():
                return
            time.sleep(0.02)
        self.fail("等待信号处理超时")


class MonitorSignalReaderTest(SignalDbTestBase):
    def test_reads_incremental_and_filters_pushed(self) -> None:
        now = int(time.time())
        self.insert_signal(10, "seg_buy1", bar_ts=now - 1800, created_ts=now)
        self.insert_signal(11, "seg_buy1", bar_ts=now - 900, created_ts=now,
                           pushed=0)
        self.insert_signal(12, "seg_sell1", bar_ts=now - 900, created_ts=now)
        reader = MonitorSignalReader(self.db_path, "yes")
        self.assertEqual(reader.latest_id(), 12)
        rows = reader.read_since(10)
        self.assertEqual([s.id for s in rows], [12])
        self.assertEqual(rows[0].side, "sell")
        self.assertTrue(rows[0].pushed)
        self.assertEqual(rows[0].bar_ts, now - 900)
        self.assertEqual(MonitorSignalReader(self.db_path, "all").read_since(10)[0].id, 11)

    def test_limit_and_symbol_filter(self) -> None:
        now = int(time.time())
        self.insert_signal(20, "seg_buy1", bar_ts=now - 900, created_ts=now,
                           symbol="BTCUSDT")
        self.insert_signal(21, "seg_buy1", bar_ts=now - 900, created_ts=now,
                           symbol="ETHUSDT")
        reader = MonitorSignalReader(self.db_path, "yes")
        rows = reader.read_since(19, limit=1)
        self.assertEqual([s.id for s in rows], [20])
        rows = reader.read_since(19, symbols={"ETHUSDT"})
        self.assertEqual([s.symbol for s in rows], ["ETHUSDT"])

    def test_missing_db_raises(self) -> None:
        with self.assertRaises(ChanlunError):
            MonitorSignalReader(self.root / "missing.db").latest_id()


class EngineSignalDbTest(SignalDbTestBase):
    def test_db_signal_opens_without_chartapi(self) -> None:
        now = int(time.time())
        self.insert_signal(1, "seg_buy1", bar_ts=now - 3600, created_ts=now - 3600)
        engine = self.make_engine()
        self.assertEqual(engine.state.last_signal_id, 1)
        self.assertEqual(engine._signal_mode, "db")
        engine._universe = ["BTCUSDT"]
        self.insert_signal(2, "seg_buy1", bar_ts=now - 900, created_ts=now)
        self.poll_until(engine, lambda: "BTCUSDT" in engine.state.positions)
        pos = engine.state.positions["BTCUSDT"]
        self.assertGreater(pos.qty, 0)
        self.assertEqual(engine.state.last_signal_id, 2)
        self.assertEqual(engine._signal_mode, "db")

    def test_no_universe_skips_entry_but_records_reason(self) -> None:
        now = int(time.time())
        self.insert_signal(1, "seg_buy1", bar_ts=now - 3600, created_ts=now - 3600)
        engine = self.make_engine()
        engine._universe = []  # 没有缓存且 chartapi 不可用
        self.insert_signal(2, "seg_buy1", bar_ts=now - 900, created_ts=now)
        self.poll_until(engine, lambda: engine.state.last_signal_id == 2)
        self.assertNotIn("BTCUSDT", engine.state.positions)
        events = [json.loads(x) for x in
                  (engine.signals_log.read_text(encoding="utf-8").splitlines())]
        self.assertTrue(any(e.get("signal", {}).get("id") == 2
                            and e.get("outcome") == "skip:no_universe"
                            for e in events))
        self.assertEqual(engine._signal_mode, "db")

    def test_exit_signal_works_with_empty_universe(self) -> None:
        now = int(time.time())
        self.insert_signal(1, "seg_buy1", bar_ts=now - 3600, created_ts=now - 3600)
        engine = self.make_engine()
        engine._universe = ["BTCUSDT"]
        self.insert_signal(2, "seg_buy1", bar_ts=now - 900, created_ts=now)
        self.poll_until(engine, lambda: "BTCUSDT" in engine.state.positions)
        engine._universe = []  # chartapi 掉线，标的池不可用
        self.insert_signal(3, "seg_sell1", bar_ts=now - 900, created_ts=now + 1)
        self.poll_until(engine, lambda: len(engine.state.trades) == 1)
        self.assertIn("BTCUSDT", engine.state.positions)
        self.assertEqual(len(engine.state.trades), 1)
        self.assertEqual(engine.state.trades[0].reason, "signal_reduce")
        self.assertTrue(engine.state.trades[0].partial)
        self.assertEqual(engine.state.last_signal_id, 3)


if __name__ == "__main__":
    unittest.main()
