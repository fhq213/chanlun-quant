import time
import unittest

from cqt.config import Config
from cqt.segpoints import SegPointWatcher


def make_watcher(points_by_symbol, **cfg_kw):
    cfg = Config()
    cfg.segpoints.enabled = True
    cfg.segpoints.poll_seconds = 0
    cfg.segpoints.symbols_per_cycle = 4
    cfg.segpoints.max_age_seconds = 1800
    cfg.segpoints.allow_provisional = False
    cfg.segpoints.allow_broken = False
    cfg.segpoints.require_t_rep = True
    for k, v in cfg_kw.items():
        setattr(cfg.segpoints, k, v)
    w = SegPointWatcher(cfg)
    w._fetch = lambda symbol, interval: points_by_symbol.get(symbol, [])
    return w


def point(kind="seg_buy1", price=100.0, bar_offset=-3600, rep_offset=-60,
          broken=False, provisional=False):
    now = int(time.time())
    return {"t": now + bar_offset, "p": price, "kind": kind,
            "broken": broken, "provisional": provisional,
            "t_rep": now + rep_offset}


class SegPointWatchTest(unittest.TestCase):
    def test_buy_and_sell_points_parsed(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point("seg_buy1"), point("seg_sell1")]})
        got = w.poll(now, ["BTCUSDT"], ["15m"], set())
        kinds = sorted(p.kind for p in got)
        self.assertEqual(kinds, ["seg_buy1", "seg_sell1"])

    def test_broken_skipped(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point(broken=True)]})
        self.assertEqual(w.poll(now, ["BTCUSDT"], ["15m"], set()), [])

    def test_provisional_skipped(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point(provisional=True)]})
        self.assertEqual(w.poll(now, ["BTCUSDT"], ["15m"], set()), [])

    def test_kind_not_in_whitelist(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point("seg_fill_buy")]})
        self.assertEqual(w.poll(now, ["BTCUSDT"], ["15m"], set()), [])

    def test_stale_report_skipped(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point(rep_offset=-7200)]})
        raw = w.poll(now, ["BTCUSDT"], ["15m"], set())
        self.assertEqual(len(raw), 1)
        self.assertEqual(w.actionable(raw, now), [])

    def test_missing_t_rep_skipped(self):
        now = int(time.time())
        p = point()
        p.pop("t_rep")
        w = make_watcher({"BTCUSDT": [p]})
        self.assertEqual(w.poll(now, ["BTCUSDT"], ["15m"], set()), [])

    def test_seen_dedup(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point()]})
        first = w.poll(now, ["BTCUSDT"], ["15m"], set())
        self.assertEqual(len(first), 1)
        second = w.poll(now + 1, ["BTCUSDT"], ["15m"], {first[0].key})
        self.assertEqual(second, [])

    def test_rotation_limits_symbols(self):
        now = int(time.time())
        w = make_watcher({s: [point()] for s in ("AUSDT", "BUSDT", "CUSDT", "DUSDT", "EUSDT")})
        syms = ["AUSDT", "BUSDT", "CUSDT", "DUSDT", "EUSDT"]
        got = w.poll(now, syms, ["15m"], set())
        self.assertLessEqual(len(got), 4)

    def test_signal_mapping(self):
        now = int(time.time())
        w = make_watcher({"BTCUSDT": [point(kind="seg_buy3", price=123.0)]})
        pts = w.poll(now, ["BTCUSDT"], ["15m"], set())
        sig = pts[0].to_signal()
        self.assertEqual(sig.kind, "seg_buy3")
        self.assertEqual(sig.side, "buy")
        self.assertEqual(sig.source, "segpoints")
        self.assertTrue(sig.pushed)
        self.assertEqual(sig.price, 123.0)


if __name__ == "__main__":
    unittest.main()
