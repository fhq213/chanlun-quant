import time
import unittest

from cqt.snapshot_worker import SnapshotWorker


class SnapshotWorkerTest(unittest.TestCase):
    def test_submit_is_non_blocking_and_returns_result(self) -> None:
        class Slow:
            def __init__(self):
                self.calls = 0

            def capture(self, trade):
                self.calls += 1
                time.sleep(0.15)
                trade["snapshot_complete"] = False
                return "trades/x.png"

        snap = Slow()
        w = SnapshotWorker(snap)
        try:
            t0 = time.time()
            w.submit("k1", {"symbol": "BTCUSDT"})
            self.assertLess(time.time() - t0, 0.08)  # 入队不等待 capture
            deadline = time.time() + 2
            results = []
            while time.time() < deadline and not results:
                results = w.drain()
                time.sleep(0.01)
            self.assertEqual(len(results), 1)
            key, path, complete, error = results[0]
            self.assertEqual(key, "k1")
            self.assertEqual(path, "trades/x.png")
            self.assertFalse(complete)
            self.assertEqual(error, "")
            self.assertEqual(snap.calls, 1)
        finally:
            w.stop()


if __name__ == "__main__":
    unittest.main()
