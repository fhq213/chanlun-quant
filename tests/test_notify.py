import json
import tempfile
import unittest
from pathlib import Path

from cqt.config import Config
from cqt.notify import Notifier


class TestNotifier(unittest.TestCase):
    def test_send_writes_queue_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config()
            cfg.notify.enabled = True
            cfg.notify.queue_dir = str(Path(tmp) / "notify")
            cfg.notify.sound = True
            n = Notifier(cfg)
            path = n.send("测试标题", "第一行\n第二行", high=True,
                          open_url="http://127.0.0.1:8765/m/")
            self.assertIsNotNone(path)
            data = json.loads(Path(path).read_text(encoding="utf-8"))
            self.assertEqual(data["title"], "测试标题")
            self.assertEqual(data["priority"], "high")
            self.assertTrue(data["sound"])
            self.assertIn("open_url", data)

    def test_disabled_writes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config()
            cfg.notify.enabled = False
            cfg.notify.queue_dir = str(Path(tmp) / "notify")
            n = Notifier(cfg)
            self.assertIsNone(n.send("x", "y"))
            self.assertFalse(Path(cfg.notify.queue_dir).exists())

    def test_url_uses_chanlun_chart(self) -> None:
        cfg = Config()
        cfg.notify.enabled = False
        cfg.notify.open_url_base = ""
        cfg.chanlun.api = "http://127.0.0.1:8765"
        n = Notifier(cfg)
        self.assertEqual(n._url("BTCUSDT", "15m"),
                         "http://127.0.0.1:8765/m/#/chart/BTCUSDT/15m")


if __name__ == "__main__":
    unittest.main()
