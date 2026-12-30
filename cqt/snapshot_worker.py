"""异步 K 线快照队列。

为什么需要它
------------
平仓时生成快照要取 K 线、取 /api/structures，还要起 chanlun_frame.py 子进程
（最坏 180 秒）。如果放在引擎主循环里同步做，止损/止盈/新信号全部被阻塞。
这里用单后台线程串行处理，主循环只入队、取结果，永远不等待网络或子进程。

主循环仍然是 state.json 的唯一写入者：worker 只调用 TradeSnapshotter，
把结果放回队列；engine 在下一轮 drain 后更新 trade.chart_path / snapshot_complete。
"""
from __future__ import annotations

import logging
import queue
import threading
from typing import Any, Callable

log = logging.getLogger("cqt.snapshot_worker")


class SnapshotWorker:
    def __init__(self, snapshotter: Any) -> None:
        self.snapshotter = snapshotter
        self._in: queue.Queue = queue.Queue()
        self._out: queue.Queue = queue.Queue()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="cqt-snapshot", daemon=True)
        self._thread.start()

    def submit(self, key: str, trade_dict: dict[str, Any]) -> None:
        if self._stop.is_set():
            return
        self._in.put((key, dict(trade_dict)))

    def drain(self) -> list[tuple[str, str | None, bool, str]]:
        """非阻塞取已完成结果：(key, chart_path, snapshot_complete, error)。"""
        out: list[tuple[str, str | None, bool, str]] = []
        while True:
            try:
                out.append(self._out.get_nowait())
            except queue.Empty:
                break
        return out

    def pending_count(self) -> int:
        return self._in.qsize()

    def stop(self) -> None:
        self._stop.set()
        try:
            self._in.put_nowait(("__stop__", {}))
        except Exception:  # noqa: BLE001
            pass

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                key, trade_dict = self._in.get()
            except Exception:  # noqa: BLE001
                continue
            if key == "__stop__":
                break
            path: str | None = None
            complete = False
            error = ""
            try:
                path = self.snapshotter.capture(trade_dict)
                complete = bool(trade_dict.get("snapshot_complete"))
                if not path:
                    error = "capture_returned_none"
            except Exception as exc:  # noqa: BLE001 - 快照失败绝不影响交易
                error = f"{type(exc).__name__}: {exc}"
                log.warning("异步快照失败 %s: %s", key, error)
            try:
                self._out.put((key, path, complete, error))
            except Exception:  # noqa: BLE001
                pass
