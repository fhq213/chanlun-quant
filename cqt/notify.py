"""dsh-go 通知：复用缠论项目现成的通知队列桥。

链路（已在 /opt/chanlun 里常驻）：
    本模块写 JSON → /opt/chanlun-bridge/notify/*.json
    → notify_bridge.py 轮询 → DSH Go 手机桥 → 系统通知栏（高优先级 + 声音）

桥会「发成功才删文件」，所以本模块只负责原子写入，失败重试交给桥。
"""
from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from .config import Config
from .models import Position, Trade

log = logging.getLogger("cqt.notify")


class Notifier:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.queue = Path(cfg.notify.queue_dir)
        self.enabled = bool(cfg.notify.enabled)
        if self.enabled:
            try:
                self.queue.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                log.warning("通知队列目录不可用（关闭通知）: %s", exc)
                self.enabled = False
        self._last_error_notify = 0.0

    # ------------------------------------------------------------------
    def send(self, title: str, body: str, high: bool = False,
             open_url: str = "") -> str | None:
        if not self.enabled:
            log.info("[notify-off] %s | %s", title, body.replace("\n", " / "))
            return None
        payload: dict[str, Any] = {
            "title": title[:80],
            "body": body[:1800],
            "priority": "high" if high else "normal",
            "sound": bool(self.cfg.notify.sound),
        }
        if open_url:
            payload["open_url"] = open_url
        name = f"cqt-{time.time_ns()}-{os.getpid()}.json"
        target = self.queue / name
        tmp = self.queue / (name + ".tmp")
        try:
            tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, target)
            log.info("[notify] %s", title)
            return str(target)
        except OSError as exc:
            log.error("通知写入失败: %s", exc)
            return None

    def trade_open(self, pos: Position, equity: float, mode: str) -> None:
        url = self._url(pos.symbol, pos.interval)
        short = getattr(pos, "side", "long") == "short"
        weight = float(getattr(pos, "risk_weight", 1.0) or 1.0)
        self.send(
            f"{'🔴' if short else '🟢'} 开{'空' if short else '多'} {pos.symbol} {pos.interval}",
            (f"信号: {pos.kind}\n"
             f"成交: {pos.qty:g} @ {pos.entry_price:.6g}\n"
             f"权重: {weight:.2f}（风险预算倍数）\n"
             f"止损: {pos.stop:.6g}｜止盈: {pos.take_profit:.6g}\n"
             f"保证金: {float(getattr(pos, 'margin', 0) or 0):.2f} USDT"
             f"（{float(getattr(pos, 'leverage', 1) or 1):g}x）\n"
             f"权益: {equity:.2f} USDT（{mode}）"),
            high=True, open_url=url)

    def trade_add(self, pos: Position, leg: Any, equity: float, mode: str) -> None:
        short = getattr(pos, "side", "long") == "short"
        self.send(
            f"➕ 加{'空' if short else '多'} {pos.symbol} {pos.interval}",
            (f"信号: {getattr(leg, 'kind', '')}\n"
             f"成交: {float(getattr(leg, 'qty', 0)):g} @ "
             f"{float(getattr(leg, 'entry_price', 0)):.6g}\n"
             f"本次权重: {float(getattr(leg, 'weight', 0)):.2f}｜"
             f"总权重: {float(getattr(pos, 'risk_weight', 0)):.2f}\n"
             f"止损: {pos.stop:.6g}｜止盈: {pos.take_profit:.6g}\n"
             f"权益: {equity:.2f} USDT（{mode}）"),
            high=False, open_url=self._url(pos.symbol, pos.interval))

    def trade_close(self, trade: Trade, equity: float, mode: str) -> None:
        emoji = "✅" if trade.pnl >= 0 else "🔴"
        short = getattr(trade, "side", "long") == "short"
        partial = bool(getattr(trade, "partial", False))
        url = self._url(trade.symbol, trade.interval)
        action = "减" if partial else "平"
        remaining = float(getattr(trade, "remaining_qty", 0) or 0)
        extra = f"｜剩余 {remaining:g}" if partial else ""
        self.send(
            f"{emoji} {action}{'空' if short else '多'} {trade.symbol} {trade.reason}",
            (f"出场: {trade.exit_price:.6g}｜持仓 {trade.hold_seconds / 60:.0f} 分钟\n"
             f"盈亏: {trade.pnl:+.2f} USDT（{trade.pnl_pct:+.2f}%｜{trade.r_multiple:+.2f}R）\n"
             f"数量: {trade.qty:g}{extra}\n"
             f"权益: {equity:.2f} USDT（{mode}）"),
            high=False, open_url=url)

    def alert(self, title: str, body: str, high: bool = True) -> None:
        self.send(title, body, high=high)

    def error_throttled(self, title: str, body: str, min_gap: float = 600.0) -> None:
        now = time.time()
        if now - self._last_error_notify >= min_gap:
            self._last_error_notify = now
            self.send(title, body, high=False)

    def _url(self, symbol: str, interval: str) -> str:
        if self.cfg.notify.open_url_base:
            return self.cfg.notify.open_url_base.rstrip("/")
        if not symbol:
            return ""
        return (f"{self.cfg.chanlun.api}/m/#/chart/{symbol}"
                f"{('/' + interval) if interval else ''}")
