"""信号 → 交易意图。

只做「翻译和基本过滤」，不碰仓位/资金；组合级限制由 risk.py + engine.py 负责。
默认只交易缠论监测服务实际推送过的信号（pushed=yes），并可用 kind 白名单进一步收紧。
"""
from __future__ import annotations

from .config import Config
from .models import Intent, SignalEvent
from .timeutil import interval_seconds


class SignalRules:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.entry_kinds = set(cfg.signals.entry_kinds)
        self.exit_kinds = set(cfg.signals.exit_kinds)
        self.cancel_kinds = set(cfg.signals.cancel_kinds)
        self.intervals = set(cfg.universe.intervals)

    def basic_ok(self, sig: SignalEvent) -> tuple[bool, str]:
        if not sig.symbol or sig.price <= 0:
            return False, "invalid_signal"
        if sig.interval not in self.intervals:
            return False, "interval_not_traded"
        if self.cfg.signals.require_pushed and not sig.pushed:
            return False, "not_pushed"
        return True, "ok"

    def kind_action(self, kind: str, side: str = "") -> str | None:
        if self.cfg.market_type == "futures":
            # 合约双向：买点开多，卖点开空
            if kind in self.entry_kinds and (not side or side == "buy"):
                return "open_long"
            if kind in self.exit_kinds and (not side or side == "sell"):
                return "open_short"
            if kind in self.cancel_kinds:
                return "cancel"
            return None
        if kind in self.entry_kinds:
            return "open_long"
        if kind in self.exit_kinds:
            return "close_long"
        if kind in self.cancel_kinds:
            return "cancel"
        return None

    def intent_for(self, sig: SignalEvent, now_ts: int) -> Intent | None:
        ok, reason = self.basic_ok(sig)
        if not ok:
            return None
        action = self.kind_action(sig.kind, sig.side)
        if action is None:
            return None
        max_age = int(self.cfg.chanlun.signal_max_age_seconds)
        age = max(0, now_ts - sig.created_ts)
        bar_age = max(0, now_ts - (sig.bar_ts + interval_seconds(sig.interval)))
        if action in ("open_long", "open_short"):
            if age > max_age:
                return None
            if bar_age < self.cfg.signals.min_bar_age_seconds:
                return None
        else:
            # 离场信号稍宽松：只要不是“开仓之前就存在”的旧事件就认
            if age > max(max_age * 4, 7200):
                return None
        return Intent(action=action, symbol=sig.symbol, reason=f"{sig.kind}:{sig.label}",
                      signal_id=sig.id, kind=sig.kind, interval=sig.interval)

    def max_hold_seconds(self, interval: str) -> int:
        # 空配置或缺该周期 = 不设超时（0 秒表示不限）
        hours = float(self.cfg.risk.max_hold_hours.get(interval, 0) or 0)
        return int(hours * 3600)
