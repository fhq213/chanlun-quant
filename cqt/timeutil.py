"""时间工具：全系统内部统一用「UTC 秒级时间戳」，展示时再转北京时间。"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))
UTC = timezone.utc

INTERVAL_SECONDS: dict[str, int] = {
    "1s": 1, "1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800,
    "1h": 3600, "2h": 7200, "4h": 14400, "6h": 21600, "8h": 28800,
    "12h": 43200, "1d": 86400, "3d": 259200, "1w": 604800, "1M": 2592000,
}


def now_ts() -> int:
    return int(time.time())


def parse_utc(text: str) -> int:
    """解析 `2026-11-26 15:29:57`（UTC）为时间戳；解析失败返回 0。"""
    text = str(text or "").strip()
    if not text:
        return 0
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return int(datetime.strptime(text, fmt).replace(tzinfo=UTC).timestamp())
        except ValueError:
            continue
    return 0


def fmt_cst(ts: int | float | None, fmt: str = "%m-%d %H:%M:%S") -> str:
    if not ts:
        return "-"
    return datetime.fromtimestamp(float(ts), CST).strftime(fmt)


def fmt_utc(ts: int | float | None, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    if not ts:
        return "-"
    return datetime.fromtimestamp(float(ts), UTC).strftime(fmt)


def interval_seconds(interval: str) -> int:
    return INTERVAL_SECONDS.get(str(interval), 0) or 300


def floor_bar(ts: int, interval: str) -> int:
    sec = interval_seconds(interval)
    return int(ts) // sec * sec


def human_duration(seconds: int | float) -> str:
    seconds = int(seconds)
    if seconds < 0:
        seconds = 0
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"
    return f"{seconds // 86400}d{(seconds % 86400) // 3600:02d}h"
