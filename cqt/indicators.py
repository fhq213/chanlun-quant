"""纯函数技术指标（无第三方依赖）。

约定：输入按时间升序；输出与输入等长，warmup 区间为 None。
"""
from __future__ import annotations

from typing import Sequence


def ema(values: Sequence[float], period: int) -> list[float | None]:
    """指数移动平均（首值用前 period 个的 SMA 播种）。"""
    n = len(values)
    out: list[float | None] = [None] * n
    if period <= 0 or n < period:
        return out
    alpha = 2.0 / (period + 1)
    seed = sum(float(v) for v in values[:period]) / period
    out[period - 1] = seed
    prev = seed
    for i in range(period, n):
        prev = float(values[i]) * alpha + prev * (1 - alpha)
        out[i] = prev
    return out


def sma(values: Sequence[float], period: int) -> list[float | None]:
    n = len(values)
    out: list[float | None] = [None] * n
    if period <= 0 or n < period:
        return out
    window = sum(float(v) for v in values[:period])
    out[period - 1] = window / period
    for i in range(period, n):
        window += float(values[i]) - float(values[i - period])
        out[i] = window / period
    return out


def true_ranges(bars: Sequence[dict]) -> list[float]:
    """TR：首根用 high-low，其后 max(H-L, |H-Cprev|, |L-Cprev|)。"""
    out: list[float] = []
    prev_close: float | None = None
    for b in bars:
        h, l = float(b["h"]), float(b["l"])
        if prev_close is None:
            tr = h - l
        else:
            tr = max(h - l, abs(h - prev_close), abs(l - prev_close))
        out.append(tr)
        prev_close = float(b["c"])
    return out


def atr(bars: Sequence[dict], period: int = 14) -> list[float | None]:
    """Wilder ATR，与缠论项目 `atr_series` 的 Wilder 口径一致。"""
    n = len(bars)
    out: list[float | None] = [None] * n
    if period <= 0 or n < period:
        return out
    trs = true_ranges(bars)
    seed = sum(trs[:period]) / period
    out[period - 1] = seed
    prev = seed
    for i in range(period, n):
        prev = (prev * (period - 1) + trs[i]) / period
        out[i] = prev
    return out


def rsi(closes: Sequence[float], period: int = 14) -> list[float | None]:
    n = len(closes)
    out: list[float | None] = [None] * n
    if n <= period:
        return out
    gains = [0.0] * n
    losses = [0.0] * n
    for i in range(1, n):
        change = float(closes[i]) - float(closes[i - 1])
        gains[i] = max(change, 0.0)
        losses[i] = max(-change, 0.0)
    avg_gain = sum(gains[1:period + 1]) / period
    avg_loss = sum(losses[1:period + 1]) / period
    out[period] = 100.0 if avg_loss == 0 else 100.0 - 100.0 / (1 + avg_gain / avg_loss)
    for i in range(period + 1, n):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        out[i] = 100.0 if avg_loss == 0 else 100.0 - 100.0 / (1 + avg_gain / avg_loss)
    return out


def last_valid(series: Sequence[float | None]) -> float | None:
    for v in reversed(series):
        if v is not None:
            return float(v)
    return None
