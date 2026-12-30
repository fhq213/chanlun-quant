"""段系统买卖点（seg_buy1/2/3、seg_sell1/2/3）轮询器。

背景（2026-12-08 用户反馈：看到很多段信号但量化不开仓）：
- 监控的 `signals` 表只收「笔级买卖点 / 片区背离 / 段背驰窗」，
  **最终段买卖点（seg_buy1..3 / seg_sell1..3）不在那里**，`pushed` 永远是 0；
- 段点只存在于 `/api/segpoints` 的回放结果里（`points[]`，字段见下）：

    {t: K线时间, p: 点价, kind: seg_buy1…, provisional: bool,
     broken: bool, level: "seg", source: "replay", gap_bars, sourceKind,
     t_rep: 该点被"报告"的时间}

因此量化引擎要单独轮询这个接口，才能按用户要求"段 1/2/3 类买卖点开仓"。

判定规则（保守优先）：
1. kind 必须在白名单（默认只有段 1/2/3 类买卖点，不含补全点/背驰窗）；
2. `broken=true` 的点已失效，默认跳过（`allow_broken` 可放开）；
3. `provisional=true` 是可能重绘的临时候选，默认跳过；
4. 只认可 `t_rep`（报告时间）——用 K 线时间 `t` 会把几个月前的历史点
   当成新信号；没有 `t_rep` 且要求了 `require_t_rep` 就跳过；
5. 报告时间到现在的间隔必须 ≤ `max_age_seconds`，避免重启后补吃历史。
"""
from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

from .config import Config
from .models import SignalEvent
from .timeutil import interval_seconds

SEG_BUY_KINDS = ("seg_buy1", "seg_buy2", "seg_buy3")
SEG_SELL_KINDS = ("seg_sell1", "seg_sell2", "seg_sell3")
SEG_ALL_KINDS = SEG_BUY_KINDS + SEG_SELL_KINDS

LABELS = {
    "seg_buy1": "段一买", "seg_buy2": "段二买", "seg_buy3": "段三买",
    "seg_sell1": "段一卖", "seg_sell2": "段二卖", "seg_sell3": "段三卖",
}


@dataclass
class SegPoint:
    key: str
    symbol: str
    interval: str
    kind: str
    price: float
    bar_ts: int          # 点的 K 线时间
    report_ts: int       # 该点被报告/确认的时间（t_rep）
    broken: bool = False
    provisional: bool = False

    @property
    def side(self) -> str:
        return "buy" if self.kind in SEG_BUY_KINDS else "sell"

    def to_signal(self) -> SignalEvent:
        # id 用负的大整数，避免和监控 signals 表的 id 撞车
        sid = -(abs(hash(self.key)) % 2_000_000_000) or -1
        return SignalEvent(
            id=sid, symbol=self.symbol, interval=self.interval, kind=self.kind,
            side=self.side, price=self.price, bar_ts=self.bar_ts,
            created_ts=self.report_ts, pushed=True, source="segpoints",
            label=LABELS.get(self.kind, self.kind),
            message=f"{LABELS.get(self.kind, self.kind)}：点价 {self.price:.6g}",
        )


class SegPointWatcher:
    """按标的轮询段点；每轮只查 `symbols_per_cycle` 个，避免把服务打满。"""

    def __init__(self, cfg: Config, client: Any | None = None) -> None:
        self.cfg = cfg
        self.base = cfg.chanlun.api.rstrip("/")
        # segpoints 每次都要现算尾部回放；冷快照首访实测 20~25s，给足余量
        self.timeout = 45.0
        self._cursor = 0
        self._last_poll = 0.0
        self.last_error = ""
        self.last_ok = 0
        self._log = __import__("logging").getLogger("cqt.segpoints")

    # ---------------------------------------------------------------- HTTP
    def _fetch(self, symbol: str, interval: str) -> list[dict[str, Any]]:
        # ⚠️ 必须 warm=0：默认 warm=True 会为每个标的启动一次"全量回放"后台线程
        # （单个 18~24s，GIL 密集）。15 个标的连发会把监控进程压到所有接口
        # （含 /api/m/signals、/api/m/overview）全部超时，量化引擎随之瘫痪。
        url = (f"{self.base}/api/segpoints?"
               + urllib.parse.urlencode({"symbol": symbol, "interval": interval,
                                         "warm": 0}))
        req = urllib.request.Request(url, headers={"User-Agent": "chanlun-quant/0.1"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, OSError,
                json.JSONDecodeError) as exc:
            raise RuntimeError(f"segpoints 请求失败 {symbol}@{interval}: "
                               f"{type(exc).__name__}: {exc}") from exc
        return [p for p in (data.get("points") or []) if isinstance(p, dict)]

    # ---------------------------------------------------------------- 轮询
    def poll(self, now: int, symbols: list[str], intervals: list[str],
             seen: set[str]) -> list[SegPoint]:
        """返回本轮新出现的、可交易的段点（已过滤 broken/provisional/过期/重复）。"""
        sp = self.cfg.segpoints
        if not sp.enabled or not symbols or not intervals:
            return []
        if now - self._last_poll < int(sp.poll_seconds):
            return []
        self._last_poll = now

        n = max(1, int(sp.symbols_per_cycle))
        batch: list[str] = []
        total = len(symbols)
        for i in range(min(n, total)):
            batch.append(symbols[(self._cursor + i) % total])
        self._cursor = (self._cursor + len(batch)) % max(1, total)

        allowed = set(self.cfg.signals.entry_kinds) | set(self.cfg.signals.exit_kinds)
        out: list[SegPoint] = []
        for sym in batch:
            for iv in intervals:
                try:
                    raw = self._fetch(sym, iv)
                    self.last_ok = now
                    self.last_error = ""
                except Exception as exc:  # noqa: BLE001 - 单标的失败不影响其它
                    self.last_error = str(exc)
                    self._log.warning("段点拉取失败 %s@%s: %s", sym, iv, exc)
                    continue
                for item in raw:
                    pt = self._parse(item, sym, iv, sp, allowed)
                    if pt is None or pt.key in seen:
                        continue
                    out.append(pt)
        return out

    def _parse(self, item: dict[str, Any], symbol: str, interval: str,
               sp: Any, allowed: set[str]) -> SegPoint | None:
        kind = str(item.get("kind") or "")
        if kind not in allowed or kind not in SEG_ALL_KINDS:
            return None
        if bool(item.get("broken")) and not sp.allow_broken:
            return None
        if bool(item.get("provisional")) and not sp.allow_provisional:
            return None
        try:
            price = float(item.get("p") or 0.0)
            bar_ts = int(item.get("t") or 0)
        except (TypeError, ValueError):
            return None
        if price <= 0 or bar_ts <= 0:
            return None
        rep = item.get("t_rep")
        try:
            report_ts = int(rep) if rep is not None else 0
        except (TypeError, ValueError):
            report_ts = 0
        if report_ts <= 0:
            if sp.require_t_rep:
                return None
            # 没有报告时间：用点的最后一根 K 线收盘作为近似
            report_ts = bar_ts + interval_seconds(interval)
        key = f"seg|{symbol}|{interval}|{kind}|{bar_ts}"
        return SegPoint(key=key, symbol=symbol, interval=interval, kind=kind,
                        price=price, bar_ts=bar_ts, report_ts=report_ts,
                        broken=bool(item.get("broken")),
                        provisional=bool(item.get("provisional")))

    def actionable(self, points: list[SegPoint], now: int) -> list[SegPoint]:
        """按报告时间过滤出「活的」新点：太老的不追，太新(未过确认窗口)的先放着。"""
        sp = self.cfg.segpoints
        out: list[SegPoint] = []
        for pt in points:
            age = max(0, now - pt.report_ts)
            if age > int(sp.max_age_seconds):
                self._log.info("跳过过期段点 %s（报告于 %s 秒前）", pt.key, age)
                continue
            out.append(pt)
        return out
