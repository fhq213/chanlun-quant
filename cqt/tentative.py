"""暂定买点 → 确认层。

背景
----
监控端会把「笔/段买卖点」的**暂定点**先推成通知（标题带“暂定预警”），
大多数随后会被否证/作废；只有少数最终确认。最终确认点才会写入 `signals` 表，
由 engine 的正常信号链路处理。用户希望“不等最终确认、但也不能见到暂定就冲”，
所以在两者之间加一层：

    暂定买点通知 → 等 N 根完整 K 线 → 要求：
      1) 期间最低价没有跌破信号价（可配置容差）；
      2) 最新收盘价高于信号价（可配置最小幅度）；
      3) 可要求收盘也站上信号 K 线高点；
      4) 期间若收到该点的“已作废/已撤销”通知，直接放弃。

数据源是监控端的本地通知 JSON（`/opt/chanlun-bridge/{notify,sent}`），
不解析日志、不改监控代码；通知文件名唯一，用 seen 集合去重。

注意
----
- 只有“买方向”的暂定点会被本层处理；卖点/取消点不在这里开仓。
- 只处理配置里的 `entry_kinds`（当前 buy1/2/3、seg_buy1/2/3）和 `universe` 内的现货。
- 本层确认后仍然走 engine 的 `_try_open`，所以止损/止盈/仓位/冷却全部一致。
"""
from __future__ import annotations

import json
import logging
import os
import re
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import Config
from .market import Market
from .timeutil import interval_seconds

log = logging.getLogger("cqt.tentative")

CST = timezone(timedelta(hours=8))
STATE_VERSION = 1
MAX_SEEN = 5000

# 标题里的中文买卖点 → 内部 kind（先匹配段级，再匹配笔级）
_KIND_TITLES = (
    # 2026-12-19：段顶/底背驰是「背驰预警」，不是段一买/段一卖点。标题里带
    # 「=段一卖」只是提示等价关系，不能被 _KIND_TITLES 的「段一卖」误匹配成开仓点。
    ("段顶背驰", "seg_top"), ("段底背驰", "seg_bot"),
    # 2026-12-17 监控 R121：盘整背驰候选；量化不交易，但要识别出来（不能被当成段一买/卖）
    ("盘整背驰·买", "seg_cons_buy"), ("盘整背驰·卖", "seg_cons_sell"),
    ("段三买", "seg_buy3"), ("段二买", "seg_buy2"), ("段一买", "seg_buy1"),
    ("段三卖", "seg_sell3"), ("段二卖", "seg_sell2"), ("段一卖", "seg_sell1"),
    ("三买", "buy3"), ("二买", "buy2"), ("一买", "buy1"),
    ("三卖", "sell3"), ("二卖", "sell2"), ("一卖", "sell1"),
)

_SELL_KINDS = ("seg_sell1", "seg_sell2", "seg_sell3",
               "seg_cons_sell", "seg_top", "seg_win_top", "zone_top",
               "sell1", "sell2", "sell3", "top")


def side_of_kind(kind: str) -> str:
    """点类型 → 方向：卖点做空/平多，其余做多。"""
    return "sell" if str(kind or "") in _SELL_KINDS else "buy"


@dataclass
class Candidate:
    key: str
    symbol: str
    interval: str
    kind: str
    price: float
    signal_bar_ts: int
    confirm_at: int
    deadline: int
    created_ts: int
    title: str = ""
    side: str = "buy"
    fx_retries: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Candidate":
        fields = set(cls.__dataclass_fields__)  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in data.items() if k in fields})


def _clean(text: str) -> str:
    text = re.sub(r"<[^>]+>", " ", str(text or ""))
    return re.sub(r"[ \t\r]+", " ", text).strip()


def _kind_from_title(title: str) -> str | None:
    # 2026-12-17 R121：盘整背驰候选单独识别；即使标题写成
    # 「盘整背驰（=段一卖）」也不能再被当成 seg_sell1/seg_buy1。
    if "盘整背驰" in title:
        if "卖" in title:
            return "seg_cons_sell"
        if "买" in title:
            return "seg_cons_buy"
    for cn, kind in _KIND_TITLES:
        if cn in title:
            return kind
    return None


def _field(body: str, name: str) -> str | None:
    m = re.search(name + r"\s*[:：]\s*([^\s|（(<]+)", body)
    return m.group(1) if m else None


def _parse_cst(text: str) -> int | None:
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=CST)
            return int(dt.timestamp())
        except ValueError:
            continue
    return None


def _parse_bar_ts(body: str) -> int | None:
    m = re.search(r"信号K线\s*[:：]\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2}(?::\d{2})?)", body)
    return _parse_cst(m.group(1)) if m else None


def _parse_trigger_ts(body: str) -> int | None:
    m = re.search(r"触发时间\s*[:：]\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2}(?::\d{2})?)", body)
    return _parse_cst(m.group(1)) if m else None


def parse_payload(payload: dict[str, Any], file_ts: float = 0.0) -> dict[str, Any] | None:
    """解析一条通知。返回 tentative / void 事件；不相关返回 None。"""
    title = _clean(str(payload.get("title") or ""))
    body = _clean(str(payload.get("body") or ""))
    kind = _kind_from_title(title)
    if kind is None:
        return None
    # 2026-12-19 兜底：若标题仍把盘整背驰写成段一买/段一卖（正文明确
    # 「类型: 盘整背驰」），也不能当一买/一卖开仓。
    if kind in ("seg_buy1", "seg_sell1") and (
            "类型: 盘整背驰" in body or "类型：盘整背驰" in body):
        kind = "seg_cons_buy" if kind == "seg_buy1" else "seg_cons_sell"
    void = ("已作废" in title) or ("已撤销" in title)
    tentative = ("暂定预警" in title) or ("暂定" in title and "预警" in title)
    # 2026-12-17 R121：盘整背驰候选不是买卖点、监控不推送；若将来出现，
    # 也显式识别为 ignored，既不静默丢失，也不误当一买一卖。
    # 2026-12-19：段顶/底背驰预警也不是段一买/卖点，同样只记录不交易。
    cons_ignored = kind in ("seg_cons_buy", "seg_cons_sell", "seg_top", "seg_bot")
    if not (void or tentative):
        if not cons_ignored:
            return None
    symbol = _field(body, "交易对")
    interval = _field(body, "周期")
    price_text = _field(body, "原信号价") or _field(body, "信号价")
    price_source = "signal"
    if not price_text and not void and kind.startswith("seg_"):
        # 段顶/底背驰类通知没有「信号价」，只有「当前价」；
        # 用当前价作为候选价，避免整条预警被静默丢弃。
        price_text = _field(body, "当前价")
        price_source = "current"
    try:
        price = float(price_text) if price_text else 0.0
    except ValueError:
        price = 0.0
    signal_bar_ts = _parse_bar_ts(body)
    if symbol:
        symbol = symbol.upper()
    if interval:
        interval = interval.strip()
    bar_estimated = False
    if signal_bar_ts is None and interval:
        # 笔级暂定通知没有「信号K线」字段；按触发时间估算所属 K 线。
        trigger = _parse_trigger_ts(body) or int(file_ts or 0)
        sec = interval_seconds(interval)
        if trigger > 0 and sec > 0:
            signal_bar_ts = (int(trigger) - 5) // sec * sec
            bar_estimated = True
    if void:
        return {"type": "void", "kind": kind, "side": side_of_kind(kind),
                "symbol": symbol or "",
                "interval": interval or "", "price": price,
                "direction_conflict": "方向冲突" in title}
    if not (symbol and interval and price > 0 and signal_bar_ts):
        return None
    return {
        "type": "ignored" if cons_ignored else "tentative",
        "kind": kind,
        "side": side_of_kind(kind),
        "symbol": symbol,
        "interval": interval,
        "price": price,
        "signal_bar_ts": signal_bar_ts,
        "created_ts": int(file_ts or time.time()),
        "title": title,
        "direction_conflict": "方向冲突" in title,
        "bar_estimated": bar_estimated,
        "price_source": price_source,
    }


class TentativeWatcher:
    def __init__(self, cfg: Config, market: Market) -> None:
        self.cfg = cfg
        self.market = market
        queue = Path(cfg.notify.queue_dir)
        self.dirs = [queue, queue.parent / "sent"]
        self.state_path = cfg.state_path.parent / "tentative.json"
        self.pending: dict[str, Candidate] = {}
        # 本轮收到的「已作废/已撤销」；engine 用它决定是否平掉已开的仓
        self.voids: list[dict[str, Any]] = []
        # 看起来是买卖点/背驰但解析失败的通知：engine 记事件，避免静默丢失
        self.unparsed: list[dict[str, Any]] = []
        # 本轮被确认层否掉/超时的候选：engine 也落事件，保证和预警记录对账
        self.rejected: list[dict[str, Any]] = []
        # 2026-12-17：识别到但按口径不交易的类型（seg_cons_*）
        self.ignored: list[dict[str, Any]] = []
        self.seen: list[str] = []
        self._seen: set[str] = set()
        self._dirty = False
        self._load_or_baseline()

    # ------------------------------------------------------------------ 状态
    def _load_or_baseline(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        if self.state_path.exists():
            try:
                data = json.loads(self.state_path.read_text(encoding="utf-8"))
                self.seen = [str(x) for x in (data.get("seen") or [])][-MAX_SEEN:]
                self._seen = set(self.seen)
                for key, raw in (data.get("pending") or {}).items():
                    try:
                        self.pending[str(key)] = Candidate.from_dict(raw)
                    except (TypeError, KeyError):
                        continue
                return
            except (OSError, json.JSONDecodeError):
                log.warning("tentative 状态损坏，重新建立基线")
        # 首次启动：把已有通知全部记为已读，避免把历史暂定当新信号
        self.seen = sorted(self._all_files())[-MAX_SEEN:]
        self._seen = set(self.seen)
        self._save(force=True)

    def _all_files(self) -> dict[str, Path]:
        out: dict[str, Path] = {}
        for directory in self.dirs:
            if not directory.exists():
                continue
            try:
                for path in directory.glob("*.json"):
                    out[path.name] = path
            except OSError:
                continue
        return out

    def _save(self, force: bool = False) -> None:
        if not force and not self._dirty:
            return
        try:
            data = {
                "version": STATE_VERSION,
                "seen": self.seen[-MAX_SEEN:],
                "pending": {k: c.to_dict() for k, c in self.pending.items()},
            }
            tmp = self.state_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(tmp, self.state_path)
            self._dirty = False
        except OSError:
            log.warning("tentative 状态写入失败")

    # ------------------------------------------------------------------ 扫描
    def _mark_seen(self, name: str) -> None:
        if name in self._seen:
            return
        self._seen.add(name)
        self.seen.append(name)
        self._dirty = True
        if len(self.seen) > MAX_SEEN:
            self.seen = self.seen[-MAX_SEEN:]
            self._seen = set(self.seen)

    def _scan(self, now: int, universe: set[str], entry_kinds: set[str],
              exit_kinds: set[str] | None = None) -> None:
        allowed_kinds = set(entry_kinds) | set(exit_kinds or ())
        files = self._all_files()
        for name in sorted(files):
            if name in self._seen:
                continue
            path = files[name]
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                self._mark_seen(name)
                continue
            self._mark_seen(name)
            if not isinstance(payload, dict):
                continue
            parsed = parse_payload(payload, file_ts=path.stat().st_mtime)
            if parsed is None:
                title = _clean(str(payload.get("title") or ""))
                if any(k in title for k in ("段", "买点", "卖点", "买", "卖", "暂定", "背驰")):
                    self.unparsed.append({"file": name, "title": title,
                                          "reason": "parse_failed"})
                continue
            if parsed["type"] == "void":
                self._drop(parsed)
                continue
            symbol = parsed["symbol"]
            if parsed["type"] == "ignored":
                self.ignored.append({"symbol": symbol, "interval": parsed.get("interval"),
                                     "kind": parsed.get("kind"),
                                     "price": parsed.get("price"),
                                     "title": parsed.get("title") or ""})
                log.info("暂定点忽略（%s 不交易）: %s %s %s", parsed.get("kind"),
                         symbol, parsed.get("interval"), parsed.get("price"))
                continue
            interval = parsed["interval"]
            kind = parsed["kind"]
            if symbol not in universe or interval not in self.cfg.universe.intervals:
                continue
            ignored_kinds = set(getattr(self.cfg.signals, "ignored_kinds", []) or [])
            if kind in ignored_kinds:
                self.ignored.append({"symbol": symbol, "interval": interval,
                                     "kind": kind, "price": parsed.get("price"),
                                     "title": parsed.get("title") or ""})
                log.info("暂定点忽略（%s 不交易）: %s %s %s",
                         kind, symbol, interval, parsed.get("price"))
                continue
            if kind not in allowed_kinds:
                continue
            if (self.cfg.tentative.skip_direction_conflict
                    and parsed.get("direction_conflict")):
                log.info("暂定点跳过（方向冲突）: %s %s %s", symbol, interval, kind)
                continue
            sec = interval_seconds(interval)
            bar_ts = int(parsed["signal_bar_ts"])
            key = f"{symbol}|{interval}|{kind}|{bar_ts}|{parsed['price']:.8g}"
            if key in self.pending:
                continue
            confirm_bars = int(self.cfg.tentative.confirm_bars)
            cand = Candidate(
                key=key, symbol=symbol, interval=interval, kind=kind,
                price=float(parsed["price"]), signal_bar_ts=bar_ts,
                confirm_at=bar_ts + sec * (1 + confirm_bars),
                deadline=bar_ts + sec * int(self.cfg.tentative.max_age_bars),
                created_ts=int(parsed["created_ts"]), title=str(parsed.get("title") or ""),
                side=str(parsed.get("side") or side_of_kind(kind)),
            )
            if now > cand.deadline:
                continue
            self.pending[key] = cand
            self._dirty = True
            log.info("暂定点登记(%s): %s %s %s 信号价=%g 确认时间=%s",
                     "买" if cand.side == "buy" else "卖",
                     symbol, interval, kind, cand.price,
                     datetime.fromtimestamp(cand.confirm_at, CST).strftime("%m-%d %H:%M"))

    def _drop(self, parsed: dict[str, Any]) -> None:
        self.voids.append(parsed)
        symbol = str(parsed.get("symbol") or "")
        interval = str(parsed.get("interval") or "")
        kind = str(parsed.get("kind") or "")
        price = float(parsed.get("price") or 0.0)
        for key, cand in list(self.pending.items()):
            if cand.symbol != symbol or cand.kind != kind:
                continue
            if interval and cand.interval != interval:
                continue
            if price > 0 and abs(cand.price - price) / max(cand.price, 1e-12) > 0.002:
                continue
            self.pending.pop(key, None)
            self._dirty = True
            log.info("暂定买点作废: %s %s %s 信号价=%g", cand.symbol,
                     cand.interval, cand.kind, cand.price)

    # ------------------------------------------------------------------ 确认
    def _evaluate(self, cand: Candidate, now: int) -> str:
        try:
            bars = self.market.klines(cand.symbol, cand.interval, limit=240)
        except Exception as exc:  # noqa: BLE001 - 网络失败下轮再试
            log.debug("暂定确认拉K线失败 %s: %s", cand.symbol, exc)
            return "retry"
        sec = interval_seconds(cand.interval)
        closed = [b for b in bars if int(b["t"]) + sec <= now]
        if not closed:
            return "retry"
        sig_bar = next((b for b in closed if int(b["t"]) == cand.signal_bar_ts), None)
        if sig_bar is None:
            return "retry" if now < cand.deadline else "reject"
        if int(self.cfg.tentative.confirm_bars) <= 0:
            # 触发即入场：信号K线已收盘就确认，不再要求后续K线数量、
            # 不破信号价、收盘离开信号价或原始分型等确认条件。
            # 监控 fx 闸门由引擎的 require_monitor_fx 单独控制。
            return "confirm"
        after = [b for b in closed if int(b["t"]) > cand.signal_bar_ts]
        if len(after) < int(self.cfg.tentative.confirm_bars):
            return "retry"
        tol_pct = self.cfg.tentative.break_tol_pct / 100.0
        min_pct = self.cfg.tentative.min_break_pct / 100.0
        sell = getattr(cand, "side", "buy") == "sell"
        if sell:
            # 卖点确认：期间最高价不能升破信号价；最新收盘要低于信号价
            high_after = max(float(b["h"]) for b in after)
            if high_after > cand.price * (1.0 + tol_pct):
                log.info("暂定卖点确认失败（升破信号价）: %s %s", cand.symbol, cand.kind)
                return "reject"
            last_close = float(after[-1]["c"])
            if last_close > cand.price * (1.0 - min_pct):
                return "retry"
        else:
            low_after = min(float(b["l"]) for b in after)
            if low_after < cand.price * (1.0 - tol_pct):
                log.info("暂定确认失败（跌破信号价）: %s %s", cand.symbol, cand.kind)
                return "reject"
            last_close = float(after[-1]["c"])
            if last_close < cand.price * (1.0 + min_pct):
                return "retry"
        if self.cfg.tentative.require_above_signal_high and last_close <= float(sig_bar["h"]):
            return "retry"
        # 监控 fx 闸门开启时，以监控结构为准；原始三根 K 线比较不再作为硬条件
        # （监控 fx 含包含处理，和原始 low/high 不等价——2026-12-09 实证）
        if (self.cfg.tentative.require_fractal
                and not getattr(self.cfg.tentative, "require_monitor_fx", False)
                and not self._has_fractal(closed, cand)):
            return "retry"
        return "confirm"

    def _has_fractal(self, closed: list[dict[str, Any]], cand: Candidate) -> bool:
        """按方向找「新鲜、贴近信号价」的分型：买点要底分型，卖点要顶分型。"""
        sell = getattr(cand, "side", "buy") == "sell"
        if len(closed) < 3:
            return False
        sec = interval_seconds(cand.interval)
        last_ts = int(closed[-1]["t"])
        max_age = max(1, int(self.cfg.tentative.fractal_max_age_bars))
        start = max(1, len(closed) - 1 - max_age)
        tol = cand.price * self.cfg.tentative.fractal_price_tol_pct / 100.0
        tol_pct = self.cfg.tentative.break_tol_pct / 100.0
        for i in range(start, len(closed) - 1):
            key = "h" if sell else "l"
            val = float(closed[i][key])
            if sell:
                if val > cand.price * (1.0 + tol_pct):
                    continue
            else:
                if val < cand.price * (1.0 - tol_pct):
                    continue
            if abs(val - cand.price) > tol:
                continue
            if last_ts - int(closed[i]["t"]) > sec * max_age:
                continue
            left = float(closed[i - 1][key])
            right = float(closed[i + 1][key])
            if (val > left and val > right) if sell else (val < left and val < right):
                return True
        return False

    def _has_bottom_fractal(self, closed: list[dict[str, Any]], cand: Candidate) -> bool:
        """入场前是否已有「新鲜且贴近信号价」的确认底分型。

        条件：
          · low 低于左右两根的 low（标准三根分型，右侧已收盘）；
          · 分型低点与信号价偏差 ≤ fractal_price_tol_pct；
          · 分型距当前最后一根收盘 K 线不超过 fractal_max_age_bars 根。
        只回看最近若干根：几小时前的旧分型不能拿来当本次入场依据。
        """
        if len(closed) < 3:
            return False
        sec = interval_seconds(cand.interval)
        last_ts = int(closed[-1]["t"])
        max_age = max(1, int(self.cfg.tentative.fractal_max_age_bars))
        # 从「当前 - max_age 根」开始找；右侧必须已收盘
        start = max(1, len(closed) - 1 - max_age)
        tol = cand.price * self.cfg.tentative.fractal_price_tol_pct / 100.0
        break_line = cand.price * (1.0 - self.cfg.tentative.break_tol_pct / 100.0)
        for i in range(start, len(closed) - 1):
            low = float(closed[i]["l"])
            if low < break_line:
                continue
            if abs(low - cand.price) > tol:
                continue
            if last_ts - int(closed[i]["t"]) > sec * max_age:
                continue
            if low < float(closed[i - 1]["l"]) and low < float(closed[i + 1]["l"]):
                return True
        return False

    def poll(self, now: int, universe: set[str], entry_kinds: set[str],
             exit_kinds: set[str] | None = None) -> list[Candidate]:
        """扫描新通知并推进确认；返回本轮已确认、可以进场的候选。"""
        self.voids = []
        self.unparsed = []
        self.rejected = []
        self.ignored = []
        self._scan(now, universe, entry_kinds, exit_kinds)
        confirmed: list[Candidate] = []
        for key, cand in list(self.pending.items()):
            if now > cand.deadline:
                self.pending.pop(key, None)
                self._dirty = True
                self.rejected.append({"candidate": cand.to_dict(), "reason": "timeout"})
                log.info("暂定确认超时放弃: %s %s %s", cand.symbol, cand.interval, cand.kind)
                continue
            if now < cand.confirm_at:
                continue
            verdict = self._evaluate(cand, now)
            if verdict == "confirm":
                self.pending.pop(key, None)
                self._dirty = True
                confirmed.append(cand)
                log.info("暂定点确认(%s): %s %s %s 信号价=%g",
                         "买" if getattr(cand, "side", "buy") == "buy" else "卖",
                         cand.symbol, cand.interval, cand.kind, cand.price)
            elif verdict == "reject":
                self.pending.pop(key, None)
                self._dirty = True
                self.rejected.append({"candidate": cand.to_dict(), "reason": "reject"})
        self._save()
        return confirmed
