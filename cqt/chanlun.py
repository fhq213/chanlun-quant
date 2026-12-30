"""缠论监测服务的只读客户端 + 本地信号库读取。

数据源（本机常驻服务，见 /opt/chanlun）：
- GET /api/m/signals  信号分页（默认 group=true，同一事件折叠）
- GET /api/m/overview 进程健康 + 监控 targets + 最新价
- GET /api/m/kinds    信号类型直方图

信号 `t` 是 K 线开盘时间（UTC 秒）；`created_at` 是入库时间（UTC 字符串）。
本项目内部统一用 UTC 秒。
"""
from __future__ import annotations

import json
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from .models import SignalEvent
from .timeutil import interval_seconds, parse_utc

# 与 /opt/chanlun/chartapi/kinds.py 保持一致的阵营映射（用于直接读 DB 的场景）
BUY_KINDS = {
    "buy1", "buy2", "buy3", "seg_buy1", "seg_buy2", "seg_buy3",
    "seg_fill_buy", "seg_cons_buy", "bot", "seg_bot", "zone_bot", "seg_win_bot",
}
SELL_KINDS = {
    "sell1", "sell2", "sell3", "seg_sell1", "seg_sell2", "seg_sell3",
    "seg_fill_sell", "seg_cons_sell", "top", "seg_top", "zone_top", "seg_win_top",
}
INFO_KINDS = {"zone_cnl_top", "zone_cnl_bot"}

LABELS = {
    "top": "笔顶背驰", "bot": "笔底背驰", "seg_top": "段顶背驰", "seg_bot": "段底背驰",
    "zone_top": "片区顶背离", "zone_bot": "片区底背离",
    "zone_cnl_top": "片区顶背离·取消", "zone_cnl_bot": "片区底背离·取消",
    "seg_win_top": "段背驰窗·顶", "seg_win_bot": "段背驰窗·底",
    "buy1": "一买", "buy2": "二买", "buy3": "三买",
    "sell1": "一卖", "sell2": "二卖", "sell3": "三卖",
    "seg_buy1": "段一买", "seg_buy2": "段二买", "seg_buy3": "段三买",
    "seg_sell1": "段一卖", "seg_sell2": "段二卖", "seg_sell3": "段三卖",
    "seg_fill_buy": "补全买点", "seg_fill_sell": "补全卖点",
    "seg_cons_buy": "盘整背驰·买", "seg_cons_sell": "盘整背驰·卖",
}


class ChanlunError(RuntimeError):
    pass


def side_for_kind(kind: str) -> str:
    kind = str(kind or "")
    if kind in BUY_KINDS:
        return "buy"
    if kind in SELL_KINDS:
        return "sell"
    return "info"


def label_for_kind(kind: str) -> str:
    kind = str(kind or "")
    return LABELS.get(kind, kind)


class ChanlunClient:
    def __init__(self, api: str = "http://127.0.0.1:8765", pushed: str = "yes",
                 timeout: float = 8.0) -> None:
        self.base = api.rstrip("/")
        self.pushed = pushed
        self.timeout = timeout

    # ---------------- HTTP ----------------
    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={"User-Agent": "chanlun-quant/0.1"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                if not raw:
                    raise ChanlunError(f"空响应: {path}")
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise ChanlunError(f"HTTP {exc.code}: {path}") from exc
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
            raise ChanlunError(f"请求失败 {path}: {type(exc).__name__}: {exc}") from exc

    # ---------------- 公开接口 ----------------
    def overview(self) -> dict[str, Any]:
        return self._get("/api/m/overview")

    def health(self) -> bool:
        try:
            data = self._get("/api/health")
            return bool(data.get("ok"))
        except ChanlunError:
            return False

    def kinds(self) -> dict[str, Any]:
        return self._get("/api/m/kinds")

    def settings(self) -> dict[str, Any]:
        """监控端预警通道开关（只读）。用于 doctor 检查买卖点通道是否被关掉。"""
        return self._get("/api/m/settings")

    def signals(self, limit: int = 100, pushed: str | None = None,
                group: bool = True) -> list[SignalEvent]:
        """最新信号（按入库顺序倒序）。调用方用 `SignalEvent.key` / id 去重。"""
        params = {
            "limit": max(1, min(int(limit), 300)),
            "pushed": pushed if pushed is not None else self.pushed,
            "group": "true" if group else "false",
        }
        data = self._get("/api/m/signals", params)
        items = data.get("items") or []
        return [signal_from_api_item(item) for item in items if isinstance(item, dict)]

    def structures(self, symbol: str, interval: str = "15m", *,
                   refresh: bool = False) -> dict[str, Any]:
        """监控项目算出的完整结构树（fx/bi/seg/segZs/signals）。

        refresh=True 让 chartapi 跳过 TTL 缓存重建当前结构（会全量拉 5000 根，
        耗时数秒）；只在需要确认结构分型的候选路径使用，避免常规查询打满监控。
        """
        params = {"symbol": symbol, "interval": interval}
        if refresh:
            params["refresh"] = "true"
        return self._get("/api/structures", params)

    def klines(self, symbol: str, interval: str = "15m", limit: int = 300,
               end: int | None = None) -> dict[str, Any]:
        """历史已收盘 K 线；给定 end（UTC 秒）时走显式翻页，不进入实时快照。"""
        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "interval": interval,
            "limit": max(1, min(int(limit), 1000)),
        }
        if end is not None:
            params["end"] = int(end)
        return self._get("/api/klines", params)

    def targets(self) -> list[dict[str, Any]]:
        """监测目标（symbol/interval/price），用于自动推导可交易标的与实时价。"""
        try:
            data = self.overview()
        except ChanlunError:
            return []
        return [t for t in (data.get("targets") or []) if isinstance(t, dict)]


def signal_from_api_item(item: dict[str, Any]) -> SignalEvent:
    bar_ts = int(item.get("t") or 0)
    created_ts = parse_utc(str(item.get("created_at") or "")) or bar_ts
    interval = str(item.get("interval") or "")
    if not bar_ts and item.get("bar_dt"):
        bar_ts = parse_utc(str(item.get("bar_dt"))) or 0
    if not created_ts:
        created_ts = bar_ts + interval_seconds(interval)
    ratio = item.get("ratio")
    return SignalEvent(
        id=int(item.get("id") or 0),
        symbol=str(item.get("symbol") or "").upper(),
        interval=interval,
        kind=str(item.get("kind") or ""),
        side=str(item.get("side") or side_for_kind(str(item.get("kind") or ""))),
        price=float(item.get("price") or 0.0),
        bar_ts=bar_ts,
        created_ts=created_ts,
        level=str(item.get("level") or ""),
        ratio=float(ratio) if ratio is not None else None,
        message=str(item.get("message") or ""),
        pushed=bool(item.get("pushed", True)),
        source=str(item.get("source") or ""),
        label=str(item.get("label") or label_for_kind(str(item.get("kind") or ""))),
    )


def load_signals_from_db(db_path: str | Path, start_ts: int | None = None,
                         end_ts: int | None = None, pushed_only: bool = False,
                         symbols: set[str] | None = None) -> list[SignalEvent]:
    """直接读缠论项目 SQLite（只读）。回测用；线上交易优先走 HTTP API。"""
    path = Path(db_path)
    if not path.exists():
        raise ChanlunError(f"信号库不存在: {path}")
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        sql = ("SELECT id, bar_dt, created_at, symbol, interval, div_type, div_level,"
               " price, ratio, pushed, source, message FROM signals")
        clauses: list[str] = []
        args: list[Any] = []
        if start_ts:
            clauses.append("bar_dt >= datetime(?, 'unixepoch')")
            args.append(int(start_ts))
        if end_ts:
            clauses.append("bar_dt <= datetime(?, 'unixepoch')")
            args.append(int(end_ts))
        if pushed_only:
            clauses.append("pushed = 1")
        if symbols:
            clauses.append("symbol IN (%s)" % ",".join("?" * len(symbols)))
            args.extend(sorted(symbols))
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY bar_dt ASC, id ASC"
        rows = conn.execute(sql, args).fetchall()
    finally:
        conn.close()

    return [_signal_from_db_row(r) for r in rows]


_SIGNAL_DB_COLUMNS = (
    "id, bar_dt, created_at, symbol, interval, div_type, div_level,"
    " price, ratio, pushed, source, message"
)


def _signal_from_db_row(r: Any) -> SignalEvent:
    kind = str(r["div_type"] or "")
    interval = str(r["interval"] or "")
    bar_ts = parse_utc(str(r["bar_dt"] or "")) or 0
    created_ts = parse_utc(str(r["created_at"] or "")) or bar_ts
    ratio = r["ratio"]
    return SignalEvent(
        id=int(r["id"] or 0),
        symbol=str(r["symbol"] or "").upper(),
        interval=interval,
        kind=kind,
        side=side_for_kind(kind),
        price=float(r["price"] or 0.0),
        bar_ts=bar_ts,
        created_ts=created_ts or bar_ts + interval_seconds(interval),
        level=str(r["div_level"] or ""),
        ratio=float(ratio) if ratio is not None else None,
        message=str(r["message"] or ""),
        pushed=bool(r["pushed"]),
        source=str(r["source"] or ""),
        label=label_for_kind(kind),
    )


class MonitorSignalReader:
    """只读、按 id 增量读取 monitor.db 的 signals 表。

    线上量化的首选信号源：不经过 chartapi，chartapi 停掉后仍能收到新信号
    （只要监控进程还在写库）。HTTP 由调用方在读取失败时兜底。
    """

    def __init__(self, db_path: str | Path, pushed: str = "yes",
                 timeout: float = 1.5) -> None:
        self.path = Path(db_path)
        self.pushed = str(pushed or "yes")
        self.timeout = float(timeout)

    def _connect(self) -> sqlite3.Connection:
        if not self.path.exists():
            raise ChanlunError(f"信号库不存在: {self.path}")
        uri = ("file:" + urllib.parse.quote(str(self.path.resolve()), safe="/")
               + "?mode=ro")
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=self.timeout)
            conn.row_factory = sqlite3.Row
            return conn
        except sqlite3.Error as exc:
            raise ChanlunError(f"打开信号库失败 {self.path}: {exc}") from exc

    def _pushed_clause(self) -> tuple[str, list[Any]]:
        if self.pushed == "yes":
            return " AND pushed = 1", []
        if self.pushed == "no":
            return " AND pushed = 0", []
        return "", []

    def latest_id(self) -> int:
        clause, args = self._pushed_clause()
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT COALESCE(MAX(id), 0) AS m FROM signals WHERE 1=1" + clause,
                args,
            ).fetchone()
            return int(row["m"] or 0)
        except sqlite3.Error as exc:
            raise ChanlunError(f"读取信号库失败 {self.path}: {exc}") from exc
        finally:
            conn.close()

    def read_since(self, after_id: int, limit: int = 500,
                   symbols: set[str] | None = None) -> list[SignalEvent]:
        clause, args = self._pushed_clause()
        cap = max(1, min(int(limit), 2000))
        if int(after_id) > 0:
            sql = ("SELECT " + _SIGNAL_DB_COLUMNS
                   + " FROM signals WHERE id > ?" + clause)
            sql_args: list[Any] = [int(after_id), *args]
            if symbols:
                sql += " AND symbol IN (%s)" % ",".join("?" * len(symbols))
                sql_args.extend(sorted(symbols))
            sql += " ORDER BY id ASC LIMIT ?"
            sql_args.append(cap)
        else:
            # 没有游标（skip_history_on_start=false 的首轮或状态重置）：
            # 与 HTTP 接口口径一致，只取最新的窗口，避免从最老的 500 条开始回放。
            sql = "SELECT " + _SIGNAL_DB_COLUMNS + " FROM signals WHERE 1=1" + clause
            sql_args = [*args]
            if symbols:
                sql += " AND symbol IN (%s)" % ",".join("?" * len(symbols))
                sql_args.extend(sorted(symbols))
            sql += " ORDER BY id DESC LIMIT ?"
            sql_args.append(cap)
        conn = self._connect()
        try:
            rows = conn.execute(sql, sql_args).fetchall()
        except sqlite3.Error as exc:
            raise ChanlunError(f"读取信号库失败 {self.path}: {exc}") from exc
        finally:
            conn.close()
        if int(after_id) <= 0:
            rows = list(reversed(rows))
        return [_signal_from_db_row(r) for r in rows]
