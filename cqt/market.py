"""行情与交易标的信息：Binance 公开数据（binance.vision）+ 本地 SQLite 缓存。

- 只使用公开行情接口（无需 Key）；下单在 broker.py。
- 数据源：https://data-api.binance.vision（国内可直连，官方镜像）
- 缓存：data/qt.db（与 kline-trader 的 bars 表结构兼容，可自动导入旧缓存）
- 网络不稳（手机常见 DNS 抖动）时：有限重试 + 退避 + 回退本地缓存。
"""
from __future__ import annotations

import http.client
import json
import logging
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Iterable

from .models import SymbolInfo
from .timeutil import interval_seconds

log = logging.getLogger("cqt.market")

DEFAULT_BASE = os.environ.get("CQT_BINANCE", "https://data-api.binance.vision")
CHARTAPI_BASE = os.environ.get("CQT_CHARTAPI", "http://127.0.0.1:8765")
LEGACY_DB = "/root/workspace/kline-trader/data/market.db"
BINANCE_MIN_GAP = 0.12


class MarketError(RuntimeError):
    pass


def parse_kline(row: list[Any]) -> dict[str, float | int] | None:
    """Binance 12 列 K 线 → 我们的 6 字段 dict（t 为秒）。"""
    try:
        t = int(row[0]) // 1000
        o, h, l, c = (float(row[1]), float(row[2]), float(row[3]), float(row[4]))
        v = float(row[5])
    except (TypeError, ValueError, IndexError):
        return None
    if t <= 0 or min(o, h, l, c) <= 0:
        return None
    return {"t": t, "o": o, "h": max(h, o, c), "l": min(l, o, c), "c": c, "v": v}


class Market:
    def __init__(self, base_url: str = DEFAULT_BASE, db_path: str | Path = "data/qt.db",
                 timeout: float = 10.0, retries: int = 3, min_gap: float = BINANCE_MIN_GAP,
                 legacy_db: str | None = LEGACY_DB) -> None:
        self.base = base_url.rstrip("/")
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.timeout = timeout
        self.retries = max(1, int(retries))
        self.min_gap = min_gap
        self.legacy_db = legacy_db
        self._lock = threading.RLock()
        self._last_request = 0.0
        self._exchange_info: dict[str, Any] | None = None
        self._exchange_at = 0.0
        self._ticker_cache: dict[str, Any] = {}
        self._ticker_at = 0.0
        self._one_ticker: dict[str, tuple[float, float]] = {}
        self._kline_cache: dict[tuple[str, str, int], tuple[float, list[dict[str, Any]]]] = {}
        self._pool_conns: dict[str, http.client.HTTPSConnection] = {}
        self._pool_lock = threading.Lock()
        # Binance 现货存在的标的缓存（决定走 Binance 还是 OKX K线）
        self._spot_symbols: set[str] | None = None
        self._spot_symbols_at = 0.0
        self._init_db()
        self._ensure_seed()

    # ------------------------------------------------------------------ DB
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=20)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS bars("
                "symbol TEXT NOT NULL, interval TEXT NOT NULL, t INTEGER NOT NULL,"
                "o REAL, h REAL, l REAL, c REAL, v REAL,"
                "PRIMARY KEY(symbol, interval, t)) WITHOUT ROWID")
            conn.execute("CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT)")

    def _ensure_seed(self) -> None:
        """首次运行时把 kline-trader 的旧缓存导入，省掉大量历史请求。"""
        if os.environ.get("CQT_NO_LEGACY") == "1" or not self.legacy_db:
            return
        try:
            with self._connect() as conn:
                row = conn.execute("SELECT value FROM meta WHERE key='legacy_imported'").fetchone()
                if row:
                    return
                existing = conn.execute("SELECT COUNT(*) FROM bars").fetchone()[0]
            if existing > 0:
                with self._connect() as conn:
                    conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('legacy_imported','skip')")
                return
            legacy = Path(self.legacy_db or "")
            if not legacy.exists():
                return
            src = sqlite3.connect(f"file:{legacy}?mode=ro", uri=True)
            try:
                rows = src.execute(
                    "SELECT symbol, interval, t, o, h, l, c, v FROM bars").fetchall()
            finally:
                src.close()
            if not rows:
                return
            with self._connect() as conn:
                conn.executemany(
                    "INSERT OR IGNORE INTO bars(symbol,interval,t,o,h,l,c,v)"
                    " VALUES(?,?,?,?,?,?,?,?)", rows)
                conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('legacy_imported','1')")
            log.info("已从 %s 导入 %d 根历史K线", legacy, len(rows))
        except Exception as exc:  # noqa: BLE001 - 导入失败不阻塞主流程
            log.warning("旧缓存导入失败（不影响使用）: %s", exc)

    def cache_put(self, symbol: str, interval: str, bars: Iterable[dict[str, Any]]) -> int:
        rows = [(symbol, interval, int(b["t"]), float(b["o"]), float(b["h"]),
                 float(b["l"]), float(b["c"]), float(b["v"])) for b in bars]
        if not rows:
            return 0
        with self._lock, self._connect() as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO bars(symbol,interval,t,o,h,l,c,v)"
                " VALUES(?,?,?,?,?,?,?,?)", rows)
        return len(rows)

    def cache_range(self, symbol: str, interval: str, start_ts: int,
                    end_ts: int) -> list[dict[str, Any]]:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT t,o,h,l,c,v FROM bars WHERE symbol=? AND interval=? AND t>=? AND t<=?"
                " ORDER BY t ASC", (symbol, interval, int(start_ts), int(end_ts)))
            return [{"t": int(r[0]), "o": r[1], "h": r[2], "l": r[3], "c": r[4], "v": r[5]}
                    for r in cur.fetchall()]

    def cache_count(self) -> int:
        with self._connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM bars").fetchone()[0])

    # ------------------------------------------------------------------ HTTP
    def _rate_limit(self) -> None:
        wait = self._last_request + self.min_gap - time.time()
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.time()

    def _http_json(self, path: str, params: dict[str, Any] | None = None,
                   base: str | None = None) -> Any:
        url = (base or self.base) + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        last_exc: Exception | None = None
        for attempt in range(self.retries):
            self._rate_limit()
            try:
                req = urllib.request.Request(
                    url, headers={"User-Agent": "chanlun-quant/0.1"})
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    raw = resp.read()
                if not raw:
                    raise MarketError(f"空响应: {path}")
                return json.loads(raw.decode("utf-8"))
            except urllib.error.HTTPError as exc:
                last_exc = exc
                if exc.code in (418, 429):
                    time.sleep(2.0 + attempt)
                    continue
                if 500 <= exc.code < 600 and attempt + 1 < self.retries:
                    time.sleep(1.0 + attempt)
                    continue
                raise MarketError(f"HTTP {exc.code} {path}") from exc
            except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
                last_exc = exc
                if attempt + 1 < self.retries:
                    time.sleep(1.0 + attempt)
                    continue
                raise MarketError(f"网络失败 {path}: {type(exc).__name__}: {exc}") from exc
        raise MarketError(f"请求失败 {path}: {last_exc}")

    # ------------------------------------------------------------------ 行情
    def _chart_json(self, path: str, params: dict[str, Any]) -> Any:
        """本机 chartapi（支持币安现货 + OKX 合成标的）。paper 用，不走外网。"""
        url = CHARTAPI_BASE.rstrip("/") + path + "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={"User-Agent": "chanlun-quant/market"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _chart_klines(self, symbol: str, interval: str, limit: int = 500) -> list[dict[str, Any]]:
        try:
            data = self._chart_json("/api/klines",
                                    {"symbol": symbol, "interval": interval,
                                     "limit": max(1, min(int(limit), 5000))})
        except (urllib.error.URLError, TimeoutError, OSError,
                json.JSONDecodeError) as exc:
            raise MarketError(f"chartapi K线失败 {symbol}@{interval}: {exc}") from exc
        out: list[dict[str, Any]] = []
        for b in data.get("bars") or []:
            try:
                out.append({"t": int(b["t"]), "o": float(b["o"]), "h": float(b["h"]),
                            "l": float(b["l"]), "c": float(b["c"]),
                            "v": float(b.get("v") or 0)})
            except (KeyError, TypeError, ValueError):
                continue
        # chartapi 把未收盘那根单独放在 live 里；盘中高低价判定需要它。
        live = data.get("live")
        if isinstance(live, dict):
            try:
                out.append({"t": int(live["t"]), "o": float(live["o"]),
                            "h": float(live["h"]), "l": float(live["l"]),
                            "c": float(live["c"]), "v": float(live.get("v") or 0)})
            except (KeyError, TypeError, ValueError):
                pass
        return out

    def _pool_get_json(self, host: str, path: str, timeout: float = 4.0) -> Any:
        """带 keep-alive 的 HTTPS GET（复用 TCP/TLS，实测 0.2–0.4s/次）。"""
        with self._pool_lock:
            conn = self._pool_conns.get(host)
            if conn is None:
                conn = http.client.HTTPSConnection(host, timeout=timeout)
                self._pool_conns[host] = conn
            try:
                conn.request("GET", path, headers={"User-Agent": "chanlun-quant/1.0"})
                resp = conn.getresponse()
                raw = resp.read()
                if resp.status != 200:
                    raise MarketError(f"HTTP {resp.status} {host}{path}")
                return json.loads(raw.decode("utf-8"))
            except Exception:
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                self._pool_conns.pop(host, None)
                raise

    def _has_binance_spot(self, symbol: str) -> bool:
        """判断币安现货是否有该标的（KORU/SOXL/ZHONGJI 等合约专属没有）。"""
        now = time.time()
        if self._spot_symbols is not None and now - self._spot_symbols_at < 3600:
            return symbol in self._spot_symbols
        try:
            info = self.exchange_info()
            self._spot_symbols = {str(s.get("symbol")) for s in (info.get("symbols") or [])}
            self._spot_symbols_at = now
        except Exception:  # noqa: BLE001
            # 读不到时先用本地缓存或启发式兜底
            if self._spot_symbols is not None:
                return symbol in self._spot_symbols
        return symbol in self._spot_symbols if self._spot_symbols is not None else True

    def recent_range_bars(self, symbol: str, interval: str = "1m",
                          limit: int = 6) -> list[dict[str, Any]]:
        """取最近 N 根 1m K线（含正在走的未收盘根），直接来自交易所，不走快照 TTL。

        - 币安现货有的标的：币安现货 `/api/v3/klines`（高/低即币安现货盘口影线）；
        - 币安没有的合约专属标的（KORU/SOXL/ZHONGJI）：OKX USDT 永续 candles；
        - 都失败时回退本机 chartapi（含 `live` 字段）。返回按时间升序。
        """
        limit = max(2, min(int(limit), 20))
        interval = interval or "1m"
        if interval not in ("1m", "3m", "5m", "15m"):
            interval = "1m"
        if self._has_binance_spot(symbol):
            try:
                host = urllib.parse.urlparse(self.base).netloc or "data-api.binance.vision"
                data = self._pool_get_json(
                    host, f"/api/v3/klines?symbol={symbol}&interval={interval}&limit={limit}")
                bars = [b for b in (parse_kline(row) for row in data or []) if b]
                if bars:
                    return bars
            except Exception as exc:  # noqa: BLE001
                log.debug("Binance K线快取失败 %s: %s", symbol, exc)
        # OKX 永续（合约专属标的，或币安接口临时失败）
        okx_bar = {"1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m"}[interval]
        inst = f"{symbol[:-4] if symbol.endswith('USDT') else symbol}-USDT-SWAP"
        for host in ("us.okx.com", "www.okx.com"):
            try:
                payload = self._pool_get_json(
                    host, f"/api/v5/market/candles?instId={inst}&bar={okx_bar}&limit={limit}")
                rows = payload.get("data") if isinstance(payload, dict) else None
                if not rows:
                    continue
                bars: list[dict[str, Any]] = []
                for r in rows:
                    try:
                        o, h, l, c = float(r[1]), float(r[2]), float(r[3]), float(r[4])
                        if min(o, h, l, c) <= 0:
                            continue
                        bars.append({"t": int(r[0]) // 1000, "o": o,
                                     "h": max(h, o, c), "l": min(l, o, c),
                                     "c": c, "v": float(r[5] or 0)})
                    except (IndexError, TypeError, ValueError):
                        continue
                bars.sort(key=lambda b: b["t"])
                if bars:
                    return bars
            except Exception as exc:  # noqa: BLE001
                log.debug("OKX K线快取失败 %s %s: %s", host, symbol, exc)
        try:
            data = self._chart_json("/api/klines",
                                    {"symbol": symbol, "interval": interval, "limit": limit})
            out = [{"t": int(b["t"]), "o": float(b["o"]), "h": float(b["h"]),
                    "l": float(b["l"]), "c": float(b["c"])} for b in (data.get("bars") or [])]
            live = data.get("live")
            if isinstance(live, dict):
                out.append({"t": int(live["t"]), "o": float(live["o"]),
                            "h": float(live["h"]), "l": float(live["l"]),
                            "c": float(live["c"])})
            return out
        except Exception as exc:  # noqa: BLE001
            log.debug("chartapi K线回退也失败 %s: %s", symbol, exc)
            return []

    def intraday_range(self, symbol: str, interval: str = "1m",
                       limit: int = 6) -> list[dict[str, Any]]:
        """供引擎止盈止损盘中判定使用的接口（别名，便于测试注入/替换）。"""
        return self.recent_range_bars(symbol, interval, limit)

    def klines(self, symbol: str, interval: str, limit: int = 500,
               end_ts: int | None = None) -> list[dict[str, Any]]:
        """取最近 N 根（带缓存写入；10 秒内重复请求走内存缓存）。"""
        limit = max(1, min(int(limit), 1000))
        if not end_ts:
            key = (symbol, interval, limit)
            hit = self._kline_cache.get(key)
            if hit and time.time() - hit[0] < 10:
                return list(hit[1])
        params: dict[str, Any] = {"symbol": symbol, "interval": interval, "limit": limit}
        if end_ts:
            params["endTime"] = int(end_ts) * 1000
        try:
            data = self._http_json("/api/v3/klines", params)
            bars = [b for b in (parse_kline(row) for row in data or []) if b]
        except MarketError:
            # OKX 合成标的（KORU/SOXL/ZHONG）不在币安，转 chartapi
            bars = self._chart_klines(symbol, interval, limit)
        if not bars:
            bars = self._chart_klines(symbol, interval, limit)
        if bars:
            self.cache_put(symbol, interval, bars)
            if not end_ts:
                self._kline_cache[(symbol, interval, limit)] = (time.time(), list(bars))
        return bars

    def kline_range(self, symbol: str, interval: str, start_ts: int,
                    end_ts: int) -> list[dict[str, Any]]:
        """返回 [start_ts, end_ts] 的完整 K 线（缓存优先，只补缺口）。"""
        sec = interval_seconds(interval)
        start = int(start_ts) // sec * sec
        end = int(end_ts) // sec * sec
        if end < start:
            return []
        cached = self.cache_range(symbol, interval, start, end)
        have = {b["t"] for b in cached}
        expected = list(range(start, end + 1, sec))
        missing = [t for t in expected if t not in have]
        if missing:
            self._fetch_missing(symbol, interval, sec, missing, end)
            cached = self.cache_range(symbol, interval, start, end)
        return cached

    def _fetch_missing(self, symbol: str, interval: str, sec: int,
                       missing: list[int], end: int) -> None:
        # 合并连续缺口；缺口之间 <= 3 根时也合并，减少请求数
        ranges: list[tuple[int, int]] = []
        first = prev = missing[0]
        for t in missing[1:]:
            if t - prev <= sec * 3:
                prev = t
                continue
            ranges.append((first, prev))
            first = prev = t
        ranges.append((first, prev))

        for lo, hi in ranges:
            cursor = lo
            while cursor <= hi:
                chunk_end = min(hi, cursor + sec * 999)
                params = {
                    "symbol": symbol, "interval": interval,
                    "startTime": cursor * 1000, "endTime": (chunk_end + sec - 1) * 1000,
                    "limit": 1000,
                }
                try:
                    data = self._http_json("/api/v3/klines", params)
                except MarketError as exc:
                    log.warning("补K线失败 %s %s %s..%s: %s", symbol, interval,
                                cursor, chunk_end, exc)
                    break
                bars = [b for b in (parse_kline(row) for row in data or []) if b]
                if bars:
                    self.cache_put(symbol, interval, bars)
                cursor = chunk_end + sec

    def ticker(self, symbol: str) -> float:
        """单标的现价（3 秒缓存；网络失败时用最近一次成功价兜底）。"""
        now = time.time()
        with self._lock:
            hit = self._one_ticker.get(symbol)
            if hit and now - hit[0] < 3.0:
                return hit[1]
        try:
            data = self._http_json("/api/v3/ticker/price", {"symbol": symbol})
            price = float(data.get("price") or 0.0)
        except MarketError:
            price = self._chart_price(symbol)
        if price <= 0:
            with self._lock:
                last = self._one_ticker.get(symbol)
            if last and now - last[0] <= 600:
                log.warning("取价失败 %s，使用 %.2f 秒前缓存 %.8g", symbol,
                            now - last[0], last[1])
                return last[1]
            raise MarketError(f"无效价格 {symbol}")
        with self._lock:
            self._one_ticker[symbol] = (now, price)
        return price

    def _chart_price(self, symbol: str) -> float:
        try:
            ov = self._chart_json("/api/m/overview", {})
            for t in ov.get("targets") or []:
                if str(t.get("symbol") or "").upper() == symbol.upper():
                    return float(t.get("price") or 0.0)
            # 没在监控 targets 里：取 1m 最新一根
            bars = self._chart_klines(symbol, "1m", 1)
            if bars:
                return float(bars[-1]["c"])
        except Exception:  # noqa: BLE001
            return 0.0
        return 0.0

    def tickers(self, symbols: Iterable[str] | None = None) -> dict[str, float]:
        """一次拉全市场最新价（缓存 3 秒）。"""
        now = time.time()
        if not self._ticker_cache or now - self._ticker_at > 3.0:
            data = self._http_json("/api/v3/ticker/price")
            self._ticker_cache = {str(x["symbol"]): float(x["price"]) for x in data or []
                                  if x.get("symbol") and x.get("price")}
            self._ticker_at = now
        if symbols is None:
            return dict(self._ticker_cache)
        wanted = set(symbols)
        return {s: p for s, p in self._ticker_cache.items() if s in wanted}

    # ------------------------------------------------------------------ 标的
    def exchange_info(self, max_age: float = 12 * 3600) -> dict[str, Any]:
        """交易规则。

        关键：**有缓存就直接用**，不在启动路径上刷新 19MB 的 exchangeInfo。
        手机网络抖动时，刷新会把整个引擎卡住几十秒到几分钟（实测首轮卡住）；
        交易规则很少变，缓存一天/一周都可用。需要强制刷新时删除
        `data/exchange_info.json` 后重启。
        """
        now = time.time()
        if self._exchange_info is not None:
            return self._exchange_info
        cache_file = self.db_path.parent / "exchange_info.json"
        if cache_file.exists():
            try:
                cached = json.loads(cache_file.read_text(encoding="utf-8"))
                if cached.get("symbols"):
                    self._exchange_info = cached
                    self._exchange_at = now
                    return cached
            except (OSError, ValueError):
                pass
        # 没有缓存（首次运行/手动删除）才联网拉一次
        try:
            data = self._http_json("/api/v3/exchangeInfo")
            cache_file.write_text(json.dumps(data), encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            raise MarketError(f"无法获取交易规则且无本地缓存: {exc}") from exc
        self._exchange_info = data
        self._exchange_at = now
        return data

    def symbol_info(self, symbol: str) -> SymbolInfo:
        data = self.exchange_info()
        for item in data.get("symbols") or []:
            if item.get("symbol") != symbol:
                continue
            base = str(item.get("baseAsset") or "")
            quote = str(item.get("quoteAsset") or "")
            status = str(item.get("status") or "")
            spot_ok = bool(item.get("isSpotTradingAllowed", True))
            step = min_qty = tick = 0.0
            min_notional = 5.0
            for f in item.get("filters") or []:
                ftype = f.get("filterType")
                if ftype == "LOT_SIZE":
                    step = float(f.get("stepSize") or 0)
                    min_qty = float(f.get("minQty") or 0)
                elif ftype in ("NOTIONAL", "MIN_NOTIONAL"):
                    min_notional = float(f.get("minNotional") or f.get("notional") or min_notional)
                elif ftype == "PRICE_FILTER":
                    tick = float(f.get("tickSize") or 0)
            return SymbolInfo(
                symbol=symbol, base=base, quote=quote,
                tradable=(status == "TRADING" and spot_ok and quote == "USDT"),
                step_size=step, min_qty=min_qty, min_notional=min_notional, tick_size=tick)
        # 币安没有的标的（监控里的 OKX 合成：KORU/SOXL/ZHONG）→ paper 合成规则
        if symbol.endswith("USDT") and symbol.isalnum():
            return SymbolInfo(symbol=symbol, base=symbol[:-4], quote="USDT",
                              tradable=True, step_size=0.001, min_qty=0.001,
                              min_notional=5.0, tick_size=0.001)
        return SymbolInfo(symbol=symbol, tradable=False)

    def tradable_symbols(self) -> set[str]:
        out: set[str] = set()
        for item in self.exchange_info().get("symbols") or []:
            sym = str(item.get("symbol") or "")
            if not sym or not sym.isalnum() or len(sym) > 24:
                continue
            if (item.get("status") == "TRADING"
                    and item.get("quoteAsset") == "USDT"
                    and item.get("isSpotTradingAllowed")):
                out.add(sym)
        return out


def default_market(root: Path | str, base_url: str | None = None) -> Market:
    root = Path(root)
    # 引擎主循环用的默认行情客户端：短超时 + 少重试，失败由引擎用上次价兜底
    return Market(base_url=base_url or DEFAULT_BASE,
                  db_path=root / "data" / "qt.db", timeout=5.0, retries=2)
