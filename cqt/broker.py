"""撮合与下单执行层（纯标准库）。

分层：
- ``PaperBroker``：用 ``Market`` 的真实最新公开价 + 滑点 + 费率模拟市价成交（默认，不碰真钱）。
- ``BinanceSpotBroker``：Binance 现货 ``/api/v3/order``，HMAC-SHA256 签名；testnet / live。
- ``make_broker(cfg)``：按 ``cfg.mode`` 组装；密钥只从环境变量读。

统一成交口径（必须与 engine/backtest 一致）：
- 现货、只做多、市价单；
- 买入按报价金额（quoteOrderQty），卖出按数量（quantity）；
- 数量按 symbol 的 step_size **向下取整**；不足 min_qty 或名义额 < min_notional
  → ``BrokerError("below_min_notional")``；
- 模拟滑点：买 ``price*(1+slip)``、卖 ``price*(1-slip)``；手续费 ``fee = notional * fee_rate``；
- 真实下单**绝不盲目重试**：超时 / 5xx / 响应异常等未知结果 →
  ``BrokerError("order_status_unknown", retryable=False)``，交由 engine 停机告警；
- 密钥与签名串不进入日志、异常消息和 ``repr``。
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from pathlib import Path
from typing import Any

from .config import Config
from .market import Market, MarketError, default_market
from .models import Fill, SymbolInfo
from .timeutil import now_ts

log = logging.getLogger("cqt.broker")

USER_AGENT = "chanlun-quant/0.1"
ORDER_PATH = "/api/v3/order"
TIME_PATH = "/api/v3/time"
ACCOUNT_PATH = "/api/v3/account"
BPS = 10000.0
QUOTE_DECIMAL = Decimal("0.00000001")          # 报价金额向下取整到 8 位
CLIENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,36}$")

# 下单路径上「明确被交易所拒绝、一定没有成交」的错误码 → 原样上抛（可重试与否由 code 决定）；
# 其它错误（超时/网络/5xx/解析失败）一律转成 order_status_unknown，禁止自动重试。
_DEFINITE_ORDER_ERRORS = frozenset({
    "order_rejected", "auth_failed", "signature_invalid", "rate_limited",
    "ip_banned", "invalid_param", "below_min_notional", "invalid_quantity",
    "invalid_quote", "invalid_client_id", "symbol_not_tradable",
})
_AUTH_CODES = frozenset({-2014, -2015, -2008})
_RATE_CODES = frozenset({-1003, -1015})


# --------------------------------------------------------------------------- 工具
class BrokerError(RuntimeError):
    """执行失败。retryable=True 表示可安全重试（只读操作/明确未成交）。"""

    def __init__(self, message: str, *, retryable: bool = False,
                 code: str | None = None, raw: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.retryable = bool(retryable)
        self.code = code or str(message).split(":", 1)[0].strip() or "broker_error"
        self.raw = dict(raw or {})


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _fmt_decimal(value: Decimal) -> str:
    """Decimal → 十进制字符串（不用科学计数法，Binance 要求）。"""
    return format(value, "f")


def _fmt_quote(value: float | int) -> str:
    """报价金额字符串：向下取整到 8 位小数，去掉无意义的尾零。"""
    try:
        dec = Decimal(str(value)).quantize(QUOTE_DECIMAL, rounding=ROUND_DOWN)
    except (InvalidOperation, ValueError):
        dec = Decimal(str(_to_float(value, 0.0)))
    return _fmt_decimal(dec.normalize())


def _floor_step(value: float | Decimal, step: float) -> Decimal:
    """按 step_size 向下取整（Decimal 运算，避免浮点误差导致超精度）。"""
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    step_dec = Decimal(str(step)) if _to_float(step) > 0 else Decimal(0)
    if step_dec <= 0:
        return dec
    return (dec / step_dec).to_integral_value(rounding=ROUND_DOWN) * step_dec


def _positive(value: Any, *, code: str, label: str) -> float:
    out = _to_float(value, 0.0)
    if out <= 0:
        raise BrokerError(f"{code}: {label} 必须 > 0，收到 {value!r}", code=code, retryable=False)
    return out


def _check_client_id(client_id: str) -> str:
    """client_id 直接作为 newClientOrderId：只允许 [A-Za-z0-9_-]，长度 ≤ 36。"""
    cid = str(client_id or "")
    if not CLIENT_ID_RE.match(cid):
        raise BrokerError(
            f"invalid_client_id: 只允许 [A-Za-z0-9_-] 且长度 1..36，收到 {cid[:40]!r}",
            code="invalid_client_id", retryable=False)
    return cid


# --------------------------------------------------------------------------- 基类
class BaseBroker:
    """执行层接口。engine 只依赖这里的方法。"""

    mode: str = ""

    def price(self, symbol: str) -> float:
        raise NotImplementedError

    def symbol_info(self, symbol: str) -> SymbolInfo:
        raise NotImplementedError

    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill:
        raise NotImplementedError

    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        raise NotImplementedError

    def buy_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        """仅合约平空使用；现货 broker 不实现。"""
        raise NotImplementedError

    def account_balance(self) -> dict[str, float]:
        """读不到返回 {}（paper 恒为 {}，余额由 engine 状态文件维护）。"""
        return {}

    def close(self) -> None:
        return None

    # ---- 内部共享 ----
    def _require_tradable(self, symbol: str) -> SymbolInfo:
        info = self.symbol_info(symbol)
        if not getattr(info, "tradable", False):
            raise BrokerError(f"symbol_not_tradable: {symbol}", code="symbol_not_tradable",
                              retryable=False)
        return info

    def _check_min_qty(self, symbol: str, qty: float, info: SymbolInfo) -> None:
        min_qty = _to_float(info.min_qty, 0.0)
        if qty <= 0 or (min_qty > 0 and qty < min_qty):
            raise BrokerError(
                f"below_min_notional: {symbol} 数量 {qty:g} 低于最小数量 {min_qty:g}",
                code="below_min_notional", retryable=False)

    def _check_min_notional(self, symbol: str, notional: float, info: SymbolInfo) -> None:
        min_notional = _to_float(info.min_notional, 0.0)
        if min_notional > 0 and notional < min_notional:
            raise BrokerError(
                f"below_min_notional: {symbol} 名义额 {notional:.8g} < {min_notional:g}",
                code="below_min_notional", retryable=False)


# --------------------------------------------------------------------------- paper
class PaperBroker(BaseBroker):
    """模拟盘：Market 真实最新价 + 滑点 + 费率，市价单即时全额成交。"""

    mode = "paper"

    def __init__(self, market: Market, fee_rate: float = 0.001,
                 slippage_bps: float = 2.0) -> None:
        self.market = market
        self.fee_rate = float(fee_rate)
        self.slippage_bps = float(slippage_bps)
        if self.fee_rate < 0 or self.slippage_bps < 0:
            raise ValueError("fee_rate / slippage_bps 不能为负数")

    # ---- 行情 ----
    def price(self, symbol: str) -> float:
        try:
            px = _to_float(self.market.ticker(symbol), 0.0)
        except MarketError as exc:
            raise BrokerError(f"price_unavailable: {symbol}: {exc}", code="price_unavailable",
                              retryable=True) from None
        if px <= 0:
            raise BrokerError(f"price_unavailable: {symbol} 最新价无效: {px}", code="price_unavailable",
                              retryable=True)
        return px

    def symbol_info(self, symbol: str) -> SymbolInfo:
        try:
            return self.market.symbol_info(symbol)
        except MarketError as exc:
            raise BrokerError(f"symbol_info_unavailable: {symbol}: {exc}",
                              code="symbol_info_unavailable", retryable=True) from None

    # ---- 成交 ----
    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill:
        quote = _positive(quote, code="invalid_quote", label="报价金额")
        cid = _check_client_id(client_id)
        info = self._require_tradable(symbol)
        ref = self.price(symbol)
        fill_price = ref * (1.0 + self.slippage_bps / BPS)
        qty_dec = _floor_step(quote / fill_price, info.step_size)
        qty = float(qty_dec)
        self._check_min_qty(symbol, qty, info)
        notional = qty * fill_price
        self._check_min_notional(symbol, notional, info)
        fee = notional * self.fee_rate
        return Fill(
            symbol=symbol, side="buy", price=fill_price, qty=qty, quote=notional,
            fee=fee, fee_asset="USDT", order_id=cid, ts=now_ts(), simulated=True,
            raw={
                "mode": "paper", "ref_price": ref, "requested_quote": quote,
                "slippage_bps": self.slippage_bps, "fee_rate": self.fee_rate,
            })

    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        qty = _positive(qty, code="invalid_quantity", label="卖出数量")
        cid = _check_client_id(client_id)
        info = self._require_tradable(symbol)
        ref = self.price(symbol)
        fill_price = ref * (1.0 - self.slippage_bps / BPS)
        qty_dec = _floor_step(qty, info.step_size)
        out_qty = float(qty_dec)
        self._check_min_qty(symbol, out_qty, info)
        notional = out_qty * fill_price
        self._check_min_notional(symbol, notional, info)
        fee = notional * self.fee_rate
        return Fill(
            symbol=symbol, side="sell", price=fill_price, qty=out_qty, quote=notional,
            fee=fee, fee_asset="USDT", order_id=cid, ts=now_ts(), simulated=True,
            raw={
                "mode": "paper", "ref_price": ref, "requested_qty": qty,
                "slippage_bps": self.slippage_bps, "fee_rate": self.fee_rate,
            })

    def __repr__(self) -> str:
        return (f"PaperBroker(fee_rate={self.fee_rate!r}, "
                f"slippage_bps={self.slippage_bps!r})")


# --------------------------------------------------------------------------- 合约 paper
class FuturesPaperBroker(BaseBroker):
    """USDⓈ-M 合约的 paper 撮合：支持开多/开空/平多/平空。

    行情用现货最新价作为 mark 的近似（本机 fapi 公共行情不可达）；
    手续费按 futures.fee_rate，资金费率暂不模拟。
    """

    mode = "paper"

    def __init__(self, market: Market, fee_rate: float = 0.0005,
                 slippage_bps: float = 2.0) -> None:
        self.market = market
        self.fee_rate = float(fee_rate)
        self.slippage_bps = float(slippage_bps)

    def price(self, symbol: str) -> float:
        try:
            return float(self.market.ticker(symbol))
        except Exception as exc:  # noqa: BLE001
            raise BrokerError(f"price_unavailable: {symbol}: {exc}",
                              code="price_unavailable", retryable=True) from None

    def symbol_info(self, symbol: str) -> SymbolInfo:
        try:
            return self.market.symbol_info(symbol)
        except Exception as exc:  # noqa: BLE001
            raise BrokerError(f"symbol_info_unavailable: {symbol}: {exc}",
                              code="symbol_info_unavailable", retryable=True) from None

    def _fill(self, symbol: str, side: str, ref: float, qty: float,
              client_id: str) -> Fill:
        price = ref * (1.0 + self.slippage_bps / 10000.0) if side == "buy" \
            else ref * (1.0 - self.slippage_bps / 10000.0)
        info = self.symbol_info(symbol)
        qty_dec = _floor_step(qty, info.step_size)
        out_qty = float(qty_dec)
        self._check_min_qty(symbol, out_qty, info)
        notional = out_qty * price
        self._check_min_notional(symbol, notional, info)
        fee = notional * self.fee_rate
        return Fill(symbol=symbol, side=side, price=price, qty=out_qty,
                    quote=notional, fee=fee, fee_asset="USDT",
                    order_id=_check_client_id(client_id), ts=now_ts(),
                    simulated=True, raw={"mode": "paper-futures",
                                         "ref_price": ref,
                                         "fee_rate": self.fee_rate})

    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill:
        quote = _positive(quote, code="invalid_quote", label="报价金额")
        ref = self.price(symbol)
        qty = quote / ref
        return self._fill(symbol, "buy", ref, qty, client_id)

    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        qty = _positive(qty, code="invalid_quantity", label="卖出数量")
        return self._fill(symbol, "sell", self.price(symbol), qty, client_id)

    def buy_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        qty = _positive(qty, code="invalid_quantity", label="买入数量")
        return self._fill(symbol, "buy", self.price(symbol), qty, client_id)

    def account_balance(self) -> dict[str, float]:
        return {}

    def __repr__(self) -> str:
        return f"FuturesPaperBroker(leverage? fee_rate={self.fee_rate!r})"


# --------------------------------------------------------------------------- 真实下单
class BinanceSpotBroker(BaseBroker):
    """Binance 现货真实下单（testnet / live）。

    只做多、市价单；签名参数 ``timestamp`` + ``recvWindow`` + HMAC-SHA256；
    初始化时用 ``/api/v3/time`` 校准本地偏移，遇 ``-1021`` 重新校准并**只重试一次**。
    网络超时 / 5xx / 响应异常时下单结果未知，抛 ``order_status_unknown``（不可重试）。
    """

    def __init__(self, market: Market, api_key: str, secret: str,
                 base_url: str, mode: str = "testnet",
                 fee_rate: float = 0.001, timeout: float = 10.0,
                 recv_window_ms: int = 5000) -> None:
        mode = str(mode or "").lower()
        if mode not in ("testnet", "live"):
            raise ValueError(f"BinanceSpotBroker.mode 只支持 testnet/live，收到 {mode!r}")
        if not str(api_key or "").strip() or not str(secret or "").strip():
            raise BrokerError(
                "missing_credentials: BinanceSpotBroker 需要非空 api_key/secret（应从环境变量读取）",
                code="missing_credentials", retryable=False)
        if not base_url or not str(base_url).startswith(("http://", "https://")):
            raise ValueError(f"base_url 非法: {base_url!r}")
        self.mode = mode
        self.market = market
        self.base_url = str(base_url).rstrip("/")
        self.fee_rate = float(fee_rate)
        self.timeout = float(timeout)
        self.recv_window_ms = min(60000, max(1000, int(recv_window_ms)))
        self._api_key = str(api_key).strip()
        self._secret = str(secret).strip()
        self._time_offset_ms = 0.0
        self._time_checked = 0.0
        self._closed = False
        try:
            self._sync_time()
        except BrokerError as exc:  # 初始化时网络抖动不致命；下单时会再校准
            log.warning("初始化时间校准失败（首个下单前会再尝试）: %s", exc)

    # ---- 公开接口 ----
    def price(self, symbol: str) -> float:
        try:
            px = _to_float(self.market.ticker(symbol), 0.0)
        except MarketError as exc:
            raise BrokerError(f"price_unavailable: {symbol}: {exc}", code="price_unavailable",
                              retryable=True) from None
        if px <= 0:
            raise BrokerError(f"price_unavailable: {symbol} 最新价无效: {px}", code="price_unavailable",
                              retryable=True)
        return px

    def symbol_info(self, symbol: str) -> SymbolInfo:
        try:
            return self.market.symbol_info(symbol)
        except MarketError as exc:
            raise BrokerError(f"symbol_info_unavailable: {symbol}: {exc}",
                              code="symbol_info_unavailable", retryable=True) from None

    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill:
        quote = _positive(quote, code="invalid_quote", label="报价金额")
        cid = _check_client_id(client_id)
        info = self._require_tradable(symbol)
        self._check_min_notional(symbol, quote, info)   # 买入的名义额就是 quote
        params = {
            "symbol": symbol, "side": "BUY", "type": "MARKET",
            "quoteOrderQty": _fmt_quote(quote), "newClientOrderId": cid,
        }
        raw = self._place_order(params)
        return self._build_fill(raw, symbol=symbol, side="buy", client_id=cid)

    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill:
        qty = _positive(qty, code="invalid_quantity", label="卖出数量")
        cid = _check_client_id(client_id)
        info = self._require_tradable(symbol)
        # 发单前按 step_size 向下取整，并本地校验最小数量/名义额，避免无谓的拒单请求
        qty_dec = _floor_step(qty, info.step_size)
        out_qty = float(qty_dec)
        self._check_min_qty(symbol, out_qty, info)
        ref = self.price(symbol)
        self._check_min_notional(symbol, out_qty * ref, info)
        params = {
            "symbol": symbol, "side": "SELL", "type": "MARKET",
            "quantity": _fmt_decimal(qty_dec), "newClientOrderId": cid,
        }
        raw = self._place_order(params)
        return self._build_fill(raw, symbol=symbol, side="sell", client_id=cid)

    def account_balance(self) -> dict[str, float]:
        try:
            data = self._request("GET", ACCOUNT_PATH, {}, signed=True)
        except BrokerError as exc:
            log.warning("读取账户余额失败（按空处理）: %s", exc)
            return {}
        out: dict[str, float] = {}
        for item in (data or {}).get("balances") or []:
            asset = str(item.get("asset") or "")
            if not asset:
                continue
            total = _to_float(item.get("free"), 0.0) + _to_float(item.get("locked"), 0.0)
            if total > 0:
                out[asset] = total
        return out

    def close(self) -> None:
        self._closed = True

    def __repr__(self) -> str:
        return (f"BinanceSpotBroker(mode={self.mode!r}, base_url={self.base_url!r}, "
                f"fee_rate={self.fee_rate!r})")

    # ---- 时间校准 ----
    def _timestamp_ms(self) -> int:
        return int(time.time() * 1000 + self._time_offset_ms)

    def _sync_time(self, *, force: bool = False) -> None:
        now = time.time()
        if not force and self._time_checked and now - self._time_checked < 60.0:
            return
        server_ms = 0
        data = self._http_json("GET", TIME_PATH)
        try:
            server_ms = int((data or {}).get("serverTime") or 0)
        except (TypeError, ValueError):
            server_ms = 0
        if server_ms <= 0:
            raise BrokerError("invalid_response: /api/v3/time 缺少 serverTime",
                              code="invalid_response", retryable=True)
        self._time_offset_ms = float(server_ms - int(now * 1000))
        self._time_checked = now
        log.info("Binance 时间偏移校准: %+d ms", int(self._time_offset_ms))

    # ---- HTTP ----
    def _request(self, method: str, path: str, params: dict[str, Any] | None = None,
                 *, signed: bool = False) -> Any:
        """带 -1021 处理的请求：时间戳被拒 → 重新校准后只重试一次。"""
        try:
            return self._http_json(method, path, params, signed=signed)
        except BrokerError as exc:
            if exc.code != "timestamp_out_of_sync":
                raise
            log.warning("时间戳被交易所拒绝（-1021），重新校准后重试一次: %s", path)
            self._sync_time(force=True)
            return self._http_json(method, path, params, signed=signed)

    def _http_json(self, method: str, path: str, params: dict[str, Any] | None = None,
                   *, signed: bool = False) -> Any:
        method = str(method).upper()
        clean: dict[str, str] = {}
        for key, value in (params or {}).items():
            if value is None:
                continue
            if isinstance(value, bool):
                clean[str(key)] = "true" if value else "false"
            elif isinstance(value, int):
                clean[str(key)] = str(value)
            elif isinstance(value, float):
                clean[str(key)] = _fmt_quote(value)
            else:
                clean[str(key)] = str(value)
        if signed:
            clean["timestamp"] = str(self._timestamp_ms())
            clean["recvWindow"] = str(int(self.recv_window_ms))
        query = urllib.parse.urlencode(sorted(clean.items()))
        url = self.base_url + path
        headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
        body: bytes | None = None
        if signed:
            signature = hmac.new(self._secret.encode("utf-8"), query.encode("utf-8"),
                                 hashlib.sha256).hexdigest()
            headers["X-MBX-APIKEY"] = self._api_key
            query = f"{query}&signature={signature}"
        if method == "GET":
            if query:
                url = f"{url}?{query}"
        else:
            body = query.encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as resp:
                payload = resp.read()
        except urllib.error.HTTPError as exc:
            # 注意：HTTPError 的 str 里带完整 URL（含签名），这里只用状态码/响应体，不链接原始异常
            raise self._error_from_http(exc, path) from None
        except TimeoutError:
            raise BrokerError(f"network_timeout: {path}", code="network_timeout",
                              retryable=True) from None
        except urllib.error.URLError as exc:
            reason = getattr(exc, "reason", None)
            raise BrokerError(f"network_error: {path} ({type(reason).__name__})",
                              code="network_error", retryable=True) from None
        except OSError as exc:
            raise BrokerError(f"network_error: {path} ({type(exc).__name__})",
                              code="network_error", retryable=True) from None
        if not payload:
            raise BrokerError(f"invalid_response: {path} 空响应", code="invalid_response",
                              retryable=False)
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise BrokerError(f"invalid_response: {path} 不是合法 JSON",
                              code="invalid_response", retryable=False) from None

    def _error_from_http(self, exc: urllib.error.HTTPError, path: str) -> BrokerError:
        status = int(getattr(exc, "code", 0) or 0)
        code = 0
        msg = ""
        try:
            raw = exc.read()
            if raw:
                payload = json.loads(raw.decode("utf-8"))
                if isinstance(payload, dict):
                    code = int(payload.get("code") or 0)
                    msg = str(payload.get("msg") or "")
        except Exception:  # noqa: BLE001 - 错误响应体解析失败不影响错误分类
            msg = ""
        return self._map_error(status=status, code=code, msg=msg, path=path)

    def _map_error(self, *, status: int, code: int, msg: str, path: str) -> BrokerError:
        detail = " ".join(x for x in (str(code) if code else "", msg) if x).strip()
        if code == -1021:
            return BrokerError(f"timestamp_out_of_sync: {detail}", code="timestamp_out_of_sync",
                               retryable=True, raw={"status": status, "code": code})
        if code in _AUTH_CODES:
            return BrokerError(f"auth_failed: {detail or f'HTTP {status}'}", code="auth_failed",
                               retryable=False, raw={"status": status, "code": code})
        if code == -1022:
            return BrokerError(f"signature_invalid: {detail}（检查 secret 是否匹配）",
                               code="signature_invalid", retryable=False,
                               raw={"status": status, "code": code})
        if status == 418:   # 418 = IP 已被限流封禁，重试只会更糟
            return BrokerError("ip_banned: 请求被 Binance 限流封禁（HTTP 418），请稍后再试",
                               code="ip_banned", retryable=False, raw={"status": status})
        if code in _RATE_CODES or status == 429:
            return BrokerError(f"rate_limited: {detail or f'HTTP {status}'}", code="rate_limited",
                               retryable=True, raw={"status": status, "code": code})
        if 500 <= status < 600:
            return BrokerError(f"exchange_unavailable: HTTP {status}", code="exchange_unavailable",
                               retryable=True, raw={"status": status})
        if status in (401, 403):
            return BrokerError(f"auth_failed: HTTP {status}", code="auth_failed",
                               retryable=False, raw={"status": status})
        if path.rstrip("/") == ORDER_PATH:
            return BrokerError(f"order_rejected: {detail or f'HTTP {status}'}",
                               code="order_rejected", retryable=False,
                               raw={"status": status, "code": code, "msg": msg})
        return BrokerError(f"api_error: {detail or f'HTTP {status}'}", code="api_error",
                           retryable=False, raw={"status": status, "code": code, "msg": msg})

    # ---- 下单与成交解析 ----
    def _place_order(self, params: dict[str, Any]) -> dict[str, Any]:
        try:
            raw = self._request("POST", ORDER_PATH, params, signed=True)
        except BrokerError as exc:
            if exc.code in _DEFINITE_ORDER_ERRORS:
                raise
            # 超时 / 网络 / 5xx / 异常响应：无法确定订单是否已到交易所 → 禁止重试
            raise BrokerError(
                f"order_status_unknown: 下单结果未知，禁止自动重试（{exc.code}: {exc}）",
                code="order_status_unknown", retryable=False) from None
        if not isinstance(raw, dict):
            raise BrokerError("order_status_unknown: 下单响应格式异常，禁止自动重试",
                              code="order_status_unknown", retryable=False)
        return raw

    def _build_fill(self, raw: dict[str, Any], *, symbol: str, side: str,
                    client_id: str) -> Fill:
        status = str(raw.get("status") or "")
        fills = raw.get("fills")
        if not isinstance(fills, list):
            fills = []
        fills = [f for f in fills if isinstance(f, dict)]
        executed_qty = _to_float(raw.get("executedQty"), 0.0)
        cum_quote = _to_float(raw.get("cummulativeQuoteQty"), 0.0)
        if executed_qty <= 0 and fills:
            executed_qty = sum(_to_float(f.get("qty"), 0.0) for f in fills)
            cum_quote = sum(_to_float(f.get("qty"), 0.0) * _to_float(f.get("price"), 0.0)
                            for f in fills)
        if executed_qty <= 0:
            raise BrokerError(
                f"order_not_filled: {symbol} status={status or 'UNKNOWN'}，交易所未返回成交量",
                code="order_not_filled", retryable=False,
                raw={"status": status, "orderId": raw.get("orderId")})
        fill_price = cum_quote / executed_qty if cum_quote > 0 else 0.0
        if fill_price <= 0:
            fill_price = self._safe_price(symbol)
        if fill_price <= 0:
            raise BrokerError(f"order_not_filled: {symbol} 无法确定成交价",
                              code="order_not_filled", retryable=False,
                              raw={"status": status})
        fee, fee_note = self._sum_commission(fills, fill_price, cum_quote or executed_qty * fill_price)
        transact_ms = _to_float(raw.get("transactTime"), 0.0)
        ts = int(transact_ms // 1000) if transact_ms > 0 else now_ts()
        raw_out: dict[str, Any] = {
            "orderId": raw.get("orderId"),
            "clientOrderId": raw.get("clientOrderId") or client_id,
            "status": status,
            "executedQty": executed_qty,
            "cummulativeQuoteQty": cum_quote,
            "fills": fills[:20],
            "transactTime": raw.get("transactTime"),
        }
        if fee_note:
            raw_out["fee_note"] = fee_note
        return Fill(
            symbol=symbol, side=side, price=fill_price, qty=executed_qty, quote=cum_quote,
            fee=fee, fee_asset="USDT", order_id=client_id, ts=ts, simulated=False,
            raw=raw_out)

    def _sum_commission(self, fills: list[dict[str, Any]], fill_price: float,
                        notional: float) -> tuple[float, str]:
        """汇总 fills 的 commission 为 USDT；非 USDT 资产按成交价折算并注明。"""
        if not fills:
            fee = notional * self.fee_rate
            return fee, (f"响应缺少 fills 明细，手续费按费率 {self.fee_rate:g} 估算（"
                         f"实际扣费以账户为准）")
        fee = 0.0
        converted: set[str] = set()
        saw_commission = False
        for item in fills:
            amount = _to_float(item.get("commission"), 0.0)
            if amount <= 0:
                continue
            saw_commission = True
            asset = str(item.get("commissionAsset") or "").upper()
            if asset == "USDT":
                fee += amount
            else:
                converted.add(asset or "?")
                fee += amount * fill_price     # 近似：非 USDT 手续费按成交价折算
        note = ""
        if converted:
            note = (f"commissionAsset {'/'.join(sorted(converted))} 已按成交价 "
                    f"{fill_price:g} 折算为 USDT 近似")
        if not saw_commission:
            note = "fills 缺少 commission 字段，手续费按 0 记录（实际扣费以账户为准）"
        return fee, note

    def _safe_price(self, symbol: str) -> float:
        try:
            return float(self.price(symbol))
        except BrokerError as exc:
            log.warning("获取 %s 参考价失败: %s", symbol, exc)
            return 0.0


# --------------------------------------------------------------------------- 组装
def _read_credentials(key_env: str, secret_env: str, label: str) -> tuple[str, str]:
    key = os.environ.get(key_env, "").strip()
    secret = os.environ.get(secret_env, "").strip()
    missing = [name for name, value in ((key_env, key), (secret_env, secret)) if not value]
    if missing:
        raise BrokerError(
            f"missing_credentials: {label} 模式需要环境变量 {' / '.join(missing)}（不应写入配置文件）",
            code="missing_credentials", retryable=False)
    return key, secret


def make_broker(cfg: Config) -> BaseBroker:
    """按 ``cfg.mode`` 组装执行层。

    - paper：公开数据 CDN 行情 + 模拟成交；
    - testnet：``cfg.execution.testnet_base`` + 环境变量密钥；
    - live：``cfg.execution.live_base`` + live_enabled + LIVE_ACK 三重开关。
    """
    mode = str(getattr(cfg, "mode", "") or "").lower()
    execution = cfg.execution
    root = Path(cfg.root)

    if getattr(cfg, "market_type", "spot") == "futures":
        if mode == "paper":
            market = default_market(root)
            return FuturesPaperBroker(market, fee_rate=cfg.futures.fee_rate,
                                      slippage_bps=execution.slippage_bps)
        raise BrokerError(
            "futures_testnet_not_implemented: 合约 testnet/live 执行层尚未接入"
            "（本机 fapi 直连不可达，testnet 需 API Key）；当前请用 paper",
            code="futures_testnet_not_implemented", retryable=False)

    if mode == "paper":
        market = default_market(root)
        return PaperBroker(market, fee_rate=execution.fee_rate,
                           slippage_bps=execution.slippage_bps)

    if mode == "testnet":
        key, secret = _read_credentials(execution.testnet_key_env,
                                        execution.testnet_secret_env, "testnet")
        market = default_market(root)
        return BinanceSpotBroker(
            market, key, secret, execution.testnet_base, mode="testnet",
            fee_rate=execution.fee_rate, timeout=execution.request_timeout,
            recv_window_ms=execution.recv_window_ms)

    if mode == "live":
        if not execution.live_enabled:
            raise BrokerError(
                "live_disabled: mode=live 需要 execution.live_enabled=true（默认关闭是安全的）",
                code="live_disabled", retryable=False)
        ack = Path(cfg.live_ack_path)
        if not ack.exists():
            raise BrokerError(
                f"live_ack_missing: mode=live 需要确认文件 {ack}（写一行 'I UNDERSTAND' 即可）",
                code="live_ack_missing", retryable=False)
        key, secret = _read_credentials(execution.live_key_env,
                                        execution.live_secret_env, "live")
        market = default_market(root)
        return BinanceSpotBroker(
            market, key, secret, execution.live_base, mode="live",
            fee_rate=execution.fee_rate, timeout=execution.request_timeout,
            recv_window_ms=execution.recv_window_ms)

    raise BrokerError(f"unsupported_mode: {mode!r}（只支持 paper/testnet/live）",
                      code="unsupported_mode", retryable=False)


__all__ = [
    "BrokerError", "BaseBroker", "PaperBroker", "FuturesPaperBroker",
    "BinanceSpotBroker", "make_broker",
]
