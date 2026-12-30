"""``cqt/broker.py`` 单元测试。

原则：
- 全部使用**假 HTTP / 假行情**，不联网、不使用真实密钥、不下任何真实订单；
- 覆盖：签名正确性、精度向下取整、最小名义额拒单、BUY/SELL 参数、
  Binance 错误码映射、超时/网络错误不重试、-1021 只重试一次；
- 唯一的网络访问是末尾的公开端点只读冒烟，失败自动 skip。
"""
from __future__ import annotations

import hashlib
import hmac
import io
import json
import os
import tempfile
import unittest
import urllib.error
import urllib.parse
from pathlib import Path
from unittest import mock

from cqt.broker import (
    BaseBroker,
    BinanceSpotBroker,
    BrokerError,
    PaperBroker,
    make_broker,
)
from cqt.config import Config
from cqt.market import MarketError
from cqt.models import Fill, SymbolInfo

KEY = "unit-test-key-not-real"
SECRET = "unit-test-secret-not-real"
BASE = "https://testnet.unit.invalid"
ORDER_URL = BASE + "/api/v3/order"

BTC_INFO = SymbolInfo(
    symbol="BTCUSDT", base="BTC", quote="USDT", tradable=True,
    step_size=0.00001, min_qty=0.00001, min_notional=5.0, tick_size=0.01)


# --------------------------------------------------------------------------- 假件
class FakeMarket:
    """假行情：只实现 broker 用到的 ticker / symbol_info。"""

    def __init__(self, prices: dict[str, float] | None = None,
                 info: SymbolInfo | None = None) -> None:
        self.prices = {"BTCUSDT": 100.0} if prices is None else dict(prices)
        self.info = info or BTC_INFO
        self.calls: list[tuple[str, str]] = []

    def ticker(self, symbol: str) -> float:
        self.calls.append(("ticker", symbol))
        if symbol not in self.prices:
            raise MarketError(f"无该标的价格 {symbol}")
        return self.prices[symbol]

    def symbol_info(self, symbol: str) -> SymbolInfo:
        self.calls.append(("symbol_info", symbol))
        if symbol == self.info.symbol:
            return self.info
        return SymbolInfo(symbol=symbol, tradable=False)


class BrokenMarket(FakeMarket):
    def ticker(self, symbol: str) -> float:
        raise MarketError("网络失败（测试用）")


class FakeResponse:
    def __init__(self, payload: object) -> None:
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._raw

    def __enter__(self) -> "FakeResponse":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False


class HttpRecorder:
    """按顺序返回预设响应/异常，并记录每个 urllib Request。"""

    def __init__(self, *responses: object) -> None:
        self.responses = list(responses)
        self.requests: list[urllib.request.Request] = []

    def __call__(self, request: urllib.request.Request, timeout: float | None = None) -> FakeResponse:
        self.requests.append(request)
        if not self.responses:
            raise AssertionError("出现了未预期的额外 HTTP 请求（可能发生了重试）")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return FakeResponse(item)


def http_error(status: int, payload: dict | None = None) -> urllib.error.HTTPError:
    body = json.dumps(payload or {}).encode("utf-8")
    return urllib.error.HTTPError("https://unit.invalid/error", status, "error", {}, io.BytesIO(body))


ORDER_BUY_FILLED = {
    "symbol": "BTCUSDT", "orderId": 778899, "clientOrderId": "cqt-buy-1",
    "transactTime": 1732000000123, "price": "0", "origQty": "0",
    "executedQty": "0.0004", "cummulativeQuoteQty": "25",
    "status": "FILLED", "timeInForce": "GTC", "type": "MARKET", "side": "BUY",
    "fills": [
        {"price": "62500", "qty": "0.0002", "commission": "0.0125",
         "commissionAsset": "USDT", "tradeId": 11},
        {"price": "62500", "qty": "0.0002", "commission": "0.0125",
         "commissionAsset": "USDT", "tradeId": 12},
    ],
}

ORDER_SELL_FILLED = {
    "symbol": "BTCUSDT", "orderId": 778900, "clientOrderId": "cqt-sell-1",
    "transactTime": 1732000000999, "price": "0", "origQty": "0.00123",
    "executedQty": "0.00123", "cummulativeQuoteQty": "76.875",
    "status": "FILLED", "timeInForce": "GTC", "type": "MARKET", "side": "SELL",
    "fills": [
        {"price": "62500", "qty": "0.00123", "commission": "0.076875",
         "commissionAsset": "USDT", "tradeId": 21},
    ],
}


# --------------------------------------------------------------------------- paper
class PaperBrokerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.market = FakeMarket()
        self.broker = PaperBroker(self.market, fee_rate=0.001, slippage_bps=2.0)

    def test_mode_and_repr(self) -> None:
        self.assertEqual(self.broker.mode, "paper")
        self.assertIsInstance(self.broker, BaseBroker)
        self.assertIn("PaperBroker", repr(self.broker))

    def test_buy_quote_slippage_floor_and_fee(self) -> None:
        fill = self.broker.buy_quote("BTCUSDT", 25.0, "cqt-buy-1")
        # 100 * (1 + 2bps) = 100.02；25 / 100.02 = 0.249950... → 按 1e-5 向下取整
        self.assertAlmostEqual(fill.price, 100.02, places=9)
        self.assertAlmostEqual(fill.qty, 0.24995, places=9)
        self.assertAlmostEqual(fill.quote, 0.24995 * 100.02, places=9)
        self.assertAlmostEqual(fill.fee, fill.quote * 0.001, places=12)
        self.assertEqual(fill.side, "buy")
        self.assertEqual(fill.order_id, "cqt-buy-1")
        self.assertEqual(fill.fee_asset, "USDT")
        self.assertTrue(fill.simulated)
        self.assertEqual(fill.raw["requested_quote"], 25.0)
        self.assertEqual(fill.raw["mode"], "paper")
        self.assertGreater(fill.ts, 0)

    def test_sell_qty_slippage_floor_and_fee(self) -> None:
        fill = self.broker.sell_qty("BTCUSDT", 0.123456789, "cqt-sell-1")
        self.assertAlmostEqual(fill.price, 99.98, places=9)      # 100 * (1 - 2bps)
        self.assertAlmostEqual(fill.qty, 0.12345, places=9)      # 向下取整到 1e-5
        self.assertAlmostEqual(fill.quote, 0.12345 * 99.98, places=9)
        self.assertAlmostEqual(fill.fee, fill.quote * 0.001, places=12)
        self.assertEqual(fill.side, "sell")
        self.assertTrue(fill.simulated)
        self.assertEqual(fill.raw["requested_qty"], 0.123456789)

    def test_buy_below_min_notional_rejected(self) -> None:
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 4.0, "cqt-small")
        self.assertEqual(ctx.exception.code, "below_min_notional")
        self.assertFalse(ctx.exception.retryable)

    def test_buy_quote_rounds_to_zero_rejected(self) -> None:
        info = SymbolInfo(symbol="DOGEUSDT", base="DOGE", tradable=True,
                          step_size=1.0, min_qty=1.0, min_notional=5.0)
        market = FakeMarket(prices={"DOGEUSDT": 10000.0}, info=info)
        broker = PaperBroker(market)
        with self.assertRaises(BrokerError) as ctx:
            broker.buy_quote("DOGEUSDT", 5.0, "cqt-small")
        self.assertEqual(ctx.exception.code, "below_min_notional")

    def test_sell_below_min_qty_rejected(self) -> None:
        info = SymbolInfo(symbol="BTCUSDT", base="BTC", tradable=True,
                          step_size=0.00001, min_qty=0.01, min_notional=5.0)
        broker = PaperBroker(FakeMarket(info=info))
        with self.assertRaises(BrokerError) as ctx:
            broker.sell_qty("BTCUSDT", 0.005, "cqt-small")
        self.assertEqual(ctx.exception.code, "below_min_notional")

    def test_symbol_not_tradable_rejected(self) -> None:
        broker = PaperBroker(FakeMarket(info=SymbolInfo(symbol="BTCUSDT", tradable=False)))
        with self.assertRaises(BrokerError) as ctx:
            broker.buy_quote("BTCUSDT", 25.0, "cqt-x")
        self.assertEqual(ctx.exception.code, "symbol_not_tradable")
        with self.assertRaises(BrokerError) as sell_ctx:
            broker.sell_qty("BTCUSDT", 1.0, "cqt-x")
        self.assertEqual(sell_ctx.exception.code, "symbol_not_tradable")

    def test_invalid_client_id_rejected(self) -> None:
        for cid in ("", "bad id", "中文id", "a" * 37, "semi;colon", "a.b"):
            with self.subTest(cid=cid):
                with self.assertRaises(BrokerError) as ctx:
                    self.broker.buy_quote("BTCUSDT", 25.0, cid)
                self.assertEqual(ctx.exception.code, "invalid_client_id")
        # 36 字符、含 _- 是合法的
        fill = self.broker.buy_quote("BTCUSDT", 25.0, "a" * 34 + "_-")
        self.assertEqual(fill.order_id, "a" * 34 + "_-")

    def test_invalid_amounts_rejected(self) -> None:
        with self.assertRaises(BrokerError) as buy_ctx:
            self.broker.buy_quote("BTCUSDT", 0, "cqt-zero")
        self.assertEqual(buy_ctx.exception.code, "invalid_quote")
        with self.assertRaises(BrokerError) as sell_ctx:
            self.broker.sell_qty("BTCUSDT", -1, "cqt-zero")
        self.assertEqual(sell_ctx.exception.code, "invalid_quantity")

    def test_price_unavailable_wrapped(self) -> None:
        broker = PaperBroker(BrokenMarket())
        with self.assertRaises(BrokerError) as ctx:
            broker.price("BTCUSDT")
        self.assertEqual(ctx.exception.code, "price_unavailable")
        self.assertTrue(ctx.exception.retryable)
        with self.assertRaises(BrokerError) as buy_ctx:
            broker.buy_quote("BTCUSDT", 25.0, "cqt-x")
        self.assertEqual(buy_ctx.exception.code, "price_unavailable")

    def test_account_balance_empty_and_close(self) -> None:
        self.assertEqual(self.broker.account_balance(), {})
        self.assertIsNone(self.broker.close())

    def test_base_broker_is_abstract(self) -> None:
        broker = BaseBroker()
        with self.assertRaises(NotImplementedError):
            broker.price("BTCUSDT")
        with self.assertRaises(NotImplementedError):
            broker.symbol_info("BTCUSDT")
        with self.assertRaises(NotImplementedError):
            broker.buy_quote("BTCUSDT", 10, "x")
        with self.assertRaises(NotImplementedError):
            broker.sell_qty("BTCUSDT", 10, "x")
        self.assertEqual(broker.account_balance(), {})
        self.assertIsNone(broker.close())


# --------------------------------------------------------------------------- Binance
class BinanceBrokerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.market = FakeMarket(prices={"BTCUSDT": 62500.0})
        sync = mock.patch.object(BinanceSpotBroker, "_sync_time",
                                 new=lambda self, force=False: None)
        sync.start()
        self.addCleanup(sync.stop)
        self.broker = BinanceSpotBroker(
            self.market, KEY, SECRET, BASE, mode="testnet", timeout=1.0)

    # ---- 辅助 ----
    def _patch_http(self, *responses: object) -> HttpRecorder:
        recorder = HttpRecorder(*responses)
        patcher = mock.patch("cqt.broker.urllib.request.urlopen", recorder)
        patcher.start()
        self.addCleanup(patcher.stop)
        return recorder

    @staticmethod
    def _request_params(request: urllib.request.Request) -> tuple[dict[str, str], str]:
        if request.data:
            raw = request.data.decode("utf-8")
        else:
            raw = urllib.parse.urlsplit(request.full_url).query
        params = dict(urllib.parse.parse_qsl(raw, keep_blank_values=True))
        signature = params.pop("signature", "")
        return params, signature

    @staticmethod
    def _expected_signature(params: dict[str, str]) -> str:
        canonical = urllib.parse.urlencode(sorted(params.items()))
        return hmac.new(SECRET.encode("utf-8"), canonical.encode("utf-8"),
                        hashlib.sha256).hexdigest()

    def _assert_signed(self, request: urllib.request.Request) -> dict[str, str]:
        params, signature = self._request_params(request)
        self.assertEqual(signature, self._expected_signature(params))
        headers = {k.lower(): v for k, v in request.header_items()}
        self.assertEqual(headers["x-mbx-apikey"], KEY)
        self.assertIn("timestamp", params)
        self.assertEqual(params["recvWindow"], "5000")
        self.assertGreater(int(params["timestamp"]), 0)
        return params

    # ---- 构造 ----
    def test_repr_does_not_leak_secret(self) -> None:
        text = repr(self.broker)
        self.assertIn("mode='testnet'", text)
        self.assertNotIn(SECRET, text)
        self.assertNotIn(KEY, text)

    def test_constructor_requires_credentials(self) -> None:
        with self.assertRaises(BrokerError) as ctx:
            BinanceSpotBroker(self.market, "", SECRET, BASE)
        self.assertEqual(ctx.exception.code, "missing_credentials")
        with self.assertRaises(BrokerError):
            BinanceSpotBroker(self.market, KEY, "   ", BASE)

    def test_constructor_rejects_bad_mode_and_base(self) -> None:
        with self.assertRaises(ValueError):
            BinanceSpotBroker(self.market, KEY, SECRET, BASE, mode="paper")
        with self.assertRaises(ValueError):
            BinanceSpotBroker(self.market, KEY, SECRET, "ftp://unit.invalid")

    # ---- 签名 / 参数 ----
    def test_buy_quote_signed_request_and_fill(self) -> None:
        recorder = self._patch_http(ORDER_BUY_FILLED)
        fill = self.broker.buy_quote("BTCUSDT", 25.0, "cqt-buy-1")

        self.assertEqual(len(recorder.requests), 1)
        request = recorder.requests[0]
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.full_url, ORDER_URL)
        params = self._assert_signed(request)
        self.assertEqual(params["symbol"], "BTCUSDT")
        self.assertEqual(params["side"], "BUY")
        self.assertEqual(params["type"], "MARKET")
        self.assertEqual(params["quoteOrderQty"], "25")
        self.assertEqual(params["newClientOrderId"], "cqt-buy-1")
        self.assertNotIn("quantity", params)

        self.assertIsInstance(fill, Fill)
        self.assertEqual(fill.side, "buy")
        self.assertAlmostEqual(fill.price, 62500.0)
        self.assertAlmostEqual(fill.qty, 0.0004)
        self.assertAlmostEqual(fill.quote, 25.0)
        self.assertAlmostEqual(fill.fee, 0.025)          # 0.0125 + 0.0125
        self.assertEqual(fill.fee_asset, "USDT")
        self.assertEqual(fill.order_id, "cqt-buy-1")     # client_id 写入 order_id
        self.assertEqual(fill.ts, 1732000000)
        self.assertFalse(fill.simulated)
        self.assertEqual(fill.raw["orderId"], 778899)
        self.assertNotIn("fee_note", fill.raw)

    def test_sell_qty_uses_quantity_and_floors(self) -> None:
        recorder = self._patch_http(ORDER_SELL_FILLED)
        fill = self.broker.sell_qty("BTCUSDT", 0.001234567, "cqt-sell-1")

        self.assertEqual(len(recorder.requests), 1)
        params = self._assert_signed(recorder.requests[0])
        self.assertEqual(params["side"], "SELL")
        self.assertEqual(params["type"], "MARKET")
        self.assertEqual(params["quantity"], "0.00123")   # 按 1e-5 向下取整
        self.assertNotIn("quoteOrderQty", params)

        self.assertEqual(fill.side, "sell")
        self.assertAlmostEqual(fill.qty, 0.00123)
        self.assertAlmostEqual(fill.price, 62500.0)
        self.assertAlmostEqual(fill.fee, 0.076875)

    def test_client_id_validation_applies_to_real_orders(self) -> None:
        recorder = self._patch_http()
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "bad client id")
        self.assertEqual(ctx.exception.code, "invalid_client_id")
        self.assertEqual(recorder.requests, [])

    def test_buy_below_min_notional_no_request(self) -> None:
        recorder = self._patch_http()
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 4.0, "cqt-small")
        self.assertEqual(ctx.exception.code, "below_min_notional")
        self.assertEqual(recorder.requests, [])

    def test_sell_below_min_qty_no_request(self) -> None:
        recorder = self._patch_http()
        with self.assertRaises(BrokerError) as ctx:
            self.broker.sell_qty("BTCUSDT", 0.000001, "cqt-small")
        self.assertEqual(ctx.exception.code, "below_min_notional")
        self.assertEqual(recorder.requests, [])

    # ---- 手续费口径 ----
    def test_non_usdt_commission_converted_with_note(self) -> None:
        payload = dict(ORDER_BUY_FILLED)
        payload["fills"] = [{"price": "62500", "qty": "0.0004",
                             "commission": "0.00001", "commissionAsset": "BNB"}]
        self._patch_http(payload)
        fill = self.broker.buy_quote("BTCUSDT", 25.0, "cqt-fee-1")
        self.assertAlmostEqual(fill.fee, 0.00001 * 62500.0)   # 按成交价折算近似
        self.assertIn("BNB", fill.raw["fee_note"])
        self.assertIn("折算", fill.raw["fee_note"])

    def test_mixed_commission_assets(self) -> None:
        payload = dict(ORDER_BUY_FILLED)
        payload["fills"] = [
            {"price": "62500", "qty": "0.0002", "commission": "0.01",
             "commissionAsset": "USDT"},
            {"price": "62500", "qty": "0.0002", "commission": "0.00001",
             "commissionAsset": "BNB"},
        ]
        self._patch_http(payload)
        fill = self.broker.buy_quote("BTCUSDT", 25.0, "cqt-fee-2")
        self.assertAlmostEqual(fill.fee, 0.01 + 0.00001 * 62500.0)
        self.assertIn("BNB", fill.raw["fee_note"])

    def test_missing_fills_estimates_fee_with_note(self) -> None:
        payload = dict(ORDER_SELL_FILLED)
        payload.pop("fills")
        self._patch_http(payload)
        fill = self.broker.sell_qty("BTCUSDT", 0.00123, "cqt-fee-3")
        self.assertAlmostEqual(fill.fee, 76.875 * 0.001)     # 按 fee_rate 估算
        self.assertIn("估算", fill.raw["fee_note"])

    def test_order_not_filled_raises(self) -> None:
        payload = dict(ORDER_BUY_FILLED)
        payload.update({"status": "NEW", "executedQty": "0", "cummulativeQuoteQty": "0",
                        "fills": []})
        self._patch_http(payload)
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-nofill")
        self.assertEqual(ctx.exception.code, "order_not_filled")
        self.assertFalse(ctx.exception.retryable)

    # ---- 错误映射 ----
    def test_order_rejected_mapping(self) -> None:
        self._patch_http(http_error(400, {"code": -2010,
                                         "msg": "Account has insufficient balance"}))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-rej")
        exc = ctx.exception
        self.assertEqual(exc.code, "order_rejected")
        self.assertFalse(exc.retryable)
        self.assertIn("insufficient", str(exc).lower())
        self.assertNotIn("signature", str(exc).lower())

    def test_auth_error_mapping(self) -> None:
        self._patch_http(http_error(401, {"code": -2015, "msg": "Invalid API-key"}))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-auth")
        self.assertEqual(ctx.exception.code, "auth_failed")
        self.assertFalse(ctx.exception.retryable)

    def test_signature_error_mapping(self) -> None:
        self._patch_http(http_error(400, {"code": -1022, "msg": "Signature for this request is not valid."}))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.sell_qty("BTCUSDT", 0.00123, "cqt-sig")
        self.assertEqual(ctx.exception.code, "signature_invalid")
        self.assertFalse(ctx.exception.retryable)
        self.assertNotIn("signature=1", str(ctx.exception))

    def test_rate_limited_mapping(self) -> None:
        recorder = self._patch_http(http_error(429, {"code": -1003, "msg": "Too many requests"}))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-rate")
        self.assertEqual(ctx.exception.code, "rate_limited")
        self.assertTrue(ctx.exception.retryable)      # 明确未成交，可以安全重试
        self.assertEqual(len(recorder.requests), 1)

    def test_ip_ban_418_not_retried(self) -> None:
        recorder = self._patch_http(http_error(418, {"code": -1003, "msg": "IP banned"}))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-banned")
        self.assertEqual(ctx.exception.code, "ip_banned")
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(len(recorder.requests), 1)

    def test_timeout_is_not_retried(self) -> None:
        recorder = self._patch_http(TimeoutError("timed out"), ORDER_BUY_FILLED)
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-timeout")
        exc = ctx.exception
        self.assertEqual(exc.code, "order_status_unknown")
        self.assertFalse(exc.retryable)
        self.assertEqual(len(recorder.requests), 1)   # 只发一次，绝不盲目重试

    def test_network_error_is_not_retried(self) -> None:
        recorder = self._patch_http(urllib.error.URLError(OSError("dns fail")))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.sell_qty("BTCUSDT", 0.00123, "cqt-net")
        self.assertEqual(ctx.exception.code, "order_status_unknown")
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(len(recorder.requests), 1)

    def test_server_error_maps_to_unknown(self) -> None:
        recorder = self._patch_http(http_error(503, {}))
        with self.assertRaises(BrokerError) as ctx:
            self.broker.buy_quote("BTCUSDT", 25.0, "cqt-5xx")
        self.assertEqual(ctx.exception.code, "order_status_unknown")
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(len(recorder.requests), 1)

    # ---- 账户 / 行情 ----
    def test_account_balance_parses(self) -> None:
        recorder = self._patch_http({
            "balances": [
                {"asset": "USDT", "free": "100.5", "locked": "0"},
                {"asset": "BTC", "free": "0", "locked": "0.01"},
                {"asset": "ETH", "free": "0", "locked": "0"},
            ]
        })
        balances = self.broker.account_balance()
        self.assertEqual(balances, {"USDT": 100.5, "BTC": 0.01})
        request = recorder.requests[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertTrue(request.full_url.startswith(BASE + "/api/v3/account?"))
        self._assert_signed(request)

    def test_account_balance_returns_empty_on_error(self) -> None:
        self._patch_http(http_error(401, {"code": -2015, "msg": "Invalid API-key"}))
        self.assertEqual(self.broker.account_balance(), {})

    def test_price_delegates_to_market(self) -> None:
        self.assertAlmostEqual(self.broker.price("BTCUSDT"), 62500.0)
        with self.assertRaises(BrokerError) as ctx:
            self.broker.price("NOPEUSDT")
        self.assertEqual(ctx.exception.code, "price_unavailable")
        self.assertTrue(ctx.exception.retryable)

    def test_symbol_info_delegates(self) -> None:
        info = self.broker.symbol_info("BTCUSDT")
        self.assertTrue(info.tradable)
        self.assertEqual(info.step_size, 0.00001)


# --------------------------------------------------------------------------- 时间校准
class BinanceTimeTest(unittest.TestCase):
    def test_init_calibrates_offset(self) -> None:
        recorder = HttpRecorder({"serverTime": 1_700_000_005_000})
        with mock.patch("cqt.broker.urllib.request.urlopen", recorder), \
                mock.patch("cqt.broker.time.time", return_value=1_700_000_000.0):
            broker = BinanceSpotBroker(FakeMarket(), KEY, SECRET, BASE, timeout=1.0)
            self.assertAlmostEqual(broker._time_offset_ms, 5000.0)
            self.assertEqual(broker._timestamp_ms(), 1_700_000_005_000)
        self.assertEqual(len(recorder.requests), 1)
        self.assertEqual(recorder.requests[0].full_url, BASE + "/api/v3/time")

    def test_sync_failure_does_not_crash_init(self) -> None:
        recorder = HttpRecorder(urllib.error.URLError(OSError("dns fail")))
        with mock.patch("cqt.broker.urllib.request.urlopen", recorder):
            broker = BinanceSpotBroker(FakeMarket(), KEY, SECRET, BASE, timeout=1.0)
        self.assertEqual(broker._time_offset_ms, 0.0)
        self.assertEqual(broker._time_checked, 0.0)

    def test_timestamp_error_resyncs_and_retries_once(self) -> None:
        calls: list[bool] = []
        recorder = HttpRecorder(
            http_error(400, {"code": -1021,
                             "msg": "Timestamp for this request is outside of the recvWindow."}),
            ORDER_BUY_FILLED,
        )
        with mock.patch("cqt.broker.urllib.request.urlopen", recorder), \
                mock.patch.object(BinanceSpotBroker, "_sync_time",
                                  new=lambda self, force=False: calls.append(force)):
            broker = BinanceSpotBroker(FakeMarket(), KEY, SECRET, BASE, timeout=1.0)
            fill = broker.buy_quote("BTCUSDT", 25.0, "cqt-resync")
        self.assertEqual(calls, [False, True])        # 初始化一次 + 重试前重新校准一次
        self.assertEqual(len(recorder.requests), 2)   # 只重试一次
        self.assertAlmostEqual(fill.price, 62500.0)

    def test_persistent_timestamp_error_marks_unknown(self) -> None:
        recorder = HttpRecorder(
            http_error(400, {"code": -1021, "msg": "recvWindow"}),
            http_error(400, {"code": -1021, "msg": "recvWindow"}),
        )
        with mock.patch("cqt.broker.urllib.request.urlopen", recorder), \
                mock.patch.object(BinanceSpotBroker, "_sync_time",
                                  new=lambda self, force=False: None):
            broker = BinanceSpotBroker(FakeMarket(), KEY, SECRET, BASE, timeout=1.0)
            with self.assertRaises(BrokerError) as ctx:
                broker.buy_quote("BTCUSDT", 25.0, "cqt-resync2")
        self.assertEqual(ctx.exception.code, "order_status_unknown")
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(len(recorder.requests), 2)


# --------------------------------------------------------------------------- make_broker
class MakeBrokerTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        env_patch = mock.patch.dict(os.environ, {"CQT_NO_LEGACY": "1"}, clear=False)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        sync = mock.patch.object(BinanceSpotBroker, "_sync_time",
                                 new=lambda self, force=False: None)
        sync.start()
        self.addCleanup(sync.stop)

    def _cfg(self, mode: str = "paper") -> Config:
        cfg = Config(root=self.root)
        cfg.mode = mode
        cfg.execution.testnet_key_env = "CQT_UNIT_TESTNET_KEY"
        cfg.execution.testnet_secret_env = "CQT_UNIT_TESTNET_SECRET"
        cfg.execution.live_key_env = "CQT_UNIT_LIVE_KEY"
        cfg.execution.live_secret_env = "CQT_UNIT_LIVE_SECRET"
        return cfg

    def test_paper_assembly(self) -> None:
        cfg = self._cfg("paper")
        broker = make_broker(cfg)
        self.assertIsInstance(broker, PaperBroker)
        self.assertEqual(broker.mode, "paper")
        self.assertAlmostEqual(broker.fee_rate, cfg.execution.fee_rate)
        self.assertAlmostEqual(broker.slippage_bps, cfg.execution.slippage_bps)
        self.assertEqual(broker.market.db_path, self.root / "data" / "qt.db")

    def test_testnet_missing_credentials_names_env_vars(self) -> None:
        cfg = self._cfg("testnet")
        with mock.patch.dict(os.environ, {
                "CQT_UNIT_TESTNET_KEY": "", "CQT_UNIT_TESTNET_SECRET": ""}, clear=False):
            with self.assertRaises(BrokerError) as ctx:
                make_broker(cfg)
        self.assertEqual(ctx.exception.code, "missing_credentials")
        self.assertIn("CQT_UNIT_TESTNET_KEY", str(ctx.exception))
        self.assertIn("CQT_UNIT_TESTNET_SECRET", str(ctx.exception))

    def test_testnet_assembly(self) -> None:
        cfg = self._cfg("testnet")
        with mock.patch.dict(os.environ, {
                "CQT_UNIT_TESTNET_KEY": "unit-fake-key",
                "CQT_UNIT_TESTNET_SECRET": "unit-fake-secret"}, clear=False):
            broker = make_broker(cfg)
        self.assertIsInstance(broker, BinanceSpotBroker)
        self.assertEqual(broker.mode, "testnet")
        self.assertEqual(broker.base_url, cfg.execution.testnet_base)
        self.assertEqual(broker._api_key, "unit-fake-key")
        self.assertNotIn("unit-fake-secret", repr(broker))

    def test_live_requires_enabled_switch(self) -> None:
        cfg = self._cfg("live")
        cfg.execution.live_enabled = False
        with self.assertRaises(BrokerError) as ctx:
            make_broker(cfg)
        self.assertEqual(ctx.exception.code, "live_disabled")

    def test_live_requires_ack_file(self) -> None:
        cfg = self._cfg("live")
        cfg.execution.live_enabled = True
        with self.assertRaises(BrokerError) as ctx:
            make_broker(cfg)
        self.assertEqual(ctx.exception.code, "live_ack_missing")

    def test_live_assembly(self) -> None:
        cfg = self._cfg("live")
        cfg.execution.live_enabled = True
        ack = cfg.live_ack_path
        ack.parent.mkdir(parents=True, exist_ok=True)
        ack.write_text("I UNDERSTAND\n", encoding="utf-8")
        with mock.patch.dict(os.environ, {
                "CQT_UNIT_LIVE_KEY": "unit-live-key",
                "CQT_UNIT_LIVE_SECRET": "unit-live-secret"}, clear=False):
            broker = make_broker(cfg)
        self.assertEqual(broker.mode, "live")
        self.assertEqual(broker.base_url, cfg.execution.live_base)
        self.assertNotIn("unit-live-secret", repr(broker))

    def test_unsupported_mode(self) -> None:
        cfg = self._cfg("staging")
        with self.assertRaises(BrokerError) as ctx:
            make_broker(cfg)
        self.assertEqual(ctx.exception.code, "unsupported_mode")


# --------------------------------------------------------------------------- 冒烟
class PublicEndpointSmokeTest(unittest.TestCase):
    """只读公开端点冒烟：网络失败（手机 DNS 抖动）自动 skip。"""

    def test_public_ticker_price(self) -> None:
        from cqt.market import Market
        try:
            with tempfile.TemporaryDirectory() as tmp:
                market = Market(db_path=Path(tmp) / "qt.db", timeout=3.0,
                                retries=1, min_gap=0.0, legacy_db=None)
                price = PaperBroker(market).price("BTCUSDT")
        except Exception as exc:  # noqa: BLE001 - 网络不可用就跳过
            self.skipTest(f"公开行情不可用，跳过只读冒烟: {type(exc).__name__}")
        self.assertGreater(price, 0)


if __name__ == "__main__":
    unittest.main()
