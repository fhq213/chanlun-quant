# chanlun-quant 模块契约（并行开发用）

> 本文件是 Lead 与队友之间的接口约定。**先读它，再动手**。改接口要先在任务板上说明。

## 目标

把本机常驻的**缠论监测预警服务**（`/opt/chanlun`，HTTP `127.0.0.1:8765`）产出的买卖点/背驰信号，
接入 Binance 量化自动交易：默认 **paper 模拟盘**；testnet/live 是可选执行层，带多重开关。
所有模块 **纯标准库（Python 3.12）**，不引入 pandas/numpy/ccxt。

## 目录

```
chanlun-quant/
├── cqt/
│   ├── models.py       # 数据结构（已完成）
│   ├── timeutil.py     # 时间工具（已完成）
│   ├── config.py       # 配置（已完成）
│   ├── indicators.py   # EMA/SMA/ATR/RSI（已完成）
│   ├── market.py       # 行情/K线缓存/交易规则（已完成）
│   ├── chanlun.py      # 信号源：HTTP + SQLite（已完成）
│   ├── risk.py         # 仓位/风控（Lead）
│   ├── rules.py        # 信号→意图（Lead）
│   ├── engine.py       # 交易主循环/状态机（Lead）
│   ├── notify.py       # dsh-go 通知桥（Lead）
│   ├── broker.py       # ★ 队友 A：撮合/下单
│   └── backtest.py     # ★ 队友 B：回测
├── tests/              # unittest，python3 -m unittest discover -s tests -v
├── reports/            # 回测报告
└── run.py              # CLI（Lead）
```

**写入范围（严格）**
- 队友 A（broker）：`cqt/broker.py`、`tests/test_broker.py`。
- 队友 B（backtest）：`cqt/backtest.py`、`tests/test_backtest.py`、`scripts/run_backtest.py`、`reports/`。
- Lead：其余文件。**不要改别人的文件**；需要接口变更先发消息。

## 已完成模块怎么用

```python
from cqt.config import Config
from cqt.market import Market
from cqt.chanlun import ChanlunClient, load_signals_from_db
from cqt.models import SignalEvent, Fill, SymbolInfo, Position, Trade, Intent

cfg = Config.load()                       # 默认 paper；路径以仓库根为基准
market = Market(cfg.root / "data" / "qt.db")   # 别用位置参数猜顺序，显式传 db_path
client = ChanlunClient(cfg.chanlun.api, cfg.chanlun.pushed)
signals = load_signals_from_db(cfg.backtest.signals_db)   # 回测用（只读）
```

- `Market.kline_range(symbol, interval, start_ts, end_ts)` 返回 `[{t,o,h,l,c,v}]`，t 为 UTC 秒，升序，缓存优先。
- `Market.symbol_info(symbol)` → `SymbolInfo(tradable, step_size, min_qty, min_notional, tick_size)`。
- `Market.ticker(symbol)`、`Market.tickers(symbols)`。
- `load_signals_from_db` 已把 `div_type` 映射为 `kind`，`side` 由 kind 推导（buy/sell/info）。

## ★ 队友 A：broker.py

### 必须导出

```python
class BrokerError(RuntimeError):
    """执行失败。retryable=True 表示可安全重试（只读操作/明确未成交）。"""

class BaseBroker:
    mode: str                                  # paper / testnet / live
    def price(self, symbol: str) -> float: ...
    def symbol_info(self, symbol: str) -> SymbolInfo: ...
    def buy_quote(self, symbol: str, quote: float, client_id: str) -> Fill: ...
    def sell_qty(self, symbol: str, qty: float, client_id: str) -> Fill: ...
    def account_balance(self) -> dict[str, float]: ...   # 读不到返回 {}
    def close(self) -> None: ...

class PaperBroker(BaseBroker):
    def __init__(self, market: Market, fee_rate: float = 0.001,
                 slippage_bps: float = 2.0): ...

class BinanceSpotBroker(BaseBroker):
    def __init__(self, market: Market, api_key: str, secret: str,
                 base_url: str, mode: str = "testnet",
                 fee_rate: float = 0.001, timeout: float = 10.0,
                 recv_window_ms: int = 5000): ...

def make_broker(cfg: Config) -> BaseBroker:
    """paper: 真实数据 CDN 行情模拟成交；testnet/live: 读环境变量密钥、校验存在。"""
```

### 成交口径（必须与 Lead 的 engine/backtest 一致）

- **现货、只做多**，市价单。
- 买入按报价金额（quote）：`qty = quote / fill_price`，按 `step_size` **向下取整**；不足 `min_qty`
  或名义 `< min_notional` → `BrokerError("below_min_notional")`。
- 卖出按数量：同样向下取整；超过持仓由 engine 保证。
- 模拟滑点：买入 `fill = price * (1 + slippage_bps/10000)`，卖出 `fill = price * (1 - ...)`。
- 手续费：`fee = quote * fee_rate`（paper）；真实单从 `fills` 的 `commission` 汇总，若
  `commissionAsset` 不是 USDT，按成交价折算成 USDT 近似并在 `Fill.raw["fee_note"]` 注明。
- `client_id`（`newClientOrderId`）：只用 `[A-Za-z0-9_-]`，长度 ≤ 36；写入 `Fill.order_id`。
- **真实下单禁止盲目重试**：网络超时/未知结果 → `BrokerError("order_status_unknown", retryable=False)`，
  由 engine 停机告警，避免重复下单。签名参数：`timestamp`（ms）+ `recvWindow`，HMAC-SHA256。
- 时间戳偏移：初始化时读 `/api/v3/time` 校准本地偏移；遇 `-1021` 重试一次。
- 不打印密钥；错误信息里也不要带签名串。
- 测试网/实盘都用 `/api/v3/order`，`side=BUY` 时传 `quoteOrderQty`；`side=SELL` 传 `quantity`。
- 测试：`tests/test_broker.py` 用注入的假 HTTP（monkeypatch `_http_json`/`_request`）覆盖：
  签名正确性、精度取整、最小名义额拒单、BUY/SELL 参数、错误码映射、不重试下单。
  **单元测试不许用真实密钥、不许下真实订单**；可以访问公开端点做只读冒烟（网络失败则 skip）。

## ★ 队友 B：backtest.py

### 信号流与成交假设（**禁止未来函数**）

- 输入 `signals: list[SignalEvent]`（已按 bar_ts 升序）与 `market`。
- 信号的 `bar_ts` 是 K 线**开盘时间**，信号在该 K 线**收盘后**才可见；因此：
  - 入场/离场价 = **信号 K 线之后下一根 K 线的 open**（若下一根不存在则跳过）；
  - 期间止损/止盈用后续每根 bar 的 high/low 判定（先判止损再判止盈，保守）；
  - 到期平仓 = 超时后第一根 bar 的 open（或最后一根 close）。
- 手续费与滑点：开仓 `open*(1+slip)`、平仓 `close*(1-slip)`，双边各 `notional*fee_rate`。
- 只做多现货；同一 symbol 同时只允许一个持仓；反手卖出信号只平仓不反手开空。
- 退出优先级：信号离场（sell side / cancel）> 止损/移动止损 > 止盈 > 超时。

### 接口

```python
@dataclass
class BacktestParams:
    rr: float = 2.0
    atr_mult: float = 1.5
    atr_period: int = 14
    protect: str = "none"                 # none / be / trail
    risk_per_trade_pct: float = 0.5
    max_position_pct: float = 20.0
    max_gross_exposure_pct: float = 60.0
    max_positions: int = 3
    cooldown_seconds: int = 1800
    max_hold_hours: dict[str, float] | None = None
    initial_cash: float = 10000.0
    fee_rate: float = 0.001
    slippage_bps: float = 2.0
    entry_kinds: set[str] | None = None   # None = config 默认
    exit_kinds: set[str] | None = None
    cancel_kinds: set[str] | None = None

@dataclass
class BacktestResult:
    params: BacktestParams
    trades: list[Trade]
    equity_curve: list[tuple[int, float]]
    metrics: dict[str, float]
    signals: int
    start_ts: int
    end_ts: int
    errors: list[str]

class Backtester:
    def __init__(self, market: Market, config: Config): ...
    def run(self, signals: list[SignalEvent],
            params: BacktestParams | None = None) -> BacktestResult: ...
    def sweep(self, signals: list[SignalEvent]) -> list[BacktestResult]: ...   # 用 config.backtest 的网格

def render_report(results: list[BacktestResult], path: str | Path,
                  notes: str = "") -> None:
    """生成 markdown 报告：参数表、指标对比、按 kind/品种拆分、样本量与局限。"""

def load_default_signals(config: Config) -> list[SignalEvent]:
    """load_signals_from_db(config.backtest.signals_db)，按 config.backtest.start/end 过滤。"""
```

### 指标（metrics 键名固定，报告直接用）

`trades, win_rate(%), profit_factor, avg_r, expectancy_r, total_return_pct, max_drawdown_pct,
sharpe, exposure_pct, avg_hold_hours, fees_paid, final_equity, buy_hold_pct, sample_start, sample_end`

- 权益曲线按「每次平仓后」记录，并在样本末尾按最后收盘价补一个点；sharpe 用日收益（无风险利率 0）。
- `buy_hold_pct`：同期等权买入持有（用每个交易到的 symbol 的第一个可交易 close 到最后一个 close 的平均收益）。
- 参数扫描默认网格小一点（rr × atr_mult × protect，最多 27 组），报告里列出前 5 与最差 3。

### 回测样本

- 信号库 `/opt/chanlun/data/monitor.db`，目前只有 **2026-11-01 ~ 11-26**（约 4 周、245 条）。
  必须在报告「局限」里明确：样本短、只覆盖一个市场阶段，结论仅供参考；在线 paper 数据会持续累积。
- 可交易标的仅限 Binance 现货（`KORUUSDT/SOXLUSDT/ZHONGJIUSDT` 是 OKX 数据，**排除**）。
- 运行：`python3 scripts/run_backtest.py --config config.json`（默认输出 `reports/backtest.md`）。
- 网络不稳时利用 `Market` 的本地缓存；失败要在 errors 里记录而不是整批崩。

## 测试与验收

- 全部测试：`cd /root/workspace/chanlun-quant && python3 -m unittest discover -s tests -v`。
- 不联网也能跑单元测试（网络只在冒烟/回测脚本里）。
- 代码风格：标准库、类型注解、中文注释说明口径；不要吞异常不记录。
- 完成后在共享任务里 `complete`，并给 Lead 发消息：改了什么、怎么跑、结果/风险。
