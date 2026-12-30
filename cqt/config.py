"""配置：`config.json` + 环境变量。所有默认值集中在这里，便于审计。

原则：
- 默认 **paper（模拟盘）**，绝不默认动真钱；
- testnet / live 的密钥只从环境变量读，不写配置文件、不进日志；
- live 需要三重开关：config.mode=live + live_enabled=true + state/LIVE_ACK 文件存在。
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent

DEFAULT_ENTRY_KINDS = [
    "buy1", "buy2", "buy3", "seg_buy1", "seg_buy2", "seg_buy3",
    "seg_fill_buy", "bot", "seg_bot", "seg_win_bot", "zone_bot",
]
DEFAULT_EXIT_KINDS = [
    "sell1", "sell2", "sell3", "seg_sell1", "seg_sell2", "seg_sell3",
    "seg_fill_sell", "top", "seg_top", "seg_win_top", "zone_top",
]
DEFAULT_CANCEL_KINDS = ["zone_cnl_bot", "zone_cnl_top"]
# 空 dict = 不设最长持仓（2026-12-08 用户口径：只靠止盈止损离场）。
# 需要兜底时可写 {"15m": 48}（小时）。
DEFAULT_MAX_HOLD: dict[str, float] = {}
# 2026-12-27 用户确认的分仓默认权重（风险预算倍数）：
# 一类 0.75、二类 1.0、三类 0.5；买卖对称。
DEFAULT_KIND_WEIGHTS: dict[str, float] = {
    "seg_buy1": 0.75, "seg_buy2": 1.0, "seg_buy3": 0.5,
    "seg_sell1": 0.75, "seg_sell2": 1.0, "seg_sell3": 0.5,
}
DEFAULT_SCALE_OUT: list[dict[str, float]] = [
    {"at_r": 1.0, "reduce_frac": 0.25},
    {"at_r": 1.5, "reduce_frac": 0.25},
]


def _only_known(cls: type, data: dict[str, Any]) -> dict[str, Any]:
    known = {f.name for f in fields(cls)}  # type: ignore[arg-type]
    return {k: v for k, v in (data or {}).items() if k in known}


@dataclass
class ChanlunConfig:
    api: str = "http://127.0.0.1:8765"
    pushed: str = "yes"                 # all / yes / no
    poll_seconds: int = 15
    signal_max_age_seconds: int = 900   # 超过这个年龄的入场信号不再追
    request_timeout: float = 8.0
    skip_history_on_start: bool = True  # 首次启动不追历史信号，只做实时
    # 线上信号源：auto=优先直读 monitor.db、失败回退 HTTP；db=只读库；http=只用 HTTP
    signal_source: str = "auto"
    signals_db: str = "/opt/chanlun/data/monitor.db"
    signal_poll_seconds: float = 2.0    # 增量查库/信号轮询间隔（秒）

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ChanlunConfig":
        return cls(**_only_known(cls, data))


@dataclass
class UniverseConfig:
    symbols: list[str] = field(default_factory=list)   # 空 = 自动取监测服务 targets ∩ 可交易现货
    intervals: list[str] = field(default_factory=lambda: ["15m", "30m", "1h", "4h"])
    exclude_symbols: list[str] = field(default_factory=list)
    max_symbols: int = 12

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "UniverseConfig":
        return cls(**_only_known(cls, data))


@dataclass
class SignalConfig:
    entry_kinds: list[str] = field(default_factory=lambda: list(DEFAULT_ENTRY_KINDS))
    exit_kinds: list[str] = field(default_factory=lambda: list(DEFAULT_EXIT_KINDS))
    cancel_kinds: list[str] = field(default_factory=lambda: list(DEFAULT_CANCEL_KINDS))
    # 2026-12-17 监控 R121：盘整背驰候选 seg_cons_* 不再是 seg_buy1/sell1，
    # 只做图上提示、不推送；量化显式识别并忽略（不交易、不误判成一买一卖）。
    ignored_kinds: list[str] = field(default_factory=lambda: [
        "seg_cons_buy", "seg_cons_sell", "seg_top", "seg_bot"])
    require_pushed: bool = True
    cooldown_seconds: int = 1800
    max_entries_per_day: int = 6
    min_bar_age_seconds: int = 0        # 信号 K 线至少要收盘多少秒（防抢跑）

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SignalConfig":
        return cls(**_only_known(cls, data))


@dataclass
class RiskConfig:
    risk_per_trade_pct: float = 0.5
    max_position_pct: float = 20.0
    max_gross_exposure_pct: float = 60.0
    max_positions: int = 3
    max_same_direction: int = 3        # 同方向最多持仓数（防同涨同跌集中）
    daily_loss_limit_pct: float = 2.0
    atr_period: int = 14
    atr_stop_mult: float = 1.5
    take_profit_rr: float = 2.0
    trailing: str = "none"              # none / be / trail / stage075（见 risk.py）
    be_buffer_bps: float = 1.0          # stage075 净保本缓冲（1bp=0.01%）
    max_hold_hours: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_MAX_HOLD))
    risk_buffer_pct: float = 2.0        # 定量时给风险距离留 2% 缓冲（成交价可能比计划价差）
    min_order_quote: float = 10.0
    kill_switch_file: str = "state/KILL"
    # ---- 分仓 / 加减仓（2026-12-27 设计稿 position-scaling-design-20261227.md）----
    kind_weights: dict[str, float] = field(
        default_factory=lambda: dict(DEFAULT_KIND_WEIGHTS))
    default_kind_weight: float = 0.5
    max_total_risk_pct: float = 2.5     # 所有持仓“现价到止损 + 预估平仓费”的总风险上限
    max_position_weight: float = 2.0    # 单品种权重上限（初始 1.0 + 两次 0.5）
    add_scale: float = 0.5              # 加仓风险预算 = 基础风险 × 信号权重 × add_scale
    max_adds: int = 2                   # 同一持仓最多加仓次数
    add_min_r: float = 0.5              # 浮盈达到多少 R 才允许加仓
    add_max_r: float = 1.5              # 超过多少 R 不再追高加仓
    add_min_interval_seconds: int = 300
    opposite_reduce_max_pct: float = 0.5  # 单个反向信号最多减当前仓位的比例
    allow_flip: bool = False            # 默认只减不反手
    scale_out: list[dict[str, float]] = field(
        default_factory=lambda: [dict(x) for x in DEFAULT_SCALE_OUT])

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RiskConfig":
        return cls(**_only_known(cls, data))


@dataclass
class ExecutionConfig:
    fee_rate: float = 0.001             # 现货双边各 0.1%（BNB 抵扣请自行下调）
    slippage_bps: float = 2.0
    testnet_key_env: str = "CQT_TESTNET_KEY"
    testnet_secret_env: str = "CQT_TESTNET_SECRET"
    testnet_base: str = "https://testnet.binance.vision"
    live_key_env: str = "CQT_LIVE_KEY"
    live_secret_env: str = "CQT_LIVE_SECRET"
    live_base: str = "https://api.binance.com"
    live_enabled: bool = False
    live_ack_file: str = "state/LIVE_ACK"
    recv_window_ms: int = 5000
    request_timeout: float = 10.0
    max_orders_per_minute: int = 10

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ExecutionConfig":
        return cls(**_only_known(cls, data))


@dataclass
class NotifyConfig:
    enabled: bool = True
    queue_dir: str = "/opt/chanlun-bridge/notify"   # dsh-go 通知桥队列（复用缠论项目现成链路）
    sound: bool = True
    open_url_base: str = ""             # 可选：手机可打开的状态页，如 http://127.0.0.1:8778

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "NotifyConfig":
        return cls(**_only_known(cls, data))


@dataclass
class BacktestConfig:
    signals_db: str = "/opt/chanlun/data/monitor.db"
    start: str = ""                     # UTC `YYYY-MM-DD`，空 = 全部
    end: str = ""
    fee_rate: float = 0.001
    slippage_bps: float = 2.0
    initial_cash: float = 10000.0
    param_sweep: bool = True
    rr_grid: list[float] = field(default_factory=lambda: [1.5, 2.0, 3.0])
    atr_mult_grid: list[float] = field(default_factory=lambda: [1.0, 1.5, 2.0])
    protect_grid: list[str] = field(default_factory=lambda: ["none", "be", "trail"])
    report_path: str = "reports/backtest.md"

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "BacktestConfig":
        return cls(**_only_known(cls, data))


@dataclass
class TentativeConfig:
    """暂定买点 → 确认层：监听监控端的「暂定预警」，默认触发 K 线收盘即进场。"""
    enabled: bool = True
    confirm_bars: int = 0             # 信号 K 线收盘后再等几根完整 K 线；0=触发即入场
    break_tol_pct: float = 0.0         # 允许最低点跌破信号价的比例（%），0=不允许
    min_break_pct: float = 0.1         # 确认时收盘至少高于信号价的比例（%）
    require_above_signal_high: bool = False  # 是否要求收盘也站上信号 K 线高点
    exit_on_void: bool = True                # 已开仓后收到该点「已作废/已撤销」→ 立即离场
    require_fractal: bool = True             # 暂定买点确认时必须已有（原始K线）分型
    require_monitor_fx: bool = True          # 还必须命中监控 /api/structures 的 fx（结构口径）

    fractal_max_age_bars: int = 4            # 分型距入场最多几根（要求“新鲜分型”）
    fractal_price_tol_pct: float = 0.3       # 分型低点与信号价的允许偏差（%）
    skip_direction_conflict: bool = True     # 监控标了「方向冲突」的暂定点默认不追
    max_age_bars: int = 8              # 超过这么多根还没确认就放弃

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TentativeConfig":
        return cls(**_only_known(cls, data))


@dataclass
class SegPointConfig:
    """段系统 1/2/3 类买卖点（监控 /api/segpoints 回放结果）。

    为什么单独一条数据源：监控的 `signals` 表只收笔级/片区/段背驰窗，
    **最终段买卖点只存在于 segpoints 回放结果里**，所以必须单独轮询。
    """
    # ⚠️ 默认关闭：/api/segpoints 每次都要现算尾部回放（冷快照实测 20~25s，
    # 且会与监控进程抢 GIL），高频轮询会把监控所有接口拖到超时。
    # 段买卖点改走"暂定预警 + 确认层"（cqt/tentative.py）；这里仅作可选补充。
    enabled: bool = False
    poll_seconds: int = 90          # 轮询间隔
    symbols_per_cycle: int = 4      # 每轮最多查几个标的（segpoints 单次 0.5~3s）
    max_age_seconds: int = 1800     # 点被"报告"后多久内有效（t_rep → 现在）
    allow_provisional: bool = False  # 是否允许 provisional 点
    allow_broken: bool = False       # broken=true 视为已失效，默认不做
    require_t_rep: bool = True       # 必须有报告时间，避免吃到历史点

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SegPointConfig":
        return cls(**_only_known(cls, data))


@dataclass
class FuturesConfig:
    """币安 USDⓈ-M 合约（双向）参数。当前先实现 paper 合约模拟。"""
    leverage: int = 3
    fee_rate: float = 0.0005          # taker 0.05%/边
    testnet_base: str = "https://testnet.binancefuture.com"
    testnet_key_env: str = "CQT_FUTURES_TESTNET_KEY"
    testnet_secret_env: str = "CQT_FUTURES_TESTNET_SECRET"
    live_base: str = "https://fapi.binance.com"
    live_key_env: str = "CQT_FUTURES_LIVE_KEY"
    live_secret_env: str = "CQT_FUTURES_LIVE_SECRET"

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "FuturesConfig":
        return cls(**_only_known(cls, data))


@dataclass
class SnapshotConfig:
    enabled: bool = True
    dir: str = "reports/trades"          # 相对仓库根
    pre_bars: int = 90                   # 开仓前保留的 K 线根数
    post_bars: int = 90                  # 平仓后保留的 K 线根数
    gallery_limit: int = 200             # 首页最多展示多少笔

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SnapshotConfig":
        return cls(**_only_known(cls, data))


@dataclass
class Config:
    mode: str = "paper"
    market_type: str = "spot"          # spot / futures
    initial_cash: float = 10000.0
    log_level: str = "INFO"
    loop_seconds: int = 20
    root: Path = ROOT
    data_dir: str = "data"
    state_dir: str = "state"
    chanlun: ChanlunConfig = field(default_factory=ChanlunConfig)
    universe: UniverseConfig = field(default_factory=UniverseConfig)
    signals: SignalConfig = field(default_factory=SignalConfig)
    risk: RiskConfig = field(default_factory=RiskConfig)
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    notify: NotifyConfig = field(default_factory=NotifyConfig)
    backtest: BacktestConfig = field(default_factory=BacktestConfig)
    snapshots: SnapshotConfig = field(default_factory=SnapshotConfig)
    tentative: TentativeConfig = field(default_factory=TentativeConfig)
    segpoints: SegPointConfig = field(default_factory=SegPointConfig)
    futures: FuturesConfig = field(default_factory=FuturesConfig)

    # ---- 派生路径 ----
    def path(self, *parts: str) -> Path:
        p = self.root.joinpath(*parts)
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    @property
    def state_path(self) -> Path:
        return self.path(self.state_dir, "state.json")

    @property
    def status_path(self) -> Path:
        return self.path(self.state_dir, "status.json")

    @property
    def events_path(self) -> Path:
        return self.path(self.state_dir, "events.jsonl")

    @property
    def kill_switch_path(self) -> Path:
        return self.path(self.risk.kill_switch_file)

    @property
    def live_ack_path(self) -> Path:
        return self.path(self.execution.live_ack_file)

    def log_path(self) -> Path:
        return self.path(self.state_dir, "trader.log")

    # ---- 加载 ----
    @classmethod
    def load(cls, path: str | os.PathLike[str] | None = None) -> "Config":
        cfg_path = Path(path or os.environ.get("CQT_CONFIG") or ROOT / "config.json")
        if cfg_path.exists():
            raw = json.loads(cfg_path.read_text(encoding="utf-8"))
        else:
            # 没有 config.json 时写一份模板，并**按模板生效**（不是退回代码里的宽默认）
            raw = json.loads((ROOT / "config.example.json").read_text(encoding="utf-8"))
            cfg_path.write_text(json.dumps(raw, ensure_ascii=False, indent=2) + "\n",
                                encoding="utf-8")
        base = cls()
        base.mode = str(raw.get("mode", base.mode)).lower()
        base.market_type = str(raw.get("market_type", base.market_type)).lower()
        base.initial_cash = float(raw.get("initial_cash", base.initial_cash))
        base.log_level = str(raw.get("log_level", base.log_level)).upper()
        base.loop_seconds = int(raw.get("loop_seconds", base.loop_seconds))
        base.data_dir = str(raw.get("data_dir", base.data_dir))
        base.state_dir = str(raw.get("state_dir", base.state_dir))
        for name, factory in (
            ("chanlun", ChanlunConfig), ("universe", UniverseConfig),
            ("signals", SignalConfig), ("risk", RiskConfig),
            ("execution", ExecutionConfig), ("notify", NotifyConfig),
            ("backtest", BacktestConfig), ("snapshots", SnapshotConfig),
            ("tentative", TentativeConfig), ("futures", FuturesConfig),
            ("segpoints", SegPointConfig),
        ):
            data = raw.get(name)
            if isinstance(data, dict):
                setattr(base, name, factory.from_dict(data))  # type: ignore[operator]
        base.validate()
        return base

    def validate(self) -> None:
        if self.mode not in ("paper", "testnet", "live"):
            raise ValueError(f"mode 必须是 paper/testnet/live，收到 {self.mode!r}")
        if self.market_type not in ("spot", "futures"):
            raise ValueError(f"market_type 必须是 spot/futures，收到 {self.market_type!r}")
        if self.market_type == "futures":
            if not (1 <= self.futures.leverage <= 20):
                raise ValueError("futures.leverage 必须在 1~20")
            if not (0 < self.futures.fee_rate <= 0.01):
                raise ValueError("futures.fee_rate 必须在 (0, 0.01]")
        if self.initial_cash <= 0:
            raise ValueError("initial_cash 必须 > 0")
        r = self.risk
        if not (0 < r.risk_per_trade_pct <= 5):
            raise ValueError("risk_per_trade_pct 建议在 (0, 5]")
        if not (0 < r.max_position_pct <= 100):
            raise ValueError("max_position_pct 必须在 (0, 100]")
        if not (0 < r.max_gross_exposure_pct <= 100):
            raise ValueError("max_gross_exposure_pct 必须在 (0, 100]")
        if r.trailing not in ("none", "be", "trail", "stage075"):
            raise ValueError("trailing 必须是 none/be/trail/stage075")
        if not (0 <= r.be_buffer_bps <= 50):
            raise ValueError("be_buffer_bps 必须在 0~50")
        if not isinstance(r.kind_weights, dict):
            raise ValueError("kind_weights 必须是 kind→权重 的对象")
        for kind, weight in r.kind_weights.items():
            try:
                w = float(weight)
            except (TypeError, ValueError):
                raise ValueError(f"kind_weights[{kind!r}] 不是数字") from None
            if not (0.0 <= w <= 2.0):
                raise ValueError(f"kind_weights[{kind!r}] 必须在 0~2")
        if not (0.0 <= float(r.default_kind_weight) <= 2.0):
            raise ValueError("default_kind_weight 必须在 0~2")
        if not (0 < float(r.max_total_risk_pct) <= 10.0):
            raise ValueError("max_total_risk_pct 必须在 (0, 10]")
        max_w = max([float(r.default_kind_weight)]
                    + [float(x) for x in r.kind_weights.values()] or [0.0])
        if not (max_w <= float(r.max_position_weight) <= 5.0):
            raise ValueError("max_position_weight 必须 >= 最大信号权重且 <= 5")
        if not (0 < float(r.add_scale) <= 1.0):
            raise ValueError("add_scale 必须在 (0, 1]")
        if not (0 <= int(r.max_adds) <= 5):
            raise ValueError("max_adds 必须在 0~5")
        if not (float(r.add_min_r) < float(r.add_max_r)):
            raise ValueError("add_min_r 必须小于 add_max_r")
        if not (-2.0 <= float(r.add_min_r) <= 3.0):
            raise ValueError("add_min_r 必须在 -2~3")
        if int(r.add_min_interval_seconds) < 0:
            raise ValueError("add_min_interval_seconds 不能为负")
        if not (0 < float(r.opposite_reduce_max_pct) <= 1.0):
            raise ValueError("opposite_reduce_max_pct 必须在 (0, 1]")
        if not isinstance(r.scale_out, list):
            raise ValueError("scale_out 必须是 [{at_r, reduce_frac}, ...]")
        tp_rr = float(r.take_profit_rr)
        if tp_rr < 0:
            raise ValueError("take_profit_rr 不能为负（0 表示不设固定止盈，只走移动止损）")
        total_frac = 0.0
        last_at = -1.0
        for i, stage in enumerate(r.scale_out):
            if not isinstance(stage, dict):
                raise ValueError(f"scale_out[{i}] 必须是对象")
            try:
                at_r = float(stage.get("at_r"))
                frac = float(stage.get("reduce_frac"))
            except (TypeError, ValueError):
                raise ValueError(f"scale_out[{i}] 缺少数字 at_r/reduce_frac") from None
            if at_r <= 0 or (tp_rr > 0 and at_r >= tp_rr):
                raise ValueError(
                    f"scale_out[{i}].at_r 必须在 (0, take_profit_rr={r.take_profit_rr})；"
                    "不设止盈时请置 scale_out=[]")
            if at_r <= last_at:
                raise ValueError("scale_out 必须按 at_r 严格升序")
            last_at = at_r
            if not (0 < frac <= 1.0):
                raise ValueError(f"scale_out[{i}].reduce_frac 必须在 (0, 1]")
            total_frac += frac
        if total_frac > 1.0 + 1e-9:
            raise ValueError("scale_out 的 reduce_frac 总和不能超过 1")
        if self.signals.require_pushed and self.chanlun.pushed == "no":
            raise ValueError("signals.require_pushed=true 与 chanlun.pushed=no 冲突")
        if self.mode == "live":
            if not self.execution.live_enabled:
                raise ValueError("mode=live 需要 execution.live_enabled=true（默认关闭是安全的）")
            if not self.live_ack_path.exists():
                raise ValueError(
                    f"mode=live 需要存在确认文件 {self.live_ack_path}（写一行 'I UNDERSTAND' 即可）")
        if self.mode == "testnet":
            if not (os.environ.get(self.execution.testnet_key_env)
                    and os.environ.get(self.execution.testnet_secret_env)):
                raise ValueError(
                    f"testnet 需要环境变量 {self.execution.testnet_key_env} / "
                    f"{self.execution.testnet_secret_env}")
        if not (0 <= self.tentative.confirm_bars <= 12):
            raise ValueError("tentative.confirm_bars 必须在 0~12（0=触发K线收盘即入场）")
        if self.tentative.max_age_bars <= self.tentative.confirm_bars:
            raise ValueError("tentative.max_age_bars 必须大于 confirm_bars")
        if self.snapshots.pre_bars < 0 or self.snapshots.post_bars < 0:
            raise ValueError("snapshots.pre_bars / post_bars 不能为负")
        if not (0 < self.snapshots.gallery_limit <= 5000):
            raise ValueError("snapshots.gallery_limit 必须在 (0, 5000]")
        # max_hold_hours 为空 = 不设最长持仓，因此这里不再强制每个周期都有值
        if self.mode == "live":
            # 真钱模式额外限制：不允许高风险敞口一次性拉满
            if self.risk.max_gross_exposure_pct > 80:
                raise ValueError("live 模式的 max_gross_exposure_pct 不得超过 80")
