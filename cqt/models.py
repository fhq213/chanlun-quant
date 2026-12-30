"""核心数据结构。所有模块只依赖这里定义的契约，避免各写一套字典。

时间字段统一为 UTC 秒级 int；金额单位 USDT；数量单位 base（如 BTC）。
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class SignalEvent:
    """一条来自缠论监测服务 `/api/m/signals` 的信号（已归一化）。"""

    id: int
    symbol: str
    interval: str
    kind: str
    side: str                 # buy / sell / info（由 kinds.py 给出）
    price: float
    bar_ts: int               # 信号所属 K 线开盘时间（UTC 秒）
    created_ts: int           # 入库/触发时间（UTC 秒）
    level: str = ""
    ratio: float | None = None
    message: str = ""
    pushed: bool = True
    source: str = ""
    label: str = ""

    @property
    def key(self) -> str:
        """同一事件去重键（监测服务会把同一事件重复报出）。"""
        return f"{self.symbol}|{self.interval}|{self.kind}|{self.bar_ts}"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Intent:
    """策略层输出的动作意图；执行层负责风控复核与落地。"""

    action: str               # open_long / close_long / none
    symbol: str
    reason: str
    signal_id: int | None = None
    kind: str = ""
    interval: str = ""
    stop: float | None = None
    take_profit: float | None = None
    max_hold_seconds: int | None = None

    @property
    def actionable(self) -> bool:
        return self.action in ("open_long", "open_short", "close_long", "close_short")


@dataclass
class SymbolInfo:
    symbol: str
    base: str = ""
    quote: str = "USDT"
    tradable: bool = False
    step_size: float = 0.0       # LOT_SIZE.stepSize
    min_qty: float = 0.0
    min_notional: float = 5.0
    tick_size: float = 0.0


@dataclass
class Fill:
    symbol: str
    side: str                  # buy / sell
    price: float
    qty: float
    quote: float
    fee: float
    fee_asset: str = "USDT"
    order_id: str = ""
    ts: int = 0
    simulated: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PositionLeg:
    """一次入场形成的仓位 leg（分仓/加减仓的最小成本核算单位）。"""

    leg_id: str
    qty: float
    entry_price: float
    entry_ts: int
    entry_fee: float = 0.0
    entry_quote: float = 0.0
    margin: float = 0.0
    kind: str = ""
    weight: float = 1.0
    risk_per_unit: float = 0.0
    initial_risk: float = 0.0
    signal_id: int = 0
    origin: str = "signal"
    candidate_key: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PositionLeg":
        fields = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in (data or {}).items() if k in fields})


@dataclass
class Position:
    symbol: str
    qty: float
    entry_price: float
    entry_ts: int
    interval: str
    kind: str
    signal_id: int
    stop: float
    take_profit: float
    max_hold_seconds: int
    entry_fee: float = 0.0
    entry_quote: float = 0.0
    high_water: float = 0.0
    low_water: float = 0.0
    trail_stop: float | None = None
    side: str = "long"             # long / short（现货恒为 long）
    leverage: float = 1.0
    margin: float = 0.0            # 合约保证金；现货为 0
    meta: dict[str, Any] = field(default_factory=dict)
    # ---- 分仓 / 加减仓 / episode ----
    legs: list[PositionLeg] = field(default_factory=list)
    risk_weight: float = 1.0       # 当前剩余权重单位
    add_count: int = 0
    scale_out_done: list[str] = field(default_factory=list)
    episode_id: str = ""
    anchor_entry: float = 0.0      # 首次入场价（R 阈值/追踪锚点）
    anchor_risk_per_unit: float = 0.0  # 首次入场的 1R 距离
    scale_base_qty: float = 0.0    # 首次开仓数量（分批止盈按它算比例）
    episode_initial_risk: float = 0.0
    last_add_ts: int = 0

    def unrealized_pnl(self, price: float) -> float:
        direction = 1.0 if self.side != "short" else -1.0
        return (float(price) - self.entry_price) * self.qty * direction - self.entry_fee

    def gross_unrealized(self, price: float) -> float:
        direction = 1.0 if self.side != "short" else -1.0
        return (float(price) - self.entry_price) * self.qty * direction

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def ensure_legs(self) -> None:
        """旧仓（没有 legs）迁移成一个 leg；补齐锚点/权重/episode 字段。"""
        if self.legs is None:
            self.legs = []
        if self.scale_out_done is None:
            self.scale_out_done = []
        if not self.legs:
            risk_unit = float(
                (self.meta or {}).get("risk_per_unit")
                or abs(float(self.entry_price) - float(self.stop or 0.0))
                or 0.0)
            weight = float(self.risk_weight or 1.0)
            leg = PositionLeg(
                leg_id=f"{self.symbol}|{int(self.entry_ts)}|{int(self.signal_id)}",
                qty=float(self.qty), entry_price=float(self.entry_price),
                entry_ts=int(self.entry_ts), entry_fee=float(self.entry_fee),
                entry_quote=float(self.entry_quote), margin=float(self.margin),
                kind=str(self.kind), weight=weight, risk_per_unit=risk_unit,
                initial_risk=float(self.qty) * risk_unit,
                signal_id=int(self.signal_id),
                origin=str((self.meta or {}).get("origin") or "signal"),
                candidate_key=str((self.meta or {}).get("origin_key") or ""),
            )
            self.legs = [leg]
        if not self.anchor_entry:
            self.anchor_entry = float(self.entry_price)
        if not self.anchor_risk_per_unit:
            self.anchor_risk_per_unit = float(
                (self.meta or {}).get("risk_per_unit")
                or abs(float(self.entry_price) - float(self.stop or 0.0))
                or 0.0)
        if not self.scale_base_qty:
            self.scale_base_qty = float(self.qty)
        if not self.episode_id:
            self.episode_id = (f"{self.symbol}|{int(self.entry_ts)}|"
                               f"{int(self.signal_id)}")
        if not self.risk_weight:
            self.risk_weight = sum(float(x.weight) for x in self.legs) or 1.0
        if not self.episode_initial_risk:
            self.episode_initial_risk = sum(
                float(x.initial_risk) for x in self.legs)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Position":
        fields = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        raw = {k: v for k, v in data.items() if k in fields}
        legs_raw = raw.pop("legs", None) or []
        pos = cls(**raw)
        pos.legs = []
        for item in legs_raw:
            if isinstance(item, PositionLeg):
                pos.legs.append(item)
            elif isinstance(item, dict):
                try:
                    pos.legs.append(PositionLeg.from_dict(item))
                except Exception:  # noqa: BLE001 - 坏 leg 不拖垮账户
                    continue
        pos.ensure_legs()
        return pos


@dataclass
class Trade:
    """已平仓的一笔交易（现货多头）。"""

    symbol: str
    qty: float
    entry_price: float
    exit_price: float
    entry_ts: int
    exit_ts: int
    pnl: float                 # 净盈亏（已扣双边手续费）
    pnl_pct: float             # 相对投入资金（含费）
    fee: float
    reason: str                # stop / trailing / take_profit / signal / timeout / cancel / manual / kill
    interval: str = ""
    kind: str = ""             # 入场信号类型
    entry_signal_id: int = 0
    exit_signal_id: int = 0
    hold_seconds: int = 0
    r_multiple: float = 0.0    # 盈亏 / 初始风险金额
    mode: str = "paper"
    entry_order_id: str = ""
    exit_order_id: str = ""
    stop: float = 0.0
    take_profit: float = 0.0
    chart_path: str = ""          # 相对 reports/ 的 K 线快照路径
    snapshot_complete: bool = False  # 离场后 90 根是否已经补全
    origin: str = "signal"        # signal / tentative（暂定确认层进场）
    side: str = "long"            # long / short
    leverage: float = 1.0
    margin: float = 0.0
    # 入场依据（结构审计用）：信号K线、信号价、命中的监控分型
    signal_bar_ts: int = 0
    signal_price: float = 0.0
    entry_fx_ts: int = 0
    entry_fx_price: float = 0.0
    entry_fx_type: str = ""
    # ---- 分仓 / episode ----
    episode_id: str = ""
    partial: bool = False
    remaining_qty: float = 0.0
    initial_risk: float = 0.0
    leg_id: str = ""
    position_weight_after: float = 0.0
    # 触发买卖点（中文+原始 kind）：入场 leg 与反向离场信号各自独立。
    trigger_kind: str = ""
    trigger_label: str = ""
    exit_trigger_kind: str = ""
    exit_trigger_label: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AccountState:
    """账户快照（引擎持久化；实时执行层按成交更新）。"""

    cash: float
    initial_cash: float
    positions: dict[str, Position] = field(default_factory=dict)
    realized_pnl_today: float = 0.0
    day: str = ""                       # UTC 日期 YYYY-MM-DD
    entries_today: int = 0
    trades: list[Trade] = field(default_factory=list)
    last_signal_id: int = 0             # 已处理的最大信号 id

    @property
    def equity(self) -> float:
        """现金 + 持仓按成本计（实时权益由引擎用行情价覆盖）。"""
        return self.cash + sum(p.entry_quote for p in self.positions.values())
