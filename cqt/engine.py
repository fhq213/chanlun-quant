"""交易引擎：把缠论信号 → 风控 → 撮合 → 持久化/通知串起来。

设计要点
--------
1. **单进程、单实例**：`state/engine.lock` 文件锁；同一个状态目录只允许一个实例。
2. **状态可恢复**：每轮原子写 `state/state.json`；崩溃后按持仓/冷却/已处理信号继续，
   不会因为重启把同一信号再交易一遍。
3. **默认 paper**；真实模式只改 broker，引擎逻辑不分叉（避免两套口径漂移）。
4. **安全优先**：kill 开关、单日亏损上限、下单结果未知 → 立即停止开新仓并通知。
5. 通知复用缠论项目的 dsh-go 通知桥（见 notify.py）。
"""
from __future__ import annotations

import fcntl
import json
from concurrent.futures import ThreadPoolExecutor
import logging
import os
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .chanlun import ChanlunClient, ChanlunError, MonitorSignalReader, label_for_kind
from .config import Config
from .market import Market
from .models import Fill, Intent, Position, PositionLeg, SignalEvent, Trade
from .notify import Notifier
from . import oplog
from .risk import (can_open, compute_stop, daily_loss_breached, exit_reason,
                   floor_to_step, futures_can_open, gross_margin, kind_weight,
                   open_risk_for, opposite_reduce_fraction,
                   plan_add_futures_position,
                   plan_add_position, plan_futures_position, plan_position,
                   position_open_risk, scale_out_triggers, total_open_risk,
                   update_trailing)
from .rules import SignalRules
from .timeutil import fmt_cst, interval_seconds, now_ts

log = logging.getLogger("cqt.engine")


def _fmt_quote(value: float) -> str:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return "—"
    if abs(v) >= 1000:
        return f"{v:,.2f}"
    if abs(v) >= 10:
        return f"{v:.3f}"
    if abs(v) >= 1:
        return f"{v:.4f}"
    return f"{v:.6f}"

STATE_VERSION = 2
MAX_SEEN_KEYS = 4000
# 监控结构分型闸门未命中时的最长重试窗口（秒）。chartapi 结构缓存 TTL 最长 60s，
# 再加一次全量拉取；窗口要覆盖一次刷新并留出余量，但不应让候选无限占用。
FX_RETRY_WINDOW_S = 300.0


class EngineError(RuntimeError):
    pass


@dataclass
class TraderState:
    mode: str = "paper"
    initial_cash: float = 10000.0
    cash: float = 10000.0
    positions: dict[str, Position] = field(default_factory=dict)
    trades: list[Trade] = field(default_factory=list)
    realized_pnl_today: float = 0.0
    day: str = ""
    day_start_equity: float = 0.0
    entries_today: int = 0
    last_signal_id: int = 0
    seen_keys: list[str] = field(default_factory=list)
    seen_seg_keys: list[str] = field(default_factory=list)
    cooldowns: dict[str, int] = field(default_factory=dict)
    halted: bool = False
    halt_reason: str = ""
    created_ts: int = 0
    updated_ts: int = 0

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TraderState":
        state = cls(
            mode=str(data.get("mode") or "paper"),
            initial_cash=float(data.get("initial_cash") or 10000),
            cash=float(data.get("cash") or 0),
            realized_pnl_today=float(data.get("realized_pnl_today") or 0),
            day=str(data.get("day") or ""),
            day_start_equity=float(data.get("day_start_equity") or 0),
            entries_today=int(data.get("entries_today") or 0),
            last_signal_id=int(data.get("last_signal_id") or 0),
            seen_keys=list(data.get("seen_keys") or []),
            seen_seg_keys=list(data.get("seen_seg_keys") or []),
            cooldowns={str(k): int(v) for k, v in (data.get("cooldowns") or {}).items()},
            halted=bool(data.get("halted")),
            halt_reason=str(data.get("halt_reason") or ""),
            created_ts=int(data.get("created_ts") or 0),
            updated_ts=int(data.get("updated_ts") or 0),
        )
        for sym, raw in (data.get("positions") or {}).items():
            try:
                state.positions[str(sym)] = Position.from_dict(raw)
            except Exception:  # noqa: BLE001 - 单条坏数据不拖垮整个账户
                log.error("持仓反序列化失败，已跳过: %s", sym)
        for raw in data.get("trades") or []:
            try:
                fields = set(Trade.__dataclass_fields__)  # type: ignore[attr-defined]
                state.trades.append(Trade(**{k: v for k, v in raw.items() if k in fields}))
            except Exception:  # noqa: BLE001
                continue
        return state

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": STATE_VERSION,
            "mode": self.mode,
            "initial_cash": self.initial_cash,
            "cash": self.cash,
            "positions": {k: v.to_dict() for k, v in self.positions.items()},
            "trades": [t.to_dict() for t in self.trades],
            "realized_pnl_today": self.realized_pnl_today,
            "day": self.day,
            "day_start_equity": self.day_start_equity,
            "entries_today": self.entries_today,
            "last_signal_id": self.last_signal_id,
            "seen_keys": self.seen_keys[-MAX_SEEN_KEYS:],
            "seen_seg_keys": self.seen_seg_keys[-MAX_SEEN_KEYS:],
            "cooldowns": self.cooldowns,
            "halted": self.halted,
            "halt_reason": self.halt_reason,
            "created_ts": self.created_ts,
            "updated_ts": self.updated_ts,
        }


class Engine:
    def __init__(self, cfg: Config, broker: Any, market: Market | None = None,
                 client: ChanlunClient | None = None,
                 notifier: Notifier | None = None) -> None:
        self.cfg = cfg
        self.broker = broker
        self.market = market or Market(db_path=cfg.root / "data" / "qt.db")
        self.client = client or ChanlunClient(
            cfg.chanlun.api, cfg.chanlun.pushed, cfg.chanlun.request_timeout)
        # 信号源：首选只读直连 monitor.db（chartapi 不在也能收到新信号），
        # 读库失败时按 auto 回退 HTTP；FakeClient 测试可通过 signal_source=http 走原路径。
        self._signal_source_pref = str(
            getattr(cfg.chanlun, "signal_source", "auto") or "auto").lower()
        self._signal_reader: MonitorSignalReader | None = None
        self._signal_db_error = ""
        db_path = str(getattr(cfg.chanlun, "signals_db", "")
                      or getattr(cfg.backtest, "signals_db", "") or "")
        # 只有真实 ChanlunClient 才启用直读库；测试 FakeClient 保持原同步 .signals() 语义。
        self._signal_use_db = (isinstance(self.client, ChanlunClient)
                               and self._signal_source_pref in ("auto", "db")
                               and bool(db_path))
        if self._signal_use_db:
            self._signal_reader = MonitorSignalReader(db_path, cfg.chanlun.pushed)
        self._signal_mode = "db" if self._signal_use_db else "http"
        self._signal_poll_seconds = max(
            0.5, float(getattr(cfg.chanlun, "signal_poll_seconds", 2.0)))
        self._signal_next_poll = 0.0
        self._last_state_flush = 0.0
        self._universe_ok = False
        self._universe_error = ""
        self.notifier = notifier or Notifier(cfg)
        self.rules = SignalRules(cfg)
        self._snapshotter = None
        if cfg.snapshots.enabled:
            try:
                from .snapshots import TradeSnapshotter
                self._snapshotter = TradeSnapshotter(cfg)
            except Exception as exc:  # noqa: BLE001 - 快照不可用不影响交易
                log.warning("K线快照初始化失败（交易继续）: %s", exc)
        self._snapshot_worker = None
        self._snapshot_pending: set[str] = set()
        self._snapshot_attempts: dict[str, int] = {}
        self._snapshot_retry_at: dict[str, float] = {}
        if self._snapshotter is not None:
            try:
                from .snapshot_worker import SnapshotWorker
                self._snapshot_worker = SnapshotWorker(self._snapshotter)
            except Exception as exc:  # noqa: BLE001
                log.warning("异步快照队列初始化失败（交易继续）: %s", exc)
        self._structure_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        # 结构分型确认失败后，第一次失败时刻；用于限制反复强制刷新/重试的窗口
        self._fx_retry_started: dict[str, float] = {}
        # 每个 (symbol, interval) 最近一次强制刷新 chartapi 的时刻
        self._structure_force_at: dict[tuple[str, str], float] = {}
        # 后台 HTTP：信号拉取与结构树查询不阻塞主循环
        self._bg = ThreadPoolExecutor(max_workers=2, thread_name_prefix="cqt-bg")
        # 人工操作上下文（K线/结构）异步抓取，不占用交易主循环
        self._ops_bg = ThreadPoolExecutor(max_workers=1, thread_name_prefix="cqt-ops")
        self.ops_dir = oplog.ops_dir_for(cfg.root)
        # 结构树查询单独串行：一次只发一个，避免多个候选同时打满监控 CPU
        self._structure_bg = ThreadPoolExecutor(max_workers=1,
                                                thread_name_prefix="cqt-struct")
        self._signal_future = None
        self._signal_cache: list[SignalEvent] | None = None
        self._signal_cache_at = 0.0
        self._structure_futures: dict[tuple[str, str], Any] = {}
        self._last_prices: dict[str, float] = {}
        self._price_fail_until: dict[str, float] = {}
        self._price_bg = ThreadPoolExecutor(max_workers=1, thread_name_prefix="cqt-price")
        self._price_future = None
        self._price_next_at = 0.0
        self._segpoints = None
        if cfg.segpoints.enabled:
            try:
                from .segpoints import SegPointWatcher
                self._segpoints = SegPointWatcher(cfg)
            except Exception as exc:  # noqa: BLE001
                log.warning("段点轮询器初始化失败（交易继续）: %s", exc)
        self._tentative = None
        if cfg.tentative.enabled:
            try:
                from .tentative import TentativeWatcher
                self._tentative = TentativeWatcher(cfg, self.market)
            except Exception as exc:  # noqa: BLE001
                log.warning("暂定确认层初始化失败（交易继续）: %s", exc)

        self.state_path = cfg.state_path
        self.status_path = cfg.status_path
        self.events_path = cfg.events_path
        # 2 周 paper 收集用的追加日志（只写不读，方便事后研究）
        self.signals_log = self.state_path.parent / "signals.jsonl"
        self.equity_log = self.state_path.parent / "equity.jsonl"
        self._last_equity_journal = 0
        self.state: TraderState
        self._boot_ts = now_ts()
        self._universe: list[str] = []
        self._universe_at = 0.0
        self._universe_future = None
        self._universe_retry_at = 0.0
        self._universe_cache_path = cfg.state_path.parent / "universe.json"
        try:
            _uc = json.loads(self._universe_cache_path.read_text(encoding="utf-8"))
            self._universe = [str(x) for x in (_uc.get("symbols") or []) if x]
            self._universe_at = 0.0  # 启动后后台刷新一次，先用缓存
        except (OSError, json.JSONDecodeError, AttributeError):
            pass
        self._prices: dict[str, float] = {}
        # 盘中影线缓存：(symbol) -> (上次处理到的 bar 开盘时间, 轮询时刻)
        self._wick_bars: dict[str, tuple[int, float]] = {}
        self._intraday_interval = 3.0
        self._signal_ok = False
        self._signal_last_ok = 0
        self._signal_last_error = ""
        self._signal_fail_streak = 0
        self._last_notified_error = 0.0
        self._kill_notified = False
        self._halt_notified = False
        self._last_cycle = 0.0
        self._last_loop_elapsed = 0.0
        self._last_finalize = 0.0
        self._lock_file: Any = None
        self._log = log

    # ================================================================ 状态
    def load_or_init(self) -> None:
        if self.state_path.exists():
            try:
                raw = json.loads(self.state_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise EngineError(
                    f"状态文件损坏，拒绝启动以免账户口径错乱: {self.state_path} ({exc})") from exc
            state = TraderState.from_dict(raw)
            if state.mode != self.cfg.mode:
                raise EngineError(
                    f"状态文件属于 {state.mode} 模式，当前配置是 {self.cfg.mode}；"
                    "请换状态目录或显式重置，避免把模拟仓位当成真实仓位")
            if abs(state.initial_cash - self.cfg.initial_cash) > 1e-6 and state.trades:
                self._log.warning("配置 initial_cash 与历史状态不一致，按历史状态继续")
            self.state = state
            self._log.info("已加载状态：%s，现金 %.2f，持仓 %d",
                           state.mode, state.cash, len(state.positions))
            try:
                st_prev = json.loads(self.status_path.read_text(encoding="utf-8"))
                for p in (st_prev.get("positions") or []):
                    sym = str(p.get("symbol") or "")
                    px = float(p.get("price") or 0)
                    if sym and px > 0:
                        self._last_prices[sym] = px
            except (OSError, json.JSONDecodeError, TypeError, ValueError):
                pass
        else:
            now = now_ts()
            self.state = TraderState(
                mode=self.cfg.mode,
                initial_cash=self.cfg.initial_cash,
                cash=self.cfg.initial_cash,
                day=self._utc_day(now),
                day_start_equity=self.cfg.initial_cash,
                created_ts=now,
            )
            if self.cfg.chanlun.skip_history_on_start:
                try:
                    self.state.last_signal_id = self._latest_signal_id()
                    self._log.info("首次启动：跳过历史信号，last_signal_id=%d（来源 %s）",
                                   self.state.last_signal_id, self._signal_mode)
                except ChanlunError as exc:
                    self._log.warning("首次启动读取信号失败（稍后自动重试）: %s", exc)
            self.save_state()
        self._roll_day(now_ts())

    def save_state(self) -> None:
        self.state.updated_ts = now_ts()
        self._atomic_json(self.state_path, self.state.to_dict())

    def _atomic_json(self, path: Path, data: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, path)

    def _event(self, kind: str, **data: Any) -> None:
        record = {"ts": now_ts(), "dt": fmt_cst(now_ts(), "%Y-%m-%d %H:%M:%S"), "type": kind, **data}
        try:
            self.events_path.parent.mkdir(parents=True, exist_ok=True)
            with self.events_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def _journal(self, path: Path, record: dict[str, Any]) -> None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def _journal_equity(self, now: int, equity: float) -> None:
        """每分钟记一条权益快照，用于 2 周样本的净值曲线/回撤分析。"""
        if now - self._last_equity_journal < 60:
            return
        self._last_equity_journal = now
        self._journal(self.equity_log, {
            "ts": now,
            "dt": fmt_cst(now, "%Y-%m-%d %H:%M:%S"),
            "equity": round(equity, 6),
            "cash": round(self.state.cash, 6),
            "positions": len(self.state.positions),
            "return_pct": round((equity / self.state.initial_cash - 1) * 100.0, 6)
            if self.state.initial_cash else 0.0,
            "realized_pnl_today": round(self.state.realized_pnl_today, 6),
            "day": self.state.day,
            "halted": self.state.halted,
        })

    def _journal_signal(self, sig: SignalEvent, outcome: str) -> None:
        """每条新信号（无论是否成交）都留档，事后研究过滤规则用。"""
        self._journal(self.signals_log, {
            "ts": now_ts(),
            "dt": fmt_cst(now_ts(), "%Y-%m-%d %H:%M:%S"),
            "signal": sig.to_dict(),
            "outcome": outcome,
            "equity": round(self._equity(self._prices), 6),
        })

    # ================================================================ 锁
    def acquire_lock(self) -> None:
        lock_path = self.state_path.parent / "engine.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_file = lock_path.open("a+")
        try:
            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise EngineError(f"已有交易引擎在运行（{lock_path} 被占用）") from exc

    def release_lock(self) -> None:
        if self._lock_file is not None:
            try:
                fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
                self._lock_file.close()
            except OSError:
                pass
            self._lock_file = None

    # ================================================================ 工具
    @staticmethod
    def _utc_day(ts: int) -> str:
        return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")

    def _fetch_prices(self, syms: list[str]) -> list[tuple[str, float, str]]:
        out: list[tuple[str, float, str]] = []
        for sym in syms:
            try:
                out.append((sym, float(self.broker.price(sym)), ""))
            except Exception as exc:  # noqa: BLE001
                out.append((sym, 0.0, str(exc)))
        return out

    def _mark_prices(self) -> dict[str, float]:
        """标记价。

        测试/FakeClient 走同步；真实客户端用后台线程取价，主循环只读上次价格。
        这样即使交易所/本机行情卡住，也不会冻结止损止盈循环。
        """
        if not isinstance(self.client, ChanlunClient):
            prices: dict[str, float] = {}
            now = time.time()
            for sym, pos in list(self.state.positions.items()):
                if now < self._price_fail_until.get(sym, 0):
                    p = self._last_prices.get(sym) or float(pos.entry_price or 0)
                    if p > 0:
                        prices[sym] = p
                    continue
                try:
                    p = float(self.broker.price(sym))
                    prices[sym] = p
                    self._last_prices[sym] = p
                    self._price_fail_until.pop(sym, None)
                except Exception as exc:  # noqa: BLE001
                    self._price_fail_until[sym] = now + 10
                    p = self._last_prices.get(sym) or float(pos.entry_price or 0)
                    if p > 0:
                        prices[sym] = p
                    self._log.warning("读取 %s 最新价失败，用 %s 兜底: %s",
                                      sym, f"{p:.8g}" if p > 0 else "无", exc)
            return prices

        now = time.time()
        fut = self._price_future
        if fut is not None and fut.done():
            errors = 0
            try:
                results = fut.result()
                for sym, p, err in results:
                    if p > 0:
                        self._last_prices[sym] = p
                        self._price_fail_until.pop(sym, None)
                    else:
                        errors += 1
                        self._price_fail_until[sym] = now + 10
                        self._log.warning("后台取价失败 %s: %s", sym, err)
            except Exception as exc:  # noqa: BLE001
                errors += 1
                self._log.warning("后台取价任务异常: %s", exc)
            finally:
                self._price_future = None
                self._price_next_at = now + (2.0 if errors == 0 else 10.0)
        if self._price_future is None and now >= self._price_next_at:
            syms = list(self.state.positions)
            if syms:
                try:
                    self._price_future = self._price_bg.submit(self._fetch_prices, syms)
                except Exception:  # noqa: BLE001
                    self._price_future = None
                    self._price_next_at = now + 10.0
            else:
                self._price_next_at = now + 2.0
        prices = {}
        for sym, pos in self.state.positions.items():
            p = self._last_prices.get(sym) or float(pos.entry_price or 0)
            if p > 0:
                prices[sym] = p
        return prices

    def _equity(self, prices: dict[str, float] | None = None) -> float:
        prices = prices if prices is not None else self._prices
        value = float(self.state.cash)
        if self.cfg.market_type == "futures":
            for sym, pos in self.state.positions.items():
                price = float(prices.get(sym) or pos.entry_price)
                value += float(pos.margin or 0.0) + pos.gross_unrealized(price)
            return value
        for sym, pos in self.state.positions.items():
            price = float(prices.get(sym) or pos.entry_price)
            value += pos.qty * price
        return value

    def _roll_day(self, ts: int) -> None:
        day = self._utc_day(ts)
        if self.state.day == day:
            return
        old = self.state.day
        self.state.day = day
        self.state.realized_pnl_today = 0.0
        self.state.entries_today = 0
        self.state.day_start_equity = self._equity()
        if self.state.halted and self.state.halt_reason == "daily_loss":
            self.state.halted = False
            self.state.halt_reason = ""
            self._halt_notified = False
        self._log.info("跨日：%s → %s，日内基准权益 %.2f", old or "-", day,
                       self.state.day_start_equity)
        self.save_state()

    def _apply_universe(self, targets: list[dict[str, Any]], now: float) -> list[str]:
        candidates: list[str] = list(self.cfg.universe.symbols)
        if not candidates:
            candidates = sorted({str(t.get("symbol") or "").upper()
                                 for t in targets if t.get("symbol")})
        if not candidates:
            self._universe_ok = False
            self._universe_error = "targets 为空"
            return self._universe
        exclude = {s.upper() for s in self.cfg.universe.exclude_symbols}
        usable: list[str] = []
        for sym in candidates:
            if not sym or sym in exclude or not sym.isalnum():
                continue
            try:
                info = self.broker.symbol_info(sym)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("读取 %s 交易规则失败: %s", sym, exc)
                continue
            if info.tradable:
                usable.append(sym)
        usable = sorted(set(usable))[: self.cfg.universe.max_symbols]
        if usable != self._universe:
            self._log.info("可交易标的池: %s", ",".join(usable) or "(空)")
        self._universe = usable
        self._universe_at = now
        self._universe_ok = True
        self._universe_error = ""
        try:
            self._universe_cache_path.write_text(
                json.dumps({"symbols": usable, "ts": int(now)}, ensure_ascii=False),
                encoding="utf-8")
        except OSError:
            pass
        return usable

    def _refresh_universe(self) -> list[str]:
        now = time.time()
        if not isinstance(self.client, ChanlunClient):
            # 测试/FakeClient：保持同步，方便单测
            if self._universe and now - self._universe_at < 600:
                return self._universe
            try:
                targets = self.client.targets()
            except Exception as exc:  # noqa: BLE001
                self._universe_ok = False
                self._universe_error = str(exc)
                self._log.warning("读取监测 targets 失败，沿用旧标的池: %s", exc)
                return self._universe
            return self._apply_universe(targets, now)

        # 真实客户端：targets 后台刷新，主循环绝不等待 HTTP；先用缓存/旧池
        fut = self._universe_future
        if fut is not None and fut.done():
            try:
                targets = fut.result()
                self._apply_universe(targets, now)
                self._universe_retry_at = 0.0
            except Exception as exc:  # noqa: BLE001
                self._universe_retry_at = now + 60
                self._universe_ok = False
                self._universe_error = str(exc)
                self._log.warning("读取监测 targets 失败，沿用旧标的池: %s", exc)
            finally:
                self._universe_future = None
        if ((not self._universe or now - self._universe_at >= 600)
                and self._universe_future is None and now >= self._universe_retry_at):
            try:
                self._universe_future = self._bg.submit(self.client.targets)
            except Exception:  # noqa: BLE001
                self._universe_future = None
                self._universe_retry_at = now + 60
        return self._universe

    # ================================================================ 主循环
    def run_once(self) -> dict[str, Any]:
        now = now_ts()
        self._drain_snapshot_results(now)
        self._prices = self._mark_prices()
        self._roll_day(now)
        self._refresh_universe()
        equity = self._equity(self._prices)
        self._check_kill_switch(now)
        self._manage_positions(now)
        self._prices = self._mark_prices()
        equity = self._equity(self._prices)
        self._check_daily_loss(now, equity)
        self._apply_manual_commands(now)
        self._apply_manual_adjust(now)
        self._poll_signals(now)
        self._poll_segpoints(now)
        self._poll_tentative(now)
        self._finalize_snapshots(now)
        self._prices = self._mark_prices()
        equity = self._equity(self._prices)
        status = self._write_status(now, equity)
        self._journal_equity(now, equity)
        self.save_state()
        self._last_cycle = time.time()
        return status

    def run_forever(self) -> None:
        self.acquire_lock()
        pid_file = self.state_path.parent / "engine.pid"
        try:
            pid_file.parent.mkdir(parents=True, exist_ok=True)
            pid_file.write_text(str(os.getpid()), encoding="utf-8")
        except OSError:
            pass
        self.load_or_init()
        if not self.state.halted:
            self.notifier.alert(
                "🤖 量化交易引擎已启动",
                f"模式: {self.cfg.mode}\n"
                f"资金: {self.state.cash:.2f} USDT｜最多 {self.cfg.risk.max_positions} 仓\n"
                f"策略: 缠论买卖点/背驰信号 + ATR 止损 + "
                f"{(format(self.cfg.risk.take_profit_rr, 'g') + 'R 止盈') if self.cfg.risk.take_profit_rr > 0 else '移动止损（不设止盈）'}\n"
                f"信号源: {self.cfg.chanlun.api}",
                high=False)
        self._log.info("引擎启动 mode=%s cash=%.2f", self.cfg.mode, self.state.cash)
        try:
            last_full_cycle = 0.0
            while True:
                started = time.time()
                full = (started - last_full_cycle) >= float(self.cfg.loop_seconds)
                try:
                    if full:
                        self.run_once()
                        last_full_cycle = time.time()
                    else:
                        # 1s 快循环：持仓时刷新止损止盈/影线；信号按 2s 增量查库。
                        # 与 20s 全量轮次解耦，chartapi/信号拉取慢也不阻塞风控。
                        self._fast_tick(now_ts(), started)
                except Exception as exc:  # noqa: BLE001 - 循环不能因单轮异常退出
                    self._log.error("本轮异常: %s\n%s", exc, traceback.format_exc())
                    self.notifier.error_throttled("⚠️ 量化引擎本轮异常", f"{type(exc).__name__}: {exc}")
                elapsed = time.time() - started
                self._last_loop_elapsed = elapsed
                slow_limit = max(60.0, float(self.cfg.loop_seconds) * 3.0)
                if elapsed > slow_limit:
                    self._log.warning("慢循环: %.1fs（上限 %.0fs）", elapsed, slow_limit)
                    self._event("slow_cycle", elapsed=round(elapsed, 2),
                                limit=slow_limit)
                    self.notifier.error_throttled(
                        "⚠️ 量化引擎循环变慢",
                        f"本轮耗时 {elapsed:.0f}s（正常约 {self.cfg.loop_seconds}s），"
                        "已记录事件；监控优先级不受影响。",
                        min_gap=1800)
                time.sleep(max(0.2, 1.0 - elapsed))
        except KeyboardInterrupt:
            self._log.info("收到 Ctrl-C，退出")
        finally:
            for pool in (self._bg, self._structure_bg, self._price_bg, self._ops_bg):
                try:
                    pool.shutdown(wait=False, cancel_futures=True)
                except Exception:  # noqa: BLE001
                    pass
            if self._snapshot_worker is not None:
                try:
                    self._snapshot_worker.stop()
                except Exception:  # noqa: BLE001
                    pass
            try:
                self.save_state()
                self.notifier.alert("⏹ 量化交易引擎已停止", f"模式: {self.cfg.mode}", high=False)
            finally:
                try:
                    pid_file.unlink(missing_ok=True)
                except OSError:
                    pass
                self.release_lock()

    # ================================================================ 风险闸门
    def _check_kill_switch(self, now: int) -> None:
        active = self.cfg.kill_switch_path.exists()
        self._kill_active = active
        if not active:
            self._kill_notified = False
            return
        if not self._kill_notified:
            self._kill_notified = True
            self._log.warning("检测到 kill 开关，平掉所有持仓并停止开新仓")
            self.notifier.alert("⛔ 量化引擎 kill 开关触发",
                                f"已平仓并停止开新仓；删除 {self.cfg.kill_switch_path} 后恢复",
                                high=True)
            self._event("kill_switch")
        if self.state.positions:
            self._close_all_market(now, "kill")

    def _check_daily_loss(self, now: int, equity: float) -> None:
        if self.state.day_start_equity <= 0:
            self.state.day_start_equity = equity
            return
        if not daily_loss_breached(equity, self.state.day_start_equity, self.cfg):
            return
        if self.state.halted and self.state.halt_reason == "daily_loss":
            return
        dd = (self.state.day_start_equity - equity) / self.state.day_start_equity * 100
        self.state.halted = True
        self.state.halt_reason = "daily_loss"
        self._halt_notified = True
        self._log.warning("单日亏损达到 %.2f%%，清仓并暂停开新仓", dd)
        self.notifier.alert(
            "🛑 触发单日亏损上限",
            f"日内回撤 {dd:.2f}%（上限 {self.cfg.risk.daily_loss_limit_pct:g}%），"
            "已市价清仓，UTC 跨日后自动恢复。",
            high=True)
        self._event("daily_stop", drawdown_pct=round(dd, 4), equity=round(equity, 4))
        self._close_all_market(now, "daily_stop")

    # ================================================================ 持仓管理
    # ---------------------------------------------------------------- 人工操作留痕
    def _op_account(self) -> dict[str, Any]:
        try:
            equity = self._equity(self._prices)
        except Exception:  # noqa: BLE001
            equity = 0.0
        return {
            "equity": round(float(equity), 4),
            "cash": round(float(self.state.cash), 4),
            "day": self.state.day,
            "realized_pnl_today": round(float(self.state.realized_pnl_today), 4),
            "positions": len(self.state.positions),
        }

    def _op_position_id(self, symbol: str, pos: Any) -> str:
        if pos is None:
            return ""
        return f"{symbol.upper()}|{int(getattr(pos, 'entry_ts', 0) or 0)}"

    def _ensure_op_meta(self, data: dict[str, Any], symbol: str, action: str,
                        *, pos: Any = None, price: float | None = None,
                        reason: str = "") -> dict[str, Any]:
        """命令带 `_op` 元数据就用它；直接写命令文件的旧方式兜底补一条请求记录。"""
        meta = oplog.meta_from_command(data, symbol)
        if meta.get("op_id"):
            return meta
        ts = time.time()
        op_id = oplog.make_op_id(ts)
        ctx = {
            "price": price,
            "equity": self._op_account().get("equity"),
            "cash": round(float(self.state.cash), 4),
            "position": oplog.position_snapshot(pos),
        }
        payload = {k: v for k, v in data.items() if k not in ("_op", "_ops")}
        if reason:
            payload.setdefault("reason", reason)
        rec = oplog.request_record(
            op_id=op_id, ts=ts, source="engine_fallback", action=action,
            symbol=symbol, payload=payload, accepted=True, context=ctx)
        try:
            oplog.append_jsonl(self.ops_dir / "requests.jsonl", rec)
        except OSError as exc:
            self._log.warning("写人工操作请求记录失败: %s", exc)
        return {"op_id": op_id, "requested_ts": ts,
                "source": "engine_fallback", "context": ctx}

    def _record_op_result(self, *, meta: dict[str, Any], action: str, symbol: str,
                          accepted: bool, error: str = "", before: Any = None,
                          after: Any = None, price: float | None = None,
                          trade: Any = None, error_code: str = "",
                          ts: float | None = None) -> None:
        try:
            before_snap = oplog.position_snapshot(before)
            after_snap = oplog.position_snapshot(after)
            trade_dict = trade.to_dict() if hasattr(trade, "to_dict") else trade
            rec = oplog.result_record(
                op_id=str(meta.get("op_id") or oplog.make_op_id(ts)),
                ts=float(ts if ts is not None else time.time()),
                source=str(meta.get("source") or "unknown"),
                action=action, symbol=symbol, accepted=accepted, error=error,
                requested_ts=meta.get("requested_ts"), meta=meta,
                position_id=self._op_position_id(symbol, before) if before else "",
                before=before_snap, after=after_snap, price=price,
                account=self._op_account(), trade=trade_dict, error_code=error_code)
            oplog.append_jsonl(self.ops_dir / "results.jsonl", rec)
        except Exception as exc:  # noqa: BLE001 - 留痕失败不影响交易
            self._log.warning("写人工操作结果记录失败 %s: %s", symbol, exc)

    def _enqueue_op_context(self, meta: dict[str, Any], symbol: str,
                            interval: str, *, lookahead: bool = False) -> None:
        op_id = str(meta.get("op_id") or "")
        if not op_id or not interval or not hasattr(self.client, "klines"):
            return
        try:
            decision_ts = float(meta.get("requested_ts") or time.time())
        except (TypeError, ValueError):
            decision_ts = time.time()

        def _run() -> None:
            try:
                oplog.capture_context(
                    self.client, self.ops_dir, op_id, symbol, interval,
                    decision_ts, lookahead=lookahead, structures=True)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("抓取人工操作行情上下文失败 %s %s: %s",
                                  op_id, symbol, exc)

        try:
            self._ops_bg.submit(_run)
        except Exception as exc:  # noqa: BLE001
            self._log.warning("提交人工操作行情上下文任务失败 %s: %s", symbol, exc)

    def _apply_manual_commands(self, now: int) -> None:
        """人工命令通道：state/manual.json。

        为什么用文件而不是信号：引擎持有 state 锁、单实例运行，外部进程不能直接改状态；
        写一个命令文件、引擎下一轮消费并删掉，是最稳的做法（也方便手机上一键平仓）。
        兼容旧格式 {"symbols":[...]}（全平）；新增：
          {"symbol":"BTCUSDT","action":"reduce","pct":0.5}
          {"symbol":"BTCUSDT","action":"add","quote":100,"stop":...}
          {"symbol":"BTCUSDT","action":"close"}
        """
        cmd_path = self.state_path.parent / "manual.json"
        if not cmd_path.exists():
            return
        try:
            data = json.loads(cmd_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            self._log.warning("人工命令文件损坏，已忽略: %s", exc)
            cmd_path.unlink(missing_ok=True)
            return
        action = str(data.get("action") or "").lower()
        if action == "reduce":
            self._manual_reduce(data, now)
            cmd_path.unlink(missing_ok=True)
            return
        if action == "add":
            self._manual_add(data, now)
            cmd_path.unlink(missing_ok=True)
            return
        symbols = data.get("symbols") or ([data["symbol"]] if data.get("symbol") else [])
        reason = str(data.get("reason") or "manual")
        for sym in symbols:
            sym = str(sym).upper()
            pos = self.state.positions.get(sym)
            price = self._prices.get(sym)
            if pos is None:
                self._log.info("人工平仓 %s：无持仓，跳过", sym)
                meta = self._ensure_op_meta(data, sym, "close", price=price,
                                            reason=reason)
                self._record_op_result(meta=meta, action="close", symbol=sym,
                                       accepted=False, error="no_position",
                                       error_code="no_position", price=price)
                continue
            if not price:
                try:
                    price = self.broker.price(sym)
                except Exception:  # noqa: BLE001
                    price = pos.entry_price
            meta = self._ensure_op_meta(data, sym, "close", pos=pos, price=price,
                                        reason=reason)
            before = oplog.position_snapshot(pos)
            interval = str(getattr(pos, "interval", "") or "")
            trades_before = len(self.state.trades)
            ok = self._close_position(sym, price, reason, now, exit_signal_id=0)
            after = self.state.positions.get(sym)
            trade = (self.state.trades[-1]
                     if ok and len(self.state.trades) > trades_before else None)
            self._record_op_result(
                meta=meta, action="close", symbol=sym, accepted=bool(ok),
                error="" if ok else "close_failed",
                error_code="" if ok else "close_failed",
                before=before, after=after, price=price, trade=trade)
            self._enqueue_op_context(meta, sym, interval)
            if ok:
                self._log.info("人工平仓完成: %s @ %.6g（%s）", sym, price, reason)
        try:
            cmd_path.unlink(missing_ok=True)
        except OSError:
            pass

    def _manual_reduce(self, data: dict[str, Any], now: int) -> None:
        """人工部分减仓：{"symbol":"BTCUSDT","pct":0.5} 或 {"qty":...}。"""
        sym = str(data.get("symbol") or "").upper()
        reason = str(data.get("reason") or "manual_reduce")
        pos = self.state.positions.get(sym)
        price = self._prices.get(sym)
        if pos is None:
            self._log.info("人工减仓 %s：无持仓，跳过", sym)
            meta = self._ensure_op_meta(data, sym, "reduce", price=price,
                                        reason=reason)
            self._record_op_result(meta=meta, action="reduce", symbol=sym,
                                   accepted=False, error="no_position",
                                   error_code="no_position", price=price)
            return
        if not price:
            try:
                price = self.broker.price(sym)
            except Exception:  # noqa: BLE001
                price = pos.entry_price
        meta = self._ensure_op_meta(data, sym, "reduce", pos=pos, price=price,
                                    reason=reason)
        before = oplog.position_snapshot(pos)
        interval = str(getattr(pos, "interval", "") or "")
        error = ""
        qty = 0.0
        try:
            if data.get("qty") is not None:
                qty = float(data["qty"])
            elif data.get("pct") is not None:
                pct = float(data["pct"])
                if not (0 < pct < 1):
                    raise ValueError("pct 必须在 (0, 1)")
                qty = float(pos.qty) * pct
            else:
                raise ValueError("缺少 pct 或 qty")
            if qty <= 0 or qty > float(pos.qty) + 1e-12:
                raise ValueError("qty 超出当前持仓")
        except (TypeError, ValueError) as exc:
            error = str(exc) or "invalid_number"
        if not error:
            try:
                info = self.broker.symbol_info(sym)
                if info.step_size > 0:
                    qty = floor_to_step(qty, info.step_size)
                min_notional = max(float(info.min_notional or 0.0),
                                   float(self.cfg.risk.min_order_quote))
                if qty <= 0:
                    raise ValueError("减仓数量按步长取整后为 0")
                # 全平碎仓（qty 等于当前持仓）允许低于最小名义额；只限制部分减仓。
                if (qty < float(pos.qty) - 1e-12
                        and qty * price < min_notional):
                    raise ValueError("减仓金额低于最小名义额")
                remaining = float(pos.qty) - qty
                if remaining > 1e-12 and remaining * price < min_notional:
                    qty = float(pos.qty)
            except ValueError as exc:
                error = str(exc) or "invalid_number"
            except Exception:  # noqa: BLE001
                pass
        if error:
            self._log.warning("人工减仓 %s 被拒绝：%s", sym, error)
            self._record_op_result(meta=meta, action="reduce", symbol=sym,
                                   accepted=False, error=error,
                                   error_code="validation_failed", before=before,
                                   after=pos, price=price)
            return
        trades_before = len(self.state.trades)
        ok = self._close_qty(sym, qty, price, reason, now, exit_signal_id=0,
                             reduce_frac=qty / float(pos.qty) if pos.qty else 0.0)
        after = self.state.positions.get(sym)
        trade = (self.state.trades[-1]
                 if ok and len(self.state.trades) > trades_before else None)
        self._record_op_result(
            meta=meta, action="reduce", symbol=sym, accepted=bool(ok),
            error="" if ok else "reduce_failed",
            error_code="" if ok else "reduce_failed",
            before=before, after=after, price=price, trade=trade)
        self._enqueue_op_context(meta, sym, interval)
        if ok:
            self._log.info("人工减仓完成: %s qty=%g @ %.6g（%s）",
                           sym, qty, price, reason)

    def _manual_add(self, data: dict[str, Any], now: int) -> None:
        """人工加仓：{"symbol":"BTCUSDT","quote":100,"stop":...}。"""
        sym = str(data.get("symbol") or "").upper()
        pos = self.state.positions.get(sym)
        price = self._prices.get(sym)
        if pos is None:
            self._log.info("人工加仓 %s：无持仓，跳过", sym)
            meta = self._ensure_op_meta(data, sym, "add", price=price)
            self._record_op_result(meta=meta, action="add", symbol=sym,
                                   accepted=False, error="no_position",
                                   error_code="no_position", price=price)
            return
        if not price:
            try:
                price = self.broker.price(sym)
            except Exception:  # noqa: BLE001
                price = pos.entry_price
        meta = self._ensure_op_meta(data, sym, "add", pos=pos, price=price)
        before = oplog.position_snapshot(pos)
        interval = str(getattr(pos, "interval", "") or "")
        error = ""
        qty = 0.0
        stop = 0.0
        weight = 0.0
        equity = 0.0
        futures = self.cfg.market_type == "futures"
        lev = (max(1.0, float(self.cfg.futures.leverage))
               if futures else 1.0)
        try:
            if data.get("qty") is not None:
                qty = float(data["qty"])
            elif data.get("quote") is not None:
                qty = float(data["quote"]) / price
            else:
                raise ValueError("缺少 quote 或 qty")
            if qty <= 0:
                raise ValueError("qty 必须 > 0")
        except (TypeError, ValueError) as exc:
            error = str(exc) or "invalid_number"
        if not error:
            try:
                info = self.broker.symbol_info(sym)
                if info.step_size > 0:
                    qty = floor_to_step(qty, info.step_size)
                min_notional = max(float(info.min_notional or 0.0),
                                   float(self.cfg.risk.min_order_quote))
                if qty * price < min_notional:
                    raise ValueError("加仓金额低于最小名义额")
            except (TypeError, ValueError) as exc:
                error = str(exc) or "invalid_number"
            except Exception as exc:  # noqa: BLE001
                self._log.warning("人工加仓读取交易对信息失败 %s: %s", sym, exc)
                error = "symbol_info_failed"
        if not error:
            try:
                pos.ensure_legs()
                if int(pos.add_count or 0) >= int(self.cfg.risk.max_adds):
                    raise ValueError("已达到最大加仓次数")
                if self.state.entries_today >= self.cfg.signals.max_entries_per_day:
                    raise ValueError("达到单日开仓次数上限")
                long = pos.side != "short"
                if data.get("stop") is not None:
                    candidate = float(data["stop"])
                    if long and candidate < float(pos.stop) - 1e-12:
                        raise ValueError("加仓止损只能收紧（多单不能低于原止损）")
                    if not long and candidate > float(pos.stop) + 1e-12:
                        raise ValueError("加仓止损只能收紧（空单不能高于原止损）")
                    stop = candidate
                else:
                    bars = self.market.klines(sym, interval, limit=240)
                    stop_pair = compute_stop(
                        bars, price, self.cfg.risk.atr_period,
                        self.cfg.risk.atr_stop_mult,
                        side=pos.side if futures else "long")
                    if stop_pair is None:
                        raise ValueError("无法计算止损")
                    atr_stop = float(stop_pair[0])
                    stop = (max(float(pos.stop), atr_stop) if long
                            else min(float(pos.stop), atr_stop))
                if not stop:
                    raise ValueError("无法计算止损")
                if long and not stop < price:
                    raise ValueError("多单止损必须低于现价")
                if not long and not stop > price:
                    raise ValueError("空单止损必须高于现价")
                equity = self._equity(self._prices)
                if equity <= 0:
                    raise ValueError("权益为 0")
                base_budget = equity * self.cfg.risk.risk_per_trade_pct / 100.0
                if base_budget <= 0:
                    raise ValueError("风险预算为 0")
                weight = qty * abs(price - stop) / base_budget
                if (float(pos.risk_weight) + weight
                        > float(self.cfg.risk.max_position_weight) + 1e-12):
                    raise ValueError("超过单品种权重上限")
                risk_prices = dict(self._prices)
                risk_prices[sym] = price
                post_total = (
                    total_open_risk(self.state.positions, risk_prices, self.cfg)
                    - position_open_risk(pos, price, float(pos.stop), self.cfg)
                    + position_open_risk(pos, price, stop, self.cfg)
                    + open_risk_for(qty, price, stop, pos.side, self.cfg))
                if post_total > equity * self.cfg.risk.max_total_risk_pct / 100.0 * 1.000001:
                    raise ValueError("超过总风险上限")
                if futures:
                    est_margin = qty * price / lev
                    if (gross_margin(self.state.positions) + est_margin
                            > equity * self.cfg.risk.max_gross_exposure_pct / 100.0 * 1.000001):
                        raise ValueError("超过总保证金上限")
                    if self.state.cash < est_margin:
                        raise ValueError("可用保证金不足")
                else:
                    est_notional = qty * price
                    current = sum(float(p.entry_quote or 0.0)
                                  for p in self.state.positions.values())
                    if (current + est_notional
                            > equity * self.cfg.risk.max_gross_exposure_pct / 100.0 * 1.000001):
                        raise ValueError("超过总名义敞口上限")
                    fee_est = est_notional * float(self.cfg.execution.fee_rate)
                    if self.state.cash < est_notional + fee_est:
                        raise ValueError("可用现金不足")
            except ValueError as exc:
                error = str(exc)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("人工加仓准备失败 %s: %s", sym, exc)
                error = "prepare_failed"
        if error:
            self._log.warning("人工加仓 %s 被拒绝：%s", sym, error)
            self._event("manual_add", symbol=sym, ok=False, error=error,
                        request=data)
            self._record_op_result(meta=meta, action="add", symbol=sym,
                                   accepted=False, error=error,
                                   error_code="validation_failed", before=before,
                                   after=pos, price=price)
            return
        client_id = f"cqt-ma{int(now)}"[:36]
        try:
            if futures and pos.side == "short":
                fill = self.broker.sell_qty(sym, qty, client_id)
            else:
                fill = self.broker.buy_quote(sym, qty * price, client_id)
        except Exception as exc:  # noqa: BLE001
            self._handle_order_error("人工加仓", sym, exc)
            self._record_op_result(meta=meta, action="add", symbol=sym,
                                   accepted=False, error=str(exc),
                                   error_code="order_error", before=before,
                                   after=pos, price=price)
            return
        if fill.qty <= 0 or fill.price <= 0:
            self._record_op_result(meta=meta, action="add", symbol=sym,
                                   accepted=False, error="fill_invalid",
                                   error_code="fill_invalid", before=before,
                                   after=pos, price=price)
            return
        risk_per_unit = abs(fill.price - stop)
        if risk_per_unit <= 0:
            self._record_op_result(meta=meta, action="add", symbol=sym,
                                   accepted=False, error="fill_invalid",
                                   error_code="fill_invalid", before=before,
                                   after=pos, price=price)
            return
        margin = fill.quote / lev if futures else 0.0
        old_qty = float(pos.qty)
        new_qty = old_qty + float(fill.qty)
        leg = PositionLeg(
            leg_id=f"{sym}|{now}|manual",
            qty=fill.qty, entry_price=fill.price, entry_ts=now,
            entry_fee=fill.fee, entry_quote=fill.quote, margin=margin,
            kind="manual_add", weight=weight, risk_per_unit=risk_per_unit,
            initial_risk=risk_per_unit * fill.qty, signal_id=0,
            origin="manual", candidate_key="",
        )
        pos.entry_price = round(
            (float(pos.entry_price) * old_qty + fill.price * fill.qty) / new_qty, 12)
        pos.qty = round(new_qty, 12)
        pos.entry_fee = float(pos.entry_fee) + float(fill.fee)
        pos.entry_quote = float(pos.entry_quote) + float(fill.quote)
        pos.margin = float(pos.margin or 0.0) + margin
        pos.risk_weight = float(pos.risk_weight) + weight
        pos.add_count = int(pos.add_count or 0) + 1
        pos.last_add_ts = now
        pos.episode_initial_risk = (float(pos.episode_initial_risk or 0.0)
                                    + risk_per_unit * fill.qty)
        if ((pos.side != "short" and stop > float(pos.stop))
                or (pos.side == "short" and stop < float(pos.stop))):
            pos.stop = round(float(stop), 12)
            pos.trail_stop = pos.stop
        pos.legs.append(leg)
        if futures:
            self.state.cash -= margin + fill.fee
        else:
            self.state.cash -= fill.quote + fill.fee
        self.state.entries_today += 1
        self._prices[sym] = fill.price
        self._last_prices[sym] = fill.price
        self._log.info("人工加仓完成: %s qty=%g @ %.6g 权重+%.2f 止损=%.6g",
                       sym, fill.qty, fill.price, weight, pos.stop)
        self._event("manual_add", symbol=sym, ok=True, fill=fill.to_dict(),
                    leg=leg.to_dict(), weight_added=weight,
                    position_weight=pos.risk_weight, stop=pos.stop,
                    price=fill.price)
        self.notifier.trade_add(pos, leg, self._equity(self._prices), self.cfg.mode)
        self._record_op_result(meta=meta, action="add", symbol=sym,
                               accepted=True, before=before, after=pos,
                               price=fill.price)
        self._enqueue_op_context(meta, sym, interval)
        self.save_state()

    def _apply_manual_adjust(self, now: int) -> None:
        """人工调整持仓的止损/止盈。

        命令文件：state/adjust.json
          {"symbol":"BTCUSDT","stop":47000,"take_profit":50000}
        只改这一笔，不动数量；校验方向，防止把止损设到现价另一侧（会立即触发）。
        """
        cmd_path = self.state_path.parent / "adjust.json"
        if not cmd_path.exists():
            return
        try:
            data = json.loads(cmd_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            self._log.warning("人工调整文件损坏，已忽略: %s", exc)
            cmd_path.unlink(missing_ok=True)
            return
        sym = str(data.get("symbol") or "").upper()
        pos = self.state.positions.get(sym)
        price = self._prices.get(sym) or self._last_prices.get(sym) or (
            pos.entry_price if pos is not None else None)
        if pos is None:
            self._log.info("人工调整 %s：无持仓，跳过", sym)
            meta = self._ensure_op_meta(data, sym, "adjust", price=price)
            self._record_op_result(meta=meta, action="adjust", symbol=sym,
                                   accepted=False, error="no_position",
                                   error_code="no_position", price=price)
            cmd_path.unlink(missing_ok=True)
            return
        meta = self._ensure_op_meta(data, sym, "adjust", pos=pos, price=price)
        before = oplog.position_snapshot(pos)
        interval = str(getattr(pos, "interval", "") or "")
        try:
            new_stop = float(data["stop"]) if data.get("stop") is not None else pos.stop
            new_tp = (float(data["take_profit"]) if data.get("take_profit") is not None
                      else pos.take_profit)
        except (TypeError, ValueError):
            self._log.warning("人工调整 %s 数值非法: %s", sym, data)
            self._record_op_result(meta=meta, action="adjust", symbol=sym,
                                   accepted=False, error="invalid_number",
                                   error_code="invalid_number", before=before,
                                   after=pos, price=price)
            self._enqueue_op_context(meta, sym, interval)
            cmd_path.unlink(missing_ok=True)
            return
        long = pos.side != "short"
        tp_active = new_tp > 0
        error = ""
        if new_stop <= 0 or new_tp < 0:
            error = "止损必须大于 0（止盈 0 表示不设止盈）"
        elif long and not (new_stop < price):
            error = f"多单止损 {new_stop:g} 必须低于现价 {price:g}"
        elif long and tp_active and not (new_tp > price):
            error = f"多单止盈 {new_tp:g} 必须高于现价 {price:g}"
        elif long and tp_active and not (new_stop < new_tp):
            error = "多单止损必须低于止盈"
        elif not long and not (new_stop > price):
            error = f"空单止损 {new_stop:g} 必须高于现价 {price:g}"
        elif not long and tp_active and not (new_tp < price):
            error = f"空单止盈 {new_tp:g} 必须低于现价 {price:g}"
        elif not long and tp_active and not (new_tp < new_stop):
            error = "空单止盈必须低于止损"
        if error:
            self._log.warning("人工调整 %s 被拒绝：%s", sym, error)
            self._event("manual_adjust", symbol=sym, ok=False, error=error,
                        request=data)
            self.notifier.alert("⚠️ 止盈止损调整被拒",
                                f"{sym}：{error}", high=False)
            self._record_op_result(meta=meta, action="adjust", symbol=sym,
                                   accepted=False, error=error,
                                   error_code="validation_failed", before=before,
                                   after=pos, price=price)
            self._enqueue_op_context(meta, sym, interval)
            cmd_path.unlink(missing_ok=True)
            return
        old_stop, old_tp = pos.stop, pos.take_profit
        pos.stop = round(new_stop, 12)
        pos.take_profit = round(new_tp, 12)
        adj = pos.meta.setdefault("manual_adjustments", [])
        adj.append({"ts": now, "old_stop": old_stop, "old_tp": old_tp,
                    "stop": pos.stop, "tp": pos.take_profit, "price": price})
        pos.meta["manual_adjustments"] = adj[-20:]
        self._log.info("人工调整 %s 止盈止损: 止损 %.8g → %.8g，止盈 %.8g → %.8g（现价 %.8g）",
                       sym, old_stop, pos.stop, old_tp, pos.take_profit, price)
        self._event("manual_adjust", symbol=sym, ok=True, old_stop=old_stop,
                    old_tp=old_tp, stop=pos.stop, take_profit=pos.take_profit,
                    price=price)
        self._record_op_result(meta=meta, action="adjust", symbol=sym,
                               accepted=True, before=before, after=pos,
                               price=price)
        self._enqueue_op_context(meta, sym, interval)
        self.notifier.alert("⚙️ 已调整止盈止损",
                            f"{sym}\n止损 {_fmt_quote(pos.stop)} · 止盈 {_fmt_quote(pos.take_profit) if pos.take_profit > 0 else '不设'}\n现价 {_fmt_quote(price)}",
                            high=False)
        cmd_path.unlink(missing_ok=True)

    def _wick_bars_for(self, sym: str, pos: Any) -> list[dict[str, Any]]:
        """取开仓以来（最近若干根 1m）的 K 线，含未收盘那根的高低价（影线）。"""
        now = time.time()
        last_t, fetched_at = self._wick_bars.get(sym, (0, 0.0))
        # 有缓存时每 2 秒允许拉一次新 bar；无缓存立即拉
        if fetched_at and now - fetched_at < 2.0:
            return []
        try:
            fn = getattr(self.market, "intraday_range", None)
            bars = fn(sym, "1m", 6) if callable(fn) else []
        except Exception as exc:  # noqa: BLE001
            self._log.debug("盘中 K 线读取失败 %s: %s", sym, exc)
            return []
        out: list[dict[str, Any]] = []
        for b in bars or []:
            try:
                t, hi, lo = int(b["t"]), float(b["h"]), float(b["l"])
            except (KeyError, TypeError, ValueError):
                continue
            # 排除开仓前就已收盘的 K 线；开仓那根之后的行情允许计入影线
            if t + 60 <= int(pos.entry_ts):
                continue
            if last_t and t < last_t:
                continue
            out.append({"t": t, "h": hi, "l": lo})
        self._wick_bars[sym] = (max((int(b["t"]) for b in out), default=last_t), now)
        return out

    def _check_intraday_wicks(self, now: int) -> None:
        """用 K 线 high/low 检查止盈止损：影线碰到即触发，不等收盘价或现价回落。

        单根 K 线内部顺序无法从 OHLC 得知，采用保守/与回测一致的口径：
        - 若 high 已把 trailing 推过保本/0.5R，再用这根 K 线（含 high）之前已生效的
          旧止损做触发判断，避免「同一根先创新高再跌回」的不可能路径过度乐观；
        - 同一根同时触及止损与止盈时按止损优先（与 backtest._bar_exit 一致）。
        """
        if not self.state.positions:
            return
        closed_any = False
        for sym in list(self.state.positions):
            pos = self.state.positions.get(sym)
            if pos is None:
                continue
            bars = self._wick_bars_for(sym, pos)
            if not bars:
                continue
            price = self._prices.get(sym) or pos.entry_price
            for bar in bars:
                pos = self.state.positions.get(sym)
                if pos is None:
                    break
                hi, lo = float(bar["h"]), float(bar["l"])
                # 先用 bar 前已生效的止损/止盈判断，再更新 trailing，避免同根自抬自打
                reason = self._wick_exit_reason(pos, hi, lo, now)
                if reason in ("stop", "trailing"):
                    self._log.info(
                        "盘中影线触及止盈止损 %s (%s): bar=%s h=%g l=%g stop=%g tp=%g",
                        sym, reason, bar["t"], hi, lo, pos.stop, pos.take_profit)
                    if self._close_position(sym, price, reason, now, exit_signal_id=0):
                        closed_any = True
                        break
                    continue
                if reason == "timeout":
                    if self._close_position(sym, price, "timeout", now,
                                            exit_signal_id=0):
                        closed_any = True
                        break
                    continue
                if reason == "take_profit":
                    # 先执行已触发的分批止盈，再平掉剩余仓位。
                    self._apply_scale_out(sym, pos, hi, lo, now, price)
                    pos = self.state.positions.get(sym)
                    if pos is not None:
                        self._log.info(
                            "盘中影线触及止盈 %s (take_profit): bar=%s h=%g l=%g stop=%g tp=%g",
                            sym, bar["t"], hi, lo, pos.stop, pos.take_profit)
                        if self._close_qty(sym, float(pos.qty), price,
                                           "take_profit", now, exit_signal_id=0):
                            closed_any = True
                    else:
                        closed_any = True
                    break
                self._apply_scale_out(sym, pos, hi, lo, now, price)
                pos = self.state.positions.get(sym)
                if pos is None:
                    closed_any = True
                    break
                pos.high_water = max(float(pos.high_water or 0.0), hi)
                pos.low_water = min(float(pos.low_water or lo), lo)
                update_trailing(pos, hi if pos.side != "short" else lo, self.cfg)
        if closed_any:
            self.save_state()

    @staticmethod
    def _wick_exit_reason(pos: Any, hi: float, lo: float, now: int) -> str | None:
        """基于一根 K 线 high/low 判定止损/止盈/超时（止损优先）。"""
        from .risk import exit_reason
        short = pos.side == "short"
        stop_px = hi if short else lo
        tp_px = lo if short else hi
        r_stop = exit_reason(pos, stop_px, now)
        if r_stop and r_stop != "take_profit":
            return r_stop
        r_tp = exit_reason(pos, tp_px, now)
        if r_tp == "take_profit":
            return "take_profit"
        # 超时按当前时间（与现价判断一致）
        if int(pos.max_hold_seconds or 0) > 0 and now >= pos.entry_ts + int(pos.max_hold_seconds):
            return "timeout"
        return None

    def _intraday_tick(self, now: int) -> None:
        """持仓期间的轻量巡检：刷新标记价并查止损止盈/单日亏损/人工命令。"""
        self._prices = self._mark_prices()
        self._manage_positions(now)
        self._prices = self._mark_prices()
        equity = self._equity(self._prices)
        self._check_daily_loss(now, equity)
        self._apply_manual_commands(now)
        self._apply_manual_adjust(now)
        # 1s tick 下仍按约 3s 落盘，避免每秒写 50KB 以上 state.json 伤手机闪存；
        # 平仓/开仓/信号处理路径自身会 save_state，不会丢关键状态。
        if now - int(self._last_state_flush) >= 3:
            self._last_state_flush = now
            self.save_state()

    def _fast_tick(self, now: int, started: float) -> None:
        """全量轮次之间的快循环：持仓风控 1s 级，信号增量按配置（默认 2s）。"""
        if self.state.positions:
            self._intraday_tick(now)
        if started >= self._signal_next_poll:
            self._signal_next_poll = started + self._signal_poll_seconds
            self._poll_signals(now)

    def _manage_positions(self, now: int) -> None:
        for sym, pos in list(self.state.positions.items()):
            price = self._prices.get(sym)
            if not price:
                continue
            pos.high_water = max(pos.high_water, price)
            pos.low_water = min(pos.low_water or price, price)
            reason = exit_reason(pos, price, now)
            if reason in ("stop", "trailing", "timeout"):
                self._close_position(sym, price, reason, now, exit_signal_id=0)
                continue
            self._apply_scale_out(sym, pos, price, price, now, price)
            pos = self.state.positions.get(sym)
            if pos is None:
                continue
            if reason == "take_profit":
                self._close_position(sym, price, "take_profit", now,
                                     exit_signal_id=0)
                continue
            update_trailing(pos, price, self.cfg)
        # 现价未触及但盘中影线已碰到的止损/止盈，按 high/low 补判
        self._check_intraday_wicks(now)

    def _apply_scale_out(self, symbol: str, pos: Position, hi: float, lo: float,
                         now: int, price: float) -> bool:
        """按已触发的 R 阶段分批止盈；每阶段只执行一次。"""
        triggers = scale_out_triggers(pos, hi, lo, self.cfg)
        if not triggers:
            return False
        try:
            info = self.broker.symbol_info(symbol)
        except Exception:  # noqa: BLE001
            return False
        min_notional = max(float(info.min_notional or 0.0),
                           float(self.cfg.risk.min_order_quote))
        changed = False
        for stage_key, frac, at_r in triggers:
            pos = self.state.positions.get(symbol)
            if pos is None:
                break
            base = float(pos.scale_base_qty or pos.qty)
            qty = min(float(pos.qty), base * float(frac))
            if qty <= 1e-12:
                continue
            if qty * price < min_notional:
                if pos.scale_out_done is None:
                    pos.scale_out_done = []
                if stage_key not in pos.scale_out_done:
                    pos.scale_out_done.append(stage_key)
                self._log.info(
                    "分批止盈 %s %.2fR 跳过：减仓金额 %.2f < 最小 %.2f",
                    symbol, at_r, qty * price, min_notional)
                changed = True
                continue
            remaining = float(pos.qty) - qty
            if remaining > 1e-12 and remaining * price < min_notional:
                qty = float(pos.qty)
            ok = self._close_qty(symbol, qty, price, "scale_out", now,
                                 reduce_frac=frac, stage_key=stage_key)
            if not ok:
                break
            changed = True
            self._log.info("分批止盈 %s %.2fR 减仓 %.2f%%（阶段 %s）",
                           symbol, at_r, frac * 100.0, stage_key)
            self._event("scale_out", symbol=symbol, stage=stage_key,
                        at_r=at_r, reduce_frac=frac, price=price)
        if changed:
            self.save_state()
        return changed

    def _close_all_market(self, now: int, reason: str) -> None:
        for sym in list(self.state.positions):
            pos = self.state.positions[sym]
            price = (self._prices.get(sym) or self._last_prices.get(sym)
                     or pos.entry_price)
            self._close_position(sym, price, reason, now, exit_signal_id=0)

    # ================================================================ 信号处理
    def _fetch_signals(self, after_id: int) -> list[SignalEvent]:
        """取信号：优先只读增量 monitor.db（id > after_id），失败回退 HTTP。

        HTTP 路径保持原口径（最新 100 条，由 ``_poll_signals`` 按 id/seen 去重），
        所以切回 HTTP 时不会重放已处理信号。缠论规则本身不在此处改动。
        """
        pref = self._signal_source_pref
        reader = self._signal_reader
        if reader is not None and self._signal_use_db:
            try:
                sigs = reader.read_since(after_id, limit=500)
                self._signal_mode = "db"
                self._signal_db_error = ""
                return sigs
            except ChanlunError as exc:
                self._signal_db_error = str(exc)
                if pref == "db":
                    self._signal_mode = "db"
                    raise
                self._log.warning("直读信号库失败，回退 HTTP: %s", exc)
        sigs = self.client.signals(limit=100)
        self._signal_mode = "http"
        return sigs

    def _latest_signal_id(self) -> int:
        """启动时跳过历史信号：取当前信号源的最大 id。"""
        pref = self._signal_source_pref
        reader = self._signal_reader
        if reader is not None and self._signal_use_db:
            try:
                latest = reader.latest_id()
                self._signal_mode = "db"
                self._signal_db_error = ""
                return latest
            except ChanlunError as exc:
                self._signal_db_error = str(exc)
                if pref == "db":
                    self._signal_mode = "db"
                    raise
                self._log.warning("直读信号库失败，回退 HTTP: %s", exc)
        latest = max((s.id for s in self.client.signals(limit=100)), default=0)
        self._signal_mode = "http"
        return latest

    def _poll_signals_background(self, now: int) -> list[SignalEvent] | None:
        """非阻塞拉取信号：后台线程读库/HTTP，主循环只消费已完成结果/上次缓存。"""
        fut = self._signal_future
        if fut is not None and fut.done():
            try:
                signals = fut.result()
                self._signal_cache = signals
                self._signal_cache_at = time.time()
                self._signal_ok = True
                self._signal_last_ok = now
                self._signal_fail_streak = 0
                self._signal_last_error = ""
            except Exception as exc:  # noqa: BLE001
                self._signal_ok = False
                self._signal_last_error = str(exc)
                self._signal_fail_streak += 1
                self._log.warning("拉取缠论信号失败(%d): %s",
                                  self._signal_fail_streak, exc)
                if self._signal_fail_streak in (3, 30, 120):
                    self.notifier.error_throttled(
                        "⚠️ 缠论信号源不可达",
                        f"{exc}\n自动交易已暂停开新仓（已有持仓仍按止损/止盈管理）",
                        min_gap=1800)
            finally:
                self._signal_future = None
        if self._signal_future is None:
            try:
                self._signal_future = self._bg.submit(
                    self._fetch_signals, self.state.last_signal_id)
            except Exception:  # noqa: BLE001
                self._signal_future = None
        if self._signal_cache is None:
            return None
        return self._signal_cache

    def _poll_signals(self, now: int) -> None:
        if isinstance(self.client, ChanlunClient):
            signals = self._poll_signals_background(now)
            if signals is None:
                return
        else:
            try:
                signals = self._fetch_signals(self.state.last_signal_id)
                self._signal_ok = True
                self._signal_last_ok = now
                self._signal_fail_streak = 0
                self._signal_last_error = ""
            except ChanlunError as exc:
                self._signal_ok = False
                self._signal_last_error = str(exc)
                self._signal_fail_streak += 1
                self._log.warning("拉取缠论信号失败(%d): %s", self._signal_fail_streak, exc)
                if self._signal_fail_streak in (3, 30, 120):
                    self.notifier.error_throttled(
                        "⚠️ 缠论信号源不可达",
                        f"{exc}\n自动交易已暂停开新仓（已有持仓仍按止损/止盈管理）",
                        min_gap=1800)
                return

        new = [s for s in signals if s.id > self.state.last_signal_id
               and s.key not in self._seen_set()]
        if not new:
            return
        new.sort(key=lambda s: (s.id, s.bar_ts))
        self._log.info("收到 %d 条新信号: %s", len(new),
                       ", ".join(f"#{s.id} {s.symbol} {s.kind}" for s in new[:5]))
        for sig in new:
            self._mark_seen(sig)
            outcome = "error:unknown"
            try:
                outcome = self._handle_signal(sig, now)
            except Exception as exc:  # noqa: BLE001 - 单条信号异常不拖垮轮次
                outcome = f"error:{type(exc).__name__}"
                self._log.error("处理信号 #%s 异常: %s\n%s", sig.id, exc,
                                traceback.format_exc())
                self.notifier.error_throttled("⚠️ 信号处理异常",
                                              f"#{sig.id} {sig.symbol} {sig.kind}: {exc}")
            self._journal_signal(sig, outcome)
            self.state.last_signal_id = max(self.state.last_signal_id, sig.id)
        self.save_state()

    def _monitor_fx(self, cand: Any, *,
                    force_refresh: bool = False) -> tuple[bool, dict[str, Any] | None]:
        """是否命中监控 /api/structures 的 fx（结构口径，而不是原始三根K线）。

        用户 2026-12-09 复盘指出：截图里"没有分型"。根因是暂定层的分型判断
        用的是原始 low/high 比较，而监控的笔/段分型有自己的包含处理口径；
        两者不等价。这里强制以监控 fx 为准。
        """
        if not getattr(self.cfg.tentative, "require_monitor_fx", True):
            return True, None
        key = (cand.symbol, cand.interval)
        now = time.time()
        hit = self._structure_cache.get(key)
        if isinstance(self.client, ChanlunClient):
            # 后台取结构：不阻塞主循环；没有新结果时先用缓存（最多 15 分钟）
            fut = self._structure_futures.get(key)
            if fut is not None and fut.done():
                try:
                    st = fut.result()
                    self._structure_cache[key] = (now, st)
                    hit = self._structure_cache[key]
                except Exception as exc:  # noqa: BLE001
                    self._log.warning("取监控结构失败 %s@%s: %s",
                                      cand.symbol, cand.interval, exc)
                finally:
                    self._structure_futures.pop(key, None)
            if (not hit or now - hit[0] >= 120) and key not in self._structure_futures:
                try:
                    # 候选确认路径要求结构新鲜：按周期节流地传 refresh=true，
                    # 让 chartapi 绕过 TTL 立即重建；否则默认 SWR 可能连续
                    # 返回旧引擎，候选在结构刷新前就被判死。
                    throttle = max(30.0, float(interval_seconds(cand.interval)))
                    want_force = bool(
                        force_refresh
                        and now - self._structure_force_at.get(key, 0.0) >= throttle
                    )
                    fut = self._structure_bg.submit(
                        self.client.structures, cand.symbol, cand.interval,
                        refresh=want_force)
                    self._structure_futures[key] = fut
                    if want_force:
                        self._structure_force_at[key] = now
                        self._log.info("强制刷新监控结构 %s@%s（候选分型确认）",
                                       cand.symbol, cand.interval)
                except Exception:  # noqa: BLE001
                    pass
            if hit and now - hit[0] <= 900:
                st = hit[1]
            else:
                return False, None
        else:
            if hit and now - hit[0] < 120:
                st = hit[1]
            else:
                try:
                    st = self.client.structures(cand.symbol, cand.interval)
                    self._structure_cache[key] = (now, st)
                except Exception as exc:  # noqa: BLE001 - 取不到结构就不开仓
                    self._log.warning("取监控结构失败 %s@%s: %s",
                                      cand.symbol, cand.interval, exc)
                    return False, None
        sec = interval_seconds(cand.interval)
        # 监控 fx 的类型是 "top" / "bot"（不是 "bottom"）；买点兼容 bottom
        want = "top" if getattr(cand, "side", "buy") == "sell" else "bot"
        allowed_fx = {"top"} if want == "top" else {"bot", "bottom"}
        max_age = max(1, int(self.cfg.tentative.fractal_max_age_bars))
        tol = cand.price * self.cfg.tentative.fractal_price_tol_pct / 100.0
        best = None
        for f in (st.get("fx") or []):
            try:
                if str(f.get("type")) not in allowed_fx:
                    continue
                ft, fp = int(f["t"]), float(f["p"])
            except (KeyError, TypeError, ValueError):
                continue
            if ft > now:  # 不用未来分型
                continue
            if abs(ft - cand.signal_bar_ts) > sec * max_age:
                continue
            if abs(fp - cand.price) > tol:
                continue
            score = abs(ft - cand.signal_bar_ts) + abs(fp - cand.price) / max(cand.price, 1e-9) * sec
            if best is None or score < best[0]:
                best = (score, f)
        if best is None:
            # 结构可能刚重算/还没写入：不要把“暂时没有 fx”缓存 2 分钟，
            # 否则一次瞬时缺失会把候选直接判死。
            self._structure_cache.pop(key, None)
        return (best is not None), (best[1] if best else None)

    def _poll_tentative(self, now: int) -> None:
        """暂定买点确认层：把确认通过的候选按正常开仓流程执行。"""
        if self._tentative is None:
            return
        if not self._universe:
            # 标的池后台刷新中：不要扫描通知（_scan 会标记 seen 导致漏信号）
            return
        # 合约双向：买点暂定 → 开多，卖点暂定 → 开空；现货只做买点。
        try:
            candidates = self._tentative.poll(
                now, set(self._universe), set(self.cfg.signals.entry_kinds),
                set(self.cfg.signals.exit_kinds))
        except Exception as exc:  # noqa: BLE001 - 确认层异常不影响正常交易
            self._log.error("暂定确认层异常: %s", exc)
            return
        for item in getattr(self._tentative, "unparsed", []) or []:
            self._log.warning("暂定通知无法解析，已记录: %s", item.get("title"))
            self._event("tentative_unparsed", **item)
        for item in getattr(self._tentative, "ignored", []) or []:
            self._log.info("暂定预警按口径忽略: %s %s %s",
                           item.get("symbol"), item.get("kind"), item.get("price"))
            _kind = str(item.get("kind") or "")
            _why = ("skip:not_a_point" if _kind in ("seg_top", "seg_bot")
                    else "skip:consolidation_not_trade")
            self._event("tentative", outcome=_why, candidate=item)
        for item in getattr(self._tentative, "rejected", []) or []:
            c = item.get("candidate") or {}
            self._log.info("暂定点未通过确认，记录: %s %s %s",
                           c.get("symbol"), c.get("kind"), item.get("reason"))
            self._event("tentative", outcome=f"skip:{item.get('reason')}",
                        candidate=item.get("candidate"))
        # 已开仓后该点被「已作废/已撤销」→ 结构失效，直接离场（config 可关）
        if self.cfg.tentative.exit_on_void:
            for void in getattr(self._tentative, "voids", []) or []:
                sym = str(void.get("symbol") or "")
                pos = self.state.positions.get(sym)
                if not pos:
                    continue
                kind = str(void.get("kind") or "")
                vprice = float(void.get("price") or 0.0)
                pos.ensure_legs()
                # 2026-12-27 分仓：只平被作废的那个信号开的 leg，不再整仓清空。
                # 优先按价格贴近（0.3%）匹配；匹配不到再按 kind 回退（旧口径）。
                price_matches = []
                if vprice > 0:
                    for leg in pos.legs:
                        if (float(leg.entry_price or 0) > 0 and
                                abs(vprice - float(leg.entry_price))
                                / float(leg.entry_price) <= 0.003):
                            price_matches.append(leg)
                if price_matches:
                    matches = price_matches
                elif kind:
                    matches = [leg for leg in pos.legs if leg.kind == kind]
                else:
                    matches = []
                if not matches:
                    continue
                price = self._prices.get(sym)
                if not price:
                    try:
                        price = self.broker.price(sym)
                    except Exception:  # noqa: BLE001
                        price = pos.entry_price
                qty = sum(float(leg.qty) for leg in matches)
                leg_ids = {leg.leg_id for leg in matches}
                if self._close_qty(sym, qty, price, "void", now,
                                   exit_signal_id=0, leg_ids=leg_ids):
                    self._log.info(
                        "点位作废离场: %s %s 平 %d 条 leg qty=%g（%s）",
                        sym, pos.kind, len(matches), qty, void.get("title", ""))
                    self._event("tentative_void_exit", symbol=sym,
                                point_kind=kind, price=price,
                                leg_ids=sorted(leg_ids), qty=qty,
                                remaining_qty=float(
                                    (self.state.positions.get(sym).qty
                                     if self.state.positions.get(sym) else 0.0)))

        for cand in candidates:
            if cand.symbol not in self._universe:
                continue
            side = getattr(cand, "side", "buy")
            if self.cfg.market_type != "futures" and side == "sell":
                # 现货无空头：卖点类暂定只记录不进场
                self._event("tentative", outcome="skip:spot_no_short",
                            candidate=cand.to_dict())
                continue
            sig = SignalEvent(
                id=-(abs(hash(cand.key)) % 2_000_000_000) or -1,
                symbol=cand.symbol, interval=cand.interval, kind=cand.kind,
                side=side, price=cand.price, bar_ts=cand.signal_bar_ts,
                created_ts=cand.created_ts, pushed=True, source="tentative",
                label=f"{cand.kind}·暂定确认")
            fx_ok, fx = self._monitor_fx(cand, force_refresh=True)
            if not fx_ok:
                retries = int(getattr(cand, "fx_retries", 0) or 0)
                started = self._fx_retry_started.setdefault(cand.key, now)
                deadline = int(getattr(cand, "deadline", 0) or 0)
                retry_until = started + FX_RETRY_WINDOW_S
                if deadline:
                    retry_until = min(retry_until, float(deadline))
                if now <= retry_until:
                    cand.fx_retries = retries + 1
                    cand.confirm_at = now  # 下一轮立刻重试
                    self._tentative.pending[cand.key] = cand
                    self._tentative._dirty = True
                    try:
                        self._tentative._save(force=True)
                    except Exception:  # noqa: BLE001
                        pass
                    if cand.fx_retries <= 3:
                        self._log.info(
                            "暂定点暂未拿到监控分型，保留重试 %s %s（第 %d 次，窗口至 %s）",
                            cand.symbol, cand.kind, cand.fx_retries,
                            fmt_cst(int(retry_until)))
                else:
                    self._fx_retry_started.pop(cand.key, None)
                    self._log.info("暂定点跳过：监控结构里没有对应分型 %s %s",
                                   cand.symbol, cand.kind)
                self._journal_signal(sig, "tentative:skip:no_monitor_fx")
                self._event("tentative", outcome="skip:no_monitor_fx",
                            candidate=cand.to_dict())
                continue
            self._fx_retry_started.pop(cand.key, None)
            # 合约必须走 _open_futures_side：反向先平再开。
            # 直接 _try_open 会在已有反向仓位时覆盖并吞掉旧仓保证金（2026-12-09 实证）。
            if self.cfg.market_type == "futures":
                outcome = self._open_futures_side(
                    sig, now, "short" if side == "sell" else "long",
                    entry_fx=fx, origin="tentative", origin_key=cand.key)
            else:
                existing = self.state.positions.get(sig.symbol)
                if existing is not None:
                    outcome = self._try_add(
                        sig, now, existing, entry_fx=fx,
                        origin="tentative", origin_key=cand.key)
                else:
                    outcome = self._try_open(
                        sig, now, origin="tentative",
                        side="long", entry_fx=fx, origin_key=cand.key)
            self._journal_signal(sig, f"tentative:{outcome}")
            self._event("tentative", outcome=outcome, candidate=cand.to_dict())

    def _poll_segpoints(self, now: int) -> None:
        """段系统 1/2/3 类买卖点：/api/segpoints 的回放点是引擎唯一能拿到它们的来源。"""
        if self._segpoints is None:
            return
        intervals = [i for i in self.cfg.universe.intervals if i]
        symbols = [s for s in self._universe if s]
        if not symbols or not intervals:
            return
        try:
            raw = self._segpoints.poll(now, symbols, intervals,
                                       set(self.state.seen_seg_keys))
        except Exception as exc:  # noqa: BLE001 - 轮询异常不拖垮主循环
            self._log.error("段点轮询异常: %s", exc)
            return
        if not raw:
            return
        points = self._segpoints.actionable(raw, now)
        for pt in raw:
            if len(self.state.seen_seg_keys) >= MAX_SEEN_KEYS:
                self.state.seen_seg_keys = self.state.seen_seg_keys[-MAX_SEEN_KEYS:]
            self.state.seen_seg_keys.append(pt.key)
        for pt in points:
            sig = pt.to_signal()
            if sig.symbol not in self._universe:
                continue
            outcome = "skip:unknown"
            try:
                action = self.rules.kind_action(sig.kind, sig.side)
                self._log.info("段点 %s %s %s 点价 %.6g（报告 %s 秒前）→ %s",
                               sig.symbol, sig.interval, sig.kind, sig.price,
                               max(0, now - sig.created_ts), action or "-")
                outcome = self._handle_signal(sig, now)
            except Exception as exc:  # noqa: BLE001
                outcome = f"error:{type(exc).__name__}"
                self._log.error("处理段点 %s 异常: %s", pt.key, exc)
            self._journal_signal(sig, f"segpoints:{outcome}")
            self._event("segpoint", point=pt.key, outcome=outcome,
                        kind=pt.kind, price=pt.price)
        self.save_state()

    def _seen_set(self) -> set[str]:
        return set(self.state.seen_keys)

    def _mark_seen(self, sig: SignalEvent) -> None:
        self.state.seen_keys.append(sig.key)
        if len(self.state.seen_keys) > MAX_SEEN_KEYS:
            self.state.seen_keys = self.state.seen_keys[-MAX_SEEN_KEYS:]

    def _handle_signal(self, sig: SignalEvent, now: int) -> str:
        intent = self.rules.intent_for(sig, now)
        if intent is None:
            ok, why = self.rules.basic_ok(sig)
            action = self.rules.kind_action(sig.kind, sig.side)
            if not ok:
                outcome = f"skip:{why}"
            elif action is None:
                outcome = "skip:kind_not_mapped"
            else:
                outcome = "skip:stale"
            self._log.debug("忽略信号 #%s %s %s %s (%s)", sig.id, sig.symbol,
                            sig.kind, sig.interval, outcome)
            return outcome
        # 持仓品种即使暂时不在标的池（例如 chartapi 不可用、只能靠缓存/无池），
        # 也必须允许离场信号收紧风险；只有新开仓才要求品种在池内。
        if sig.symbol not in self._universe and sig.symbol not in self.state.positions:
            if not self._universe and intent.action in ("open_long", "open_short"):
                self._log.info("忽略信号 #%s：%s 无法开仓（标的池不可用）",
                               sig.id, sig.symbol)
                return "skip:no_universe"
            self._log.info("忽略信号 #%s：%s 不在可交易标的池", sig.id, sig.symbol)
            return "skip:not_in_universe"
        self._log.info("信号 #%s %s %s %s → %s", sig.id, sig.symbol, sig.interval,
                       sig.kind, intent.action)
        self._event("signal", signal=sig.to_dict(), action=intent.action)
        if self.cfg.market_type == "futures":
            if intent.action == "open_long":
                return self._open_futures_side(sig, now, "long",
                                               origin_key=sig.key)
            if intent.action == "open_short":
                return self._open_futures_side(sig, now, "short",
                                               origin_key=sig.key)
            # 合约模式下卖点/买点都用于开仓，不再作为 close 处理
            return "skip:not_entry"
        if intent.action == "open_long":
            if sig.symbol in self.state.positions:
                return self._try_add(sig, now, self.state.positions[sig.symbol],
                                     origin_key=sig.key)
            return self._try_open(sig, now, origin_key=sig.key)
        pos = self.state.positions.get(sig.symbol)
        if pos is None:
            return "close_no_position"
        # 离场信号必须“不早于持仓建立”，避免把开仓前的旧信号当离场
        if sig.bar_ts + interval_seconds(sig.interval) < pos.entry_ts - 1:
            self._log.info("忽略 %s 的旧离场信号 #%s（早于持仓）", sig.symbol, sig.id)
            return "close_ignored_old"
        if intent.action == "close_long":
            # 2026-12-27 分仓：卖点默认按权重减仓，不整仓一键清空。
            return self._reduce_on_opposite(sig, now, pos)
        price = self._prices.get(sig.symbol)
        if not price:
            try:
                price = self.broker.price(sig.symbol)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("离场取价失败 %s: %s", sig.symbol, exc)
                return "close_price_error"
        reason = "cancel"
        closed = self._close_position(sig.symbol, price, reason, now,
                                      exit_signal_id=sig.id,
                                      exit_trigger_kind=sig.kind)
        return f"closed:{reason}" if closed else f"close_failed:{reason}"

    def _open_futures_side(self, sig: SignalEvent, now: int, side: str,
                           entry_fx: dict[str, Any] | None = None,
                           origin: str = "signal",
                           origin_key: str = "") -> str:
        """合约：空仓开新方向；同向加仓；反向按权重减仓（默认不反手）。"""
        pos = self.state.positions.get(sig.symbol)
        if pos is not None:
            if pos.side == side:
                return self._try_add(sig, now, pos, entry_fx=entry_fx,
                                     origin=origin, origin_key=origin_key)
            return self._reduce_on_opposite(sig, now, pos, entry_fx=entry_fx,
                                            origin=origin, origin_key=origin_key)
        return self._try_open(sig, now, side=side, entry_fx=entry_fx,
                              origin=origin, origin_key=origin_key)

    def _reduce_on_opposite(self, sig: SignalEvent, now: int, pos: Position,
                            entry_fx: dict[str, Any] | None = None,
                            origin: str = "signal",
                            origin_key: str = "") -> str:
        """反向信号：按权重比例减仓；默认不反手。"""
        weight = kind_weight(sig.kind, self.cfg)
        if weight <= 0:
            return "skip:zero_weight"
        pos.ensure_legs()
        pos_weight = float(pos.risk_weight or 0.0)
        frac = opposite_reduce_fraction(weight, pos_weight, self.cfg)
        if frac <= 0:
            return "skip:no_reduce"
        price = self._prices.get(sig.symbol)
        if not price:
            try:
                price = self.broker.price(sig.symbol)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("减仓取价失败 %s: %s", sig.symbol, exc)
                return "reduce_price_error"
        info = self.broker.symbol_info(sig.symbol)
        qty = float(pos.qty) * frac
        min_notional = max(float(info.min_notional or 0.0),
                           float(self.cfg.risk.min_order_quote))
        reduce_notional = qty * price
        remaining_qty = max(0.0, float(pos.qty) - qty)
        remaining_notional = remaining_qty * price
        full = frac >= 0.999999 or remaining_qty <= 1e-12
        if not full and remaining_notional < min_notional:
            # 剩余会变成碎仓：直接全平，避免留下无法卖出的零头。
            qty = float(pos.qty)
            full = True
        if not full and reduce_notional < min_notional:
            self._log.info("减仓 %s 数量过小（%.2f USDT < %.2f），跳过",
                           sig.symbol, reduce_notional, min_notional)
            return "skip:reduce_too_small"
        will_flip = (full and bool(self.cfg.risk.allow_flip)
                     and self.cfg.market_type == "futures"
                     and weight > pos_weight)
        reason = "flip" if will_flip else ("signal" if full else "signal_reduce")
        ok = self._close_qty(sig.symbol, qty, price, reason, now,
                             exit_signal_id=sig.id, reduce_frac=frac,
                             exit_trigger_kind=sig.kind)
        if not ok:
            return "reduce_failed"
        # 反手是可选行为：默认关闭；只有仓位被完全清掉且残余权重 > 0 才开反向。
        if will_flip:
            residual = weight - pos_weight
            self.state.cooldowns.pop(sig.symbol, None)
            side = "short" if sig.side == "sell" else "long"
            return self._try_open(sig, now, side=side, entry_fx=entry_fx,
                                  origin=origin, origin_key=origin_key,
                                  weight_override=residual)
        return "reduced" if not full else "closed:signal"

    # ================================================================ 开仓
    def _try_open(self, sig: SignalEvent, now: int, origin: str = "signal",
                  side: str = "long", entry_fx: dict[str, Any] | None = None,
                  origin_key: str = "", weight_override: float | None = None) -> str:
        if self.state.halted:
            self._log.info("引擎已暂停（%s），跳过开仓", self.state.halt_reason)
            return "skip:halted"
        if getattr(self, "_kill_active", False):
            return "skip:kill_switch"
        weight = (float(weight_override) if weight_override is not None
                  else kind_weight(sig.kind, self.cfg))
        if weight <= 0:
            self._log.info("%s 信号权重为 0，跳过", sig.symbol)
            return "skip:zero_weight"
        info = self.broker.symbol_info(sig.symbol)
        if not info.tradable:
            self._log.info("%s 不可交易，跳过", sig.symbol)
            return "skip:not_tradable"
        try:
            price = float(self.broker.price(sig.symbol))
        except Exception as exc:  # noqa: BLE001
            self._log.warning("取价失败 %s: %s", sig.symbol, exc)
            return "skip:price_error"
        if price <= 0:
            return "skip:price_invalid"
        try:
            # 与暂定确认层同 limit，10 秒内刚确认过的 K 线直接走内存缓存
            bars = self.market.klines(sig.symbol, sig.interval, limit=240)
        except Exception as exc:  # noqa: BLE001
            self._log.warning("拉取 %s %s K线失败: %s", sig.symbol, sig.interval, exc)
            return "skip:klines_error"
        futures = self.cfg.market_type == "futures"
        if futures:
            if sig.symbol in self.state.positions:
                # 防御：任何路径都不允许在已有仓位时覆盖开同品种
                return "skip:already_position"
            side = "short" if side == "short" else "long"
            stop_pair = compute_stop(bars, price, self.cfg.risk.atr_period,
                                     self.cfg.risk.atr_stop_mult, side=side)
        else:
            if sig.symbol in self.state.positions:
                # 防御：现货也绝不允许已有仓位时覆盖开新仓
                return "skip:already_position"
            side = "long"
            stop_pair = compute_stop(bars, price, self.cfg.risk.atr_period,
                                     self.cfg.risk.atr_stop_mult)
        if stop_pair is None:
            self._log.info("%s 无法计算 ATR 止损，跳过", sig.symbol)
            return "skip:no_atr"
        stop, atr_value = stop_pair
        equity = self._equity(self._prices)
        client_id = f"cqt-e{sig.id}"[:36]

        if futures:
            lev = max(1.0, float(self.cfg.futures.leverage))
            plan = plan_futures_position(equity, self.state.cash, price, stop,
                                         side, self.cfg, info, atr_value,
                                         weight=weight)
            if plan is None:
                self._log.info("%s 合约定仓为 0（保证金/精度/最小名义额不足），跳过",
                               sig.symbol)
                return "skip:size_zero"
            risk_prices = dict(self._prices)
            risk_prices[sig.symbol] = price
            post_total = (total_open_risk(self.state.positions, risk_prices, self.cfg)
                          + open_risk_for(plan.qty, price, stop, side, self.cfg))
            if post_total > equity * self.cfg.risk.max_total_risk_pct / 100.0 * 1.000001:
                return "skip:max_total_risk"
            ok, reason = futures_can_open(
                now, sig.symbol, self.state.positions, equity, plan.margin,
                self.state.entries_today, self.state.cooldowns, self.cfg,
                getattr(self, "_kill_active", False), self.state.halted,
                side=side)
            if not ok:
                self._log.info("%s 开仓被拒: %s", sig.symbol, reason)
                return f"skip:{reason}"
            try:
                if side == "long":
                    fill = self.broker.buy_quote(sig.symbol, plan.notional, client_id)
                else:
                    fill = self.broker.sell_qty(sig.symbol, plan.qty, client_id)
            except Exception as exc:  # noqa: BLE001
                self._handle_order_error("开仓", sig.symbol, exc)
                return "order_error"
            if fill.qty <= 0 or fill.price <= 0:
                self._log.error("开仓成交异常 %s: %s", sig.symbol, fill)
                return "fill_invalid"
            risk_per_unit = abs(fill.price - stop)
            if risk_per_unit <= 0:
                self._log.error("开仓风险距离为 0 %s", sig.symbol)
                return "fill_invalid"
            margin = fill.quote / lev
            tp_rr = float(self.cfg.risk.take_profit_rr)
            tp = ((fill.price + tp_rr * risk_per_unit if side == "long"
                   else fill.price - tp_rr * risk_per_unit) if tp_rr > 0 else 0.0)
            episode_id = f"{sig.symbol}|{now}|{sig.id}"
            leg = PositionLeg(
                leg_id=f"{sig.symbol}|{now}|{sig.id}",
                qty=fill.qty, entry_price=fill.price, entry_ts=now,
                entry_fee=fill.fee, entry_quote=fill.quote, margin=margin,
                kind=sig.kind, weight=weight, risk_per_unit=risk_per_unit,
                initial_risk=risk_per_unit * fill.qty,
                signal_id=sig.id, origin=origin,
                candidate_key=origin_key or sig.key,
            )
            pos = Position(
                symbol=sig.symbol, qty=fill.qty, entry_price=fill.price,
                entry_ts=now, interval=sig.interval, kind=sig.kind,
                signal_id=sig.id, stop=stop, take_profit=tp,
                max_hold_seconds=self.rules.max_hold_seconds(sig.interval),
                entry_fee=fill.fee, entry_quote=fill.quote,
                high_water=fill.price, low_water=fill.price,
                side=side, leverage=lev, margin=margin,
                legs=[leg], risk_weight=weight, add_count=0,
                scale_out_done=[], episode_id=episode_id,
                anchor_entry=fill.price, anchor_risk_per_unit=risk_per_unit,
                scale_base_qty=fill.qty,
                episode_initial_risk=risk_per_unit * fill.qty,
                meta={"risk_per_unit": risk_per_unit,
                      "initial_risk": risk_per_unit * fill.qty,
                      "initial_stop": stop, "atr": atr_value,
                      "client_id": client_id, "origin": origin,
                      "origin_key": origin_key or sig.key,
                      "weight": weight,
                      "side": side, "leverage": lev,
                      "signal_bar_ts": sig.bar_ts, "signal_price": sig.price,
                      "entry_fx_ts": int((entry_fx or {}).get("t") or 0),
                      "entry_fx_price": float((entry_fx or {}).get("p") or 0.0),
                      "entry_fx_type": str((entry_fx or {}).get("type") or "")},
            )
            actual_risk = risk_per_unit * fill.qty
            budget = equity * self.cfg.risk.risk_per_trade_pct / 100.0
            if budget > 0 and actual_risk > budget * 1.05:
                self._log.warning("实际风险超预算: %s %.2f > %.2f（目标 %.2f%%）",
                                  sig.symbol, actual_risk, budget,
                                  self.cfg.risk.risk_per_trade_pct)
            self.state.positions[sig.symbol] = pos
            self.state.cash -= margin + fill.fee
            self.state.entries_today += 1
            self._prices[sig.symbol] = fill.price
            self._last_prices[sig.symbol] = fill.price
            self._log.info("开%s %s qty=%g @ %.6g stop=%.6g tp=%.6g margin=%.4f fee=%.4f",
                           "多" if side == "long" else "空", sig.symbol, fill.qty,
                           fill.price, stop, tp, margin, fill.fee)
            self._event("open", signal=sig.to_dict(), fill=fill.to_dict(),
                        stop=stop, take_profit=tp, side=side, leverage=lev,
                        margin=margin, weight=weight,
                        episode_id=episode_id, equity=round(equity, 4))
            self.notifier.trade_open(pos, self._equity(self._prices), self.cfg.mode)
            self.save_state()
            return "opened"

        plan = plan_position(equity, self.state.cash, price, stop, self.cfg,
                             info, atr_value, weight=weight)
        if plan is None:
            self._log.info("%s 仓位计算为 0（资金/精度/最小名义额不足），跳过", sig.symbol)
            return "skip:size_zero"
        risk_prices = dict(self._prices)
        risk_prices[sig.symbol] = price
        post_total = (total_open_risk(self.state.positions, risk_prices, self.cfg)
                      + open_risk_for(plan.qty, price, stop, "long", self.cfg))
        if post_total > equity * self.cfg.risk.max_total_risk_pct / 100.0 * 1.000001:
            return "skip:max_total_risk"
        ok, reason = can_open(
            now, sig.symbol, self.state.positions, self._prices, equity, plan.notional,
            self.state.entries_today, self.state.cooldowns, self.cfg,
            getattr(self, "_kill_active", False), self.state.halted)
        if not ok:
            self._log.info("%s 开仓被拒: %s", sig.symbol, reason)
            return f"skip:{reason}"
        try:
            fill = self.broker.buy_quote(sig.symbol, plan.notional, client_id)
        except Exception as exc:  # noqa: BLE001
            self._handle_order_error("开仓", sig.symbol, exc)
            return "order_error"
        if fill.qty <= 0 or fill.price <= 0:
            self._log.error("开仓成交异常 %s: %s", sig.symbol, fill)
            return "fill_invalid"
        risk_per_unit = max(1e-12, fill.price - stop)
        tp_rr = float(self.cfg.risk.take_profit_rr)
        tp = fill.price + tp_rr * risk_per_unit if tp_rr > 0 else 0.0
        episode_id = f"{sig.symbol}|{now}|{sig.id}"
        leg = PositionLeg(
            leg_id=f"{sig.symbol}|{now}|{sig.id}",
            qty=fill.qty, entry_price=fill.price, entry_ts=now,
            entry_fee=fill.fee, entry_quote=fill.quote, margin=0.0,
            kind=sig.kind, weight=weight, risk_per_unit=risk_per_unit,
            initial_risk=risk_per_unit * fill.qty,
            signal_id=sig.id, origin=origin,
            candidate_key=origin_key or sig.key,
        )
        pos = Position(
            symbol=sig.symbol, qty=fill.qty, entry_price=fill.price, entry_ts=now,
            interval=sig.interval, kind=sig.kind, signal_id=sig.id,
            stop=stop, take_profit=tp,
            max_hold_seconds=self.rules.max_hold_seconds(sig.interval),
            entry_fee=fill.fee, entry_quote=fill.quote,
            high_water=fill.price, low_water=fill.price,
            legs=[leg], risk_weight=weight, add_count=0,
            scale_out_done=[], episode_id=episode_id,
            anchor_entry=fill.price, anchor_risk_per_unit=risk_per_unit,
            scale_base_qty=fill.qty,
            episode_initial_risk=risk_per_unit * fill.qty,
            meta={"risk_per_unit": risk_per_unit,
                  "initial_risk": risk_per_unit * fill.qty,
                  "initial_stop": stop, "atr": atr_value, "client_id": client_id,
                  "origin": origin, "origin_key": origin_key or sig.key,
                  "weight": weight, "signal_bar_ts": sig.bar_ts,
                  "signal_price": sig.price,
                  "entry_fx_ts": int((entry_fx or {}).get("t") or 0),
                  "entry_fx_price": float((entry_fx or {}).get("p") or 0.0),
                  "entry_fx_type": str((entry_fx or {}).get("type") or "")},
        )
        self.state.positions[sig.symbol] = pos
        self.state.cash -= fill.quote + fill.fee
        self.state.entries_today += 1
        self._prices[sig.symbol] = fill.price
        self._last_prices[sig.symbol] = fill.price
        self._log.info("开仓 %s qty=%g @ %.6g stop=%.6g tp=%.6g fee=%.4f",
                       sig.symbol, fill.qty, fill.price, stop, tp, fill.fee)
        self._event("open", signal=sig.to_dict(), fill=fill.to_dict(),
                    stop=stop, take_profit=tp, weight=weight,
                    episode_id=episode_id, equity=round(equity, 4))
        self.notifier.trade_open(pos, self._equity(self._prices), self.cfg.mode)
        self.save_state()
        return "opened"

    # ================================================================ 加仓
    def _try_add(self, sig: SignalEvent, now: int, pos: Position,
                 entry_fx: dict[str, Any] | None = None,
                 origin: str = "signal", origin_key: str = "") -> str:
        """同向新信号加仓：只在已有浮盈时加，受次数/权重/总风险约束。"""
        if self.state.halted:
            return "skip:halted"
        if getattr(self, "_kill_active", False):
            return "skip:kill_switch"
        futures = self.cfg.market_type == "futures"
        side = pos.side if futures else "long"
        want_side = "short" if sig.side == "sell" else "long"
        if futures and want_side != side:
            return "skip:wrong_side"
        if not futures and sig.side == "sell":
            return "skip:wrong_side"
        if int(pos.add_count or 0) >= int(self.cfg.risk.max_adds):
            return "skip:max_adds"
        if int(self.cfg.risk.add_min_interval_seconds) > 0 and pos.last_add_ts:
            if now - int(pos.last_add_ts) < int(self.cfg.risk.add_min_interval_seconds):
                return "skip:add_interval"
        info = self.broker.symbol_info(sig.symbol)
        if not info.tradable:
            return "skip:not_tradable"
        try:
            price = float(self.broker.price(sig.symbol))
        except Exception as exc:  # noqa: BLE001
            self._log.warning("加仓取价失败 %s: %s", sig.symbol, exc)
            return "skip:price_error"
        if price <= 0:
            return "skip:price_invalid"
        try:
            bars = self.market.klines(sig.symbol, sig.interval, limit=240)
        except Exception as exc:  # noqa: BLE001
            self._log.warning("加仓拉取 %s %s K线失败: %s", sig.symbol, sig.interval, exc)
            return "skip:klines_error"
        stop_pair = compute_stop(bars, price, self.cfg.risk.atr_period,
                                 self.cfg.risk.atr_stop_mult, side=side)
        if stop_pair is None:
            return "skip:no_atr"
        atr_stop, atr_value = stop_pair
        new_stop = (max(float(pos.stop), atr_stop) if side != "short"
                    else min(float(pos.stop), atr_stop))
        if side != "short" and not (new_stop < price):
            return "skip:add_stop_invalid"
        if side == "short" and not (new_stop > price):
            return "skip:add_stop_invalid"
        weight = kind_weight(sig.kind, self.cfg) * float(self.cfg.risk.add_scale)
        if weight <= 0:
            return "skip:zero_weight"
        pos.ensure_legs()
        if (float(pos.risk_weight) + weight) > float(self.cfg.risk.max_position_weight) + 1e-12:
            return "skip:max_position_weight"
        anchor = float(pos.anchor_entry or pos.entry_price)
        anchor_risk = float(pos.anchor_risk_per_unit
                            or (pos.meta or {}).get("risk_per_unit") or 0.0)
        if anchor <= 0 or anchor_risk <= 0:
            return "skip:no_anchor"
        direction = 1.0 if side != "short" else -1.0
        gain_r = (price - anchor) * direction / anchor_risk
        if gain_r < float(self.cfg.risk.add_min_r):
            return "skip:add_not_in_profit"
        if gain_r > float(self.cfg.risk.add_max_r):
            return "skip:add_too_late"
        equity = self._equity(self._prices)
        if equity <= 0:
            return "skip:equity_invalid"
        if self.state.entries_today >= self.cfg.signals.max_entries_per_day:
            return "skip:max_entries_per_day"
        client_id = f"cqt-a{sig.id}-{int(now)}"[:36]
        if futures:
            lev = max(1.0, float(self.cfg.futures.leverage))
            plan = plan_add_futures_position(
                equity, self.state.cash, price, new_stop, side, self.cfg, info,
                atr_value, weight, existing_margin=float(pos.margin or 0.0))
            if plan is None:
                return "skip:size_zero"
            gross_cap = equity * self.cfg.risk.max_gross_exposure_pct / 100.0
            if gross_margin(self.state.positions) + plan.margin > gross_cap * 1.000001:
                return "skip:max_gross_margin"
            risk_prices = dict(self._prices)
            risk_prices[sig.symbol] = price
            post_total = (total_open_risk(self.state.positions, risk_prices, self.cfg)
                          - position_open_risk(pos, price, float(pos.stop), self.cfg)
                          + position_open_risk(pos, price, new_stop, self.cfg)
                          + open_risk_for(plan.qty, price, new_stop, side, self.cfg))
            if post_total > equity * self.cfg.risk.max_total_risk_pct / 100.0 * 1.000001:
                return "skip:max_total_risk"
            try:
                if side == "short":
                    fill = self.broker.sell_qty(sig.symbol, plan.qty, client_id)
                else:
                    fill = self.broker.buy_quote(sig.symbol, plan.notional, client_id)
            except Exception as exc:  # noqa: BLE001
                self._handle_order_error("加仓", sig.symbol, exc)
                return "order_error"
            margin = fill.quote / lev
        else:
            existing_notional = float(pos.entry_quote or 0.0)
            plan = plan_add_position(
                equity, self.state.cash, price, new_stop, self.cfg, info,
                atr_value, weight, existing_notional=existing_notional)
            if plan is None:
                return "skip:size_zero"
            if (sum(p.entry_quote for p in self.state.positions.values())
                    + plan.notional
                    > equity * self.cfg.risk.max_gross_exposure_pct / 100.0 * 1.000001):
                return "skip:max_gross_exposure"
            risk_prices = dict(self._prices)
            risk_prices[sig.symbol] = price
            post_total = (total_open_risk(self.state.positions, risk_prices, self.cfg)
                          - position_open_risk(pos, price, float(pos.stop), self.cfg)
                          + position_open_risk(pos, price, new_stop, self.cfg)
                          + open_risk_for(plan.qty, price, new_stop, side, self.cfg))
            if post_total > equity * self.cfg.risk.max_total_risk_pct / 100.0 * 1.000001:
                return "skip:max_total_risk"
            try:
                fill = self.broker.buy_quote(sig.symbol, plan.notional, client_id)
            except Exception as exc:  # noqa: BLE001
                self._handle_order_error("加仓", sig.symbol, exc)
                return "order_error"
            margin = 0.0
        if fill.qty <= 0 or fill.price <= 0:
            self._log.error("加仓成交异常 %s: %s", sig.symbol, fill)
            return "fill_invalid"
        risk_per_unit = abs(fill.price - new_stop)
        if risk_per_unit <= 0:
            return "fill_invalid"
        old_qty = float(pos.qty)
        new_qty = old_qty + float(fill.qty)
        if new_qty <= 0:
            return "fill_invalid"
        leg_id = f"{sig.symbol}|{now}|{sig.id}|add"
        leg = PositionLeg(
            leg_id=leg_id, qty=fill.qty, entry_price=fill.price, entry_ts=now,
            entry_fee=fill.fee, entry_quote=fill.quote, margin=margin,
            kind=sig.kind, weight=weight, risk_per_unit=risk_per_unit,
            initial_risk=risk_per_unit * fill.qty,
            signal_id=sig.id, origin=origin,
            candidate_key=origin_key or sig.key,
        )
        pos.entry_price = round(
            (float(pos.entry_price) * old_qty + fill.price * fill.qty) / new_qty, 12)
        pos.qty = round(new_qty, 12)
        pos.entry_fee = float(pos.entry_fee) + float(fill.fee)
        pos.entry_quote = float(pos.entry_quote) + float(fill.quote)
        pos.margin = float(pos.margin or 0.0) + margin
        pos.risk_weight = float(pos.risk_weight) + weight
        pos.add_count = int(pos.add_count or 0) + 1
        pos.last_add_ts = now
        pos.episode_initial_risk = (float(pos.episode_initial_risk or 0.0)
                                    + risk_per_unit * fill.qty)
        if ((side != "short" and new_stop > float(pos.stop))
                or (side == "short" and new_stop < float(pos.stop))):
            pos.stop = round(float(new_stop), 12)
            pos.trail_stop = pos.stop
        pos.legs.append(leg)
        if futures:
            self.state.cash -= margin + fill.fee
        else:
            self.state.cash -= fill.quote + fill.fee
        self.state.entries_today += 1
        self._prices[sig.symbol] = fill.price
        self._last_prices[sig.symbol] = fill.price
        self._log.info(
            "加%s %s qty=%g @ %.6g 权重+%.2f 总权重=%.2f 止损=%.6g 次数=%d",
            "空" if side == "short" else "多", sig.symbol, fill.qty, fill.price,
            weight, pos.risk_weight, pos.stop, pos.add_count)
        self._event("add", signal=sig.to_dict(), fill=fill.to_dict(),
                    leg=leg.to_dict(), weight_added=weight,
                    position_weight=pos.risk_weight,
                    stop=pos.stop, take_profit=pos.take_profit,
                    equity=round(self._equity(self._prices), 4))
        self.notifier.trade_add(pos, leg, self._equity(self._prices), self.cfg.mode)
        self.save_state()
        return "added"

    # ================================================================ 平仓
    def _close_position(self, symbol: str, price: float, reason: str, now: int,
                        exit_signal_id: int = 0,
                        exit_trigger_kind: str = "") -> bool:
        pos = self.state.positions.get(symbol)
        if pos is None:
            return False
        return self._close_qty(symbol, float(pos.qty), price, reason, now,
                               exit_signal_id=exit_signal_id,
                               exit_trigger_kind=exit_trigger_kind)

    def _close_qty(self, symbol: str, qty: float, price: float, reason: str,
                   now: int, exit_signal_id: int = 0,
                   leg_ids: set[str] | None = None,
                   reduce_frac: float = 0.0,
                   stage_key: str = "",
                   exit_trigger_kind: str = "") -> bool:
        """平掉/减掉指定数量；按 leg 分摊成本，支持只平作废的 leg。"""
        self._wick_bars.pop(symbol, None)
        pos = self.state.positions.get(symbol)
        if pos is None:
            return False
        pos.ensure_legs()
        requested = min(max(0.0, float(qty)), float(pos.qty))
        if requested <= 1e-12:
            return False
        selected = list(pos.legs)
        if leg_ids:
            ids = set(leg_ids)
            selected = [leg for leg in pos.legs if leg.leg_id in ids]
            if not selected:
                return False
        selected_qty = sum(float(leg.qty) for leg in selected)
        if selected_qty <= 1e-12:
            return False
        requested = min(requested, selected_qty)
        futures = self.cfg.market_type == "futures"
        client_id = (f"cqt-x{pos.signal_id}-{int(now)}-"
                     f"{len(self.state.trades)}")[:36]
        try:
            if futures and pos.side == "short":
                fill = self.broker.buy_qty(symbol, requested, client_id)
            else:
                fill = self.broker.sell_qty(symbol, requested, client_id)
        except Exception as exc:  # noqa: BLE001
            self._handle_order_error("平仓", symbol, exc)
            return False
        if fill.qty <= 0:
            self._log.error("平仓成交数量为 0: %s", symbol)
            return False
        fill_qty = min(float(fill.qty), requested)
        if fill_qty <= 1e-12:
            return False
        total_sel = sum(float(leg.qty) for leg in selected)
        allocations: list[list[Any]] = []
        if fill_qty >= total_sel - 1e-12:
            allocations = [[leg, float(leg.qty)] for leg in selected]
            fill_qty = total_sel
        else:
            used = 0.0
            for leg in selected:
                alloc = min(float(leg.qty), fill_qty * float(leg.qty) / total_sel)
                allocations.append([leg, alloc])
                used += alloc
            leftover = fill_qty - used
            if leftover > 1e-12:
                for item in allocations:
                    leg, alloc = item
                    room = float(leg.qty) - float(alloc)
                    if room <= 0:
                        continue
                    add = min(room, leftover)
                    item[1] = float(alloc) + add
                    leftover -= add
                    if leftover <= 1e-12:
                        break
        direction = 1.0 if pos.side != "short" else -1.0
        total_entry_fee = 0.0
        total_entry_quote = 0.0
        total_margin = 0.0
        total_initial_risk = 0.0
        total_pnl = 0.0
        total_entry_cost = 0.0
        total_alloc = 0.0
        touched_legs: list[PositionLeg] = []
        for item in allocations:
            leg = item[0]
            alloc = float(item[1])
            if alloc <= 1e-15 or float(leg.qty) <= 0:
                continue
            leg_qty_before = float(leg.qty)
            alloc = min(alloc, leg_qty_before)
            ratio = alloc / leg_qty_before if leg_qty_before > 0 else 0.0
            alloc_entry_fee = float(leg.entry_fee) * ratio
            alloc_entry_quote = float(leg.entry_quote) * ratio
            alloc_margin = float(leg.margin) * ratio
            alloc_initial_risk = float(leg.initial_risk) * ratio
            alloc_weight = float(leg.weight) * ratio
            exit_fee_alloc = (float(fill.fee) * (alloc / fill_qty)
                              if fill_qty > 0 else 0.0)
            if futures:
                gross = (fill.price - float(leg.entry_price)) * alloc * direction
                pnl = gross - alloc_entry_fee - exit_fee_alloc
                self.state.cash += alloc_margin + gross - exit_fee_alloc
            else:
                proceeds = alloc * fill.price
                pnl = (proceeds - exit_fee_alloc
                       - alloc_entry_quote - alloc_entry_fee)
                self.state.cash += proceeds - exit_fee_alloc
            total_entry_fee += alloc_entry_fee
            total_entry_quote += alloc_entry_quote
            total_margin += alloc_margin
            total_initial_risk += alloc_initial_risk
            total_pnl += pnl
            total_entry_cost += float(leg.entry_price) * alloc
            total_alloc += alloc
            touched_legs.append(leg)
            leg.qty = round(leg_qty_before - alloc, 12)
            leg.entry_fee = max(0.0, float(leg.entry_fee) - alloc_entry_fee)
            leg.entry_quote = max(0.0, float(leg.entry_quote) - alloc_entry_quote)
            leg.margin = max(0.0, float(leg.margin) - alloc_margin)
            leg.initial_risk = max(0.0, float(leg.initial_risk) - alloc_initial_risk)
            leg.weight = max(0.0, float(leg.weight) - alloc_weight)
        if total_alloc <= 1e-12:
            return False
        pos.legs = [leg for leg in pos.legs if float(leg.qty) > 1e-12]
        remaining_qty = max(0.0, float(pos.qty) - total_alloc)
        if remaining_qty <= 1e-12 or not pos.legs:
            remaining_qty = 0.0
            full = True
            pos.qty = 0.0
            pos.risk_weight = 0.0
            self.state.positions.pop(symbol, None)
        else:
            full = False
            pos.qty = round(remaining_qty, 12)
            pos.entry_price = (
                sum(float(leg.entry_price) * float(leg.qty) for leg in pos.legs)
                / pos.qty)
            pos.entry_fee = sum(float(leg.entry_fee) for leg in pos.legs)
            pos.entry_quote = sum(float(leg.entry_quote) for leg in pos.legs)
            pos.margin = sum(float(leg.margin) for leg in pos.legs)
            pos.risk_weight = sum(float(leg.weight) for leg in pos.legs)
            if stage_key and stage_key not in (pos.scale_out_done or []):
                pos.scale_out_done.append(stage_key)
        trade_entry_price = (total_entry_cost / total_alloc
                             if total_alloc > 0 else float(pos.entry_price))
        capital = total_margin if futures else (total_entry_quote + total_entry_fee)
        pnl_pct = total_pnl / capital * 100.0 if capital else 0.0
        # 单 leg 作废/减仓时，成交记录应带上这条 leg 自己的信号信息；
        # 多 leg 合并减仓则回退到聚合仓位的元数据。
        if len(touched_legs) == 1:
            meta_leg = touched_legs[0]
            trade_entry_ts = int(meta_leg.entry_ts)
            trade_kind = str(meta_leg.kind or pos.kind)
            trade_signal_id = int(meta_leg.signal_id or pos.signal_id)
            trade_origin = str(meta_leg.origin or
                               (pos.meta or {}).get("origin") or "signal")
            trigger_kind = str(meta_leg.kind or trade_kind)
        else:
            trade_entry_ts = int(pos.entry_ts)
            trade_kind = str(pos.kind)
            trade_signal_id = int(pos.signal_id)
            trade_origin = str((pos.meta or {}).get("origin") or "signal")
            trigger_kind = str(trade_kind)
        trigger_label = label_for_kind(trigger_kind)
        exit_kind = str(exit_trigger_kind or "")
        exit_label = label_for_kind(exit_kind) if exit_kind else ""
        touched_leg_ids = ",".join(str(leg.leg_id) for leg in touched_legs)

        trade = Trade(
            symbol=symbol, qty=total_alloc, entry_price=trade_entry_price,
            exit_price=fill.price, entry_ts=trade_entry_ts, exit_ts=now,
            pnl=round(total_pnl, 10), pnl_pct=round(pnl_pct, 6),
            fee=round(total_entry_fee + fill.fee, 10),
            reason=reason, interval=pos.interval, kind=trade_kind,
            entry_signal_id=trade_signal_id, exit_signal_id=exit_signal_id,
            hold_seconds=max(0, now - trade_entry_ts),
            r_multiple=(round(total_pnl / total_initial_risk, 6)
                        if total_initial_risk > 0 else 0.0),
            mode=self.cfg.mode,
            entry_order_id=str((pos.meta or {}).get("client_id") or ""),
            exit_order_id=fill.order_id, stop=pos.stop, take_profit=pos.take_profit,
            origin=trade_origin,
            signal_bar_ts=int((pos.meta or {}).get("signal_bar_ts") or 0),
            signal_price=float((pos.meta or {}).get("signal_price") or 0.0),
            entry_fx_ts=int((pos.meta or {}).get("entry_fx_ts") or 0),
            entry_fx_price=float((pos.meta or {}).get("entry_fx_price") or 0.0),
            entry_fx_type=str((pos.meta or {}).get("entry_fx_type") or ""),
            side=pos.side, leverage=pos.leverage,
            margin=round(total_margin if futures else 0.0, 10),
            episode_id=pos.episode_id, partial=bool(not full),
            remaining_qty=round(remaining_qty, 12),
            initial_risk=round(total_initial_risk, 10),
            leg_id=touched_leg_ids,
            position_weight_after=round(float(pos.risk_weight), 6),
            trigger_kind=trigger_kind,
            trigger_label=trigger_label,
            exit_trigger_kind=exit_kind,
            exit_trigger_label=exit_label,
        )
        self.state.trades.append(trade)
        self.state.realized_pnl_today += total_pnl
        if full:
            self.state.cooldowns[symbol] = now + int(self.cfg.signals.cooldown_seconds)
        if full:
            self._log.info("平仓 %s %s qty=%g @ %.6g pnl=%.4f (%.2f%%, %.2fR)",
                           symbol, reason, total_alloc, fill.price, total_pnl,
                           trade.pnl_pct, trade.r_multiple)
        else:
            self._log.info(
                "减仓 %s %s qty=%g @ %.6g 剩余=%g pnl=%.4f (%.2f%%, %.2fR) 权重=%.2f",
                symbol, reason, total_alloc, fill.price, remaining_qty,
                total_pnl, trade.pnl_pct, trade.r_multiple,
                float(pos.risk_weight))
        self._event("close", trade=trade.to_dict(),
                    partial=bool(not full), remaining_qty=round(remaining_qty, 12),
                    equity=round(self._equity(self._prices), 4))
        self.notifier.trade_close(trade, self._equity(self._prices), self.cfg.mode)
        self.save_state()
        # K 线快照：只入队，不阻塞平仓/止损/新信号（由后台 worker 生成）
        self._enqueue_snapshot(trade, reason="close")
        return True

    def _handle_order_error(self, action: str, symbol: str, exc: Exception) -> None:
        retryable = bool(getattr(exc, "retryable", True))
        code = str(getattr(exc, "code", "") or "")
        unknown = code == "order_status_unknown" or "unknown" in str(exc).lower()
        # 只有「结果未知」或「所有后续订单都会失败」的错误才停机；
        # 余额不足/低于最小额/参数被拒这类明确拒单只记录，不应拖垮整个引擎。
        fatal_codes = {"order_status_unknown", "auth_failed", "signature_invalid",
                       "ip_banned", "missing_credentials", "live_ack_missing",
                       "live_disabled", "unsupported_mode"}
        fatal = unknown or code in fatal_codes
        self._log.error("%s失败 %s: %s (code=%s retryable=%s)", action, symbol, exc,
                        code or "-", retryable)
        self._event("order_error", action=action, symbol=symbol,
                    error=str(exc), code=code, retryable=retryable, unknown=unknown)
        if fatal:
            if not self.state.halted:
                self.state.halted = True
                self.state.halt_reason = f"order_{action}_unknown"
                self.save_state()
                self.notifier.alert(
                    "⚠️ 下单结果未知，引擎已暂停",
                    f"{action} {symbol}：{exc}\n请到交易所核对订单/持仓后，"
                    "用 `python3 run.py unhalt` 恢复；未核对前不会自动重试。",
                    high=True)
                self._halt_notified = True
        else:
            self.notifier.error_throttled(
                f"⚠️ {action}失败 {symbol}", f"{type(exc).__name__}: {exc}", min_gap=600)

    # ================================================================ 快照队列
    @staticmethod
    def _trade_key(trade: Any) -> str:
        # 同一秒内可能发生多笔部分减仓；只用 symbol|entry_ts|exit_ts 会撞 key。
        return (f"{getattr(trade, 'symbol', '')}"
                f"|{int(getattr(trade, 'entry_ts', 0) or 0)}"
                f"|{int(getattr(trade, 'exit_ts', 0) or 0)}"
                f"|{getattr(trade, 'reason', '')}"
                f"|{getattr(trade, 'qty', '')}"
                f"|{getattr(trade, 'leg_id', '')}")

    def _enqueue_snapshot(self, trade: Any, reason: str = "close") -> bool:
        if self._snapshot_worker is None:
            return False
        key = self._trade_key(trade)
        if key in self._snapshot_pending:
            return False
        if self._snapshot_attempts.get(key, 0) >= 5:
            return False
        now = time.time()
        if now < self._snapshot_retry_at.get(key, 0):
            return False
        self._snapshot_pending.add(key)
        self._snapshot_attempts[key] = self._snapshot_attempts.get(key, 0) + 1
        payload = trade.to_dict() if hasattr(trade, "to_dict") else dict(trade)
        self._snapshot_worker.submit(key, payload)
        self._log.info("K线快照入队: %s（%s，第 %d 次）",
                       getattr(trade, "symbol", ""), reason,
                       self._snapshot_attempts[key])
        return True

    def _drain_snapshot_results(self, now: int) -> None:
        if self._snapshot_worker is None:
            return
        results = self._snapshot_worker.drain()
        if not results:
            return
        changed = False
        for key, path, complete, error in results:
            self._snapshot_pending.discard(key)
            trade = next((t for t in self.state.trades
                          if self._trade_key(t) == key), None)
            if trade is None:
                continue
            if path:
                trade.chart_path = path
                trade.snapshot_complete = bool(complete)
                changed = True
                self._log.info("K线快照完成: %s %s", trade.symbol,
                               "完整" if complete else "待补全")
                self._event("snapshot_done", symbol=trade.symbol, key=key,
                            chart_path=path, complete=bool(complete))
            else:
                self._snapshot_retry_at[key] = now + 60
                self._log.warning("K线快照失败（稍后重试）: %s %s", key, error)
                self._event("snapshot_failed", key=key, error=error,
                            attempt=self._snapshot_attempts.get(key, 0))
        if changed:
            self.save_state()

    def _finalize_snapshots(self, now: int) -> None:
        """补全/重试快照：只入队，不阻塞主循环。"""
        if self._snapshot_worker is None:
            return
        if now - self._last_finalize < 300:
            return
        self._last_finalize = now
        for trade in self.state.trades:
            if getattr(trade, "snapshot_complete", False):
                continue
            interval = str(getattr(trade, "interval", "") or "")
            exit_ts = int(getattr(trade, "exit_ts", 0) or 0)
            if not interval or exit_ts <= 0:
                continue
            sec = interval_seconds(interval)
            # 没生成过图：离场后即可补；已有图但上下文不完整：等后 90 根到期
            if not getattr(trade, "chart_path", ""):
                due = exit_ts + sec
            else:
                due = exit_ts + sec * int(self.cfg.snapshots.post_bars) + sec
            if now < due:
                continue
            self._enqueue_snapshot(trade, reason="finalize")

    # ================================================================ 状态输出
    def _stats(self) -> dict[str, Any]:
        trades = self.state.trades
        n = len(trades)
        wins = [t for t in trades if t.pnl > 0]
        losses = [t for t in trades if t.pnl < 0]
        gross_win = sum(t.pnl for t in wins)
        gross_loss = -sum(t.pnl for t in losses)
        total_pnl = sum(t.pnl for t in trades)
        # episode：从首次开仓到全部平仓；分批成交合并成一笔，作为胜率主口径。
        episodes: dict[str, dict[str, float]] = {}
        for t in trades:
            key = (str(getattr(t, "episode_id", "") or "")
                   or f"{t.symbol}|{int(t.entry_ts)}|{int(t.exit_ts)}")
            e = episodes.setdefault(key, {"pnl": 0.0, "risk": 0.0,
                                          "r": 0.0, "n": 0.0})
            e["pnl"] += float(t.pnl)
            e["risk"] += float(getattr(t, "initial_risk", 0.0) or 0.0)
            e["r"] += float(t.r_multiple)
            e["n"] += 1.0
        ep_vals = list(episodes.values())
        ep_n = len(ep_vals)
        ep_wins = [e for e in ep_vals if e["pnl"] > 0]
        ep_losses = [e for e in ep_vals if e["pnl"] < 0]
        ep_gross_win = sum(e["pnl"] for e in ep_wins)
        ep_gross_loss = -sum(e["pnl"] for e in ep_losses)
        ep_rs = [(e["pnl"] / e["risk"]) if e["risk"] > 0 else e["r"]
                 for e in ep_vals]
        return {
            "trades": n,
            "wins": len(wins),
            "losses": len(losses),
            "win_rate": round(len(wins) / n * 100.0, 2) if n else 0.0,
            "profit_factor": round(gross_win / gross_loss, 3) if gross_loss > 0
            else (999.0 if gross_win > 0 else 0.0),
            "total_pnl": round(total_pnl, 4),
            "avg_r": round(sum(t.r_multiple for t in trades) / n, 3) if n else 0.0,
            "episodes": ep_n,
            "episode_wins": len(ep_wins),
            "episode_losses": len(ep_losses),
            "episode_win_rate": round(len(ep_wins) / ep_n * 100.0, 2) if ep_n else 0.0,
            "episode_profit_factor": (round(ep_gross_win / ep_gross_loss, 3)
                                      if ep_gross_loss > 0
                                      else (999.0 if ep_gross_win > 0 else 0.0)),
            "episode_avg_r": round(sum(ep_rs) / ep_n, 3) if ep_n else 0.0,
            "episode_sum_r": round(sum(ep_rs), 3),
            # 主口径：分批成交合并成 episode；保留 trades/win_rate 作执行明细。
            "win_rate_main": (round(len(ep_wins) / ep_n * 100.0, 2)
                              if ep_n else 0.0),
            "profit_factor_main": (round(ep_gross_win / ep_gross_loss, 3)
                                   if ep_gross_loss > 0
                                   else (999.0 if ep_gross_win > 0 else 0.0)),
            "avg_r_main": round(sum(ep_rs) / ep_n, 3) if ep_n else 0.0,
            "main_basis": "episode",
        }

    def _write_status(self, now: int, equity: float) -> dict[str, Any]:
        positions = []
        for sym, pos in self.state.positions.items():
            price = float(self._prices.get(sym) or pos.entry_price)
            direction = 1.0 if pos.side != "short" else -1.0
            positions.append({
                "symbol": sym, "interval": pos.interval, "kind": pos.kind,
                "side": pos.side, "leverage": pos.leverage, "margin": pos.margin,
                "qty": pos.qty, "entry_price": pos.entry_price, "price": price,
                "stop": pos.stop, "take_profit": pos.take_profit,
                # 开仓手续费在 _try_open 时已经从 cash 扣掉，equity 也是 gross，
                # 这里再减一次 entry_fee 会让「浮盈」比真实权益影响更悲观（小数，但会误导复盘）
                "unrealized": round(pos.gross_unrealized(price), 4),
                "unrealized_pct": round((price / pos.entry_price - 1) * direction * 100.0, 3),
                "hold_seconds": max(0, now - pos.entry_ts),
                # 图表要画「进场K线 / 成本线 / 止损止盈线」，因此把时间也暴露出去
                "entry_ts": pos.entry_ts,
                "entry_quote": pos.entry_quote,
                "origin": str(pos.meta.get("origin") or "signal"),
                "max_hold_seconds": pos.max_hold_seconds,
                "risk_weight": round(float(pos.risk_weight or 0.0), 4),
                "add_count": int(pos.add_count or 0),
                "scale_out_done": list(pos.scale_out_done or []),
                "episode_id": pos.episode_id,
                "anchor_entry": round(float(pos.anchor_entry or pos.entry_price), 10),
                "legs_count": len(pos.legs or []),
            })
        ret_pct = (equity / self.state.initial_cash - 1) * 100.0 if self.state.initial_cash else 0.0
        trade_rows = []
        for t in self.state.trades:
            tk = str(getattr(t, "trigger_kind", "") or getattr(t, "kind", "") or "")
            etk = str(getattr(t, "exit_trigger_kind", "") or "")
            trade_rows.append({
                "symbol": t.symbol, "interval": t.interval, "side": t.side,
                "kind": t.kind, "trigger_kind": tk,
                "trigger_label": str(getattr(t, "trigger_label", "") or label_for_kind(tk)),
                "exit_trigger_kind": etk,
                "exit_trigger_label": str(getattr(t, "exit_trigger_label", "") or
                                          (label_for_kind(etk) if etk else "")),
                "entry_ts": t.entry_ts, "exit_ts": t.exit_ts,
                "entry_price": t.entry_price, "exit_price": t.exit_price,
                "qty": t.qty, "margin": t.margin, "leverage": t.leverage,
                "pnl": t.pnl, "pnl_pct": t.pnl_pct, "fee": t.fee,
                "r_multiple": t.r_multiple, "reason": t.reason,
                "chart_path": t.chart_path, "origin": t.origin,
                "episode_id": getattr(t, "episode_id", ""),
                "partial": bool(getattr(t, "partial", False)),
            })
        status = {
            "ok": True,
            "mode": self.cfg.mode,
            "market_type": self.cfg.market_type,
            "leverage": self.cfg.futures.leverage if self.cfg.market_type == "futures" else 1,
            "ts": now,
            "dt": fmt_cst(now, "%Y-%m-%d %H:%M:%S"),
            "equity": round(equity, 4),
            "cash": round(self.state.cash, 4),
            "initial_cash": self.state.initial_cash,
            "return_pct": round(ret_pct, 4),
            "realized_pnl_today": round(self.state.realized_pnl_today, 4),
            "day": self.state.day,
            "day_start_equity": round(self.state.day_start_equity, 4),
            "positions": positions,
            "entries_today": self.state.entries_today,
            "halted": self.state.halted,
            "halt_reason": self.state.halt_reason,
            "kill_switch": bool(getattr(self, "_kill_active", False)),
            "stats": self._stats(),
            "recent_trades": trade_rows[-50:],
            "universe": self._universe,
            "universe_status": {
                "ok": self._universe_ok,
                "last_error": self._universe_error,
                "cached": len(self._universe),
            },
            "segpoints": {
                "enabled": self._segpoints is not None,
                "last_ok": (self._segpoints.last_ok
                            if self._segpoints is not None else 0),
                "last_error": (self._segpoints.last_error
                               if self._segpoints is not None else ""),
                "seen": len(self.state.seen_seg_keys),
            },
            "tentative": {
                "enabled": self._tentative is not None,
                "pending": (len(getattr(self._tentative, "pending", {}) or {})
                            if self._tentative else 0),
            },
            "health": {
                "loop_seconds": self.cfg.loop_seconds,
                "last_cycle_age": (round(time.time() - self._last_cycle, 1)
                                   if self._last_cycle else None),
                "last_loop_elapsed": round(self._last_loop_elapsed, 2),
                "signal_cache_age": (round(time.time() - self._signal_cache_at, 1)
                                     if self._signal_cache_at else None),
                "snapshot_pending": len(self._snapshot_pending),
                "snapshot_attempts": len(self._snapshot_attempts),
                "structure_cache": len(self._structure_cache),
                "price_failures": len(self._price_fail_until),
            },
            "signal_source": {
                "ok": self._signal_ok,
                "last_ok": self._signal_last_ok,
                "last_error": self._signal_last_error,
                "fail_streak": self._signal_fail_streak,
                "api": self.cfg.chanlun.api,
                "mode": self._signal_mode,
                "preferred": self._signal_source_pref,
                "db": str(self._signal_reader.path) if self._signal_reader else "",
                "db_error": self._signal_db_error,
            },
            "limits": {
                "risk_per_trade_pct": self.cfg.risk.risk_per_trade_pct,
                "take_profit_rr": self.cfg.risk.take_profit_rr,
                "trailing": self.cfg.risk.trailing,
                "be_buffer_bps": self.cfg.risk.be_buffer_bps,
                "max_total_risk_pct": self.cfg.risk.max_total_risk_pct,
                "max_position_weight": self.cfg.risk.max_position_weight,
                "max_adds": self.cfg.risk.max_adds,
                "add_scale": self.cfg.risk.add_scale,
                "add_min_r": self.cfg.risk.add_min_r,
                "add_max_r": self.cfg.risk.add_max_r,
                "add_min_interval_seconds": self.cfg.risk.add_min_interval_seconds,
                "opposite_reduce_max_pct": self.cfg.risk.opposite_reduce_max_pct,
                "allow_flip": self.cfg.risk.allow_flip,
                "kind_weights": dict(self.cfg.risk.kind_weights),
                "default_kind_weight": self.cfg.risk.default_kind_weight,
                "scale_out": [dict(x) for x in self.cfg.risk.scale_out],
                "max_positions": self.cfg.risk.max_positions,
                "max_gross_exposure_pct": self.cfg.risk.max_gross_exposure_pct,
                "daily_loss_limit_pct": self.cfg.risk.daily_loss_limit_pct,
                "market_type": self.cfg.market_type,
                "leverage": self.cfg.futures.leverage if self.cfg.market_type == "futures" else 1,
                "gross_margin_pct": round(
                    gross_margin(self.state.positions) / equity * 100.0, 2) if equity else 0.0,
            },
        }
        self._atomic_json(self.status_path, status)
        return status

    # ================================================================ 运维
    def unhalt(self) -> None:
        self.state.halted = False
        self.state.halt_reason = ""
        self._halt_notified = False
        self.save_state()
        self.notifier.send("✅ 引擎已恢复", f"模式: {self.cfg.mode}", high=False)
