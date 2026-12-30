#!/usr/bin/env python3
"""chanlun-quant 命令行入口。

常用：
    python3 run.py status                # 看账户/持仓/健康
    python3 run.py paper                 # 模拟盘常驻（默认，不碰真钱）
    python3 run.py paper --once          # 只跑一轮（调试）
    python3 run.py backtest              # 用缠论信号库做历史回测
    python3 run.py signals               # 看信号源最近信号
    python3 run.py doctor                # 环境自检
    python3 run.py kill / unkill         # 紧急停止 / 恢复
    python3 run.py unhalt                # 下单异常人工核对后恢复

真实模式（谨慎）：
    CQT_TESTNET_KEY=... CQT_TESTNET_SECRET=... python3 run.py testnet
    live 需 config.execution.live_enabled=true + state/LIVE_ACK 存在 + 环境变量密钥。
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

from cqt.config import ROOT, Config
from cqt.chanlun import ChanlunClient, ChanlunError, MonitorSignalReader
from cqt.market import Market, MarketError
from cqt.notify import Notifier
from cqt import oplog
from cqt.timeutil import fmt_cst, now_ts

LOG_FORMAT = "%(asctime)s %(levelname)-7s %(name)s | %(message)s"


def setup_logging(cfg: Config) -> None:
    level = getattr(logging, cfg.log_level, logging.INFO)
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    try:
        log_path = cfg.log_path()
        handlers.append(logging.FileHandler(log_path, encoding="utf-8"))
    except OSError:
        pass
    logging.basicConfig(level=level, format=LOG_FORMAT, handlers=handlers, force=True)
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def make_broker(cfg: Config):
    from cqt.broker import make_broker as _make
    return _make(cfg)


def print_status(status: dict) -> None:
    if not status:
        print("还没有状态文件，先跑 `python3 run.py paper --once`")
        return
    market = status.get('market_type') or 'spot'
    lev = status.get('leverage') or 1
    print(f"模式 {status.get('mode')} · {market}{' ' + str(lev) + 'x' if market == 'futures' else ''}"
          f" | 权益 {status.get('equity'):.2f} USDT "
          f"({status.get('return_pct'):+.2f}%) | 现金 {status.get('cash'):.2f}")
    print(f"今日已实现 {status.get('realized_pnl_today', 0):+.2f} | "
          f"累计交易 {status.get('stats', {}).get('trades', 0)} 笔 | "
          f"胜率 {status.get('stats', {}).get('win_rate', 0):.1f}% | "
          f"PF {status.get('stats', {}).get('profit_factor', 0)}")
    src = status.get("signal_source", {})
    print(f"信号源 {'OK' if src.get('ok') else '异常'} | 标的池 {','.join(status.get('universe') or []) or '-'}")
    tent = status.get("tentative") or {}
    if tent.get("enabled"):
        print(f"暂定确认层: 待确认 {tent.get('pending', 0)} 个")
    if status.get("halted"):
        print(f"⚠️ 已暂停：{status.get('halt_reason')}")
    if status.get("kill_switch"):
        print("⛔ kill 开关生效中")
    for p in status.get("positions", []):
        side = "多" if p.get("side", "long") != "short" else "空"
        print(f"  持仓 {side} {p['symbol']} {p['interval']} {p['qty']:g} @ {p['entry_price']:.6g} "
              f"现价 {p['price']:.6g} 浮盈 {p['unrealized']:+.2f} "
              f"({p['unrealized_pct']:+.2f}%) 止损 {p['stop']:.6g}")
    print(f"状态更新时间 {status.get('dt')}")
    print("交易记录: http://127.0.0.1:8779/trades/")


def cmd_status(cfg: Config) -> int:
    if not cfg.status_path.exists():
        print_status({})
        return 0
    print_status(json.loads(cfg.status_path.read_text(encoding="utf-8")))
    return 0


def cmd_adjust(cfg: Config, symbol: str, stop: float | None,
               take_profit: float | None) -> int:
    """人工调整某笔持仓的止损/止盈：写命令文件，引擎下一轮生效。"""
    if stop is None and take_profit is None:
        print("至少要给 --stop 或 --take-profit")
        return 2
    state = json.loads(cfg.state_path.read_text(encoding="utf-8")) if cfg.state_path.exists() else {}
    have = {str(k).upper() for k in (state.get("positions") or {})}
    sym = symbol.upper()
    ctx = _cli_op_context(cfg, sym)
    ts = time.time()
    op_id = oplog.make_op_id(ts)
    req_payload = {"symbol": sym, "stop": stop, "take_profit": take_profit}
    if sym not in have:
        _cli_record_request(cfg, op_id, ts, "cli_adjust", "adjust", sym,
                            req_payload, False, "no_position", ctx)
        print(f"没有 {sym} 的持仓（当前：{', '.join(sorted(have)) or '空仓'}）")
        return 2
    cmd = cfg.state_path.parent / "adjust.json"
    meta = {"op_id": op_id, "requested_ts": ts, "source": "cli_adjust",
            "context": ctx}
    payload: dict = {"symbol": sym, "_op": meta}
    if stop is not None:
        payload["stop"] = stop
    if take_profit is not None:
        payload["take_profit"] = take_profit
    try:
        tmp = cmd.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, cmd)
        _cli_record_request(cfg, op_id, ts, "cli_adjust", "adjust", sym,
                            req_payload, True, "", ctx)
    except OSError as exc:
        _cli_record_request(cfg, op_id, ts, "cli_adjust", "adjust", sym,
                            req_payload, False, f"write_command_failed: {exc}", ctx)
        print(f"提交调整失败：{exc}")
        return 2
    print(f"已提交调整：{sym} 止损={stop} 止盈={take_profit}；"
          f"引擎下一轮执行，结果看 state/paper.log")
    return 0


def _cli_op_context(cfg: Config, sym: str) -> dict:
    """CLI 请求时刻的持仓/账户快照（只读状态文件，不发网络请求）。"""
    status: dict = {}
    age = None
    try:
        status = json.loads(cfg.status_path.read_text(encoding="utf-8"))
        age = round(max(0.0, time.time() - cfg.status_path.stat().st_mtime), 1)
    except (OSError, json.JSONDecodeError):
        status = {}
    pos = None
    for p in status.get("positions") or []:
        if isinstance(p, dict) and str(p.get("symbol") or "").upper() == sym:
            pos = p
            break
    if pos is None:
        try:
            state = json.loads(cfg.state_path.read_text(encoding="utf-8"))
            raw = (state.get("positions") or {}).get(sym)
            if isinstance(raw, dict):
                pos = oplog.position_snapshot(raw)
        except (OSError, json.JSONDecodeError):
            pass
    ctx = {
        "price": pos.get("price") if isinstance(pos, dict) else None,
        "equity": status.get("equity"),
        "cash": status.get("cash"),
        "status_age_s": age,
        "position": pos or {},
    }
    return ctx


def _cli_record_request(cfg: Config, op_id: str, ts: float, source: str,
                        action: str, sym: str, payload: dict, accepted: bool,
                        error: str, ctx: dict) -> None:
    try:
        rec = oplog.request_record(
            op_id=op_id, ts=ts, source=source, action=action, symbol=sym,
            payload=payload, accepted=accepted, error=error, context=ctx)
        oplog.append_jsonl(oplog.ops_dir_for(cfg.root) / "requests.jsonl", rec)
    except Exception as exc:  # noqa: BLE001 - 留痕失败不阻断命令提交
        print(f"⚠️ 写操作请求记录失败：{exc}")


def _write_manual_cmd(cfg: Config, source: str, action: str, sym: str,
                      payload: dict, detail: dict, ctx: dict) -> int:
    """写 state/manual.json 并记请求留痕；引擎下一轮消费。"""
    cmd = cfg.state_path.parent / "manual.json"
    ts = time.time()
    op_id = oplog.make_op_id(ts)
    meta = {"op_id": op_id, "requested_ts": ts, "source": source,
            "context": ctx}
    full = {"symbol": sym, "action": action}
    full.update(payload)
    full["_ops"] = {sym: meta}
    try:
        tmp = cmd.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(full, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, cmd)
    except OSError as exc:
        _cli_record_request(cfg, op_id, ts, source, action, sym,
                            detail, False, f"write_command_failed: {exc}", ctx)
        print(f"提交失败：{exc}")
        return 2
    _cli_record_request(cfg, op_id, ts, source, action, sym,
                        detail, True, "", ctx)
    print(f"已提交人工{action}：{sym} {detail}；引擎下一轮执行，"
          f"结果看 state/paper.log")
    return 0


def cmd_add(cfg: Config, symbol: str, quote: float | None,
            qty: float | None, stop: float | None) -> int:
    """人工加仓：写命令文件，引擎下一轮执行（受最大加仓次数/权重/止损收紧约束）。"""
    if (quote is None) == (qty is None):
        print("请选择一种加仓数量：--quote 或 --qty")
        return 2
    if (quote is not None and quote <= 0) or (qty is not None and qty <= 0):
        print("数量必须 > 0")
        return 2
    state = json.loads(cfg.state_path.read_text(encoding="utf-8")) if cfg.state_path.exists() else {}
    sym = symbol.upper()
    have = {str(k).upper() for k in (state.get("positions") or {})}
    ctx = _cli_op_context(cfg, sym)
    payload: dict = {"quote" if quote is not None else "qty":
                     quote if quote is not None else qty}
    if stop is not None:
        if stop <= 0:
            print("止损价必须 > 0")
            return 2
        payload["stop"] = stop
    detail = {"symbol": sym, **payload}
    if sym not in have:
        _cli_record_request(cfg, oplog.make_op_id(time.time()), time.time(),
                            "cli_add", "add", sym, detail, False,
                            "no_position", ctx)
        print(f"没有 {sym} 的持仓（当前：{', '.join(sorted(have)) or '空仓'}）")
        return 2
    return _write_manual_cmd(cfg, "cli_add", "add", sym, payload, detail, ctx)


def cmd_reduce(cfg: Config, symbol: str, pct: float | None,
               qty: float | None) -> int:
    """人工部分减仓：写命令文件，引擎下一轮执行。"""
    if (pct is None) == (qty is None):
        print("请选择一种减仓数量：--pct 或 --qty")
        return 2
    if (pct is not None and not (0 < pct < 1)) or (qty is not None and qty <= 0):
        print("--pct 须在 (0, 1)，--qty 须 > 0；全平请用 close")
        return 2
    state = json.loads(cfg.state_path.read_text(encoding="utf-8")) if cfg.state_path.exists() else {}
    sym = symbol.upper()
    have = {str(k).upper() for k in (state.get("positions") or {})}
    ctx = _cli_op_context(cfg, sym)
    payload: dict = {"pct" if pct is not None else "qty":
                     pct if pct is not None else qty}
    detail = {"symbol": sym, **payload}
    if sym not in have:
        _cli_record_request(cfg, oplog.make_op_id(time.time()), time.time(),
                            "cli_reduce", "reduce", sym, detail, False,
                            "no_position", ctx)
        print(f"没有 {sym} 的持仓（当前：{', '.join(sorted(have)) or '空仓'}）")
        return 2
    return _write_manual_cmd(cfg, "cli_reduce", "reduce", sym, payload, detail, ctx)


def cmd_close(cfg: Config, symbols: list[str], reason: str) -> int:
    """人工平仓：写命令文件，引擎下一轮（≤20 秒）市价平掉。"""
    state = json.loads(cfg.state_path.read_text(encoding="utf-8")) if cfg.state_path.exists() else {}
    have = {str(k).upper() for k in (state.get("positions") or {})}
    if not have:
        print("当前空仓，无需平仓")
        return 0
    wanted = [s.upper() for s in symbols] or sorted(have)
    missing = [s for s in wanted if s not in have]
    ts = time.time()
    for sym in wanted:
        ctx = _cli_op_context(cfg, sym)
        if sym not in have:
            _cli_record_request(cfg, oplog.make_op_id(ts), ts, "cli_close",
                                "close", sym, {"symbol": sym, "reason": reason},
                                False, "no_position", ctx)
    if missing:
        print(f"⚠️ 这些品种没有持仓，将跳过：{','.join(missing)}")
    targets = [s for s in wanted if s in have]
    if not targets:
        print("没有可平仓的品种")
        return 2
    cmd = cfg.state_path.parent / "manual.json"
    ops_meta: dict[str, dict] = {}
    for sym in targets:
        ctx = _cli_op_context(cfg, sym)
        op_id = oplog.make_op_id(ts)
        ops_meta[sym] = {"op_id": op_id, "requested_ts": ts,
                         "source": "cli_close", "context": ctx}
    try:
        tmp = cmd.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({"symbols": targets, "reason": reason,
                                   "_ops": ops_meta}, ensure_ascii=False),
                       encoding="utf-8")
        os.replace(tmp, cmd)
        for sym in targets:
            _cli_record_request(cfg, ops_meta[sym]["op_id"], ts, "cli_close",
                                "close", sym, {"symbol": sym, "reason": reason},
                                True, "", ops_meta[sym]["context"])
    except OSError as exc:
        for sym in targets:
            _cli_record_request(cfg, ops_meta[sym]["op_id"], ts, "cli_close",
                                "close", sym, {"symbol": sym, "reason": reason},
                                False, f"write_command_failed: {exc}",
                                ops_meta[sym]["context"])
        print(f"提交平仓失败：{exc}")
        return 2
    print(f"已提交人工平仓：{','.join(targets)}（原因 {reason}）；"
          f"引擎下一轮执行，进度看 state/paper.log")
    return 0


def cmd_signals(cfg: Config, limit: int) -> int:
    client = ChanlunClient(cfg.chanlun.api, "all", cfg.chanlun.request_timeout)
    try:
        sigs = client.signals(limit=limit, pushed="all")
        overview = client.overview()
    except ChanlunError as exc:
        print(f"❌ 缠论监测服务不可用: {exc}")
        return 2
    print(f"服务时间 {overview.get('now')} | 进程 {overview.get('process', {}).get('monitor', {})}")
    for s in sigs:
        print(f"#{s.id:<5} {fmt_cst(s.created_ts, '%m-%d %H:%M')} {s.symbol:<12} "
              f"{s.interval:<4} {s.kind:<14} {s.side:<4} {s.price:<12.6g} {s.label}")
    return 0


def cmd_doctor(cfg: Config) -> int:
    ok = True
    chartapi_ok = False
    db_path = (cfg.chanlun.signals_db or cfg.backtest.signals_db)
    print("== 信号源 ==")
    print(f"  模式 {cfg.chanlun.signal_source} | 信号库 {db_path}")
    db_ok = False
    if cfg.chanlun.signal_source in ("auto", "db"):
        try:
            latest = MonitorSignalReader(db_path, cfg.chanlun.pushed).latest_id()
            db_ok = True
            print(f"  ✅ 直读信号库可用（最新 id={latest}，只读、不经 chartapi）")
        except ChanlunError as exc:
            print(f"  ⚠️ 直读信号库不可用: {exc}")
            if cfg.chanlun.signal_source == "db":
                ok = False
    print("== 缠论监测服务 ==")
    client = ChanlunClient(cfg.chanlun.api, cfg.chanlun.pushed, cfg.chanlun.request_timeout)
    try:
        ov = client.overview()
        chartapi_ok = True
        kpi = ov.get("kpi", {})
        print(f"  ✅ {cfg.chanlun.api} 监控 {kpi.get('targets')} 组 | "
              f"24h 信号 {kpi.get('signals_24h')} 条 | 推送 {kpi.get('pushed_24h')} 条")
        targets = ov.get("targets") or []
        print("  targets: " + ", ".join(f"{t.get('symbol')}@{t.get('interval')}" for t in targets))
        try:
            st = client.settings()
            toggles = {t.get("key"): bool(t.get("value"))
                       for t in st.get("toggles") or []}
            buy_keys = ("buy1_alert", "buy2_alert", "buy3_alert")
            sell_keys = ("sell1_alert", "sell2_alert", "sell3_alert")
            seg_on = bool(toggles.get("seg_bp_alert"))
            buy_on = [k for k in buy_keys if toggles.get(k)]
            sell_on = [k for k in sell_keys if toggles.get(k)]
            print(f"  买点通道: {'、'.join(buy_on) or '全关'}"
                  f" | 卖点通道: {'、'.join(sell_on) or '全关'}"
                  f" | 段买卖点: {'开' if seg_on else '关'}")
            if not buy_on and not seg_on:
                ok = False
                print("  ❌ 所有买点通道都关闭了：自动交易收不到任何开仓信号！")
                print("     打开方式：监控面板→预警，或向 /api/m/settings POST 打开 buy1/2/3_alert")
        except ChanlunError as exc:
            print(f"  ⚠️ 无法读取预警通道开关: {exc}")
    except ChanlunError as exc:
        print(f"  ❌ {exc}")
        if cfg.chanlun.signal_source == "http" or not db_ok:
            ok = False
        else:
            print("  ⚠️ chartapi 不可用：信号仍可由信号库直读；"
                  "标的池/结构树将降级（新开仓需已有缓存，暂定确认会被跳过）")
    print("== Binance 公开行情 ==")
    market = Market(db_path=cfg.root / "data" / "qt.db")
    try:
        price = market.ticker("BTCUSDT")
        infos = market.exchange_info()
        print(f"  ✅ BTCUSDT {price:.2f} | 现货标的 {len(infos.get('symbols') or [])} 个 | "
              f"本地缓存 {market.cache_count()} 根")
    except MarketError as exc:
        ok = False
        print(f"  ❌ {exc}")
    print("== 通知桥（dsh-go） ==")
    queue = Path(cfg.notify.queue_dir)
    print(f"  {'✅' if queue.exists() else '⚠️'} 队列 {queue} "
          f"（{'存在' if queue.exists() else '不存在，通知会只写日志'}）")
    print("== 状态 ==")
    print(f"  {'✅' if cfg.state_path.exists() else '⚠️'} {cfg.state_path}")
    print("== 结论 ==")
    if ok:
        degraded = (db_ok and not chartapi_ok
                    and cfg.chanlun.signal_source in ("auto", "db"))
        print("  ✅ 可以 paper 运行" + ("（chartapi 降级，信号直读库）" if degraded else ""))
    else:
        print("  ❌ 先修上面的问题")
    return 0 if ok else 2


def cmd_kill(cfg: Config) -> int:
    path = cfg.kill_switch_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"kill at {fmt_cst(now_ts())}\n", encoding="utf-8")
    print(f"⛔ 已创建 kill 开关：{path}\n运行中的引擎会在下一轮平仓并停止开新仓。")
    return 0


def cmd_unkill(cfg: Config) -> int:
    path = cfg.kill_switch_path
    if path.exists():
        path.unlink()
        print("✅ kill 开关已移除（引擎下一轮恢复开仓）")
    else:
        print("kill 开关本来就不存在")
    return 0


def cmd_unhalt(cfg: Config) -> int:
    if not cfg.state_path.exists():
        print("没有状态文件")
        return 1
    data = json.loads(cfg.state_path.read_text(encoding="utf-8"))
    data["halted"] = False
    data["halt_reason"] = ""
    tmp = cfg.state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, cfg.state_path)
    print("✅ 已清除 halt 状态；请确认已在交易所核对了订单/持仓后再恢复。")
    return 0


def cmd_run(cfg: Config, mode: str, once: bool) -> int:
    cfg.mode = mode
    cfg.validate()
    setup_logging(cfg)
    # 量化永远让位于缠论监控：降低进程优先级（含异步快照子进程继承）。
    if mode == "paper":
        try:
            os.nice(10)
        except OSError:
            pass
    broker = make_broker(cfg)
    from cqt.engine import Engine
    # broker 内部已有 Market；复用它，避免同一进程开两份缓存连接
    engine = Engine(cfg, broker, market=getattr(broker, "market", None))
    if once and mode == "paper":
        engine.load_or_init()
        status = engine.run_once()
        print_status(status)
        return 0
    engine.run_forever()
    return 0


def cmd_gallery(cfg: Config, port: int) -> int:
    """本地静态画廊：手机浏览器打开 http://127.0.0.1:<port>/trades/"""
    import functools
    import http.server

    directory = cfg.root / "reports"
    handler = functools.partial(http.server.SimpleHTTPRequestHandler,
                                directory=str(directory))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", int(port)), handler)
    print(f"画廊: http://127.0.0.1:{port}/trades/  (Ctrl-C 退出)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


def cmd_report(cfg: Config, config_path: str | None, out: str | None) -> int:
    """调用 scripts/paper_report.py，生成 2 周 paper 运行报告。"""
    import subprocess
    script = cfg.root / "scripts" / "paper_report.py"
    cmd = [sys.executable, str(script)]
    if config_path:
        cmd += ["--config", config_path]
    if out:
        cmd += ["--out", out]
    return subprocess.call(cmd)


def cmd_backtest(cfg: Config, params: argparse.Namespace) -> int:
    setup_logging(cfg)
    if cfg.market_type == "futures":
        print("❌ 当前回测引擎只支持现货多头，期货双向回测尚未实现")
        return 2
    from cqt.backtest import (BacktestParams, Backtester, load_default_signals,
                              render_report)
    market = Market(db_path=cfg.root / "data" / "qt.db")
    signals = load_default_signals(cfg)
    print(f"信号 {len(signals)} 条，来自 {cfg.backtest.signals_db}")
    if not signals:
        print("❌ 没有可用信号")
        return 2
    bt = Backtester(market, cfg)
    if params.sweep:
        results = bt.sweep(signals)
        for r in results[:5]:
            m = r.metrics
            print(f"  rr={r.params.rr:g} atr={r.params.atr_mult:g} protect={r.params.protect:<5} "
                  f"交易 {m.get('trades'):.0f} 胜率 {m.get('win_rate', 0):.1f}% "
                  f"收益 {m.get('total_return_pct', 0):+.2f}% 回撤 {m.get('max_drawdown_pct', 0):.2f}%")
        render_report(results, cfg.backtest.report_path,
                      notes="由 run.py backtest 生成")
    else:
        p = BacktestParams(
            rr=params.rr, atr_mult=params.atr, protect=params.protect,
            initial_cash=cfg.backtest.initial_cash, fee_rate=cfg.backtest.fee_rate,
            slippage_bps=cfg.backtest.slippage_bps)
        result = bt.run(signals, p)
        render_report([result], cfg.backtest.report_path, notes="单组参数")
        m = result.metrics
        print(f"交易 {m.get('trades'):.0f} 胜率 {m.get('win_rate', 0):.1f}% "
              f"收益 {m.get('total_return_pct', 0):+.2f}% 回撤 {m.get('max_drawdown_pct', 0):.2f}%")
    print(f"报告: {cfg.backtest.report_path}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="缠论信号 + Binance 量化自动交易")
    parser.add_argument("--config", default=os.environ.get("CQT_CONFIG"), help="config.json 路径")
    sub = parser.add_subparsers(dest="cmd", required=True)

    for name in ("paper", "testnet", "live"):
        p = sub.add_parser(name, help=f"以 {name} 模式运行")
        p.add_argument("--once", action="store_true", help="只跑一轮（paper）")
    sub.add_parser("status")
    p_sig = sub.add_parser("signals")
    p_sig.add_argument("--limit", type=int, default=12)
    sub.add_parser("doctor")
    sub.add_parser("kill")
    sub.add_parser("unkill")
    sub.add_parser("unhalt")
    p_close = sub.add_parser("close", help="人工平仓（写命令文件，引擎下一轮执行）")
    p_close.add_argument("symbols", nargs="*", help="品种，如 NEARUSDT；省略=全部")
    p_close.add_argument("--reason", default="manual", help="记入台账的原因")
    p_add = sub.add_parser("add", help="人工加仓（写命令文件，引擎下一轮执行）")
    p_add.add_argument("symbol", help="品种，如 BTCUSDT")
    g_add = p_add.add_mutually_exclusive_group(required=True)
    g_add.add_argument("--quote", type=float, help="加仓名义金额(USDT)")
    g_add.add_argument("--qty", type=float, help="加仓数量")
    p_add.add_argument("--stop", type=float, default=None, help="新止损价（只能收紧）")
    p_red = sub.add_parser("reduce", help="人工部分减仓（写命令文件，引擎下一轮执行）")
    p_red.add_argument("symbol", help="品种，如 BTCUSDT")
    g_red = p_red.add_mutually_exclusive_group(required=True)
    g_red.add_argument("--pct", type=float, help="减仓比例，0~1")
    g_red.add_argument("--qty", type=float, help="减仓数量")
    p_adj = sub.add_parser("adjust", help="人工调整持仓止损/止盈（下一轮生效）")
    p_adj.add_argument("symbol", help="品种，如 BTCUSDT")
    p_adj.add_argument("--stop", type=float, default=None, help="新止损价")
    p_adj.add_argument("--take-profit", "--tp", dest="take_profit",
                       type=float, default=None, help="新止盈价")
    p_gal = sub.add_parser("gallery", help="本地浏览交易 K 线快照")
    p_gal.add_argument("--port", type=int, default=8779)
    p_rep = sub.add_parser("report", help="生成 paper 运行报告")
    p_rep.add_argument("--out", default=None)
    p_bt = sub.add_parser("backtest")
    p_bt.add_argument("--sweep", action="store_true")
    p_bt.add_argument("--rr", type=float, default=2.0)
    p_bt.add_argument("--atr", type=float, default=1.5)
    p_bt.add_argument("--protect", default="none",
                      choices=["none", "be", "trail", "stage075"])

    args = parser.parse_args(argv)
    cfg = Config.load(args.config)
    if args.cmd in ("paper", "testnet", "live"):
        return cmd_run(cfg, args.cmd, args.once)
    if args.cmd == "status":
        return cmd_status(cfg)
    if args.cmd == "signals":
        return cmd_signals(cfg, args.limit)
    if args.cmd == "doctor":
        return cmd_doctor(cfg)
    if args.cmd == "kill":
        return cmd_kill(cfg)
    if args.cmd == "unkill":
        return cmd_unkill(cfg)
    if args.cmd == "unhalt":
        return cmd_unhalt(cfg)
    if args.cmd == "close":
        return cmd_close(cfg, args.symbols, args.reason)
    if args.cmd == "add":
        return cmd_add(cfg, args.symbol, args.quote, args.qty, args.stop)
    if args.cmd == "reduce":
        return cmd_reduce(cfg, args.symbol, args.pct, args.qty)
    if args.cmd == "adjust":
        return cmd_adjust(cfg, args.symbol, args.stop, args.take_profit)
    if args.cmd == "gallery":
        return cmd_gallery(cfg, args.port)
    if args.cmd == "report":
        return cmd_report(cfg, args.config, args.out)
    if args.cmd == "backtest":
        return cmd_backtest(cfg, args)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
