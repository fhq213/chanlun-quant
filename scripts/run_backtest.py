#!/usr/bin/env python3
"""真实样本回测入口：缠论信号库 → Binance 现货 K 线 → 基准 + 参数网格 → 中文报告。

用法：
    cd /root/workspace/chanlun-quant
    python3 scripts/run_backtest.py                    # 默认读 config.json（没有就用内置默认）
    python3 scripts/run_backtest.py --no-sweep         # 只跑基准参数
    python3 scripts/run_backtest.py --start 2026-11-01 --end 2026-11-26

产出：
    reports/backtest.md    中文回测报告（契约要求）
    reports/backtest.json  同一批结果的机器可读明细（便于 Lead 复核/二次分析）

要点：
- 行情走 Market.kline_range（SQLite 缓存优先，只补缺口）；网络不稳时有限重试，
  失败/缺口写进报告 errors，绝不编造数据。
- 信号库只读打开（/opt/chanlun/data/monitor.db），不会写入监测服务的数据。
- 可交易标的仅 Binance 现货：OKX 标的（KORUUSDT/SOXLUSDT/ZHONGJIUSDT）由引擎排除。
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import sys
import time
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:            # 允许 `python3 scripts/run_backtest.py` 直接跑
    sys.path.insert(0, str(ROOT))

from cqt.backtest import (OKX_ONLY_SYMBOLS, Backtester, BacktestResult,  # noqa: E402
                          load_default_signals, render_report)
from cqt.chanlun import ChanlunError, label_for_kind                 # noqa: E402
from cqt.config import Config                                        # noqa: E402
from cqt.market import Market                                        # noqa: E402
from cqt.timeutil import fmt_cst, fmt_utc                            # noqa: E402

log = logging.getLogger("cqt.run_backtest")


# --------------------------------------------------------------------------- 小工具
def _load_config(path: str | None) -> Config:
    """读配置；文件不存在时直接用内置默认（**不**写 config.json，避免改动 Lead 的文件）。"""
    explicit = Path(path) if path else None
    default = ROOT / "config.json"
    if explicit is not None and explicit.exists():
        return Config.load(explicit)
    if explicit is not None:
        log.warning("配置文件 %s 不存在，改用内置默认参数", explicit)
        return Config()
    env = os.environ.get("CQT_CONFIG")
    if env and Path(env).exists():
        return Config.load(env)
    if default.exists():
        return Config.load(default)
    return Config()


def _print_signal_stats(signals: list[Any], cfg: Config) -> None:
    """打印信号库分布，便于确认样本是否如预期（任务要求先看一眼 kinds 分布）。"""
    if not signals:
        print("⚠️  信号库为空")
        return
    bars = [int(s.bar_ts) for s in signals]
    kinds = Counter(s.kind for s in signals)
    symbols = Counter(s.symbol for s in signals)
    intervals = Counter(s.interval for s in signals)
    print(f"信号库：{cfg.backtest.signals_db}")
    print(f"信号 {len(signals)} 条，bar 范围 {fmt_utc(min(bars))} ~ {fmt_utc(max(bars))} UTC"
          f"（北京 {fmt_cst(min(bars), '%Y-%m-%d %H:%M')} ~ {fmt_cst(max(bars), '%Y-%m-%d %H:%M')}）")
    print("  按 kind：" + "，".join(
        f"{k}({label_for_kind(k)}) {v}" for k, v in kinds.most_common()))
    okx = [s for s in symbols if s in OKX_ONLY_SYMBOLS]
    print("  按标的：" + "，".join(
        f"{k} {v}" + ("（OKX，排除）" if k in OKX_ONLY_SYMBOLS else "")
        for k, v in symbols.most_common()))
    if okx:
        print(f"  已识别 {len(okx)} 个 OKX 标的，回测阶段会排除")
    print("  按周期：" + "，".join(f"{k} {v}" for k, v in intervals.most_common()))


def _result_payload(result: BacktestResult, with_trades: bool = True) -> dict[str, Any]:
    """BacktestResult → 可 JSON 序列化的 dict（inf/nan 记为 null）。

    参数网格只保留参数与指标（交易明细只给基准，避免 json 过大）。
    """
    params = asdict(result.params)
    for key, value in list(params.items()):
        if isinstance(value, set):
            params[key] = sorted(value)
    metrics = {}
    for key, value in result.metrics.items():
        num = float(value)
        metrics[key] = None if (math.isinf(num) or math.isnan(num)) else num
    return {
        "params": params,
        "metrics": metrics,
        "signals": result.signals,
        "start_ts": result.start_ts,
        "end_ts": result.end_ts,
        "start_utc": fmt_utc(result.start_ts),
        "end_utc": fmt_utc(result.end_ts),
        "trades": [t.to_dict() for t in result.trades] if with_trades else [],
        "errors": list(result.errors),
    }


def _print_result(tag: str, result: BacktestResult) -> None:
    m = result.metrics
    print(f"  {tag:<28} 交易 {int(m.get('trades', 0)):>3}  "
          f"胜率 {m.get('win_rate', 0):>5.1f}%  "
          f"收益 {m.get('total_return_pct', 0):>+7.2f}%  "
          f"回撤 {m.get('max_drawdown_pct', 0):>5.2f}%  "
          f"期望R {m.get('expectancy_r', 0):>+6.3f}  "
          f"PF {m.get('profit_factor', 0):>5.2f}  "
          f"买持 {m.get('buy_hold_pct', 0):>+7.2f}%")


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="缠论信号驱动回测（Binance 现货，只做多）")
    parser.add_argument("--config", default=None, help="config.json 路径（默认仓库根 config.json）")
    parser.add_argument("--out", default=None,
                        help="报告路径（默认取 config.backtest.report_path = reports/backtest.md）")
    parser.add_argument("--json-out", default=None,
                        help="机器可读明细路径（默认报告同目录 backtest.json）")
    parser.add_argument("--signals-db", default=None, help="覆盖信号库路径")
    parser.add_argument("--start", default=None, help="样本起始（UTC，YYYY-MM-DD）")
    parser.add_argument("--end", default=None, help="样本结束（UTC，YYYY-MM-DD）")
    parser.add_argument("--no-sweep", action="store_true", help="跳过参数网格，只跑基准参数")
    parser.add_argument("--log-level", default="WARNING", help="日志级别（默认 WARNING）")
    return parser.parse_args(argv)


# --------------------------------------------------------------------------- 主流程
def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(level=getattr(logging, str(args.log_level).upper(), logging.WARNING),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    started = time.time()
    cfg = _load_config(args.config)
    if args.signals_db:
        cfg.backtest.signals_db = str(args.signals_db)
    if args.start is not None:
        cfg.backtest.start = str(args.start)
    if args.end is not None:
        cfg.backtest.end = str(args.end)
    out_path = Path(args.out or cfg.backtest.report_path)
    if not out_path.is_absolute():
        out_path = ROOT / out_path
    json_path = (Path(args.json_out) if args.json_out
                 else out_path.with_name(out_path.stem + ".json"))
    if not json_path.is_absolute():
        json_path = ROOT / json_path

    print("=" * 78)
    print("缠论信号驱动回测 · Binance 现货 · 只做多")
    print("=" * 78)

    # ---- 1) 信号 ----
    try:
        signals = load_default_signals(cfg)
    except ChanlunError as exc:
        print(f"❌ 读取信号库失败：{exc}")
        print("   请确认缠论监测服务的数据文件存在且可读（只读打开，不会改动它）。")
        return 2
    _print_signal_stats(signals, cfg)
    if not signals:
        print("❌ 没有可用信号，无法回测。")
        return 2

    # ---- 2) 行情 + 回测 ----
    db_path = ROOT / cfg.data_dir / "qt.db"
    print(f"\n行情缓存：{db_path}（缺失的区间会联网补齐；网络失败记入报告 errors）")
    market = Market(db_path=db_path)
    bt = Backtester(market, cfg)
    params = bt.default_params()
    print(f"基准参数：{params.label()}")

    t0 = time.time()
    base = bt.run(signals, params)
    print(f"\n基准结果（{time.time() - t0:.1f}s）：")
    _print_result("基准", base)

    results: list[BacktestResult] = [base]
    if cfg.backtest.param_sweep and not args.no_sweep:
        grid_size = (len(cfg.backtest.rr_grid) * len(cfg.backtest.atr_mult_grid)
                     * len(cfg.backtest.protect_grid))
        print(f"\n参数网格（≤{min(27, grid_size)} 组，行情走缓存）：")
        t1 = time.time()
        for result in bt.sweep(signals):
            if result.params == base.params:
                continue                # 基准参数已在 results[0]
            results.append(result)
            _print_result(f"rr={result.params.rr:g} atr={result.params.atr_mult:g} "
                          f"{result.params.protect}", result)
        print(f"网格完成（{time.time() - t1:.1f}s，共 {len(results) - 1} 组）")
    else:
        print("\n本次未启用参数网格（--no-sweep 或 config.backtest.param_sweep=false）")

    # ---- 3) 报告 ----
    errors_note = []
    total_errors = sum(len(r.errors) for r in results)
    if total_errors:
        errors_note.append(f"回测过程共记录 {total_errors} 条数据/跳过节告警（见第 9 节）。")
    notes = "\n".join([
        f"由 `scripts/run_backtest.py` 生成；信号库 `{cfg.backtest.signals_db}`（只读）。",
        f"资金曲线起点 {params.initial_cash:.0f} USDT；手续费 "
        f"{params.fee_rate * 100:.3f}%/边、滑点 {params.slippage_bps:g} bps。",
        f"行情：Binance 公开 K 线 + 本地缓存 `{db_path}`（缺口联网补齐，失败项见 errors）。",
        f"参数网格：{'已启用（' + str(len(results) - 1) + ' 组）' if len(results) > 1 else '未启用'}。",
        "结论仅基于当前很短的样本（见第 8 节局限），不代表未来收益；实盘执行前请以 paper 数据复核。",
    ] + errors_note)
    render_report(results, out_path, notes=notes)
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "signals_db": str(cfg.backtest.signals_db),
        "market_db": str(db_path),
        "sample": {
            "signals_input": int(base.metrics.get("signals_input", 0)),
            "signals_used": int(base.metrics.get("signals_used", 0)),
            "start_utc": fmt_utc(base.start_ts),
            "end_utc": fmt_utc(base.end_ts),
        },
        "baseline": _result_payload(base),
        "sweep": [_result_payload(r, with_trades=False) for r in results[1:]],
    }
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(payload, ensure_ascii=False, indent=1) + "\n",
                         encoding="utf-8")

    # ---- 4) 收尾 ----
    m = base.metrics
    print("\n" + "-" * 78)
    print(f"报告：{out_path}")
    print(f"明细：{json_path}")
    print(f"核心指标：交易 {int(m.get('trades', 0))} 笔，"
          f"胜率 {m.get('win_rate', 0):.1f}%，"
          f"总收益 {m.get('total_return_pct', 0):+.2f}%，"
          f"最大回撤 {m.get('max_drawdown_pct', 0):.2f}%，"
          f"期望 R {m.get('expectancy_r', 0):+.3f}，"
          f"买入持有 {m.get('buy_hold_pct', 0):+.2f}%")
    if base.errors:
        print(f"数据告警 {len(base.errors)} 条（详见报告第 9 节），例如：{base.errors[0]}")
    print(f"总耗时 {time.time() - started:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
