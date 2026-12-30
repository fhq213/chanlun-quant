#!/usr/bin/env python3
"""给历史成交补生成 K 线快照（一次性/迁移用）。

⚠️ 运行前先停掉 paper 服务，避免和 engine 同时写 state.json：
    bash scripts/paper_service.sh stop
    python3 scripts/backfill_snapshots.py
    bash scripts/paper_service.sh start
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cqt.config import Config  # noqa: E402
from cqt.models import Trade  # noqa: E402
from cqt.snapshots import TradeSnapshotter  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="为历史成交补 K 线快照")
    parser.add_argument("--config", default=None)
    parser.add_argument("--force", action="store_true", help="已有图也重新生成")
    args = parser.parse_args(argv)

    cfg = Config.load(args.config)
    if not cfg.state_path.exists():
        print(f"状态文件不存在: {cfg.state_path}")
        return 1
    data = json.loads(cfg.state_path.read_text(encoding="utf-8"))
    trades = data.get("trades") or []
    if not trades:
        print("没有已平仓交易")
        return 0

    snap = TradeSnapshotter(cfg)
    fields = set(Trade.__dataclass_fields__)  # type: ignore[attr-defined]
    changed = 0
    for raw in trades:
        if not isinstance(raw, dict):
            continue
        existing = str(raw.get("chart_path") or "")
        if existing and (cfg.root / "reports" / existing).exists() and not args.force:
            continue
        try:
            trade = Trade(**{k: v for k, v in raw.items() if k in fields})
        except TypeError as exc:
            print(f"跳过坏记录 {raw.get('symbol')}: {exc}")
            continue
        path = snap.capture(trade)
        if path:
            raw["chart_path"] = path
            raw["snapshot_complete"] = bool(getattr(trade, "snapshot_complete", False))
            changed += 1
            print(f"✓ {trade.symbol} {trade.interval} {trade.reason} "
                  f"{trade.entry_ts}→{trade.exit_ts} → {path}")
        else:
            print(f"✗ {trade.symbol} {trade.interval} 快照生成失败（K线不足/网络）")

    if changed:
        tmp = cfg.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, cfg.state_path)
        print(f"已更新 {changed} 笔的 chart_path 到 {cfg.state_path}")
    print(f"画廊: {cfg.root / 'reports' / 'trades' / 'index.html'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
