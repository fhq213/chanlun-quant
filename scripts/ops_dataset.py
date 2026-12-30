#!/usr/bin/env python3
"""人工操作数据集：历史回填、上下文/结果抓取、研究数据集构建。

用法：
    python3 scripts/ops_dataset.py backfill   # 从 events/paper.log/state 回填历史
    python3 scripts/ops_dataset.py contexts   # 抓取历史操作的 K 线上下文
    python3 scripts/ops_dataset.py outcomes   # 计算操作后 4 小时价格路径
    python3 scripts/ops_dataset.py build      # 全部执行并生成 dataset.jsonl/csv
    python3 scripts/ops_dataset.py status

原始数据在 data/user_ops/，可随时重建 dataset.*；原始记录不会被覆盖。
"""
from __future__ import annotations

import argparse
import ast
import csv
import json
import math
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cqt import oplog  # noqa: E402
from cqt.chanlun import ChanlunClient  # noqa: E402
from cqt.config import Config  # noqa: E402
from cqt.timeutil import CST, interval_seconds  # noqa: E402

HORIZONS_MIN = (5, 15, 30, 60, 240)
LOOKAHEAD_S = 4 * 3600


def now_ts() -> float:
    return time.time()


def read_json(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def write_json(path: Path, data: Any) -> None:
    oplog.write_json_atomic(path, data)


def load_meta(ops_dir: Path) -> dict[str, Any]:
    meta = read_json(ops_dir / "meta.json", {}) or {}
    if not meta.get("capture_started_ts"):
        meta = {"schema": 1, "capture_started_ts": now_ts(),
                "created_ts": now_ts(), **meta}
        write_json(ops_dir / "meta.json", meta)
    return meta


def parse_cst(text: str) -> float:
    return datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=CST).timestamp()


# ---------------------------------------------------------------- 日志读取
def read_events(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    try:
        with path.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(d, dict) and d.get("type") in (
                        "open", "close", "manual_adjust"):
                    rows.append(d)
    except OSError:
        pass
    return rows


def read_paper_log(path: Path) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {
        "manual_close": [], "manual_close_reject": [],
        "manual_adjust_reject": []}
    close_re = re.compile(r"人工平仓完成: (\S+) @ ([\d.eE+-]+)（([^）]*)）")
    rej_re = re.compile(r"人工平仓 (\S+)：无持仓，跳过")
    adj_rej_re = re.compile(r"人工调整 (\S+) (被拒绝|数值非法)")
    try:
        with path.open(encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if "人工" not in line or len(line) < 24:
                    continue
                try:
                    ts = parse_cst(line)
                except ValueError:
                    continue
                m = close_re.search(line)
                if m:
                    out["manual_close"].append({
                        "ts": ts, "symbol": m.group(1).upper(),
                        "price": float(m.group(2)), "reason": m.group(3)})
                    continue
                m = rej_re.search(line)
                if m:
                    out["manual_close_reject"].append({
                        "ts": ts, "symbol": m.group(1).upper()})
                    continue
                m = adj_rej_re.search(line)
                if m:
                    out["manual_adjust_reject"].append({
                        "ts": ts, "symbol": m.group(1).upper(),
                        "error": m.group(2)})
    except OSError:
        pass
    return out


def read_monitor_adjusts(path: Path) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    pat = re.compile(
        r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}).*?"
        r"移动端提交止盈止损调整: (\{.*\})\s*$")
    try:
        with path.open(encoding="utf-8", errors="replace") as fh:
            for line in fh:
                m = pat.search(line)
                if not m:
                    continue
                try:
                    payload = ast.literal_eval(m.group(2))
                except (ValueError, SyntaxError):
                    continue
                if not isinstance(payload, dict):
                    continue
                sym = str(payload.get("symbol") or "").upper()
                if not sym:
                    continue
                out.append({"ts": parse_cst(m.group(1)), "symbol": sym,
                            "payload": payload})
    except OSError:
        pass
    out.sort(key=lambda r: r["ts"])
    return out


# ---------------------------------------------------------------- 持仓重建
def _trade_entry(t: dict[str, Any]) -> int:
    try:
        return int(t.get("entry_ts") or 0)
    except (TypeError, ValueError):
        return 0


def build_episodes(events: list[dict[str, Any]], trades: list[dict[str, Any]],
                   state: dict[str, Any]) -> list[dict[str, Any]]:
    opens = [e for e in events if e.get("type") == "open"]
    episodes: list[dict[str, Any]] = []
    used: set[int] = set()
    state_positions = state.get("positions") or {}
    for e in opens:
        sig = e.get("signal") or {}
        fill = e.get("fill") or {}
        sym = str(sig.get("symbol") or "").upper()
        fill_ts = float(fill.get("ts") or e.get("ts") or 0)
        cand = []
        for i, t in enumerate(trades):
            if i in used or str(t.get("symbol") or "").upper() != sym:
                continue
            diff = abs(_trade_entry(t) - fill_ts)
            if diff <= 180:
                cand.append((diff, i, t))
        trade = None
        if cand:
            _, idx, trade = min(cand, key=lambda x: x[0])
            used.add(idx)
        entry_ts = _trade_entry(trade) if trade else int(fill_ts)
        sp = state_positions.get(sym)
        sp = sp if isinstance(sp, dict) else {}
        if not trade:
            try:
                if sp and abs(int(sp.get("entry_ts") or 0) - fill_ts) <= 180:
                    entry_ts = int(sp.get("entry_ts") or entry_ts)
            except (TypeError, ValueError):
                pass
        side = (str(trade.get("side")) if trade and trade.get("side")
                else str(sp.get("side")) if sp.get("side")
                else ("short" if str(sig.get("side")) == "sell" else "long"))
        episodes.append({
            "symbol": sym,
            "entry_ts": int(entry_ts),
            "open_ts": min(int(entry_ts), int(fill_ts)),
            "fill_ts": int(fill_ts),
            "interval": str(sig.get("interval") or ""),
            "side": side,
            "kind": str((trade or {}).get("kind") or sp.get("kind")
                        or sig.get("kind") or ""),
            "signal_id": int(sig.get("id") or 0),
            "qty": float(fill.get("qty") or 0),
            "entry_price": float(fill.get("price") or 0),
            "entry_fee": float(fill.get("fee") or 0),
            "stop": float(e.get("stop") or 0),
            "take_profit": float(e.get("take_profit") or 0),
            "leverage": float((trade or {}).get("leverage")
                              or sp.get("leverage") or 1.0),
            "margin": float((trade or {}).get("margin")
                            or sp.get("margin") or 0.0),
            "origin": str(sig.get("origin") or "signal"),
            "adjustments": [],
            "trade": trade,
            "close_ts": int(trade.get("exit_ts")) if trade and trade.get("exit_ts") else None,
            "meta": {},
        })
    for i, t in enumerate(trades):
        if i in used:
            continue
        sym = str(t.get("symbol") or "").upper()
        episodes.append({
            "symbol": sym,
            "entry_ts": _trade_entry(t),
            "open_ts": _trade_entry(t),
            "fill_ts": _trade_entry(t),
            "interval": str(t.get("interval") or ""),
            "side": str(t.get("side") or "long"),
            "kind": str(t.get("kind") or ""),
            "signal_id": int(t.get("entry_signal_id") or 0),
            "qty": float(t.get("qty") or 0),
            "entry_price": float(t.get("entry_price") or 0),
            "entry_fee": float(t.get("fee") or 0),
            "stop": float(t.get("stop") or 0),
            "take_profit": float(t.get("take_profit") or 0),
            "leverage": float(t.get("leverage") or 1.0),
            "margin": float(t.get("margin") or 0.0),
            "origin": str(t.get("origin") or "signal"),
            "adjustments": [],
            "trade": t,
            "close_ts": int(t.get("exit_ts")) if t.get("exit_ts") else None,
            "meta": {},
        })
    episodes.sort(key=lambda ep: ep["open_ts"])
    return episodes


def episode_at(episodes: list[dict[str, Any]], symbol: str,
               ts: float) -> dict[str, Any] | None:
    best = None
    for ep in episodes:
        if ep["symbol"] != symbol:
            continue
        if ep["open_ts"] - 5 <= ts and (ep["close_ts"] is None
                                        or ts <= ep["close_ts"] + 5):
            if best is None or ep["open_ts"] >= best["open_ts"]:
                best = ep
    return best


def episode_snapshot(ep: dict[str, Any] | None, ts: float) -> dict[str, Any]:
    if not ep:
        return {}
    stop, tp = ep["stop"], ep["take_profit"]
    for a in ep.get("adjustments") or []:
        if a["ts"] <= ts + 0.001:
            stop, tp = a["stop"], a["take_profit"]
    return {
        "symbol": ep["symbol"], "qty": ep["qty"],
        "entry_price": ep["entry_price"], "entry_ts": ep["entry_ts"],
        "interval": ep["interval"], "kind": ep["kind"],
        "signal_id": ep["signal_id"], "stop": stop, "take_profit": tp,
        "side": ep["side"], "leverage": ep["leverage"], "margin": ep["margin"],
        "entry_fee": ep["entry_fee"], "entry_quote": 0.0,
        "max_hold_seconds": 0,
        "meta": {"origin": ep["origin"],
                 "initial_stop": ep["stop"], "backfill": True},
    }


def _monitor_match(reqs: list[dict[str, Any]], used: set[int],
                   event: dict[str, Any]) -> int | None:
    sym = str(event.get("symbol") or "").upper()
    ts = float(event.get("ts") or 0)
    for i, r in enumerate(reqs):
        if i in used or r["symbol"] != sym:
            continue
        if not (r["ts"] - 1 <= ts and ts - r["ts"] <= 300):
            continue
        payload = r["payload"]
        ok = True
        checked = False
        for key in ("stop", "take_profit"):
            if key not in payload:
                continue
            checked = True
            try:
                want = float(payload[key])
                got = float(event.get(key))
            except (TypeError, ValueError):
                ok = False
                break
            if abs(want - got) > 1e-9 * max(1.0, abs(want)):
                ok = False
                break
        if checked and ok:
            return i
    return None


def build_backfill(cfg: Config, ops_dir: Path, cutoff: float,
                   monitor_log: Path) -> list[dict[str, Any]]:
    events = read_events(cfg.root / cfg.state_dir / "events.jsonl")
    state = read_json(cfg.root / cfg.state_dir / "state.json", {}) or {}
    trades = state.get("trades") or []
    episodes = build_episodes(events, trades, state)
    paper = read_paper_log(cfg.root / cfg.state_dir / "paper.log")
    monitor_reqs = read_monitor_adjusts(monitor_log)
    ops: list[dict[str, Any]] = []
    used_reqs: set[int] = set()
    adjust_events = [e for e in events if e.get("type") == "manual_adjust"]
    adjust_events.sort(key=lambda e: float(e.get("ts") or 0))

    for e in adjust_events:
        ts = float(e.get("ts") or 0)
        if ts >= cutoff:
            continue
        sym = str(e.get("symbol") or "").upper()
        ep = episode_at(episodes, sym, ts)
        before = episode_snapshot(ep, ts - 0.001)
        ok = bool(e.get("ok"))
        old_stop = e.get("old_stop")
        old_tp = e.get("old_tp")
        new_stop = e.get("stop", old_stop)
        new_tp = e.get("take_profit", old_tp)
        if ep and ok:
            ep["adjustments"].append({
                "ts": ts, "old_stop": old_stop, "old_tp": old_tp,
                "stop": new_stop, "take_profit": new_tp,
                "price": e.get("price")})
        after = episode_snapshot(ep, ts) if ok else before
        mi = _monitor_match(monitor_reqs, used_reqs, e)
        if mi is not None:
            used_reqs.add(mi)
            req = monitor_reqs[mi]
            requested_ts = req["ts"]
            payload = dict(req["payload"])
            source = "mobile_adjust"
            ts_quality = "exact_request"
        else:
            requested_ts = ts
            payload = e.get("request")
            if not isinstance(payload, dict):
                payload = {"symbol": sym}
                if new_stop != old_stop:
                    payload["stop"] = new_stop
                if new_tp != old_tp:
                    payload["take_profit"] = new_tp
                if len(payload) == 1:
                    payload["stop"] = new_stop
                    payload["take_profit"] = new_tp
            source = "backfill_unknown"
            ts_quality = "engine_apply_time"
        error = str(e.get("error") or "")
        row = {
            "schema": 1, "record": "op", "origin": "backfill",
            "op_id": f"hist-adjust-{int(ts)}-{sym.lower()}",
            "action": "adjust", "source": source, "symbol": sym,
            "requested_ts": requested_ts, "applied_ts": ts,
            "request_ts_quality": ts_quality,
            "status": "applied" if ok else "rejected_engine",
            "request_accepted": True, "request_error": "",
            "request_payload": payload,
            "accepted": ok, "error": error,
            "error_code": "" if ok else "validation_failed",
            "price": e.get("price"),
            "before": before, "after": after, "trade": None,
            "position_id": (f"{sym}|{ep['entry_ts']}" if ep else ""),
            "interval": ep["interval"] if ep else "",
            "side": ep["side"] if ep else "",
            "kind": ep["kind"] if ep else "",
            "notes": "backfilled from events.jsonl",
        }
        ops.append(row)

    # 监控日志里已接受、但引擎没有对应执行记录的请求（常被下一轮覆盖）
    for i, r in enumerate(monitor_reqs):
        if i in used_reqs or r["ts"] >= cutoff:
            continue
        sym = r["symbol"]
        ep = episode_at(episodes, sym, r["ts"])
        before = episode_snapshot(ep, r["ts"])
        ops.append({
            "schema": 1, "record": "op", "origin": "backfill",
            "op_id": f"hist-req-{int(r['ts'] * 1000)}-{sym.lower()}",
            "action": "adjust", "source": "mobile_adjust", "symbol": sym,
            "requested_ts": r["ts"], "applied_ts": None,
            "request_ts_quality": "exact_request",
            "status": "unapplied",
            "request_accepted": True, "request_error": "",
            "request_payload": dict(r["payload"]),
            "accepted": False, "error": "not_applied_in_engine_log",
            "error_code": "not_applied",
            "price": (before.get("price") if before else None),
            "before": before, "after": {}, "trade": None,
            "position_id": (f"{sym}|{ep['entry_ts']}" if ep else ""),
            "interval": ep["interval"] if ep else "",
            "side": ep["side"] if ep else "",
            "kind": ep["kind"] if ep else "",
            "notes": "accepted by monitor, no matching engine event "
                     "(likely overwritten before next loop)",
        })

    # 人工平仓：paper.log 有记录，或交易 reason=manual
    close_lines = paper["manual_close"]
    used_close: set[int] = set()
    for ep in episodes:
        t = ep.get("trade")
        if not t:
            continue
        exit_ts = float(t.get("exit_ts") or 0)
        if exit_ts >= cutoff:
            continue
        matched = None
        for i, ln in enumerate(close_lines):
            if i in used_close or ln["symbol"] != ep["symbol"]:
                continue
            if abs(ln["ts"] - exit_ts) <= 120:
                matched = i
                break
        is_manual = str(t.get("reason") or "") == "manual" or matched is not None
        if not is_manual:
            continue
        if matched is not None:
            used_close.add(matched)
        before = episode_snapshot(ep, exit_ts)
        ops.append({
            "schema": 1, "record": "op", "origin": "backfill",
            "op_id": f"hist-close-{int(exit_ts)}-{ep['symbol'].lower()}",
            "action": "close", "source": "backfill_manual_close",
            "symbol": ep["symbol"], "requested_ts": exit_ts,
            "applied_ts": exit_ts, "request_ts_quality": "engine_apply_time",
            "status": "applied", "request_accepted": True, "request_error": "",
            "request_payload": {"symbol": ep["symbol"],
                                "reason": str(t.get("reason") or "manual")},
            "accepted": True, "error": "", "error_code": "",
            "price": t.get("exit_price"), "before": before, "after": {},
            "trade": t,
            "position_id": f"{ep['symbol']}|{ep['entry_ts']}",
            "interval": ep["interval"], "side": ep["side"],
            "kind": ep["kind"],
            "notes": "manual close inferred from trade reason / paper.log",
        })
    for ln in paper["manual_close_reject"]:
        if ln["ts"] >= cutoff:
            continue
        ops.append({
            "schema": 1, "record": "op", "origin": "backfill",
            "op_id": f"hist-close-rej-{int(ln['ts'] * 1000)}-{ln['symbol'].lower()}",
            "action": "close", "source": "backfill_manual_close",
            "symbol": ln["symbol"], "requested_ts": ln["ts"],
            "applied_ts": None, "request_ts_quality": "engine_apply_time",
            "status": "rejected_engine", "request_accepted": True,
            "request_error": "", "request_payload": {"symbol": ln["symbol"]},
            "accepted": False, "error": "no_position",
            "error_code": "no_position", "price": None,
            "before": {}, "after": {}, "trade": None, "position_id": "",
            "interval": "", "side": "", "kind": "",
            "notes": "manual close skipped: no position (paper.log)",
        })

    # 被后续请求覆盖的历史请求标注出来
    for row in ops:
        if row["status"] != "unapplied" or row["action"] != "adjust":
            continue
        sym, ts = row["symbol"], float(row["requested_ts"])
        later = [x for x in ops if x is not row and x["symbol"] == sym
                 and x["action"] == "adjust"
                 and ts < float(x.get("requested_ts") or 0) <= ts + 180]
        if later:
            row["status"] = "superseded"
            row["error_code"] = "superseded"
            row["error"] = "superseded by a later request"
            row["notes"] = ("accepted by monitor, overwritten before engine "
                            "applied it")
    ops.sort(key=lambda r: float(r.get("requested_ts") or r.get("applied_ts") or 0))
    return ops


# ---------------------------------------------------------------- 实时记录合并
def join_live(requests: list[dict[str, Any]], results: list[dict[str, Any]],
              now: float) -> list[dict[str, Any]]:
    req_by: dict[str, dict[str, Any]] = {}
    for r in requests:
        op_id = str(r.get("op_id") or "")
        if op_id:
            req_by[op_id] = r
    res_by: dict[str, dict[str, Any]] = {}
    for r in results:
        op_id = str(r.get("op_id") or "")
        if op_id:
            res_by[op_id] = r
    rows: list[dict[str, Any]] = []
    for op_id in sorted(set(req_by) | set(res_by)):
        req = req_by.get(op_id)
        res = res_by.get(op_id)
        symbol = str((res or {}).get("symbol") or (req or {}).get("symbol") or "").upper()
        action = str((res or {}).get("action") or (req or {}).get("action") or "")
        source = str((res or {}).get("source") or (req or {}).get("source") or "unknown")
        req_ts = (req or {}).get("ts")
        if req_ts is None:
            req_ts = (res or {}).get("requested_ts")
        if req_ts is None:
            req_ts = (res or {}).get("ts")
        before = dict((res or {}).get("before") or {})
        if not before:
            ctx = (req or {}).get("context") or {}
            before = dict(ctx.get("position") or {})
        request_ctx = (req or {}).get("context") or (res or {}).get("request_ctx") or {}
        accepted: bool | None = None
        status = "pending"
        error = ""
        error_code = ""
        if res is not None:
            accepted = bool(res.get("accepted"))
            status = "applied" if accepted else "rejected_engine"
            error = str(res.get("error") or "")
            error_code = str(res.get("error_code") or "")
        elif req is not None and not req.get("accepted", True):
            accepted = False
            status = "rejected_source"
            error = str(req.get("error") or "")
            error_code = "source_rejected"
        row: dict[str, Any] = {
            "schema": 1, "record": "op", "origin": "live", "op_id": op_id,
            "action": action, "source": source, "symbol": symbol,
            "requested_ts": float(req_ts) if req_ts else None,
            "applied_ts": (res or {}).get("ts"),
            "request_ts_quality": ("exact_request" if req is not None
                                   else "engine_apply_time"),
            "status": status,
            "request_accepted": (req or {}).get("accepted"),
            "request_error": str((req or {}).get("error") or ""),
            "request_payload": dict((req or {}).get("payload") or {}),
            "accepted": accepted, "error": error, "error_code": error_code,
            "price": (res or {}).get("price")
            if (res or {}).get("price") is not None else (req or {}).get("price"),
            "before": before, "after": dict((res or {}).get("after") or {}),
            "trade": (res or {}).get("trade"),
            "position_id": str((res or {}).get("position_id") or ""),
            "interval": str((res or {}).get("interval") or before.get("interval") or ""),
            "side": str((res or {}).get("side") or before.get("side") or ""),
            "kind": str((res or {}).get("kind") or before.get("kind") or ""),
            "notes": "",
        }
        if not row["position_id"] and before:
            row["position_id"] = f"{symbol}|{int(before.get('entry_ts') or 0)}"
        rows.append(row)

    # 尚未执行的实时请求：pending / superseded / unapplied
    by_symbol: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        by_symbol.setdefault(row["symbol"], []).append(row)
    for row in rows:
        if row["status"] != "pending":
            continue
        ts = float(row.get("requested_ts") or 0)
        later = [x for x in by_symbol.get(row["symbol"], [])
                 if x is not row and float(x.get("requested_ts") or 0) > ts
                 and float(x.get("requested_ts") or 0) <= ts + 180
                 and x.get("status") in ("applied", "pending", "unapplied")]
        if later and now - ts > 60:
            row["status"] = "superseded"
            row["error_code"] = "superseded"
            row["error"] = "superseded by a later request"
        elif now - ts > 180:
            row["status"] = "unapplied"
            row["error_code"] = "not_applied"
            row["error"] = "no engine result after 180s"
    return rows


# ---------------------------------------------------------------- 上下文 / 结果
def ensure_backfill_contexts(cfg: Config, ops_dir: Path,
                             rows: list[dict[str, Any]], workers: int,
                             refresh: bool = False) -> int:
    todo = []
    for row in rows:
        if row.get("origin") != "backfill":
            continue
        if not row.get("symbol") or not row.get("interval"):
            continue
        if not row.get("requested_ts") and not row.get("applied_ts"):
            continue
        op_id = str(row["op_id"])
        path = ops_dir / "contexts" / f"{op_id}.json"
        if path.exists() and not refresh:
            continue
        todo.append((op_id, row["symbol"], row["interval"],
                     float(row.get("requested_ts") or row.get("applied_ts"))))
    if not todo:
        return 0
    client = ChanlunClient(cfg.chanlun.api, cfg.chanlun.pushed, timeout=30.0)

    def work(item):
        op_id, sym, iv, ts = item
        frames = {"5m", "15m", iv}
        oplog.capture_context(client, ops_dir, op_id, sym, iv, ts,
                              lookahead=True, structures=False, frames=frames)
        return op_id

    done = 0
    with ThreadPoolExecutor(max_workers=max(1, min(workers, 6))) as pool:
        futs = [pool.submit(work, item) for item in todo]
        for fut in as_completed(futs):
            try:
                fut.result()
                done += 1
                if done % 10 == 0:
                    print(f"contexts: {done}/{len(todo)}", flush=True)
            except Exception as exc:  # noqa: BLE001
                print(f"context failed: {type(exc).__name__}: {exc}", flush=True)
    return done


def outcome_for(client: ChanlunClient, row: dict[str, Any], now: float) -> dict[str, Any]:
    sym = str(row.get("symbol") or "").upper()
    ts = float(row.get("requested_ts") or row.get("applied_ts") or 0)
    price = row.get("price")
    try:
        price = float(price) if price is not None else None
    except (TypeError, ValueError):
        price = None
    base: dict[str, Any] = {
        "schema": 1, "op_id": row.get("op_id"), "symbol": sym,
        "computed_ts": now, "complete": False, "price_at_op": price,
        "horizons": {}, "bars": 0, "error": "",
    }
    if not sym or not ts:
        base["error"] = "missing symbol or ts"
        return base
    end_ts = min(now, ts + LOOKAHEAD_S + 120)
    limit = int(LOOKAHEAD_S / 60) + 6
    try:
        data = client.klines(sym, "1m", limit=limit, end=int(end_ts))
    except Exception as exc:  # noqa: BLE001
        base["error"] = f"{type(exc).__name__}: {exc}"
        return base
    bars = [b for b in (data.get("bars") or []) if isinstance(b, dict)
            and float(b.get("t") or 0) >= ts - 120
            and float(b.get("t") or 0) <= ts + LOOKAHEAD_S]
    bars.sort(key=lambda b: float(b.get("t") or 0))
    base["bars"] = len(bars)
    if not bars:
        base["error"] = "no bars"
        return base
    if price is None:
        before = [b for b in bars if float(b.get("t") or 0) <= ts]
        if before:
            price = float(before[-1].get("close") or before[-1].get("c") or 0)
            base["price_at_op"] = price
    if not price:
        base["error"] = "no price"
        return base
    max_t = max(float(b.get("t") or 0) for b in bars)
    base["last_bar_ts"] = max_t
    direction = 1.0 if str(row.get("side") or "long") != "short" else -1.0
    for h in HORIZONS_MIN:
        target = ts + h * 60
        if max_t + 60 < target:
            continue
        cand = [b for b in bars if float(b.get("t") or 0) <= target]
        if not cand:
            continue
        b = cand[-1]
        px = float(b.get("close") or b.get("c") or 0)
        if not px:
            continue
        base["horizons"][f"{h}m"] = {
            "price": px, "ret_pct": round((px / price - 1) * 100, 4),
            "ret_dir_pct": round((px / price - 1) * 100 * direction, 4),
            "ts": target,
        }
    after = [b for b in bars if float(b.get("t") or 0) >= ts
             and float(b.get("t") or 0) <= ts + LOOKAHEAD_S]
    if after:
        high = max(float(b.get("high") or b.get("h") or 0) for b in after)
        low = min(float(b.get("low") or b.get("l") or 0) for b in after
                  if float(b.get("low") or b.get("l") or 0) > 0)
        base["future_high"] = high
        base["future_low"] = low
        base["mfe_pct"] = round((high / price - 1) * 100 if direction > 0
                                else (1 - low / price) * 100, 4)
        base["mae_pct"] = round((low / price - 1) * 100 if direction > 0
                                else (1 - high / price) * 100, 4)
        stop = row.get("effective_stop")
        tp = row.get("effective_tp")
        if stop:
            hit = low <= float(stop) if direction > 0 else high >= float(stop)
            base["stop_hit_4h"] = bool(hit)
        if tp:
            hit = high >= float(tp) if direction > 0 else low <= float(tp)
            base["tp_hit_4h"] = bool(hit)
    base["complete"] = bool(max_t + 60 >= ts + LOOKAHEAD_S)
    return base


def load_outcomes(path: Path) -> dict[str, dict[str, Any]]:
    return {str(r.get("op_id")): r for r in oplog.read_jsonl(path)
            if r.get("op_id")}


def save_outcomes(path: Path, outcomes: dict[str, dict[str, Any]]) -> None:
    tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        for row in outcomes.values():
            fh.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    os.replace(tmp, path)


def compute_outcomes(cfg: Config, ops_dir: Path, rows: list[dict[str, Any]],
                     workers: int, refresh: bool = False) -> dict[str, dict[str, Any]]:
    path = ops_dir / "outcomes.jsonl"
    cached = load_outcomes(path)
    todo = []
    for row in rows:
        op_id = str(row.get("op_id") or "")
        if not op_id or not row.get("symbol"):
            continue
        old = cached.get(op_id)
        if old and old.get("complete") and not refresh:
            continue
        if old and old.get("error") and not refresh:
            # 错误也缓存一段时间，避免每次 build 都重试失败标的
            if now_ts() - float(old.get("computed_ts") or 0) < 1800:
                continue
        todo.append(row)
    if not todo:
        return cached
    client = ChanlunClient(cfg.chanlun.api, cfg.chanlun.pushed, timeout=30.0)
    done = 0
    with ThreadPoolExecutor(max_workers=max(1, min(workers, 6))) as pool:
        futs = {pool.submit(outcome_for, client, row, now_ts()): row
                for row in todo}
        for fut in as_completed(futs):
            row = futs[fut]
            try:
                out = fut.result()
            except Exception as exc:  # noqa: BLE001
                out = {"op_id": row.get("op_id"), "complete": False,
                       "error": f"{type(exc).__name__}: {exc}",
                       "computed_ts": now_ts()}
            cached[str(row["op_id"])] = out
            done += 1
            if done % 10 == 0:
                print(f"outcomes: {done}/{len(todo)}", flush=True)
    save_outcomes(path, cached)
    return cached


# ---------------------------------------------------------------- 合并与导出
def _num(v: Any) -> float | None:
    try:
        if v is None or v == "":
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def flatten_row(row: dict[str, Any], outcomes: dict[str, dict[str, Any]],
                exits: dict[str, dict[str, Any]], contexts: dict[str, dict[str, Any]],
                op_index: dict[str, int], prev_ts: dict[str, float]) -> dict[str, Any]:
    before = row.get("before") or {}
    after = row.get("after") or {}
    payload = row.get("request_payload") or {}
    trade = row.get("trade") or {}
    outcome = outcomes.get(str(row.get("op_id"))) or {}
    ctx = contexts.get(str(row.get("op_id")))
    price = _num(row.get("price"))
    if price is None:
        price = _num((before or {}).get("price"))
    entry_price = _num(before.get("entry_price"))
    side = str(row.get("side") or before.get("side") or "long")
    direction = 1.0 if side != "short" else -1.0
    old_stop = _num(before.get("stop"))
    old_tp = _num(before.get("take_profit"))
    new_stop = _num(after.get("stop"))
    new_tp = _num(after.get("take_profit"))
    effective_stop = new_stop if new_stop is not None else old_stop
    effective_tp = new_tp if new_tp is not None else old_tp
    pid = str(row.get("position_id") or "")
    if not pid and before:
        pid = f"{row.get('symbol')}|{int(before.get('entry_ts') or 0)}"
    exit_trade = exits.get(pid) or {}
    if row.get("action") == "close" and trade:
        exit_trade = trade
    req_ts = _num(row.get("requested_ts"))
    entry_ts = _num(before.get("entry_ts"))
    exit_ts = _num(exit_trade.get("exit_ts"))
    flat: dict[str, Any] = {
        "op_id": row.get("op_id"),
        "origin": row.get("origin"),
        "action": row.get("action"),
        "status": row.get("status"),
        "source": row.get("source"),
        "symbol": row.get("symbol"),
        "side": side,
        "interval": row.get("interval") or before.get("interval") or "",
        "point_kind": row.get("kind") or before.get("kind") or "",
        "position_id": pid,
        "op_index_in_position": op_index.get(pid),
        "requested_ts": req_ts,
        "requested_dt": oplog.dt_of(req_ts) if req_ts else "",
        "applied_ts": _num(row.get("applied_ts")),
        "applied_dt": oplog.dt_of(row.get("applied_ts")) if row.get("applied_ts") else "",
        "request_ts_quality": row.get("request_ts_quality"),
        "request_accepted": row.get("request_accepted"),
        "request_error": row.get("request_error"),
        "accepted": row.get("accepted"),
        "error": row.get("error"),
        "error_code": row.get("error_code"),
        "latency_s": (round(float(row["applied_ts"]) - req_ts, 3)
                      if req_ts and _num(row.get("applied_ts")) is not None else None),
        "req_stop": _num(payload.get("stop")),
        "req_take_profit": _num(payload.get("take_profit")),
        "req_reason": payload.get("reason") or "",
        "price_at_op": price,
        "before_stop": old_stop,
        "before_take_profit": old_tp,
        "before_qty": _num(before.get("qty")),
        "before_entry_price": entry_price,
        "before_leverage": _num(before.get("leverage")),
        "after_stop": new_stop,
        "after_take_profit": new_tp,
        "after_qty": _num(after.get("qty")),
        "stop_changed": (new_stop is not None and old_stop is not None
                         and abs(new_stop - old_stop) > 1e-12),
        "tp_changed": (new_tp is not None and old_tp is not None
                       and abs(new_tp - old_tp) > 1e-12),
        "stop_delta": (round(new_stop - old_stop, 12)
                       if new_stop is not None and old_stop is not None else None),
        "tp_delta": (round(new_tp - old_tp, 12)
                     if new_tp is not None and old_tp is not None else None),
        "stop_move_pct_of_price": (round((new_stop - old_stop) / price * 100, 5)
                                   if price and new_stop is not None
                                   and old_stop is not None else None),
        "tp_move_pct_of_price": (round((new_tp - old_tp) / price * 100, 5)
                                 if price and new_tp is not None
                                 and old_tp is not None else None),
        "new_stop_dist_pct": (round((new_stop - price) / price * 100, 5)
                              if price and new_stop is not None else None),
        "new_tp_dist_pct": (round((new_tp - price) / price * 100, 5)
                            if price and new_tp is not None else None),
        "stop_at_or_beyond_entry": (
            bool(new_stop >= entry_price) if entry_price and new_stop is not None
            and direction > 0 else
            bool(new_stop <= entry_price) if entry_price and new_stop is not None
            and direction < 0 else None),
        "since_entry_s": (round(req_ts - entry_ts, 1)
                          if req_ts and entry_ts else None),
        "equity_at_op": _num(row.get("equity") or (row.get("account") or {}).get("equity")),
        "cash_at_op": _num(row.get("cash") or (row.get("account") or {}).get("cash")),
        "has_context": bool(ctx),
        "context_frames": ",".join(sorted((ctx or {}).get("frames", {}).keys()))
        if ctx else "",
        "has_structures": bool((ctx or {}).get("structures")),
        "outcome_complete": bool(outcome.get("complete")),
        "outcome_bars": outcome.get("bars"),
        "outcome_error": outcome.get("error") or "",
        "future_high": outcome.get("future_high"),
        "future_low": outcome.get("future_low"),
        "mfe_pct": outcome.get("mfe_pct"),
        "mae_pct": outcome.get("mae_pct"),
        "stop_hit_4h": outcome.get("stop_hit_4h"),
        "tp_hit_4h": outcome.get("tp_hit_4h"),
        "close_price": _num(trade.get("exit_price")) if row.get("action") == "close" else None,
        "close_reason": (str(trade.get("reason") or payload.get("reason") or "")
                         if row.get("action") == "close" else ""),
        "trade_pnl": _num(trade.get("pnl")),
        "trade_pnl_pct": _num(trade.get("pnl_pct")),
        "trade_r_multiple": _num(trade.get("r_multiple")),
        "exit_ts": exit_ts,
        "exit_dt": oplog.dt_of(exit_ts) if exit_ts else "",
        "exit_price": _num(exit_trade.get("exit_price")),
        "exit_reason": exit_trade.get("reason") or "",
        "exit_pnl": _num(exit_trade.get("pnl")),
        "exit_pnl_pct": _num(exit_trade.get("pnl_pct")),
        "exit_r_multiple": _num(exit_trade.get("r_multiple")),
        "exit_seconds_after_op": (round(exit_ts - req_ts, 1)
                                  if exit_ts and req_ts and exit_ts >= req_ts - 5
                                  else None),
        "exit_price_move_pct": (round((_num(exit_trade.get("exit_price")) / price - 1) * 100, 4)
                                if price and _num(exit_trade.get("exit_price"))
                                else None),
        "notes": row.get("notes") or "",
    }
    for h in HORIZONS_MIN:
        hd = (outcome.get("horizons") or {}).get(f"{h}m") or {}
        suffix = {60: "1h", 240: "4h"}.get(h, f"{h}m")
        flat[f"ret_{suffix}"] = hd.get("ret_pct")
        flat[f"ret_dir_{suffix}"] = hd.get("ret_dir_pct")
    flat["effective_stop"] = effective_stop
    flat["effective_tp"] = effective_tp
    return flat


def _clean_for_csv(v: Any) -> Any:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
    return "" if v is None else v


def build_dataset(cfg: Config, ops_dir: Path, rows: list[dict[str, Any]],
                  outcomes: dict[str, dict[str, Any]],
                  contexts: dict[str, dict[str, Any]],
                  exits: dict[str, dict[str, Any]]) -> dict[str, Any]:
    rows.sort(key=lambda r: float(r.get("requested_ts") or r.get("applied_ts") or 0))
    by_pos: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        before = row.get("before") or {}
        pid = str(row.get("position_id") or "")
        if not pid and before:
            pid = f"{row.get('symbol')}|{int(before.get('entry_ts') or 0)}"
            row["position_id"] = pid
        by_pos.setdefault(pid, []).append(row)
    op_index: dict[str, int] = {}
    prev_ts: dict[str, float] = {}
    for pid, items in by_pos.items():
        items.sort(key=lambda r: float(r.get("requested_ts") or r.get("applied_ts") or 0))
        for i, row in enumerate(items, 1):
            key = f"{pid}#{row.get('op_id')}"
            op_index[key] = i
            row["_op_index_key"] = key
    flats: list[dict[str, Any]] = []
    for row in rows:
        before = row.get("before") or {}
        after = row.get("after") or {}
        row["effective_stop"] = (after.get("stop") if after.get("stop") is not None
                                 else before.get("stop"))
        row["effective_tp"] = (after.get("take_profit") if after.get("take_profit") is not None
                               else before.get("take_profit"))
        key = row.pop("_op_index_key", "")
        flat = flatten_row(row, outcomes, exits, contexts, op_index, prev_ts)
        flat["op_index_in_position"] = op_index.get(key)
        flats.append(flat)
    # JSONL：保留原始结构，方便再加工
    jpath = ops_dir / "dataset.jsonl"
    tmp = jpath.with_name(jpath.name + f".{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        for row, flat in zip(rows, flats):
            rec = dict(flat)
            rec["before_position"] = row.get("before") or {}
            rec["after_position"] = row.get("after") or {}
            rec["request_payload"] = row.get("request_payload") or {}
            rec["trade"] = row.get("trade")
            rec["outcome"] = outcomes.get(str(row.get("op_id"))) or {}
            fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
    os.replace(tmp, jpath)
    # CSV：只导出标量列
    cpath = ops_dir / "dataset.csv"
    fields = list(flats[0].keys()) if flats else []
    tmpc = cpath.with_name(cpath.name + f".{os.getpid()}.tmp")
    with tmpc.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for flat in flats:
            w.writerow({k: _clean_for_csv(v) for k, v in flat.items()})
    os.replace(tmpc, cpath)
    return summarize(rows, flats, contexts, outcomes, ops_dir)


def summarize(rows: list[dict[str, Any]], flats: list[dict[str, Any]],
              contexts: dict[str, Any], outcomes: dict[str, Any],
              ops_dir: Path) -> dict[str, Any]:
    from collections import Counter
    c_action = Counter(str(r.get("action")) for r in rows)
    c_status = Counter(str(r.get("status")) for r in rows)
    c_source = Counter(str(r.get("source")) for r in rows)
    c_origin = Counter(str(r.get("origin")) for r in rows)
    symbols = Counter(str(r.get("symbol")) for r in rows)
    complete_out = sum(1 for r in rows
                       if (outcomes.get(str(r.get("op_id"))) or {}).get("complete"))
    with_exit = sum(1 for f in flats if f.get("exit_ts"))
    summary = {
        "schema": 1,
        "generated_ts": now_ts(),
        "generated_dt": oplog.dt_of(now_ts()),
        "ops_total": len(rows),
        "by_action": dict(c_action),
        "by_status": dict(c_status),
        "by_source": dict(c_source),
        "by_origin": dict(c_origin),
        "symbols": dict(symbols.most_common()),
        "with_context": sum(1 for r in rows
                            if str(r.get("op_id")) in contexts),
        "outcomes_complete": complete_out,
        "with_exit": with_exit,
        "files": {
            "requests": str(ops_dir / "requests.jsonl"),
            "results": str(ops_dir / "results.jsonl"),
            "backfill": str(ops_dir / "backfill.jsonl"),
            "contexts": str(ops_dir / "contexts"),
            "outcomes": str(ops_dir / "outcomes.jsonl"),
            "dataset_jsonl": str(ops_dir / "dataset.jsonl"),
            "dataset_csv": str(ops_dir / "dataset.csv"),
        },
    }
    write_json(ops_dir / "summary.json", summary)
    return summary


def load_backfill(ops_dir: Path) -> list[dict[str, Any]]:
    return oplog.read_jsonl(ops_dir / "backfill.jsonl")


def save_backfill(ops_dir: Path, rows: list[dict[str, Any]]) -> None:
    path = ops_dir / "backfill.jsonl"
    tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    os.replace(tmp, path)


def build_exit_map(cfg: Config, live_results: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    exits: dict[str, dict[str, Any]] = {}
    state = read_json(cfg.root / cfg.state_dir / "state.json", {}) or {}
    for t in state.get("trades") or []:
        if not isinstance(t, dict):
            continue
        key = f"{str(t.get('symbol') or '').upper()}|{int(t.get('entry_ts') or 0)}"
        exits[key] = t
    for e in read_events(cfg.root / cfg.state_dir / "events.jsonl"):
        if e.get("type") != "close":
            continue
        t = e.get("trade") or {}
        if not isinstance(t, dict):
            continue
        key = f"{str(t.get('symbol') or '').upper()}|{int(t.get('entry_ts') or 0)}"
        exits[key] = t
    for r in live_results:
        t = r.get("trade")
        if not isinstance(t, dict):
            continue
        key = str(r.get("position_id") or
                  f"{str(r.get('symbol') or '').upper()}|{int(t.get('entry_ts') or 0)}")
        exits[key] = t
    return exits


def set_effective(rows: list[dict[str, Any]]) -> None:
    for row in rows:
        before = row.get("before") or {}
        after = row.get("after") or {}
        row["effective_stop"] = (after.get("stop") if after.get("stop") is not None
                                 else before.get("stop"))
        row["effective_tp"] = (after.get("take_profit") if after.get("take_profit") is not None
                               else before.get("take_profit"))


def cmd_backfill(cfg: Config, ops_dir: Path, cutoff: float | None,
                 force: bool = False) -> list[dict[str, Any]]:
    meta = load_meta(ops_dir)
    if cutoff is not None:
        meta["capture_started_ts"] = float(cutoff)
        meta["backfill_cutoff_ts"] = float(cutoff)
        write_json(ops_dir / "meta.json", meta)
    cutoff_ts = float(meta["capture_started_ts"])
    path = ops_dir / "backfill.jsonl"
    if path.exists() and not force and meta.get("backfill_generated_ts"):
        return load_backfill(ops_dir)
    monitor_log = Path(os.environ.get(
        "CQT_MONITOR_LOG", "/opt/chanlun/logs/chartapi.log"))
    rows = build_backfill(cfg, ops_dir, cutoff_ts, monitor_log)
    save_backfill(ops_dir, rows)
    meta["backfill_generated_ts"] = now_ts()
    meta["backfill_cutoff_ts"] = cutoff_ts
    write_json(ops_dir / "meta.json", meta)
    print(f"backfill: {len(rows)} ops (cutoff={cutoff_ts})", flush=True)
    return rows


def cmd_build(args: argparse.Namespace) -> int:
    cfg = Config.load()
    ops_dir = oplog.ops_dir_for(cfg.root)
    ops_dir.mkdir(parents=True, exist_ok=True)
    cutoff = args.cutoff
    if cutoff is None:
        # 第一次运行时，取当前时刻作为“历史/实时”分界；已有 meta 则沿用
        meta = load_meta(ops_dir)
        cutoff_ts = float(meta["capture_started_ts"])
    else:
        cutoff_ts = float(cutoff)
    backfill = cmd_backfill(cfg, ops_dir, cutoff, force=args.force_backfill)
    requests = oplog.read_jsonl(ops_dir / "requests.jsonl")
    results = oplog.read_jsonl(ops_dir / "results.jsonl")
    live = join_live(requests, results, now_ts())
    rows = [r for r in backfill if float(r.get("requested_ts")
                                         or r.get("applied_ts") or 0) < cutoff_ts]
    rows.extend(live)
    if args.fetch_contexts:
        n = ensure_backfill_contexts(cfg, ops_dir, rows, args.workers,
                                     refresh=args.refresh_context)
        if n:
            print(f"contexts fetched: {n}", flush=True)
    outcomes = load_outcomes(ops_dir / "outcomes.jsonl")
    set_effective(rows)
    if args.fetch_outcomes:
        outcomes = compute_outcomes(cfg, ops_dir, rows, args.workers,
                                    refresh=args.refresh_outcomes)
    contexts = oplog.read_contexts(ops_dir)
    exits = build_exit_map(cfg, results)
    summary = build_dataset(cfg, ops_dir, rows, outcomes, contexts, exits)
    meta = load_meta(ops_dir)
    meta["last_build_ts"] = now_ts()
    meta["ops_total"] = summary["ops_total"]
    write_json(ops_dir / "meta.json", meta)
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
    return 0


def cmd_contexts(args: argparse.Namespace) -> int:
    cfg = Config.load()
    ops_dir = oplog.ops_dir_for(cfg.root)
    rows = load_backfill(ops_dir)
    if not rows:
        print("backfill.jsonl 为空，先运行 backfill")
        return 1
    n = ensure_backfill_contexts(cfg, ops_dir, rows, args.workers,
                                 refresh=args.refresh_context)
    print(f"contexts fetched: {n}")
    return 0


def cmd_outcomes(args: argparse.Namespace) -> int:
    cfg = Config.load()
    ops_dir = oplog.ops_dir_for(cfg.root)
    requests = oplog.read_jsonl(ops_dir / "requests.jsonl")
    results = oplog.read_jsonl(ops_dir / "results.jsonl")
    rows = load_backfill(ops_dir) + join_live(requests, results, now_ts())
    set_effective(rows)
    outcomes = compute_outcomes(cfg, ops_dir, rows, args.workers,
                                refresh=args.refresh_outcomes)
    print(f"outcomes cached: {len(outcomes)}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    cfg = Config.load()
    ops_dir = oplog.ops_dir_for(cfg.root)
    meta = read_json(ops_dir / "meta.json", {}) or {}
    summary = read_json(ops_dir / "summary.json", {}) or {}
    print(f"ops_dir: {ops_dir}")
    print(f"meta: {json.dumps(meta, ensure_ascii=False)}")
    if summary:
        print(f"summary: {json.dumps(summary, ensure_ascii=False)}")
    else:
        print("summary: 尚未 build")
    for name in ("requests.jsonl", "results.jsonl", "backfill.jsonl",
                 "outcomes.jsonl", "dataset.jsonl", "dataset.csv"):
        p = ops_dir / name
        print(f"  {name}: {'%d 行' % sum(1 for _ in p.open(encoding='utf-8')) if p.exists() else '不存在'}")
    cdir = ops_dir / "contexts"
    print(f"  contexts/: {len(list(cdir.glob('*.json'))) if cdir.is_dir() else 0} 个")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("command", nargs="?", default="build",
                    choices=["build", "backfill", "contexts", "outcomes", "status"])
    ap.add_argument("--cutoff", type=float, default=None,
                    help="历史/实时分界（UTC 秒）；首次 build 可指定当前时刻")
    ap.add_argument("--force-backfill", action="store_true")
    ap.add_argument("--no-contexts", dest="fetch_contexts", action="store_false")
    ap.add_argument("--no-outcomes", dest="fetch_outcomes", action="store_false")
    ap.add_argument("--refresh-context", action="store_true")
    ap.add_argument("--refresh-outcomes", action="store_true")
    ap.add_argument("--workers", type=int, default=3)
    ap.set_defaults(fetch_contexts=True, fetch_outcomes=True)
    args = ap.parse_args()
    cfg = Config.load()
    ops_dir = oplog.ops_dir_for(cfg.root)
    if args.command == "backfill":
        cmd_backfill(cfg, ops_dir, args.cutoff, force=args.force_backfill)
        return 0
    if args.command == "contexts":
        return cmd_contexts(args)
    if args.command == "outcomes":
        return cmd_outcomes(args)
    if args.command == "status":
        return cmd_status(args)
    return cmd_build(args)


if __name__ == "__main__":
    raise SystemExit(main())
