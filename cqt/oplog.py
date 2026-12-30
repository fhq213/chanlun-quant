"""人工操作数据集：请求、执行结果与决策时行情上下文。

目录（默认 `data/user_ops/`，可用 CQT_OPS_DIR 覆盖）：
- requests.jsonl  发起端记录（含被拒、被覆盖的请求）
- results.jsonl   引擎执行结果（成功/失败、前后持仓与成交）
- contexts/<op_id>.json  决策时 K 线 / 结构快照
- backfill.jsonl  历史回填（由 scripts/ops_dataset.py 生成）
- dataset.jsonl / dataset.csv / summary.json  合并后的研究数据集

原始记录只追加；所有记录带 `op_id`，请求与结果按 op_id 关联。
"""
from __future__ import annotations

import fcntl
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any, Iterable

from .timeutil import fmt_cst, interval_seconds

SCHEMA = 1

# (回看根数, 前瞻根数)；主周期若不在其中则单独加，且合并时取较大深度
FRAME_SPECS: dict[str, tuple[int, int]] = {
    "1m": (120, 60),
    "5m": (120, 120),
    "15m": (120, 240),
}
PRIMARY_SPEC = (240, 240)


def ops_dir_for(root: str | os.PathLike[str]) -> Path:
    env = os.environ.get("CQT_OPS_DIR")
    return Path(env) if env else Path(root) / "data" / "user_ops"


def make_op_id(ts: float | None = None) -> str:
    ts = float(ts if ts is not None else time.time())
    return f"op-{int(ts * 1000)}-{uuid.uuid4().hex[:6]}"


def dt_of(ts: float | int | None) -> str:
    return fmt_cst(ts, "%Y-%m-%d %H:%M:%S") if ts else ""


def append_jsonl(path: str | os.PathLike[str], record: dict[str, Any]) -> None:
    """跨进程安全地追加一行 JSON（flock + fsync）。"""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
    with p.open("a", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            fh.seek(0, os.SEEK_END)
            fh.write(line + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def read_jsonl(path: str | os.PathLike[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    try:
        with Path(path).open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(row, dict):
                    rows.append(row)
    except OSError:
        pass
    return rows


def write_json_atomic(path: str | os.PathLike[str], data: Any) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, p)


def position_snapshot(pos: Any) -> dict[str, Any]:
    """Position dataclass / dict → 可 JSON 化的完整快照。"""
    if pos is None:
        return {}
    if hasattr(pos, "to_dict"):
        try:
            raw = pos.to_dict()
        except Exception:  # noqa: BLE001
            raw = {}
    elif isinstance(pos, dict):
        raw = dict(pos)
    else:
        raw = {}
    out: dict[str, Any] = {}
    for k, v in raw.items():
        if k == "meta" and isinstance(v, dict):
            out[k] = v
        elif isinstance(v, (str, int, float, bool)) or v is None:
            out[k] = v
        else:
            try:
                json.dumps(v)
                out[k] = v
            except (TypeError, ValueError):
                out[k] = str(v)
    return out


def meta_from_command(data: dict[str, Any], symbol: str) -> dict[str, Any]:
    """从命令文件取出该品种的 `_op` / `_ops[symbol]` 元数据。"""
    ops = data.get("_ops")
    if isinstance(ops, dict):
        meta = ops.get(symbol) or ops.get(str(symbol).upper())
        if isinstance(meta, dict):
            return meta
    meta = data.get("_op")
    if isinstance(meta, dict):
        return meta
    return {}


def context_specs(interval: str) -> dict[str, tuple[int, int]]:
    specs = dict(FRAME_SPECS)
    iv = str(interval or "")
    if iv:
        before, after = PRIMARY_SPEC
        if iv in specs:
            b, a = specs[iv]
            specs[iv] = (max(b, before), max(a, after))
        else:
            specs[iv] = (before, after)
    return specs


def _frame(client: Any, symbol: str, interval: str, decision_ts: float,
           before: int, after: int, *, lookahead: bool, now: float) -> dict[str, Any]:
    sec = interval_seconds(interval)
    end_ts = decision_ts + (after * sec if lookahead else 0)
    end_ts = min(float(now), end_ts)
    limit = before + (after if lookahead else 0) + 2
    data = client.klines(symbol, interval, limit=limit, end=int(end_ts))
    bars = data.get("bars") if isinstance(data, dict) else None
    lo = decision_ts - before * sec
    hi = decision_ts + (after * sec if lookahead else 0)
    picked = [b for b in (bars or []) if isinstance(b, dict)
              and lo <= float(b.get("t") or 0) <= hi]
    return {
        "interval": interval,
        "before": before,
        "after": after if lookahead else 0,
        "end": int(end_ts),
        "source": "monitor-page" if data else "unavailable",
        "bars": picked,
    }


def capture_context(client: Any, ops_dir: str | os.PathLike[str], op_id: str,
                    symbol: str, interval: str, decision_ts: float,
                    *, lookahead: bool = False, structures: bool = True,
                    now: float | None = None,
                    frames: Iterable[str] | None = None) -> dict[str, Any]:
    """抓取决策时行情上下文并写 contexts/<op_id>.json。

    `lookahead=False`（实时）只抓请求时刻之前；`True`（回填）同时抓之后若干根，
    便于直接复盘。任何单项失败只记 error，不抛异常影响交易。
    """
    now = float(now if now is not None else time.time())
    out: dict[str, Any] = {
        "schema": SCHEMA,
        "op_id": op_id,
        "symbol": str(symbol).upper(),
        "interval": interval,
        "decision_ts": decision_ts,
        "captured_ts": now,
        "captured_dt": dt_of(now),
        "lookahead": bool(lookahead),
        "frames": {},
        "structures": None,
        "errors": [],
    }
    specs = context_specs(interval)
    if frames is not None:
        wanted = {str(x) for x in frames}
        if interval:
            wanted.add(str(interval))
        specs = {k: v for k, v in specs.items() if k in wanted}
    for iv, (before, after) in specs.items():
        try:
            out["frames"][iv] = _frame(
                client, symbol, iv, decision_ts, before, after,
                lookahead=lookahead, now=now)
        except Exception as exc:  # noqa: BLE001
            out["errors"].append(f"klines {iv}: {type(exc).__name__}: {exc}")
    if structures and not lookahead:
        try:
            payload = client.structures(symbol, interval)
            if isinstance(payload, dict):
                payload = {k: v for k, v in payload.items() if k != "macd"}
                payload["macd_omitted"] = True
            out["structures"] = payload
            out["structures_ts"] = now
            out["structures_note"] = (
                "monitor snapshot at capture time; not reconstructed at decision time")
        except Exception as exc:  # noqa: BLE001
            out["errors"].append(f"structures: {type(exc).__name__}: {exc}")
    write_json_atomic(Path(ops_dir) / "contexts" / f"{op_id}.json", out)
    return out


def read_contexts(ops_dir: str | os.PathLike[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    cdir = Path(ops_dir) / "contexts"
    if not cdir.is_dir():
        return out
    for p in sorted(cdir.glob("*.json")):
        try:
            row = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(row, dict) and row.get("op_id"):
            out[str(row["op_id"])] = row
    return out


def request_record(*, op_id: str, ts: float, source: str, action: str,
                   symbol: str, payload: dict[str, Any], accepted: bool,
                   error: str = "", context: dict[str, Any] | None = None,
                   extra: dict[str, Any] | None = None) -> dict[str, Any]:
    ctx = dict(context or {})
    rec: dict[str, Any] = {
        "schema": SCHEMA,
        "record": "request",
        "op_id": op_id,
        "ts": ts,
        "dt": dt_of(ts),
        "source": source,
        "action": action,
        "symbol": str(symbol).upper(),
        "payload": payload,
        "accepted": bool(accepted),
        "error": str(error or ""),
    }
    for k in ("price", "equity", "cash", "status_age_s", "position"):
        if k in ctx:
            rec[k] = ctx[k]
    rec["context"] = ctx
    if extra:
        rec.update(extra)
    return rec


def result_record(*, op_id: str, ts: float, source: str, action: str,
                  symbol: str, accepted: bool, error: str = "",
                  requested_ts: float | None = None, meta: dict[str, Any] | None = None,
                  position_id: str = "", before: dict[str, Any] | None = None,
                  after: dict[str, Any] | None = None, price: float | None = None,
                  account: dict[str, Any] | None = None,
                  trade: dict[str, Any] | None = None,
                  error_code: str = "") -> dict[str, Any]:
    meta = dict(meta or {})
    req_ts = requested_ts if requested_ts is not None else meta.get("requested_ts")
    rec: dict[str, Any] = {
        "schema": SCHEMA,
        "record": "result",
        "op_id": op_id,
        "ts": ts,
        "dt": dt_of(ts),
        "source": source or meta.get("source") or "unknown",
        "action": action,
        "symbol": str(symbol).upper(),
        "accepted": bool(accepted),
        "error": str(error or ""),
        "error_code": str(error_code or ""),
        "position_id": position_id,
        "price": price,
        "before": before or {},
        "after": after or {},
        "account": account or {},
        "trade": trade,
        "request_ctx": meta.get("context") or {},
        "request_meta": meta,
    }
    if req_ts is not None:
        try:
            rec["requested_ts"] = float(req_ts)
            rec["latency_ms"] = round((float(ts) - float(req_ts)) * 1000.0, 1)
        except (TypeError, ValueError):
            pass
    if before:
        rec["interval"] = before.get("interval") or ""
        rec["side"] = before.get("side") or ""
        rec["kind"] = before.get("kind") or ""
        rec["position_id"] = position_id or (
            f"{str(symbol).upper()}|{int(before.get('entry_ts') or 0)}")
    if after:
        rec["after_interval"] = after.get("interval") or ""
    return rec


def context_summary(ctx: dict[str, Any] | None) -> dict[str, Any]:
    """只保留快照里常用标量，避免请求记录过大。"""
    if not isinstance(ctx, dict):
        return {}
    keys = ("price", "equity", "cash", "status_age_s")
    return {k: ctx.get(k) for k in keys if k in ctx}


def iter_jsonl(paths: Iterable[str | os.PathLike[str]]) -> Iterable[dict[str, Any]]:
    for p in paths:
        yield from read_jsonl(p)
