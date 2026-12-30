# 人工操作数据集（user_ops）

目的：把**每一次人工改止损/止盈、人工平仓**（包括被拒绝、被覆盖的请求）连同决策时
的持仓/行情上下文、执行结果和之后的价格路径保存下来，供复盘、统计和研究
“人的操作习惯 / 模仿与仿真系统”使用。

目录：`data/user_ops/`（已随 `data/` 被 git 忽略；可用环境变量 `CQT_OPS_DIR` 覆盖）。

## 数据流

```
手机页 / CLI
  ├─ 写请求记录 requests.jsonl（发起端，含被拒请求）
  └─ 写命令文件 state/adjust.json | manual.json，并带 _op / _ops 元数据
        ↓
量化引擎（下一轮循环）
  ├─ 读元数据，执行调整/平仓
  ├─ 写结果记录 results.jsonl（成功/被拒，前后持仓、成交、账户）
  └─ 异步抓决策时行情上下文 contexts/<op_id>.json
        ↓
scripts/ops_dataset.py build
  ├─ 回填历史 backfill.jsonl（events/paper.log/state + 监控日志）
  ├─ 计算操作后 4 小时价格路径 outcomes.jsonl
  └─ 合并 dataset.jsonl / dataset.csv / summary.json
```

请求与结果用 `op_id` 关联。原始记录只追加，不改写；`dataset.*` 可随时从原始记录重建。
请求在发起端被接受、但引擎没有对应结果时，按时间关系标成 `pending`、
`superseded`（下一轮前被后续请求覆盖）或 `unapplied`；**不会把没执行的请求算成已执行**。

## 文件说明

| 文件 | 内容 |
|---|---|
| `requests.jsonl` | 发起端记录：op_id、请求时间、来源（mobile/cli）、动作、原始 payload、源校验是否通过、错误、请求时持仓/账户快照 |
| `results.jsonl` | 引擎结果：op_id、执行时间、来源、动作、成功/失败、错误码、执行价、前后持仓、账户、平仓 trade、请求元数据 |
| `contexts/<op_id>.json` | 决策时 K 线（1m/5m/15m/主周期）、结构树（实时捕获；历史回填无结构，只抓 K 线） |
| `backfill.jsonl` | 从旧日志回填的历史操作；带 `origin=backfill` 和 `request_ts_quality` |
| `outcomes.jsonl` | 每条操作后 1m 价格路径缓存（+5m/+15m/+30m/+1h/+4h、MFE/MAE、止损/止盈是否触及） |
| `dataset.jsonl` | 一行一条操作：扁平指标 + 原始 before/after/trade/outcome |
| `dataset.csv` | 同一份数据的标量列（方便表格/Excel） |
| `summary.json` | 数量统计、来源/状态分布、文件路径 |
| `meta.json` | 历史/实时分界 `capture_started_ts`、构建时间 |

## 关键字段

- 身份：`op_id`、`origin`（live/backfill）、`action`（adjust/close）、`source`、
  `symbol`、`position_id`（`SYMBOL|entry_ts`）、`op_index_in_position`。
- 时间：`requested_ts`（用户发起）、`applied_ts`（引擎执行）、`latency_s`；
  `request_ts_quality` 为 `exact_request`（有发起端时间）或 `engine_apply_time`
  （只能取到执行时间，历史回填常见）。
- 请求：`request_accepted`（发起端是否通过校验）、`request_error`、`req_stop`、
  `req_take_profit`、`req_reason`。
- 结果：`accepted`（引擎是否执行）、`error`、`error_code`、`status`
  （applied / rejected_source / rejected_engine / superseded / unapplied / pending）。
- 调整前后：`before_stop/take_profit`、`after_stop/take_profit`、`stop_delta`、
  `stop_move_pct_of_price`、`new_stop_dist_pct`、`stop_at_or_beyond_entry`、
  `stop_changed`/`tp_changed`。`price_at_op` 是操作时标记价/成交价。
- 平仓：`close_price`、`close_reason`、`trade_pnl`、`trade_pnl_pct`、
  `trade_r_multiple`。
- 持仓周期结果：`exit_ts/exit_price/exit_reason/exit_pnl/exit_r_multiple`、
  `exit_seconds_after_op`、`exit_price_move_pct`（同一 `position_id` 的最终离场）。
- 行情结果：`ret_5m/15m/30m/1h/4h`（相对操作价，原始方向）、`ret_dir_*`
  （按持仓方向调整）、`mfe_pct`/`mae_pct`（操作后 4h 最大有利/不利变动）、
  `stop_hit_4h`/`tp_hit_4h`（按操作时生效止损/止盈，之后 4h 是否触及）。
- 上下文：`has_context`、`context_frames`、`has_structures`。

说明：`stop_hit_4h`/`tp_hit_4h` 对平仓操作是“如果没平掉、原止损止盈还在”的
反事实指标；对调整操作按调整后的新止损/止盈计算。

## 历史回填口径

1. **调整**：以 `state/events.jsonl` 的 `manual_adjust` 为准（成功与失败都收）；
   能在 `/opt/chanlun/logs/chartapi.log` 找到同一品种、同数值的移动端请求时，
   用真实请求时间和 payload（`exact_request`）；否则以引擎执行时间近似。
2. **被覆盖的请求**：监控日志里已接受、但引擎没有对应事件的调整请求也会保留；
   若 180 秒内有后续请求，标为 `superseded`，否则 `unapplied`。
3. **人工平仓**：`paper.log` 的“人工平仓完成”以及 `trade.reason=manual` 的交易；
   平仓原因可能是 `void` / `invalid_structure`，不只 `manual`。
4. 历史持仓由 `open` 事件 + 交易记录重建；`before/after` 是重建快照，
   不是当时落盘的完整状态文件。历史无结构快照，只有 K 线上下文。

## 已知限制

- 历史平仓的点击时间无法从现有日志恢复，`requested_ts` 取引擎执行时间。
- 实时结构上下文是**捕获时**监控快照，不是决策时刻的历史结构；K 线是历史窗口。
- 引擎目前一次只消费一个 `adjust.json`/`manual.json`；同一轮前被覆盖的请求会保留
  请求记录并标 `superseded`，但不会改变交易结果（最后一条生效）。
- `outcomes.jsonl` 使用 1m K 线；+4h 窗口未走完时 `outcome_complete=false`，
  下次 build 会自动补算。历史 K 线来自监控 `/api/klines?end=`，不进实时快照。

## 常用命令

```bash
cd /root/workspace/chanlun-quant
python3 scripts/ops_dataset.py status
python3 scripts/ops_dataset.py build --workers 4
python3 scripts/ops_dataset.py backfill --force-backfill
python3 scripts/ops_dataset.py contexts
python3 scripts/ops_dataset.py outcomes
```

首次部署时用 `--cutoff <当前UTC秒>` 固定历史/实时分界；之后不带 cutoff 沿用
`meta.json`。`build --no-contexts --no-outcomes` 可只做本地合并。

## 自动同步

`paper_supervisor.sh` 会拉起 `scripts/ops_sync_loop.sh`，默认每 15 分钟执行一次
`ops_dataset.py build --workers 2`（可用 `CQT_OPS_SYNC_SECONDS` 调整间隔）。
原始请求、执行结果和实时上下文由监控与引擎即时写入；数据集合并、历史上下文补抓、
未满 4h 的结果补算由该循环自动完成。日志在 `state/ops_sync.log`，PID 文件
`state/ops_sync.pid`；`paper_service.sh status/stop` 会一并显示/停止该循环。
