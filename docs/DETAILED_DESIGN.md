# chanlun-quant · 缠论信号 × Binance 量化自动交易

把本机常驻的**缠论监测/预警项目**（`/opt/chanlun`，HTTP `127.0.0.1:8765`）产出的
买卖点 / 背驰 / 片区信号，接通 Binance 现货自动交易：

- **信号源**：直接消费监测服务已经算好并推送的信号，不重复造缠论引擎；
- **执行层**：默认 **paper 模拟盘**（真实行情、模拟成交）；可切 **testnet** 或 **live**；
- **dsh-go 集成**：交易/风控通知复用项目现成的手机通知桥，直接进系统通知栏；
- **纯标准库**：Python 3.12，无 pandas/numpy/ccxt，手机 proot 上也能跑。

> ⚠️ 不构成投资建议。加密资产波动极大，任何策略都可能亏损；`live` 模式请先用 paper/testnet
> 跑足够长时间，并只用亏得起的钱。

---

## 1. 架构

```
┌─────────────────────────────┐
│ /opt/chanlun 缠论监测服务    │  127.0.0.1:8765
│  main.py + chartapi          │  /api/m/signals、/api/m/overview
│  （笔/段/中枢/背驰/买卖点）  │
└──────────────┬──────────────┘
               │ HTTP（只读）
┌──────────────▼──────────────┐
│ cqt/chanlun.py  信号归一化   │
│ cqt/rules.py    信号→意图    │
│ cqt/risk.py     定仓/止损/风控│
│ cqt/engine.py   主循环/状态机 │
└───────┬──────────────┬───────┘
        │              │
┌───────▼──────┐  ┌────▼──────────────┐
│ broker.py    │  │ notify.py          │
│ paper/testnet│  │ /opt/chanlun-bridge/│
│ /live 下单   │  │ notify → dsh-go    │
└───────┬──────┘  └────────────────────┘
        │
┌───────▼──────────────────────┐
│ Binance 公开数据 CDN          │  data-api.binance.vision
│ K线缓存 data/qt.db            │  （国内可直连）
└──────────────────────────────┘
```

**为什么这样接**：监测项目已经把「缠论结构 + 信号质量 + 推送开关」做成稳定链路，
本系统只做「交易决策 + 风控 + 执行 + 对账」，两边解耦；监测服务重启/升级不影响持仓管理。

---

## 2. 快速开始（paper）

```bash
cd /root/workspace/chanlun-quant

python3 run.py doctor          # 自检：缠论服务 / 行情 / 通知桥 / 状态
python3 run.py signals         # 看监测服务最近信号
python3 run.py paper --once    # 跑一轮，打印账户与持仓
python3 run.py paper           # 常驻模拟盘（Ctrl-C 退出）
```

首次运行会在 `state/` 下建立账户（默认 1 万 USDT 模拟资金），
状态写入 `state/state.json`，人看的快照在 `state/status.json`。

```bash
python3 run.py status          # 账户/持仓/信号源健康
python3 run.py kill            # 紧急停止：平仓 + 禁止开新仓
python3 run.py unkill          # 解除
```

> `kill` 只影响自动交易；不会动你在交易所的其它资产。

---

## 3. 策略口径（当前 MVP）

### 信号映射

| 方向 | 信号 kind | 动作 |
|---|---|---|
| 开多 | **`seg_buy1/2/3`（段级一/二/三买）** | 市价买入（仅当空仓） |
| 平多 | **`seg_sell1/2/3`（段级一/二/三卖）** | 市价卖出 |
| 保护性平仓 | 无（只认段级买卖点 + 止损/止盈/超时） | — |

- 只交易**监测服务实际推送过**的信号（`pushed=yes`），与你在通知里看到的一致；
- 只做现货多头；同一标的不会同时开两仓；卖出信号只平仓、不反手做空；
- 信号必须在有效期内（默认 900 秒）且 K 线已收盘，避免追历史消息。

### 风控（默认值，`config.json` 可调）

| 项 | 默认 | 说明 |
|---|---|---|
| 单笔风险 | 0.5% 权益 | 按「入场价 − ATR14×2.5」的止损距离计算仓位 |
| 信号权重 | 一类 0.75 / 二类 1.0 / 三类 0.5 | 买卖对称；其他 kind 默认 0.5；实际数量 = 风险预算 ÷ 止损距离 |
| 单品种权重上限 | 2.0 | 同一品种多次加仓后的风险权重合计 |
| 总风险上限 | 2.5% 权益 | 所有持仓当前止损距离对应的风险合计 |
| 加仓 | 最多 2 次 | 同向新信号、浮盈 0.5–1.5R、间隔 300 秒；每次预算 = 基础风险 × 信号权重 × 0.5；止损只能收紧，不在亏损时加 |
| 反向信号 | 只减不反手 | 按权重比例减仓，单次最多减 50%；清空后才进入冷却 |
| 单仓上限 | 20% 权益 | 防单一标的过度集中 |
| 总敞口上限 | 60% 权益 | 持仓市值之和 |
| 最大持仓数 | 5 | 同时最多 5 个标的 |
| 单日亏损上限 | 2% | 触发后市价清仓并暂停到 UTC 跨日 |
| 冷却 | 30 分钟/标的 | 平仓后不立刻重进 |
| 每日开仓次数 | 10 | 扩池后每日最多 10 笔新开仓 |
| 止盈 | 2R + 分批 | 到 1R 减首次开仓数量的 25%、1.5R 再减 25%，剩余 50% 继续按 2R 或追踪管理；同根 K 线止损优先 |
| 移动保护 | **stage075** | 0.75R 移到含费净保本+1bp；1R 后按最高水位回撤 0.75R 追踪。可改 `none` / `be` / `trail`（1R 保本、1.5R 后 +0.5R） |
| 超时 | 15m 48h、1h 96h、4h 168h | 与项目 `MAX_HOURS` 对齐 |

**三道总闸**：
1. `state/KILL` 文件存在 → 平仓并停止开新仓；
2. 单日回撤 ≥ 上限 → 清仓 + 暂停；
3. 下单结果未知（超时/网络中断）→ 立即暂停，**不盲目重试**，人工核对后
   `python3 run.py unhalt` 恢复。

---

## 3.5 实测回测结论（务必读）

用信号库现有 **2026-11-01 ~ 11-26（约 25 天）** 的真实信号做了无未来函数回测
（详见 `reports/backtest.md`，`python3 scripts/run_backtest.py` 可复现）：

| 口径 | 结果 |
|---|---|
| 交易数 | 46 |
| 胜率 | 23.9% |
| 期望 R / 笔 | **-0.63** |
| 总收益 | **-4.46%** |
| 最大回撤 | 4.52% |
| 同期等权买入持有 | -18.51% |

- 这个结果**说明当前「所有买点/背驰信号 + ATR 止损 + 2R 止盈」的朴素规则没有正期望**；
  它跑赢买入持有（相对 +14.05pp），主要是因为大部分时间空仓，而不是因为信号本身能赚钱。
- 按信号类型拆：`zone_bot`（片区底背离）贡献了主要亏损（33 笔，期望 -0.77R）；
  去掉它后剩 15 笔、期望 -0.22R、收益 -0.62%。样本太小，仍不能证明正期望。
- 参数网格 26 组**全部为负**；最好的一组（rr=1.5 / atr=2.0）也只有 -3.93%。**不要因为网格前几名就上真钱。**
- 2026-11-27 扩池（15 个现货标的、15m）后，新标的历史上没有被监测过的信号，无法回测；
  旧结论（无正期望）不被扩池改变，需要等新的 paper 样本。
- 因此本系统默认 **paper**，定位是「信号 → 风控 → 执行 → 通知」的**基础设施 + 样本收集器**；
  等 paper 累积到足够长的样本外数据，再评估是否调整信号过滤/出场规则。

> **2026-12-03 起进一步收紧：只做段级 1/2/3 买卖点**，笔级（`buy1/2/3`、`sell1/2/3`）全部忽略。
> 历史：2026-11-28 起只做结构买点；`zone_bot`、`bot`、`seg_bot`、`seg_win_bot`、`seg_fill_buy`
> 仍会收到告警和写日志，但**不自动开仓**。详见 3.59。

---

## 3.55 标的池与周期（2026-11-27 扩容）

按用户要求把交易池扩大、并改为 **15 分钟为主周期**：

- **量化侧**：`universe.intervals = ["15m"]`（只交易 15m 信号），`max_symbols=30`；
  最大持仓 3 → **5**，每日开仓上限 6 → **10**；单笔风险/总敞口/日亏上限不变。
- **监测侧**：缠论监测服务原本只监控 7 个组合（6 个标的），已扩到 **19 个组合 / 18 个标的**：
  新增 `ZECUSDT、SOLUSDT、XRPUSDT、NEARUSDT、BNBUSDT、HYPEUSDT、UNIUSDT、TRXUSDT、
  DOGEUSDT、SUIUSDT、LTCUSDT、LINKUSDT` 的 15m 周期。
- **可交易标的（Binance 现货）共 15 个**：
  `BABABUSDT、BNBUSDT、BTCUSDT、DOGEUSDT、ETHUSDT、HYPEUSDT、LINKUSDT、LTCUSDT、
  NEARUSDT、SOLUSDT、SUIUSDT、TRXUSDT、UNIUSDT、XRPUSDT、ZECUSDT`。
  `KORUUSDT / SOXLUSDT / ZHONGJIUSDT`（OKX 数据）继续监控告警，但不自动交易。
- 为了让监测服务接受 18 个标的，`/opt/chanlun/.env` 的 `MAX_MONITOR_SYMBOLS` 由 10 调到 30
  （原文件备份为 `.env.bak-quant-expand-*`），并重启了监测服务；当前 19 个组合均正常出结构，
  CPU 约 2%/进程，手机负载正常。
- **扩池不会改变旧回测结论**：新增标的没有历史信号样本，旧回测仍只覆盖 BTC/ETH/BABA；
  paper 数据需要从扩容后重新积累。

## 3.58 2026-11-27 参数调整记录

- **止损**：`ATR14 × 1.5` → **`ATR14 × 2.5`**（宽止损，降低 15m 噪音扫损）
- **止盈**：`2R` → **`3R`**（宽止损高盈亏比）
- **移动保护**：`none` → **`be`**（浮盈达到 1R 后把止损抬到成本价）
- 这些改动只影响**之后新开的仓位**；已有仓位在开仓时就固定了 stop/tp。
- 15m 样本回测（BTC/ETH/BABA，2026-11 约 4 周）里这组参数：
  **41 笔、胜率 22.0%、期望 -0.460R、收益 -4.02%、最大回撤 4.14%**——仍为负，
  只是比默认的 -0.771R 略好；不要把它当成“已优化”。
- 监测服务的双模式守护在 21:44 自动切到「合约模式」，把新增的现货标的停掉了；
  因为量化只做 Binance 现货，已改成 **`MODE_LOCK=spot` 锁定现货**，并给
  `/opt/chanlun/mobile/dshgo/mode_manager.py` 增加了 `MODE_LOCK` 人工锁定支持
  （原文件与 `.env` 均已备份为 `*.bak-quant-*`）。需要恢复自动切换时：
  删除 `.env` 的 `MODE_LOCK` 行并执行 `bash /opt/chanlun/mobile/dshgo/ctl.sh restart`。

## 3.6 2 周 paper 运行（当前进行中）

用户选择：**先跑 2 周 paper 收集样本**。为此加了三块运维设施：

### 常驻与自启

```bash
bash scripts/paper_service.sh status   # 看 supervisor/engine 是否在跑
bash scripts/paper_service.sh start    # 启动（幂等）
bash scripts/paper_service.sh stop     # 停止
bash scripts/paper_service.sh restart  # 重启
```

- `scripts/paper_supervisor.sh` 在引擎退出后 10 秒自动重启并写 `state/paper.log`；
- `local-quant` dsh-go 插件在 **DSH 引擎启动时** 自动调用 `paper_service.sh start`
  （和 `local-chanlun` 的自启方式一致），所以 App/手机重启后也会自动恢复；
- 输入框上方会出现「量化 +x.xx% · n仓」胶囊，点开是原生面板（权益、持仓、交易统计、启停）。
- 插件源码备份在 `dsh-go-plugin/local-quant/`；已安装到 `~/.dsh/dsh-go/plugins/local-quant`，
  重装命令：`dsh plugin --profile web add ~/.dsh/dsh-go/plugins/local-quant`。

### 样本数据（自动追加，供事后研究）

| 文件 | 内容 |
|---|---|
| `state/equity.jsonl` | 每分钟净值快照（权益/现金/仓位数/日收益） |
| `state/signals.jsonl` | 每条新信号及处理结果（`opened` / `skip:*` / `closed:*` / `order_error`） |
| `state/events.jsonl` | 开平仓、风控事件 |
| `state/state.json` | 账户、持仓、成交、冷却、已处理信号 |

### 报告

```bash
python3 run.py report                 # → reports/paper-YYYYMMDD.md
python3 scripts/paper_report.py --print
```

报告包含：净值与最大回撤、逐日收益、交易统计（按信号/品种）、信号漏斗
（哪些信号被跳过、为什么）、当前持仓、样本是否足够的自动提示。

> 2 周后（或中途任何时候）跑一次报告；如果成交笔数仍 < 20，说明样本还不足，
> 不要因为短期盈亏改参数或上真钱。

## 3.9 每笔交易的 K 线快照

平仓时自动生成一份**交易全程 K 线图**，按笔存档：

- 图片：`reports/trades/<品种>_<入场ts>_<出场ts>.png`
- 原始数据：同名 `.json`（trade + 完整 K 线 + 当时参数 + 上下文完整度）
- 总览：`reports/trades/index.html`（按平仓时间倒序，手机直接翻）
- 台账：`reports/trades/trades.csv`（按交易时间排序，Excel/手机表格可看）
- 图上包含：**开仓前 90 根 + 交易期间 + 平仓后 90 根** K 线、MA5/10/20、成交量、
  入场/出场标记、止损/止盈线、持仓区间阴影；图下注有信号 ID、持仓时长、手续费
- 平仓瞬间先出初版（离场后 90 根还没走完，图上会标“待补全”）；等离场满 90 根后
  引擎自动重绘成完整版并更新 `snapshot_complete=true`。如果引擎停过，下次启动会补。

```bash
# 已经有没有图的旧成交时，补生成（先停服务避免并发写 state）
bash scripts/paper_service.sh stop
python3 scripts/backfill_snapshots.py
bash scripts/paper_service.sh start

# 手机浏览器翻看（另开终端；App 里打开 http://127.0.0.1:8779/trades/）
python3 run.py gallery
```

依赖：`Pillow`（本机已装）。没有 Pillow 时快照会自动跳过，不影响交易；
安装：`pip install pillow`（或 `pip install -r requirements-optional.txt`）。
快照失败只记日志，不会影响下单/平仓。

### 原生 App 入口

量化交易面板底部新增 **「历史」** 按钮 → 打开「交易历史」原生面板：

- **最近 12 笔 K 线图直接显示在面板里**（开单前 90 根 + 全程 + 离场后 90 根），
  点图片进 App 全屏查看器，长按可保存
- 每张图下方标注离场时间、品种、盈亏、完整/待补全
- 「复制复盘链接」→ `http://127.0.0.1:8779/trades/`（完整画廊/台账）
- 「返回量化」回到权益/持仓面板

### 原生 App 入口

- 输入框上方新增独立 **「历史」** 按钮（来自 `local-quant-gallery` 插件）
  → 打开「交易图谱」面板，**直接显示最近交易的 K 线图网格**
- 点图全屏查看，长按保存；图片随平仓自动加入
- 量化交易面板的「历史」按钮在重启 App 引擎后也会变为同样的图片网格

### 复盘入口（常驻）

- 手机浏览器：**http://127.0.0.1:8779/trades/**
- 总览：`reports/trades/index.html`
- 台账：`reports/trades/trades.csv`
- 单笔：`reports/trades/<品种>_<入场ts>_<出场ts>.png` + `.json`

画廊服务由 paper supervisor 自动拉起，也可以手动控制：

```bash
bash scripts/gallery_service.sh status|start|stop
```

（端口 8779 只监听本机；手机 App / 浏览器直接打开即可。）

## 3.59 2026-11-28：只做结构买点

用户复盘 UNIUSDT 那笔 `zone_bot` 开仓后确认：**片区背离是预警，不是买点**。现改为：

- 开仓白名单只保留 **`buy1 / buy2 / buy3 / seg_buy1 / seg_buy2 / seg_buy3`**
  （一/二/三买及段级版本，均基于笔/段结构）；
  ⚠️ **2026-12-03 进一步收紧为只做段级 `seg_buy1/2/3`，笔级已忽略，见 3.63。**
- `zone_bot`、`bot`、`seg_bot`、`seg_win_bot`、`seg_fill_buy`、`zone_top` 等仍会：
  - 进通知；
  - 写 `state/signals.jsonl`（outcome=`skip:kind_not_mapped`）；
  - **但不再开仓**；
- 平仓信号不变（所有卖点/取消/止损/止盈/超时都继续生效）。

⚠️ 代价：结构买点很稀疏。旧 15m 样本中 `zone_bot` 62 条，而 `buy3/seg_buy1/buy2` 合计仅 12 条；
paper 可能几天没有一笔新开仓。这是“宁缺毋滥”的取舍，不是系统故障。

## 3.60 进场 = 继承监控服务的买卖点预警

本系统**不自己计算缠论结构**，进场信号全部继承本机缠论监测服务：

```
监测服务（/opt/chanlun）：笔/段/中枢 → 结构买卖点 → signals 入库 → 推送
        ↓  GET /api/m/signals?pushed=yes
chanlun-quant：白名单/周期/时效/标的池 → 风控 → 市价执行
```

**继承的部分**
- 信号类型与方向：只把**段级** `seg_buy1/2/3` 当开仓信号，`seg_sell1/2/3` 当平仓信号；
  笔级 `buy1/2/3`、`sell1/2/3` 一律不下单；
- 信号产生时间：监测服务在 K 线收盘后生成，本系统在几十秒内执行；
- 推送门槛：只消费 `pushed=yes` 的信号，所以监控端的预警通道开关、通知桥健康
  会直接影响自动交易（桥断了就收不到 `pushed=1`，也就不会开仓）。

**本系统自己加的部分**
- 只做 Binance 现货、只做 15m、标的池/时效过滤；
- 仓位（单笔 0.5% 风险）、ATR×2.5 止损、3R 止盈、1R 保本、48h 超时；
- 单日亏损/持仓数/敞口/kill 等安全闸门。

**预期**
- 结构买点很稀疏：截至 2026-11-28，15m 现货结构买点最近一条是 **11-08**；
  换池子后新标的需要时间积累结构，paper 可能连续多日甚至数周没有开仓，这是正常的。
- `zone_bot` 等预警仍会进通知和 `state/signals.jsonl`，只是不下单。

## 3.61 2026-11-30：打开正式买卖点通道

排查“为什么有这么多买卖点通知却不建仓”时发现：监控端 `alert_settings` 在 11-28 09:33
被一次全量写入重置成了「只开段系统」——`buy1/2/3`、`sell1/2/3`、`div`、`zone` 全是 0，
只剩 `seg_bp_alert` / `seg_div_alert` 开着。所以手机看到的大量通知其实是段系统的
**暂定预警/作废**（而且多是 KORU/SOXL 这类非现货标的），正式买卖点根本没推送。

已通过监控 API 打开：

- `buy1_alert / buy2_alert / buy3_alert` = **开**
- `sell1_alert / sell2_alert / sell3_alert` = **开**
- `seg_bp_alert / seg_div_alert` 保持开；`div/zone/fill` 保持关闭
- 这样自动交易在 `pushed=yes` 下能收到正式的笔级买卖点；KORU/SOXL 仍被现货池排除

`python3 run.py doctor` 现在会打印买点/卖点/段买卖点通道状态；**所有买点通道全关时会标红**，
避免再次出现“通知很多但系统收不到信号”的静默失效。

## 3.62 2026-11-30：暂定买点 → 确认层

用户要求不等监控的最终确认，但也不能见到“暂定预警”就冲。新增 `cqt/tentative.py`：

**数据源**：监控端本地通知 JSON（`/opt/chanlun-bridge/notify`、`sent`），
监听"暂定预警"里**段级、买方向**的 `seg_buy1/2/3`；笔级 `buy1/2/3` 的暂定预警不参与。
不解析日志、不改监控代码。

**确认规则**（全部可配置，`config.json` → `tentative`）：

1. 暂定买点出现后，等到信号 K 线收盘后再数 `confirm_bars` 根（2026-12-20 起默认 0 根，触发 K 线收盘即入场；见 3.88）；
2. 期间最低价不能跌破信号价（`break_tol_pct`，默认 0）；
3. 最新收盘必须高于信号价 `min_break_pct`（默认 0.1%）；
4. **必须有“新鲜、贴近信号价”的确认底分型**（`require_fractal=true`）：
   - low 低于左右邻居（标准三根分型；右侧已收盘）；
   - 分型低点与信号价偏差 ≤ `fractal_price_tol_pct`（默认 0.3%）；
   - 分型距入场 ≤ `fractal_max_age_bars`（默认 4 根，15m 约 1 小时）；
   - 几小时前的旧分型不能拿来当本次入场依据；
5. 可选 `require_above_signal_high=true`：收盘还要站上信号 K 线高点（默认 false）；
6. 等待期间若收到该点的「已作废 / 已撤销」通知，直接删除，不进场；
7. 超过 `max_age_bars`（默认 8 根）仍不确认则放弃。

确认通过后走**和普通信号完全相同**的 `_try_open`：仓位/ATR×2.5 止损/3R 止盈/1R 保本/
冷却/单日风控全部一致；交易记录和 K 线快照会带 `origin=tentative`。

补充：笔级暂定通知里没有「信号K线」字段，按「触发时间 − 5 秒」归到所属 K 线
（`bar_estimated=true`）；段级通知有明确信号 K 线，直接用。标题带
`方向冲突` 的暂定买点默认跳过（`skip_direction_conflict=true`），需要强行参与可改成 false。

**限制**：解析依赖通知文件，通知桥停摆时这一层不工作；暂定信号本身质量参差，
这是 paper 阶段的实验通道，不保证盈利。`python3 run.py doctor` 可检查通知队列是否正常。

## 3.63 2026-12-03：只做段级 1/2/3 买卖点

用户明确要求：**段的 1/2/3 买卖点都做，笔级一律忽略**。当前配置：

| 项 | 当前值 |
|---|---|
| 开多吃 | `seg_buy1`、`seg_buy2`、`seg_buy3` |
| 平多 | `seg_sell1`、`seg_sell2`、`seg_sell3` |
| 忽略 | `buy1/2/3`、`sell1/2/3`、`seg_fill_*`、`zone_*`、`bot/top` 等 |
| 保护性离场 | 停止/止盈/超时（不靠 zone 取消） |

说明：

- 本系统是 **Binance 现货、只做多**。段卖点只能用来**平掉已有多头**，不能开空；
  若要做空/双向，需要另外接合约执行层；
- 笔级信号仍会由监控推送、写入 `state/signals.jsonl`（`skip:kind_not_mapped`），
  只是不会触发下单；
- 当前持仓 LINKUSDT 是 `seg_buy1`，在本次规则内保留；
- 暂定确认层也只监听段级 `seg_buy1/2/3`，笔级暂定预警不参与。

## 3.64 2026-12-03：合约双向模式（paper）

用户要求「段的 1/2/3 买卖点都开单，笔的忽略」，并升级为合约双向。当前配置：

```json
{
  "market_type": "futures",
  "mode": "paper",
  "futures": {"leverage": 3, "fee_rate": 0.0005}
}
```

规则：

- `seg_buy1/2/3` → 开多；`seg_sell1/2/3` → 平多并反手开空；
- 同一标的只持一个方向；反向信号先按市价平掉旧仓（`reason=flip`），再开新方向；
- 逐仓保证金：3x，单仓保证金 ≤ 权益 20%，总保证金 ≤ 权益 60%（沿用 `risk.max_position_pct` /
  `max_gross_exposure_pct` 作为保证金口径）；
- 风险预算仍按 0.5%/笔，止损 ATR×2.5；2026-12-27 起 paper 使用 2R 止盈、
  `trailing=stage075`（0.75R 净保本+1bp，1R 后回撤 0.75R 追踪）；旧口径 `trailing=be` 仍可切换；
- 手续费 0.05%/边；资金费率暂未模拟；强平价未单独模拟（3x + 近距离止损先触发）；
- 暂定确认层在合约模式关闭（暂定卖点解析未实现），只做监控**最终段信号**。

网络与执行层现状：

- 本机 `fapi.binance.com` 直连 **不可达**（curl 000）；
- `testnet.binancefuture.com` 可达（ping 200），但合约 testnet/live 下单接口尚未接入，
  需要 API Key 与签名执行层；
- 当前只跑 **paper 合约模拟**，行情用现货最新价近似；`mode=testnet/live` 启动会明确报
  `futures_testnet_not_implemented`，不会误下真单。

迁移说明：

- 切换到合约前，已用 kill 开关把原现货 LINKUSDT 持仓平掉，避免同一 state 混用两种保证金口径；
- 历史 4 笔仍保留在画廊/台账，方向列旧交易为 `long`；
- 回测仍只支持现货多头，`run.py backtest` 在 futures 配置下会拒绝执行。

## 3.65 2026-12-08：段 1/2/3 类买卖点（双向）+ 为什么之前一直不开仓

排查结论（用户问"这么多信号为什么不开仓"）：

1. **监控的 `signals` 表里没有最终段买卖点**：`/api/m/signals?pushed=yes` 只有 59 条，
   全是 2026-11-28 之前的 `zone_*`（片区背离），而开仓白名单只收 `seg_buy/sell1..3`
   → 引擎永远匹配不到 → 0 笔；
2. 段买卖点在监控里**只以"暂定预警/已作废/已撤销"通知形式出现**，
   最终确认版本并不入库（`/api/segpoints` 是唯一来源，但它是逐根回放产物）；
3. 切合约双向时把暂定确认层关了（代码里 futures 直接 return），于是彻底静默。

现在的做法（不再轮询重型接口）：

- 数据源：监控通知 JSON（`/opt/chanlun-bridge/{notify,sent}`），零服务压力；
- 只认**段级** `seg_buy1/2/3`（做多）与 `seg_sell1/2/3`（做空），笔级一律忽略；
- 确认规则（双向对称；2026-12-20 起改为触发即入场，见 3.88）：
  · 默认 `confirm_bars=0`：信号 K 线收盘即确认，不再等两根；
  · `require_monitor_fx` 仍保留（默认 true）：必须命中监控结构 fx；
  · 收到"已作废/已撤销"立即放弃；
  · 如需恢复等待确认，把 `confirm_bars` 调回 1~12，原价格/分型条件自动生效；
- 合约模式下买点开多、卖点开空，反向信号自动反手（先平后开）。

⚠️ `segpoints` 轮询默认关闭：`/api/segpoints` 每次要现算尾部回放
（冷快照实测 20~25s CPU），连发会把监控所有接口拖到超时（实测 19:40 整站卡死）。
只有确实需要"最终段点"时才在 `config.json` 打开 `segpoints.enabled`，
并把 `symbols_per_cycle` 降到 1、`poll_seconds` 提到 300 以上。

## 3.66 2026-12-08：图表实时仓位线

需求：在手机 K 线图上直接看到**当前持仓**——成本线、止损、止盈、进场 K 线。

链路（全程只读，不增加监控压力）：

```
state/status.json  ← 引擎每轮写
      ↓ chartapi GET /api/m/positions（读文件，0ms 级）
图表页 posbar 一行 + canvas 叠层
```

- 引擎 `_write_status` 新增 `entry_ts / origin / max_hold_seconds`；
- chartapi `mobile.py` 新增 `/api/m/positions`（默认读
  `/root/workspace/chanlun-quant/state/status.json`，可用 `CQT_STATUS_PATH` 覆盖）；
  引擎没跑 → `available=false`；状态超 3 分钟 → `stale=true`；
- 图表页新增：
  · 顶部**持仓条**：方向/杠杆、成本、现价、浮盈亏、止损、止盈、持仓时长；
    **每个 chip 都可点** → 跳到该持仓自己的品种+周期（不是当前图的周期）；
  · 量化交易原生面板的持仓行也可点 → 发一条直达通知，点通知进对应图表；
  · 图上**三条线**：成本线（蓝实线 + **实底高亮标签**「成本 47801.49」）、
    止损（红虚线）、止盈（绿虚线），标签贴左边缘并按 y 自动错开 ≥14px；
  · **进场 K 线**：空心框圈住那根 K 线 + 贯穿全高的竖虚线 +
    顶部「进场 20:00」时间标签 + 实体旁「开多/开空」小标签 + 指向箭头；
  · **盈亏色带**：从进场那根到最右、成本价与现价之间的半透明区域（盈利绿/亏损红）；
  · 每 5 秒独立刷新（与 K 线自动刷新解耦），切品种时立即重取；
  · 当前品种没持仓时，显示「其他持仓」可点跳转。

## 3.67 2026-12-08：退出规则改为「只管止盈止损」+ 人工平仓通道

用户口径（2026-12-08）：

1. **不设最长持仓**，只靠止盈/止损离场；
2. **接受止损滑点**（实测 -1.10R，paper 按 2bps 模拟，不额外补偿）；
3. 点位被作废的持仓要**主动平掉**。

改动：

- `risk.max_hold_hours = {}`（空 = 不设超时）；`exit_reason` 里
  `max_hold_seconds <= 0` 直接跳过 timeout 判断；
- `tentative.exit_on_void = true`：同品种同类型（或价格 0.3% 内）的点位
  收到「已作废/已撤销」→ 以 `reason=void` 市价离场；
- 新增人工平仓通道：

```bash
python3 run.py close NEARUSDT --reason void   # 指定品种
python3 run.py close --reason manual           # 平掉全部
```

  实现方式：写 `state/manual.json`，引擎下一轮（≤20 秒）读取并市价平仓，
  然后删除命令文件。这样不需要第二个进程去碰 `state.json`（引擎持有锁）。

实测：NEARUSDT 的段三买点位在 23:20 被监控标「已作废」，
23:52 用 `close` 平掉，`-22.02 USDT / -0.44R`，快照已生成。

## 3.68 2026-12-09：入场必须以监控 fx 为准 + 结构截图

用户复看截图指出"没有分型"。复查确认：**历史 6 笔 + 测试 ETH 全部没有
监控 `/api/structures` 认可的 fx**。根因是旧暂定层用原始三根 K 线 low/high
当分型，和监控的笔/段分型（含包含处理）不是一回事。

修正：

- `tentative.require_monitor_fx = true`：确认候选后必须再查 `/api/structures`；
  买点要 `bot`（兼容 `bottom`）、卖点要 `top`，距信号 K 线 ≤4 根、价差 ≤0.3%、不得用未来分型；
  取不到/不匹配 → `skip:no_monitor_fx`。
- 开仓记录 `signal_bar_ts / signal_price / entry_fx_*`，平仓写入 Trade。
- 交易图 `<trade_id>.png` 直接叠加**段（蓝线）+ 段中枢（绿框）**；
  另存 `*_structure.png`（仅 K 线 + 段 + 段中枢，画面中心=入场时间），
  底部明确写「监控分型：找到/未找到」。
- 画廊加徽章、台账加「监控分型」列；历史 7 笔已全部重绘，均标「无监控分型」。
- 详细审计：`reports/entry-audit-20261209.md`。

## 3.69 2026-12-09：放开全部监控标的（含 OKX 合成）与全部周期

用户要求"模拟交易里所有监控信号都要做，不要只做币安现货"。

改动：

- `universe.intervals` 扩到
  `1m / 3m / 5m / 15m / 30m / 1h / 2h / 4h / 6h / 1d`；
- `universe.symbols` 留空（自动跟随监控 targets），`max_symbols=40`；
- 行情 `Market` 增加 chartapi 回退：
  · 币安没有的标的（`KORUUSDT / SOXLUSDT / ZHONGJIUSDT`，监控用 OKX 合成数据）
    自动改走本机 `http://127.0.0.1:8765/api/klines`；
  · 价格从 `/api/m/overview` targets 取；
  · `symbol_info` 对这类标的返回 paper 合成规则（step/min 0.001，最小名义 5 USDT）；
- 因此标的池现在包含 19 个品种（15 币安现货 + KORU/SOXL/ZHONG），
  并且 5m/30m/4h 等监控周期也会进交易链路。

边界：

- **KORU/SOXL/ZHONG 只能 paper**：它们是 OKX 合成标的，币安无法真实成交；
- 真实下单仍只支持币安现货，且当前网络出口在美国，`api.binance.com`/`fapi` 均 451；
- 信号类型仍按之前口径：只做段 `seg_buy1/2/3`、`seg_sell1/2/3`；笔级（buy/sell1/2/3）
  继续忽略。若要把笔级也全部做，需要再放开 `entry_kinds/exit_kinds` 并重做审计。

## 3.72 2026-12-09：持仓中主动调整止盈止损

自动开仓仍按既定规则（ATR14×2.5 止损、3R 止盈、1R 保本），但持仓期间允许人工改：

```bash
python3 run.py adjust ZHONGJIUSDT --stop 60.5 --take-profit 66.0
python3 run.py adjust BTCUSDT --stop 47500          # 只改止损
python3 run.py adjust BTCUSDT --take-profit 52000   # 只改止盈
```

- 写 `state/adjust.json`，引擎下一轮（≤20 秒）校验并生效；
- 多单：新止损必须 < 现价，新止盈必须 > 现价，且止损 < 止盈；
- 空单反过来；违反规则直接拒绝，不动原值；
- 数量不动；`1R 保本` 仍会自动把止损往有利方向推，不会因为人工设置而下移；
- 每次调整写进 `meta.manual_adjustments`，事件日志 `manual_adjust`，并发通知。

手机图表页也加了入口：持仓条最右侧「⚙️ 调止损/止盈」，
点开依次输入止损、止盈（留空=不改），后端走
`POST /api/m/positions/adjust`，同样落 `state/adjust.json`。
刷新页面加载 `chart.js?v=20261209a` / SW v32 后可见。

## 3.73 2026-12-09：修复暂定层覆盖反向仓位导致的日亏误判

暂定确认层此前在合约模式下直接 `_try_open`，反向信号会覆盖旧仓，
保证金被吞、权益瞬间下跌，触发 daily_loss 暂停。

- `_poll_tentative` 改为走 `_open_futures_side`（反向先平再开）；
- `_try_open` 增加同品种已有仓位的防御；
- 账务按 21:45 那笔 ZHONG 多单重建，现金回补 790.29，已恢复运行；
- 详细：`reports/incident-20261209-pause.md`。

## 3.74 2026-12-10 运行检查

- 08-10 当天 1 笔 LTC 空单，到 1R 后保本止损离场，-4.21 USDT（手续费）；
- 修复台账 `图/结构图/监控分型` 列错位；
- 保本止损改记 `trailing`；暂定开仓保留 `origin=tentative`；
- 详情：`reports/daily-audit-20261210.md`。

## 3.75 2026-12-10 预警对账

- 今日 8 条段类预警，1 笔开仓（LTC 空）有对应预警，品种/方向/信号价一致；
- 5 条被 `no_monitor_fx` 过滤；14:00 一条段顶背驰因缺「信号价」原被静默丢弃，
  已修解析器（回退当前价并标记 `price_source=current`），补登记后确认失败未开仓；
- 新增解析失败/确认失败事件记录；详见 `reports/reconcile-20261210.md`。

## 3.76 2026-12-15：移动止盈与收益统计

- 移动止盈：`risk.trailing="be"` 已启用；盈利达到 1R 时止损移到成本价；
  当前 BTC/LINK 持仓的止损已等于成本，DOGE 尚未到 1R。
  `trailing="trail"` 还支持 1.5R 后推 +0.5R，但当前没有开启。
- DSH Go「量化交易」面板新增：
  · 胜率 / 盈亏比 / 最大回撤 三个指标；
  · 最近 30 天「每日收盘权益」曲线（读 state/equity.jsonl，按天取最后一条）；
  · 明细加平均 R。
- 插件版本 0.5.0；lib 改动需要重启 DSH Go 引擎后生效。

## 3.77 2026-12-15：面板内精确到点位的止盈止损

「调整止盈止损」面板（v2）新增精确价格表单：

- 止损价 / 止盈价两个数字输入框，直接填具体点位；
- 点「保存精确价格」→ 写 `state/adjust.json` → 引擎下一轮校验并生效；
- 留空一个字段 = 保持该字段原值；
- 校验：多单止损 < 现价 < 止盈；空单止盈 < 现价 < 止损；数量不变；
- 原有 1R 保本 / 锁 0.5R / 2R / 3R 预设按钮保留，作为快捷方式。

插件版本 0.6.0；lib 改动需重启 DSH Go 引擎后生效。

## 3.78 2026-12-15：运行加固 + 缠论监控内置量化页

按方案顺序完成第一批：

### P0 运行加固
- **快照异步队列**：平仓/补全只入队，后台线程生成 K 线图与结构图；主循环不再等
  `chanlun_frame.py`（原来最坏 180s 会阻塞止损/止盈）。
- **信号后台拉取**：`/api/m/signals` 由后台线程取，主循环消费缓存；失败保留上次结果。
- **结构后台查询**：`/api/structures` 异步取 + 120s 内存缓存 / 15 分钟兜底；
  无结果时候选重试，不阻塞循环。
- **价格兜底**：行情失败时用上次成功价/成本价，失败后 10 秒内不重复请求；
  `default_market` 超时改为 5s × 2 次。
- 回归：`tests/test_snapshot_worker.py`、后台信号/价格兜底、快照异步测试。

### 量化页面融合（/m/）
- 新增底部「量化」tab：权益/今日/持仓/信号源、日收盘权益曲线、持仓卡片、
  交易统计（全部 + 有效正式单）、近期交易、近期信号处理、风控参数。
- 持仓卡片支持：跳转图表（拖动止损止盈）、**平仓（二次确认）**、
  **精确调整止损/止盈**（写 `state/adjust.json`）。
- 新增后端 `chartapi/mobile_quant.py`：
  `GET /api/m/quant/overview|trades|equity|alerts`、`POST /api/m/quant/close`；
  只读 state 文件、写命令文件，不 import 引擎。
- 统计“有效正式单”排除 `void / invalid_structure / kill / daily_stop / manual`。
- 组合风控：新增 `risk.max_same_direction=3`，同方向最多 3 仓（当前 3 多单即上限）。

### 版本
- `app.js?v=20261215d` / `sw.js` cache v36；刷新监控页后看到「量化」tab。

## 3.79 2026-12-15：继续运行优化（合并暂停）

用户口径（2026-12-15）：先不继续合并，本轮只做运行优化；已上线的监控量化页保留不动。

- **标的池后台刷新 + 磁盘缓存**（`state/universe.json`）：`_refresh_universe` 不再在
  主循环同步等 `/api/m/overview`；启动先用缓存，后台刷新，失败 60 秒重试。
- **标的池未就绪不消费信号**：`_poll_signals` / `_poll_tentative` 在 universe 为空时
  直接返回，避免 `_scan` 提前标记 seen 把新预警丢掉。
- **K 线 10 秒内存缓存**：候选确认与 `_try_open` 短时间内重复取同一
  symbol/interval 时复用；chartapi 回退超时 20s → 8s。
- **健康指标**：`status.health` 增加 loop_seconds / last_cycle_age /
  signal_cache_age / snapshot_pending / snapshot_attempts /
  structure_cache / price_failures。
- 回归：核心 83 项测试通过；引擎已重启，信号源 OK，3 个持仓保持。

## 3.80 2026-12-15：价格也改为后台取，主循环不再被行情卡住

- 真实客户端：`_mark_prices` 不再同步 `broker.price`；后台单线程取价，
  主循环只用最近一次价格/成本价；成功 2 秒后刷新，失败 10 秒退避。
- 启动时从 `state/status.json` 恢复上次持仓价，重启后第一轮就有可用价。
- 开仓成交后同步写入 `_last_prices`，避免首轮用成本价。
- 同步修复：`_poll_signals` / `_poll_tentative` 在标的池未就绪时不扫描/不标记 seen，
  防止后台刷新 universe 期间漏掉新预警。
- 实测重启后 `health.last_cycle_age` 约 20s，主循环正常，3 个持仓价格持续更新。

## 3.81 2026-12-15：监控优先级审计

- 量化进程 `nice 10`，监控/图表/看门狗 `nice 0`；
- 结构查询独立单线程池（同一时间最多 1 个 `/api/structures` 请求）；
- 信号、结构、价格、标的池、快照均后台化，主循环不等待 HTTP；
- 实测监控 API 在量化运行时仍保持健康（health 4ms / overview 24ms）；
- 详细：`reports/monitor-priority-audit-20261215.md`。

## 3.82 2026-12-16：信号页合并 + DSH 插件瘦身 + 剩余同步点

### 信号页合并
- `/api/m/quant/alerts` 返回引擎处理记录（含预警时间、标题、signal_bar、outcome）；
- 监控 `/m/` 的「信号」tab 新增「引擎处理 / 预警对账」区：监控信号列表 + 每条预警
  是否开仓/跳过（no_monitor_fx、max_same_direction、确认失败、解析失败等）；
- 量化页移除重复的「近期信号处理」卡片；
- 同一预警的 tentative/opened 用同一 key 去重，不再出现两行。

### DSH Go 插件瘦身（v0.7.0）
- 只保留输入框上方状态条（权益 / 仓位数）和「打开监控」动作；
- 点状态条或动作 → 发 localhost 通知，点通知打开 `http://127.0.0.1:8765/m/#/quant`；
- 移除 quant/history/adjust_list/adjust 四个面板，避免两套 UI/两套轮询；
- **需要重启 DSH Go 引擎**后生效。

### 剩余同步点
- `_refresh_universe`：后台刷新 + `state/universe.json` 缓存（已完成）；
- 开仓 K 线：`_try_open` 与暂定确认同用 `limit=240`，直接命中 10 秒内存缓存；
  候选确认的首次 K 线拉取仍是同步短超时（只在有候选时发生）；
- 健康检查：`run_forever` 增加慢循环检测（>60s 记录 `slow_cycle` 事件并限频告警），
  `status.health` 增加 `last_loop_elapsed`。

### 回归
- 全量 225 个测试通过（含快照网络测试的警告，但无失败）；
- 真机点击验收：手机锁屏，暂未完成（解锁后可继续点量化页/平仓/精确调整/图表拖动）。

## 3.83 2026-12-16：无障碍反复失效诊断

- 设备 vivo V2339A / Android 16；DSH Go 进程多次因低内存被系统回收
  （20:52、19:41、18:56 reason=3）；
- 无障碍服务随 App 进程断开；chartapi 也在 proot 内，同一时间短暂 Connection refused；
- 建议：设置 › 后台运行（电池优化/引擎通知/最近任务锁定）+
  设置 › 手机操控 › 更多设置 › 自动恢复无障碍；减少 Chrome 标签页；
- 自动恢复无障碍需要 root / Shizuku / 自连 ADB；本机均未配置，暂时授不了权；
- 优先用「设置 › 后台运行」+ vivo 电池白名单；要自动恢复则配置「自连 ADB」；
- 详细：`reports/a11y-offline-diagnosis-20261216.md`。

## 3.85 2026-12-17：监控 R121/R122 信号更新同步

- R121：盘整背驰候选独立为 `seg_cons_buy/seg_cons_sell`，监控不再推送；
  量化新增 `signals.ignored_kinds`，标题识别（含旧式「盘整背驰（=段一卖）」）
  后显式忽略，不误当一买/一卖，事件记 `skip:consolidation_not_trade`；
- R122：段背驰进入侧取连接段 A→B，只影响监控判定，通知/API 结构未变；
  量化 `ChanlunClient`、暂定解析、引擎循环回归正常；
- 当前空仓是监控判定「非趋势/无背驰」无新段类预警，不是引擎故障；
- 详情：`reports/monitor-signal-update-compat-20261217.md`。

## 3.86 2026-12-19：一单没开的根因（通知桥 sent 裁剪）+ 修复

- 监控今天产生 6 条段级三买暂定预警（ZEC 3m×4 / BABAB 15m / ZEC 15m）；
- 通知桥 `sent` 保留按文件名排序，200 个 `cqt-*` 把纯数字监控通知全部裁掉，
  量化 watcher 读不到，引擎事件只有 snapshot_done；
- 修复：`notify_bridge.py` 的 `_prune_sent` 改为按 mtime 保留最近 200 条；
  新增 `tests/test_notify_bridge_retention.py`；已重启监控/通知桥；
- 重启后新监控通知已保留在 sent（数字通知 0→1）；
- 旧预警不补做（多已过期/作废）；等新预警验证；
- 详情：`reports/no-trade-20261219-bridge-loss.md`。

## 3.87 2026-12-19：段背驰预警被误当段一卖（已修）

- 21:15 LINKUSDT 的 `段顶背驰（=段一卖）` 是 `seg_top` 背驰预警，不是
  `seg_sell1` 买卖点；量化标题匹配先命中「段一卖」，误登记成候选（因价格
  升破信号价被拒，未开仓）；
- 修复：标题先识别 `段顶/底背驰` → `seg_top/seg_bot` 并忽略；标题段一卖 +
  正文 `类型: 盘整背驰` 也降级为 `seg_cons_*` 忽略；`ignored_kinds` 增加
  `seg_top/seg_bot`；`side_of_kind` 修正 seg_top 为 sell；
- 监控 `alert.py`：盘整背驰标题不再写「=段一卖/一买」，趋势背驰保留；
- 回归：量化核心 84 项、监控通知桥 8 项通过；已重启；
- 详情：`reports/divergence-alert-misclassified-20261219.md`。

## 3.88 2026-12-20：取消 2 根确认，触发 K 线收盘即入场

- 用户要求：取消“2 根 K 线确认才入场”，改为“触发即入场”；
- `tentative.confirm_bars` 默认与线上配置改为 `0`：信号 K 线收盘
  （`bar_ts + 周期`）即确认，不再等后续 2 根；也不再要求期间不破信号价、
  最新收盘离开信号价 0.1% 或原始分型；
- 保留 `require_monitor_fx=true` 的监控结构 fx 闸门（12-09 用户要求的
  分型校验，不属于 2 根确认）；收到“已作废/已撤销”仍放弃/离场；
- `confirm_bars` 允许 0~12；调回 1~12 时旧的等待确认规则照常生效，可回退；
- 详见 `reports/immediate-entry-20261220.md`。

## 3.89 2026-12-23：候选结构强制刷新，缩短“监控已有分型、量化没拿到”的漏开

- 根因：chartapi `/api/structures` 有 15–60 秒缓存并采用 stale-while-revalidate，
  量化候选二次查询可能连续拿到旧结构，fx 未命中，重试 3 次后记
  `skip:no_monitor_fx`；实测 ZECUSDT 1m 普通查询 0.09s 返回旧结构，
  `refresh=true` 3.60s 返回新结构；
- `ChanlunClient.structures` 支持 `refresh`；候选确认路径请求
  `/api/structures?refresh=true`，按 (symbol, interval) 节流，间隔
  `max(30s, 周期)`，避免多个候选同时打满监控；
- fx 未命中时不再固定重试 2 次：在 `min(首次失败 + 300 秒, 候选 deadline)`
  窗口内保留重试并写回 `state/tentative.json`；窗口结束才记
  `skip:no_monitor_fx`；
- 保留 `require_monitor_fx=true`；chartapi TTL 未改，根治仍是监控侧统一
  结构源；
- 237 项测试全绿；paper 服务已重启；详见
  `reports/signal-skip-analysis-20261221.md` 末尾“落地”。

## 4. 模式与安全开关

| 模式 | 资金 | 需要什么 |
|---|---|---|
| `paper`（默认） | 模拟 | 无；行情走 `data-api.binance.vision` |
| `testnet` | 币安测试网 | `CQT_TESTNET_KEY` / `CQT_TESTNET_SECRET` 环境变量 |
| `live` | 真钱 | 环境变量密钥 + `execution.live_enabled=true` + `state/LIVE_ACK` 文件 |

```bash
# 测试网
export CQT_TESTNET_KEY='...'
export CQT_TESTNET_SECRET='...'
python3 run.py testnet

# 真钱（三重开关，缺一不可）
export CQT_LIVE_KEY='...'
export CQT_LIVE_SECRET='...'
# config.json: "live_enabled": true
printf 'I UNDERSTAND\n' > state/LIVE_ACK
python3 run.py live
```

- 密钥**只从环境变量读**，不写配置文件；通知/日志不打密钥。
- 当前手机网络下 `api.binance.com` / `fapi.binance.com` 直连不通（`data-api.binance.vision`
  与 `testnet.binance.vision` 可达）。真钱模式需要能访问 `api.binance.com` 的网络/VPN；
  若走代理，给 `HTTPS_PROXY` 环境变量即可（Python urllib 默认读取）。
- live 状态目录与 paper 分开更稳（例如 `CQT_CONFIG=config.live.json`，`state_dir` 不同）；
  引擎会拒绝用其它模式的 `state.json` 启动。

---

## 5. dsh-go 通知

`cqt/notify.py` 把消息写成 JSON 投到 `/opt/chanlun-bridge/notify/`，
已有的 `notify_bridge.py` 会转发到 DSH Go 手机桥 → 系统通知栏（高优先级带声音）：

- 开仓 / 平仓（含盈亏、R 倍数）；
- 单日亏损暂停、kill 开关、下单结果未知等风险事件；
- 点通知可直接打开监测服务的手机图表页。

> 如果通知桥没在跑：`ps aux | grep notify_bridge`；
> 桥会「发送成功才删队列文件」，所以引擎侧不会丢通知。

---

## 6. 回测

```bash
python3 run.py backtest            # 参数扫描 + reports/backtest.md
python3 run.py backtest --rr 2 --atr 1.5 --protect be
```

- 信号来自 `/opt/chanlun/data/monitor.db` 的 `signals` 表（目前样本 **2026-11-01 ~ 11-26**，约 4 周）；
- 严格无未来函数：信号 K 线收盘后，**下一根 open** 入场；止损/止盈用后续 bar 的 high/low；
- 指标：收益、最大回撤、胜率、盈亏比、期望 R、Sharpe、敞口、与买入持有对比；
- **样本很短**，结论只能当“可用性检查”，不能当长期收益预期；paper 跑起来后数据会持续累积。

---

## 7. 配置

主配置 `config.json`（首次运行自动从 `config.example.json` 复制）：

| 段 | 关键项 |
|---|---|
| `chanlun` | 监测服务地址、`pushed` 过滤、轮询间隔、信号最大年龄 |
| `universe` | 标的/周期白名单；留空 = 自动取监测 targets ∩ Binance 现货。当前 `intervals=["15m"]`、`max_symbols=30` |
| `signals` | 开/平/取消 kind 白名单、冷却、每日开仓上限 |
| `risk` | 单笔风险、仓位/敞口/持仓数、日亏上限、ATR、RR、移动保护、超时 |
| `execution` | 费率、滑点、testnet/live 端点与密钥环境变量名、live 开关 |
| `notify` | 通知队列目录、声音、状态页链接 |
| `backtest` | 信号库、样本区间、参数网格、报告路径 |

环境变量：`CQT_CONFIG`（配置路径）、`CQT_BINANCE`（行情源）、`CQT_NO_LEGACY=1`（不导入旧缓存）、
`CQT_TESTNET_KEY/SECRET`、`CQT_LIVE_KEY/SECRET`。

---

## 8. 目录与文件

```
cqt/
  config.py     配置与安全校验
  models.py     SignalEvent/Intent/Position/Trade/Fill
  chanlun.py    监测服务客户端 + 本地信号库读取
  market.py     Binance 公开行情 + SQLite K线缓存 + 交易规则
  indicators.py EMA/SMA/ATR/RSI
  rules.py      信号白名单 → 意图
  risk.py       仓位/止损/敞口/日亏
  engine.py     主循环、状态持久化、风控闸门
  broker.py     paper 撮合 + testnet/live 签名下单
  notify.py     dsh-go 通知桥
  backtest.py   信号驱动回测与参数扫描
tests/          单元测试（python3 -m unittest discover -s tests -v）
state/          账户状态、锁、日志、KILL 开关（不入库）
data/           K线缓存 qt.db（不入库）
reports/        回测报告
```

---

## 9. 已知限制

- 缠论信号库只有 4 周样本；策略参数未经历完整牛熊，**不要据此上真钱**；
- paper 成交按最新价+滑点模拟，和真实盘口/深度有差距（尤其小市值标的）；
- 现货只做多；不处理资金费率/合约；
- 监测服务停摆时不会开新仓，但已有持仓仍按止损/止盈/超时管理；
- live 的持仓以本地状态为准，启动时只打印交易所余额用于人工核对；
  跨设备/手工下单会造成口径漂移；
- 手机网络偶发 DNS 抖动：行情有缓存与重试，信号短时不可达只告警不开仓。

---

## 10. 测试

```bash
cd /root/workspace/chanlun-quant
python3 -m unittest discover -s tests -v
```

覆盖：信号解析、规则映射、仓位/止损/移动保护、日亏/持仓数/敞口闸门、
状态持久化与重启幂等、kill 开关、下单未知结果停机、broker 签名/精度/错误映射、回测无未来函数。

## 2026-12-24：止盈止损改为「盘中价格触及即触发（看影线 high/low）」
- 原先主循环只用 ticker 现价判断止盈止损，且持仓巡检 20 秒一轮：长上/下影线扫过止损/止盈后收回、
  或影线发生在两次取价间隙时会被漏掉。
- 现在 `_manage_positions` 除了按现价触发外，还会用最近 1m K 线（含正在走的未收盘根）的 high/low 判定：
  多单 `low <= stop` 触发止损、`high >= take_profit` 触发止盈；空单反之（`stop`/`trailing`/`take_profit` 标签不变）。
- 同根 K 线内顺序未知，采用保守口径：止损优先于止盈；trailing（保本/移动止损）只用该根之前的旧止损判触发，
  再根据 high/low 更新 trailing 供下一根生效（与回测 `backtest._bar_exit` 对齐）。只统计开仓后的新 1m K 线。
- 持仓期间主循环加密为每 3 秒一次轻量止盈止损巡检（信号/结构等完整轮次仍按 `loop_seconds=20s` 运行）；
  K 线高低点通过 keep-alive 直连 Binance `/api/v3/klines`，合约专属标的（KORU/SOXL/ZHONGJI）走 OKX USDT 永续 `candles`，
  失败回退本机 chartapi `/api/klines`（含 `live` 未收盘字段）。

## 2026-12-27：paper 切换阶段保本追踪（stage075）

- 依据 61 笔离线回放（[报告](reports/exit-replay-winrate-20261226.md)）和用户选择，paper 配置改为：
  `risk.take_profit_rr=2.0`、`risk.trailing="stage075"`、`risk.be_buffer_bps=1.0`；
  本次只改 `mode=paper`，没有启用实盘。
- `stage075` 口径：浮盈到 **0.75R** 时，把止损移到含开仓手续费、平仓手续费、平仓滑点的
  **净保本价 + 1bp**；浮盈到 **1R** 后，按最高水位回撤 **0.75R** 动态追踪（空单用最低水位），
  只向有利方向移动；止盈由 `take_profit_rr` 决定（当前 2R）。
- 旧的 `none` / `be`（1R 保本）/ `trail`（1R 保本、1.5R 后 +0.5R）保留可切换。
- 2026-12-27 01:55 已重启 paper 服务（engine=17971）。现有 DOGEUSDT 持仓保留人工设置的
  止盈 0.051606；它若达到 0.75R，止损会按新 `stage075` 规则管理。新开仓按 2R 止盈。
- 验证：`python3 -m unittest discover -s tests` 共 296 项通过；`stage075` 的净保本价、
  多/空方向、最高水位追踪由新增单测覆盖。

## 2026-12-27：分仓、加减仓与分批止盈（paper）

按[分仓与加减仓设计](reports/position-scaling-design-20261227.md)的默认方案落地，**只改 paper，没有启用实盘**。

- 一个品种仍只保留一个净仓位，用 `legs` 记录每次入场来源、权重和成本；不做多空同时持仓。
- 开仓按信号权重分配风险预算：`seg_buy1/sell1=0.75`、`seg_buy2/sell2=1.0`、
  `seg_buy3/sell3=0.5`，其他 kind 默认 0.5。
- 同向新信号可加仓（最多 2 次，浮盈 0.5–1.5R，间隔 300 秒，每次预算 = 基础风险 × 权重 × 0.5）；
  止损只能收紧，单品种权重上限 2.0、总风险上限 2.5% 权益。
- 反向信号默认只减不反手：按权重比例减仓，单次最多 50%；清空后才进入冷却。
- 分批止盈：1R 减首次开仓数量 25%、1.5R 再减 25%，剩余 50% 按 2R / `stage075` 管理。
- 暂定点作废只平掉匹配 leg，不再整仓清空；人工命令新增 `action=reduce`（`pct`/`qty`）、
  `action=add`（`quote`/`qty`）、`action=close`，旧的 `{"symbols":[...]}` 全平保留。
- `status.json` 同时输出成交级 `trades` 和持仓级 `episodes`；主口径用
  `win_rate_main` / `profit_factor_main` / `avg_r_main`（等价于 `episode_*`），
  `win_rate` 仍保留为成交级执行明细。
- 验证：全量 `326` 项单测通过；paper 服务于 2026-12-27 14:22 重启
  （最终 supervisor=3787 / engine=3810），当前空仓，新参数已写入 `state/status.json`。
- 下一步：先观察 30–50 个 episode，再评估权重和分批比例；`run.py` 的 `reduce/add`
  CLI、回放脚本的加仓/反向减仓尚未接入，先不动。
