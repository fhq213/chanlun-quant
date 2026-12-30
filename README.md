# chanlun-quant · 缠论信号量化自动交易

基于缠论买卖点信号（笔/段买卖点、背驰等）的加密货币自动交易系统，支持 Binance **现货与合约**，默认运行在 **paper 模拟盘**（真实行情、模拟成交），也支持 `testnet` 和 `live`。

> ⚠️ **免责声明**：本项目仅供学习与研究，不构成投资建议。加密资产波动极大，自动交易可能导致本金损失。`live` 实盘默认关闭，开启前请先充分运行 `paper` 或 `testnet`，并自行承担风险。

## ✨ 主要功能

- **纯 Python 标准库**：核心引擎零第三方依赖（Python 3.10+），Linux / Windows / macOS / Android proot 均可运行。
- **多信号源**：
  - 对接同作者的 [chanlun-monitor](https://github.com/fhq213/chanlun-monitor) 缠论监测服务（HTTP API 或只读 `monitor.db`）；
  - 支持 HTTP 推送信号。
- **双市场执行**：现货 / U 本位合约（杠杆、保证金、多空双向）。
- **风控体系**：
  - ATR 动态初始止损（`atr_stop_mult`）；
  - 移动止损：支持 `stage075`（0.75R 保本 + 1R 后回撤 0.75R 追踪）；
  - 可关闭固定止盈（`take_profit_rr = 0`），只靠移动止损出场；
  - 可选分批止盈 `scale_out`、按浮盈加仓 `add`、同向持仓数/总敞口/单日亏损上限。
- **人工干预与分仓**：多腿（leg）持仓管理，支持手机端 / CLI 对持仓加仓、减仓、平仓、精确修改止损止盈。
- **自动复盘**：每笔平仓生成 K 线结构快照图（叠加买卖点、进出场标记），本地网页画廊随时回看。

## 🚀 快速开始

### 1. 环境要求
- Python **3.10+**
- 信号源：推荐配合 [chanlun-monitor](https://github.com/fhq213/chanlun-monitor)（默认监听 `http://127.0.0.1:8765`），或通过 HTTP 接口推送自定义信号

### 2. 克隆与配置

```bash
git clone https://github.com/fhq213/chanlun-quant.git
cd chanlun-quant

# 复制配置模板（真实 config.json 已被 .gitignore 忽略）
cp config.example.json config.json
```

编辑 `config.json`：
- `mode` 保持 `"paper"`（模拟盘，不会下真单）；
- `market_type` 选择 `"spot"`（现货）或 `"futures"`（合约）；
- `chanlun.api` 指向你的缠论监测服务地址（默认 `http://127.0.0.1:8765`）；
- `risk` 中按需调整止损倍数、止盈/追踪参数。

### 3. 运行

```bash
# 启动引擎（paper 模拟盘）
python3 run.py paper

# 查看状态 / 收益报告
python3 run.py status
python3 run.py report

# 本地复盘画廊（浏览器打开 http://127.0.0.1:8779/trades/）
python3 run.py gallery
```

服务启停脚本（后台 supervisor 守护）：

```bash
bash scripts/paper_service.sh start     # 启动
bash scripts/paper_service.sh status    # 状态
bash scripts/paper_service.sh restart   # 重启
bash scripts/paper_service.sh stop      # 停止
```

### 4. 人工命令（CLI）

```bash
python3 run.py close BTCUSDT                       # 平仓
python3 run.py add BTCUSDT --quote 100              # 加仓 100 USDT
python3 run.py reduce BTCUSDT --pct 0.25            # 减仓 25%
python3 run.py adjust BTCUSDT --stop 88000          # 调整止损（设止盈可用 --tp，0 表示不设）
```

### 5. 切换 testnet / live（谨慎）

在环境变量中设置密钥（**切勿写进代码或提交到 Git**）：

```bash
# 合约测试网
export CQT_FUTURES_TESTNET_KEY="..."
export CQT_FUTURES_TESTNET_SECRET="..."
# 合约实盘（还需 config.json 中 execution.live_enabled=true 并放置 state/LIVE_ACK）
export CQT_FUTURES_LIVE_KEY="..."
export CQT_FUTURES_LIVE_SECRET="..."
```

将 `config.json` 中 `mode` 改为 `"testnet"` 或 `"live"` 后重启服务。

## 🧪 测试

```bash
python3 -m unittest discover -s tests -q
```

## 📚 更多文档

- 详细架构、信号流、风控与插件说明：[`docs/DETAILED_DESIGN.md`](docs/DETAILED_DESIGN.md)
- 模块接口契约：[`INTERFACES.md`](INTERFACES.md)
- 离线回放止盈/止损规则：`scripts/replay_exits.py`

## 许可证

[MIT](LICENSE)
