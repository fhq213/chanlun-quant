#!/usr/bin/env bash
# 2 周 paper 运行的守护循环：引擎退出后 10 秒自动重启。
# 由 paper_service.sh start 以 setsid 方式拉起；不要直接前台运行。
set -u
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PIDFILE="$BASE/state/paper.supervisor.pid"
LOG="$BASE/state/paper.log"
mkdir -p "$BASE/state"
echo $$ > "$PIDFILE"
echo "[supervisor] start $(date '+%F %T') pid=$$" >> "$LOG"
# 人工操作数据集定时同步（每 15 分钟，幂等）
SYNC_PID=""
cleanup() {
    [ -n "${SYNC_PID:-}" ] && kill "$SYNC_PID" 2>/dev/null || true
}
trap cleanup EXIT
trap 'cleanup; exit 0' TERM INT
bash "$BASE/scripts/ops_sync_loop.sh" >> "$BASE/state/ops_sync.log" 2>&1 &
SYNC_PID=$!
# 交易复盘画廊随 paper 服务一起常驻（幂等）
bash "$BASE/scripts/gallery_service.sh" start >> "$LOG" 2>&1 || true
while true; do
    python3 "$BASE/run.py" paper >> "$LOG" 2>&1
    echo "[supervisor] engine exit code=$? at $(date '+%F %T')，10s 后重启" >> "$LOG"
    sleep 10
done
