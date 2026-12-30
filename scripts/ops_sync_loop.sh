#!/usr/bin/env bash
# 人工操作数据集定时同步：每 15 分钟合并一次原始记录、补算价格路径。
# 由 paper_supervisor.sh 拉起；flock 保证只有一个实例。
set -u
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PIDFILE="$BASE/state/ops_sync.pid"
LOCKFILE="$BASE/state/ops_sync.lock"
LOG="$BASE/state/ops_sync.log"
INTERVAL="${CQT_OPS_SYNC_SECONDS:-900}"

mkdir -p "$BASE/state"
exec 9>"$LOCKFILE"
flock -n 9 || exit 0
echo $$ > "$PIDFILE"
SLEEP_PID=""
cleanup() {
    [ -n "${SLEEP_PID:-}" ] && kill "$SLEEP_PID" 2>/dev/null || true
    rm -f "$PIDFILE"
    exit 0
}
trap cleanup TERM INT

while true; do
    echo "[ops_sync] $(date '+%F %T') start" >> "$LOG"
    python3 "$BASE/scripts/ops_dataset.py" build --workers 2 >> "$LOG" 2>&1 || true
    echo "[ops_sync] $(date '+%F %T') done" >> "$LOG"
    sleep "$INTERVAL" &
    SLEEP_PID=$!
    wait "$SLEEP_PID" || true
    SLEEP_PID=""
done
