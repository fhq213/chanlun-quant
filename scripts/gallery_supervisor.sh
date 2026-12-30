#!/usr/bin/env bash
# 交易复盘画廊守护：静态服务 reports/，端口 8779。
# 由 gallery_service.sh start 以 setsid 方式拉起；进程退出 5 秒后自动重启。
set -u
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PIDFILE="$BASE/state/gallery.supervisor.pid"
CHILDFILE="$BASE/state/gallery.pid"
LOG="$BASE/state/gallery.log"
mkdir -p "$BASE/state"
echo $$ > "$PIDFILE"
echo "[gallery-supervisor] start $(date '+%F %T') pid=$$" >> "$LOG"
while true; do
    python3 "$BASE/run.py" gallery --port 8779 >> "$LOG" 2>&1 &
    child=$!
    echo "$child" > "$CHILDFILE"
    wait "$child"
    echo "[gallery-supervisor] exit code=$? at $(date '+%F %T')，5s 后重启" >> "$LOG"
    sleep 5
done
