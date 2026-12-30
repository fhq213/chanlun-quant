#!/usr/bin/env bash
# 交易复盘画廊服务控制：start / stop / restart / status
set -u
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SUPERVISOR="$BASE/scripts/gallery_supervisor.sh"
SPID="$BASE/state/gallery.supervisor.pid"
CPID="$BASE/state/gallery.pid"
URL="http://127.0.0.1:8779/trades/"

pid_alive() {
    [ -f "$1" ] || return 1
    local pid
    pid="$(tr -dc '0-9' < "$1" 2>/dev/null)"
    [ -n "${pid:-}" ] && kill -0 "$pid" 2>/dev/null
}

port_up() {
    curl -s -m 2 -o /dev/null "$URL"
}

start() {
    if port_up; then
        echo "already-running $URL"
        return 0
    fi
    mkdir -p "$BASE/state"
    setsid nohup bash "$SUPERVISOR" >/dev/null 2>&1 < /dev/null &
    sleep 1
    if port_up; then
        echo "started $URL"
        return 0
    fi
    echo "start-failed（看 state/gallery.log）"
    return 1
}

stop() {
    if pid_alive "$SPID"; then kill "$(cat "$SPID")" 2>/dev/null || true; fi
    if pid_alive "$CPID"; then kill "$(cat "$CPID")" 2>/dev/null || true; fi
    sleep 1
    if pid_alive "$CPID"; then kill -9 "$(cat "$CPID")" 2>/dev/null || true; fi
    rm -f "$SPID" "$CPID"
    echo stopped
}

status() {
    if port_up; then
        echo "running $URL"
    else
        echo "stopped"
    fi
}

case "${1:-status}" in
    start) start ;;
    stop) stop ;;
    restart) stop; sleep 1; start ;;
    status) status ;;
    *) echo "usage: $0 start|stop|restart|status"; exit 2 ;;
esac
