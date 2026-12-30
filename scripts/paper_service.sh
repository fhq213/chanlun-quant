#!/usr/bin/env bash
# paper 引擎服务控制：start / stop / restart / status
# - start 幂等；supervisor 负责引擎崩溃后自动重启
# - stop 只杀本项目的 supervisor / engine（按 pid 文件），不影响其它进程
set -u
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SUPERVISOR="$BASE/scripts/paper_supervisor.sh"
SPID="$BASE/state/paper.supervisor.pid"
EPID="$BASE/state/engine.pid"
LOG="$BASE/state/paper.log"

pid_alive() {
    [ -f "$1" ] || return 1
    local pid
    pid="$(tr -dc '0-9' < "$1" 2>/dev/null)"
    [ -n "${pid:-}" ] && kill -0 "$pid" 2>/dev/null
}

start() {
    if pid_alive "$EPID"; then
        echo "already-running engine=$(cat "$EPID")"
        return 0
    fi
    mkdir -p "$BASE/state"
    setsid nohup bash "$SUPERVISOR" >/dev/null 2>&1 < /dev/null &
    sleep 1
    if pid_alive "$SPID"; then
        echo "started supervisor=$(cat "$SPID")"
        return 0
    fi
    echo "start-failed"
    return 1
}

stop() {
    if pid_alive "$SPID"; then
        kill "$(cat "$SPID")" 2>/dev/null || true
    fi
    if pid_alive "$EPID"; then
        kill "$(cat "$EPID")" 2>/dev/null || true
    fi
    # 等 supervisor 收尾（它会清理 engine 与 ops_sync），超时则强制结束
    for _ in 1 2 3 4 5; do
        pid_alive "$SPID" || break
        sleep 1
    done
    if pid_alive "$SPID"; then
        kill -9 "$(cat "$SPID")" 2>/dev/null || true
    fi
    for _ in 1 2 3 4 5; do
        pid_alive "$EPID" || break
        sleep 1
    done
    if pid_alive "$EPID"; then
        kill -9 "$(cat "$EPID")" 2>/dev/null || true
    fi
    if pid_alive "$BASE/state/ops_sync.pid"; then
        kill "$(cat "$BASE/state/ops_sync.pid")" 2>/dev/null || true
    fi
    rm -f "$SPID" "$EPID" "$BASE/state/ops_sync.pid"
    echo stopped
}

status() {
    if pid_alive "$EPID"; then
        echo "running supervisor=$(cat "$SPID" 2>/dev/null || echo -) engine=$(cat "$EPID") ops_sync=$(cat "$BASE/state/ops_sync.pid" 2>/dev/null || echo -)"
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
