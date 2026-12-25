#!/usr/bin/env bash
#
# labctl.sh - start, stop and inspect the lab (exchange + monitor) as
# background processes with pid files and logs.
#
# Usage: labctl.sh start|stop|restart|status|logs [exchange|monitor]
#
# Environment:
#   VW_RUN_DIR    where pid files, logs and the event log go (default: ./run)
#   VW_PROFILE    built-in settings to use: demo or default (default: demo)
#   VW_BIN        command that runs venuewatch (default: "python3 -m venuewatch")
#
# start brings the processes up in dependency order and returns only when
# each one answers a health probe, so a script that calls it can rely on the
# lab being ready. If a process does not become healthy, start prints the end
# of its log, stops whatever it had started and exits non-zero.

set -euo pipefail

RUN_DIR="${VW_RUN_DIR:-run}"
PROFILE="${VW_PROFILE:-demo}"
read -r -a VW <<<"${VW_BIN:-python3 -m venuewatch}"
START_TIMEOUT_S=15

usage() {
    sed -n '3,16p' "$0" | sed 's/^# \{0,1\}//'
}

pid_file() { printf '%s/%s.pid' "$RUN_DIR" "$1"; }
log_file() { printf '%s/%s.log' "$RUN_DIR" "$1"; }

# Print the pid of a running service, or fail. A pid file can outlive its
# process, so the pid must also still exist.
running_pid() {
    local file pid
    file="$(pid_file "$1")"
    [[ -r "$file" ]] || return 1
    pid="$(<"$file")"
    [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null || return 1
    printf '%s' "$pid"
}

probe() {
    local snapshot
    case "$1" in
        exchange) "${VW[@]}" inject --profile "$PROFILE" status >/dev/null 2>&1 ;;
        monitor)
            # Up means it has produced a first snapshot, not merely that the port is open.
            snapshot="$("${VW[@]}" status --profile "$PROFILE" --json 2>/dev/null)" || return 1
            [[ "$snapshot" == *'"gate"'* ]]
            ;;
    esac
}

start_one() {
    local service="$1" pid deadline
    shift
    if pid="$(running_pid "$service")"; then
        echo "$service already running (pid $pid)"
        return 0
    fi
    mkdir -p "$RUN_DIR"
    nohup "${VW[@]}" "$@" >>"$(log_file "$service")" 2>&1 &
    pid=$!
    printf '%s\n' "$pid" >"$(pid_file "$service")"
    deadline=$((SECONDS + START_TIMEOUT_S))
    until probe "$service"; do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "$service exited during startup; last log lines:" >&2
            tail -n 15 "$(log_file "$service")" >&2
            rm -f "$(pid_file "$service")"
            return 1
        fi
        if (( SECONDS >= deadline )); then
            echo "$service did not become healthy within ${START_TIMEOUT_S}s; last log lines:" >&2
            tail -n 15 "$(log_file "$service")" >&2
            stop_one "$service"
            return 1
        fi
        sleep 0.2
    done
    echo "$service started (pid $pid), log $(log_file "$service")"
}

stop_one() {
    local service="$1" pid waited=0
    if ! pid="$(running_pid "$service")"; then
        rm -f "$(pid_file "$service")"
        echo "$service not running"
        return 0
    fi
    kill -TERM "$pid" 2>/dev/null || true
    # Give it time to close sessions cleanly before forcing it.
    while kill -0 "$pid" 2>/dev/null; do
        if (( waited >= 50 )); then
            echo "$service ignored SIGTERM for 5s; sending SIGKILL" >&2
            kill -KILL "$pid" 2>/dev/null || true
            break
        fi
        sleep 0.1
        waited=$((waited + 1))
    done
    rm -f "$(pid_file "$service")"
    echo "$service stopped"
}

cmd_start() {
    start_one exchange exchange --profile "$PROFILE"
    if ! start_one monitor monitor --profile "$PROFILE" --event-log "$RUN_DIR/events.jsonl"; then
        stop_one exchange
        return 1
    fi
}

cmd_stop() {
    # Reverse order: stop the consumer before the thing it depends on.
    stop_one monitor
    stop_one exchange
}

cmd_status() {
    local service pid down=0
    for service in exchange monitor; do
        if pid="$(running_pid "$service")"; then
            echo "$service: running (pid $pid)"
        else
            echo "$service: stopped"
            down=1
        fi
    done
    if running_pid monitor >/dev/null; then
        echo
        "${VW[@]}" status --profile "$PROFILE" || down=1
    fi
    return "$down"
}

cmd_logs() {
    local service="${1:-monitor}"
    case "$service" in
        exchange|monitor) tail -n 40 "$(log_file "$service")" ;;
        *) echo "labctl: unknown service: $service" >&2; return 2 ;;
    esac
}

case "${1:-}" in
    start) cmd_start ;;
    stop) cmd_stop ;;
    restart) cmd_stop; cmd_start ;;
    status) cmd_status ;;
    logs) cmd_logs "${2:-}" ;;
    -h|--help) usage ;;
    *) usage >&2; exit 2 ;;
esac
