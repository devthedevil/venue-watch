#!/usr/bin/env bash
#
# preflight.sh - read-only pre-market check of a Linux host that receives
# multicast market data and holds exchange sessions.
#
# It looks for the settings that most often turn into packet loss or latency
# during the trading day, and reports each as PASS, WARN, FAIL or SKIP with
# the reason and the command that would fix it. It changes nothing.
#
# Usage: preflight.sh [-i IFACE] [-g GROUP]... [-m BYTES] [--json] [--strict]
#
#   -i IFACE    interface the feed arrives on (default: the default route's)
#   -g GROUP    multicast group that must already be joined; repeatable
#   -m BYTES    minimum acceptable net.core.rmem_max (default: 8388608)
#   --json      print results as a JSON array instead of text
#   --strict    exit non-zero on warnings as well as failures
#
# Exit status: 0 all clear, 1 a check failed (or warned, with --strict),
# 2 usage error.

set -uo pipefail

MIN_RMEM=8388608
IFACE=""
GROUPS_WANTED=()
JSON=0
STRICT=0

usage() {
    sed -n '3,19p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -i) IFACE="${2:-}"; shift 2 || { usage >&2; exit 2; } ;;
        -g) GROUPS_WANTED+=("${2:-}"); shift 2 || { usage >&2; exit 2; } ;;
        -m) MIN_RMEM="${2:-}"; shift 2 || { usage >&2; exit 2; } ;;
        --json) JSON=1; shift ;;
        --strict) STRICT=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "preflight: unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done

if ! [[ "$MIN_RMEM" =~ ^[0-9]+$ ]]; then
    echo "preflight: -m needs a number of bytes, got '$MIN_RMEM'" >&2
    exit 2
fi
if [[ "$(uname -s)" != "Linux" ]]; then
    echo "preflight: this script reads Linux /proc and /sys; found $(uname -s)" >&2
    exit 2
fi

# ---------------------------------------------------------------- results --

# One entry per check: status, name, detail and fix, joined by an ASCII unit
# separator so that no text a check prints can be mistaken for a delimiter.
SEP=$'\x1f'
RESULTS=()
PASSED=0 WARNED=0 FAILED=0 SKIPPED=0

record() {
    local status="$1" name="$2" detail="$3" fix="${4:-}"
    RESULTS+=("${status}${SEP}${name}${SEP}${detail}${SEP}${fix}")
    case "$status" in
        PASS) PASSED=$((PASSED + 1)) ;;
        WARN) WARNED=$((WARNED + 1)) ;;
        FAIL) FAILED=$((FAILED + 1)) ;;
        SKIP) SKIPPED=$((SKIPPED + 1)) ;;
    esac
}

have() { command -v "$1" >/dev/null 2>&1; }

# Read a sysctl straight from /proc so the script works without sysctl(8).
sysctl_value() {
    local path="/proc/sys/${1//./\/}"
    [[ -r "$path" ]] && tr -d '\n' <"$path"
}

json_escape() {
    local text="$1"
    text="${text//\\/\\\\}"
    text="${text//\"/\\\"}"
    text="${text//$'\n'/ }"
    text="${text//$'\t'/ }"
    printf '%s' "$text"
}

# ------------------------------------------------------------- interface --

if [[ -z "$IFACE" ]]; then
    # The interface of the default route, read from /proc so that the check
    # does not depend on iproute2 being installed.
    IFACE="$(awk '$2 == "00000000" && $1 != "Iface" { print $1; exit }' /proc/net/route 2>/dev/null)"
    IFACE="${IFACE:-lo}"
fi
SYSNET="/sys/class/net/${IFACE}"

check_interface() {
    if [[ ! -d "$SYSNET" ]]; then
        record FAIL "interface ${IFACE}" "no such interface" "pass the feed interface with -i"
        return
    fi
    local state flags mtu
    state="$(cat "${SYSNET}/operstate" 2>/dev/null || echo unknown)"
    flags="$(cat "${SYSNET}/flags" 2>/dev/null || echo 0x0)"
    mtu="$(cat "${SYSNET}/mtu" 2>/dev/null || echo "?")"
    # operstate is "unknown" for loopback and some virtual devices; IFF_UP is bit 0.
    if (( (flags & 0x1) == 0 )); then
        record FAIL "interface ${IFACE}" "interface is down" "ip link set ${IFACE} up"
    else
        record PASS "interface ${IFACE}" "up (operstate ${state}), mtu ${mtu}"
    fi
    # IFF_MULTICAST is bit 12. Loopback delivers multicast without it.
    if (( (flags & 0x1000) == 0 )) && [[ "$IFACE" != "lo" ]]; then
        record FAIL "multicast on ${IFACE}" "MULTICAST flag is off" "ip link set ${IFACE} multicast on"
    else
        record PASS "multicast on ${IFACE}" "interface accepts multicast"
    fi
}

check_rp_filter() {
    local all iface effective
    all="$(sysctl_value net.ipv4.conf.all.rp_filter)"
    iface="$(sysctl_value "net.ipv4.conf.${IFACE}.rp_filter")"
    if [[ -z "$all" || -z "$iface" ]]; then
        record SKIP "reverse-path filter" "rp_filter not readable for ${IFACE}"
        return
    fi
    # The kernel applies the higher of the two values.
    effective=$(( all > iface ? all : iface ))
    if (( effective == 1 )); then
        record WARN "reverse-path filter" \
            "strict (all=${all}, ${IFACE}=${iface}): multicast is dropped silently when its source address is not routed via ${IFACE}" \
            "sysctl -w net.ipv4.conf.${IFACE}.rp_filter=2 (and net.ipv4.conf.all.rp_filter=2)"
    else
        record PASS "reverse-path filter" "not strict (all=${all}, ${IFACE}=${iface})"
    fi
}

# Group addresses in /proc/net/igmp are printed as host-order hex integers.
group_to_hex() {
    local a b c d
    IFS=. read -r a b c d <<<"$1"
    [[ "$a$b$c$d" =~ ^[0-9]+$ ]] || return 1
    if [[ "$(printf '\1' | od -An -tx2 | tr -d ' ')" == "0001" ]]; then
        printf '%02X%02X%02X%02X' "$d" "$c" "$b" "$a"   # little-endian host
    else
        printf '%02X%02X%02X%02X' "$a" "$b" "$c" "$d"
    fi
}

check_groups() {
    local group hex
    if (( ${#GROUPS_WANTED[@]} == 0 )); then
        record SKIP "multicast membership" "no groups given; pass -g GROUP to verify a join"
        return
    fi
    if [[ ! -r /proc/net/igmp ]]; then
        record SKIP "multicast membership" "/proc/net/igmp is not readable"
        return
    fi
    for group in "${GROUPS_WANTED[@]}"; do
        if ! hex="$(group_to_hex "$group")"; then
            record FAIL "membership ${group}" "not an IPv4 address"
            continue
        fi
        if grep -qi "^[[:space:]]*${hex}[[:space:]]" /proc/net/igmp; then
            record PASS "membership ${group}" "joined"
        else
            record FAIL "membership ${group}" \
                "not joined: no process on this host has an open membership" \
                "start the feed handler, or check it joins on ${IFACE}"
        fi
    done
}

# ---------------------------------------------------------------- sockets --

check_buffers() {
    local rmem_max rmem_default backlog
    rmem_max="$(sysctl_value net.core.rmem_max)"
    rmem_default="$(sysctl_value net.core.rmem_default)"
    backlog="$(sysctl_value net.core.netdev_max_backlog)"
    if [[ -z "$rmem_max" ]]; then
        record SKIP "net.core.rmem_max" "not readable"
    elif (( rmem_max < MIN_RMEM )); then
        record WARN "net.core.rmem_max" \
            "${rmem_max} bytes, below ${MIN_RMEM}: larger SO_RCVBUF requests are capped without an error" \
            "sysctl -w net.core.rmem_max=${MIN_RMEM}"
    else
        record PASS "net.core.rmem_max" "${rmem_max} bytes (default per socket ${rmem_default:-?})"
    fi
    if [[ -z "$backlog" ]]; then
        record SKIP "net.core.netdev_max_backlog" "not readable"
    elif (( backlog < 5000 )); then
        record WARN "net.core.netdev_max_backlog" \
            "${backlog} packets: a burst can overflow the per-CPU queue before any socket sees it" \
            "sysctl -w net.core.netdev_max_backlog=10000"
    else
        record PASS "net.core.netdev_max_backlog" "${backlog} packets"
    fi
}

check_drop_counters() {
    local rcvbuf_errors in_errors dropped squeezed
    if [[ -r /proc/net/snmp ]]; then
        # /proc/net/snmp is header and value lines in pairs; match fields by name.
        read -r rcvbuf_errors in_errors < <(awk '
            /^Udp:/ && !seen { for (i = 2; i <= NF; i++) name[i] = $i; seen = 1; next }
            /^Udp:/ { for (i = 2; i <= NF; i++) value[name[i]] = $i }
            END { print value["RcvbufErrors"] + 0, value["InErrors"] + 0 }' /proc/net/snmp)
        if (( rcvbuf_errors > 0 )); then
            record WARN "UDP receive-buffer drops" \
                "${rcvbuf_errors} datagrams dropped since boot because a socket buffer was full (InErrors ${in_errors})" \
                "find the socket with: grep -v ' 0 *\$' /proc/net/udp   (last column is drops)"
        else
            record PASS "UDP receive-buffer drops" "none since boot"
        fi
    else
        record SKIP "UDP receive-buffer drops" "/proc/net/snmp is not readable"
    fi
    if [[ -r /proc/net/softnet_stat ]]; then
        # One line per CPU, columns in hex: processed, dropped, time_squeeze.
        local _processed cpu_dropped cpu_squeezed _rest
        dropped=0 squeezed=0
        while read -r _processed cpu_dropped cpu_squeezed _rest; do
            [[ "$cpu_dropped" =~ ^[0-9a-fA-F]+$ && "$cpu_squeezed" =~ ^[0-9a-fA-F]+$ ]] || continue
            dropped=$((dropped + 16#$cpu_dropped))
            squeezed=$((squeezed + 16#$cpu_squeezed))
        done </proc/net/softnet_stat
        if (( dropped > 0 )); then
            record WARN "softnet backlog drops" \
                "${dropped} packets dropped before reaching a socket (time_squeeze ${squeezed})" \
                "raise net.core.netdev_max_backlog; check which CPU takes the NIC interrupts"
        else
            record PASS "softnet backlog drops" "none since boot (time_squeeze ${squeezed})"
        fi
    else
        record SKIP "softnet backlog drops" "/proc/net/softnet_stat is not readable"
    fi
}

# -------------------------------------------------------------------- NIC --

check_nic_counters() {
    local stats="${SYSNET}/statistics" name value bad=""
    if [[ ! -d "$stats" ]]; then
        record SKIP "NIC drop counters" "no statistics for ${IFACE}"
        return
    fi
    for name in rx_dropped rx_missed_errors rx_fifo_errors rx_crc_errors; do
        value="$(cat "${stats}/${name}" 2>/dev/null || echo 0)"
        (( value > 0 )) && bad+="${name}=${value} "
    done
    if [[ -n "$bad" ]]; then
        record WARN "NIC drop counters" "${IFACE}: ${bad% }" \
            "ethtool -S ${IFACE} for the per-queue breakdown; check ring size and cabling"
    else
        record PASS "NIC drop counters" "${IFACE}: no receive drops or errors"
    fi
}

check_ethtool() {
    if [[ "$IFACE" == "lo" ]]; then
        record SKIP "NIC offload and rings" "loopback has no hardware settings"
        return
    fi
    if ! have ethtool; then
        record SKIP "NIC offload and rings" "ethtool is not installed"
        return
    fi
    local features rings coalesce lro current maximum adaptive
    features="$(ethtool -k "$IFACE" 2>/dev/null)"
    if [[ -n "$features" ]]; then
        lro="$(awk -F': ' '/^large-receive-offload/ { print $2 }' <<<"$features")"
        if [[ "$lro" == on* ]]; then
            record WARN "large receive offload" \
                "on: the NIC merges packets before delivery, which adds latency and hides loss" \
                "ethtool -K ${IFACE} lro off"
        else
            record PASS "large receive offload" "${lro:-off}"
        fi
    else
        record SKIP "large receive offload" "ethtool -k not supported on ${IFACE}"
    fi
    rings="$(ethtool -g "$IFACE" 2>/dev/null)"
    # The first "RX:" line is the hardware maximum, the second the current size.
    maximum="$(awk '/^RX:/ { print $2; exit }' <<<"$rings")"
    current="$(awk '/^RX:/ { n++; if (n == 2) { print $2; exit } }' <<<"$rings")"
    if [[ "$maximum" =~ ^[0-9]+$ && "$current" =~ ^[0-9]+$ ]]; then
        if (( current < maximum )); then
            record WARN "RX ring size" \
                "${current} of ${maximum} descriptors: a small ring drops packets in a burst" \
                "ethtool -G ${IFACE} rx ${maximum}"
        else
            record PASS "RX ring size" "${current} descriptors (the maximum)"
        fi
    else
        record SKIP "RX ring size" "ethtool -g not supported on ${IFACE}"
    fi
    coalesce="$(ethtool -c "$IFACE" 2>/dev/null)"
    adaptive="$(awk '/^Adaptive RX:/ { print $3 }' <<<"$coalesce")"
    if [[ -z "$coalesce" ]]; then
        record SKIP "interrupt coalescing" "ethtool -c not supported on ${IFACE}"
    elif [[ "$adaptive" == "on" ]]; then
        record WARN "interrupt coalescing" \
            "adaptive RX is on: the NIC varies its interrupt delay, so latency varies with load" \
            "ethtool -C ${IFACE} adaptive-rx off rx-usecs 0"
    else
        record PASS "interrupt coalescing" "adaptive RX ${adaptive:-off}"
    fi
}

# ------------------------------------------------------------------- host --

check_time_sync() {
    local offset synced
    if pgrep -x ptp4l >/dev/null 2>&1; then
        record PASS "clock sync" "ptp4l is running (PTP)"
    elif have chronyc && offset="$(chronyc -n tracking 2>/dev/null | awk -F': *' '/^System time/ { print $2 }')" && [[ -n "$offset" ]]; then
        record PASS "clock sync" "chrony: ${offset}"
    elif have timedatectl && synced="$(timedatectl show -p NTPSynchronized --value 2>/dev/null)" && [[ -n "$synced" ]]; then
        if [[ "$synced" == "yes" ]]; then
            record PASS "clock sync" "NTP synchronized (no PTP: timestamps are good to milliseconds only)"
        else
            record WARN "clock sync" "the system clock is not synchronized" \
                "start chronyd or ptp4l: latency measured against venue timestamps is meaningless without it"
        fi
    else
        record SKIP "clock sync" "no ptp4l, chronyc or timedatectl to ask"
    fi
}

check_cpu() {
    local governor="/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" value thp isolated
    if [[ -r "$governor" ]]; then
        value="$(cat "$governor")"
        if [[ "$value" == "performance" ]]; then
            record PASS "CPU governor" "performance"
        else
            record WARN "CPU governor" "${value}: cores ramp up from a low frequency when a burst arrives" \
                "cpupower frequency-set -g performance"
        fi
    else
        record SKIP "CPU governor" "no cpufreq interface (common in virtual machines)"
    fi
    isolated="$(cat /sys/devices/system/cpu/isolated 2>/dev/null || true)"
    if [[ -n "$isolated" ]]; then
        record PASS "isolated CPUs" "${isolated}"
    else
        record WARN "isolated CPUs" "none: latency-critical threads share cores with everything else" \
            "boot with isolcpus=/nohz_full= for the trading cores"
    fi
    if pgrep -x irqbalance >/dev/null 2>&1; then
        record WARN "irqbalance" "running: it moves NIC interrupts between cores at runtime" \
            "stop irqbalance and pin NIC IRQs with /proc/irq/N/smp_affinity"
    else
        record PASS "irqbalance" "not running"
    fi
    thp="$(cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || true)"
    if [[ "$thp" == *"[always]"* ]]; then
        record WARN "transparent huge pages" "always: background compaction causes latency spikes" \
            "echo madvise > /sys/kernel/mm/transparent_hugepage/enabled"
    elif [[ "$thp" =~ \[([a-z]+)\] ]]; then
        record PASS "transparent huge pages" "${BASH_REMATCH[1]}"
    else
        record SKIP "transparent huge pages" "setting not readable"
    fi
}

check_kernel_bypass() {
    local found=() hugepages libraries joined item
    if have onload || grep -qw '^onload' /proc/modules 2>/dev/null; then
        found+=("Onload")
    fi
    libraries="$(ldconfig -p 2>/dev/null || true)"
    if grep -qw '^mlx5_core' /proc/modules 2>/dev/null && [[ "$libraries" == *libvma* ]]; then
        found+=("libvma")
    fi
    hugepages="$(awk '/^HugePages_Total:/ { print $2 }' /proc/meminfo 2>/dev/null)"
    if [[ "${hugepages:-0}" -gt 0 ]]; then
        found+=("${hugepages} huge pages reserved (DPDK-style)")
    fi
    if (( ${#found[@]} > 0 )); then
        joined=""
        for item in "${found[@]}"; do
            joined+="${joined:+, }${item}"
        done
        record PASS "kernel bypass" "$joined"
    else
        record SKIP "kernel bypass" "none detected: sockets on this host go through the kernel stack"
    fi
}

check_limits() {
    local nofile
    nofile="$(ulimit -n)"
    if [[ "$nofile" != "unlimited" ]] && (( nofile < 4096 )); then
        record WARN "open file limit" "${nofile}: one socket per feed line and session adds up" "ulimit -n 65536"
    else
        record PASS "open file limit" "${nofile}"
    fi
}

check_interface
check_rp_filter
check_groups
check_buffers
check_drop_counters
check_nic_counters
check_ethtool
check_time_sync
check_cpu
check_kernel_bypass
check_limits

# ----------------------------------------------------------------- output --

if (( JSON )); then
    printf '[\n'
    for index in "${!RESULTS[@]}"; do
        IFS="$SEP" read -r status name detail fix <<<"${RESULTS[$index]}"
        printf '  {"status": "%s", "check": "%s", "detail": "%s", "fix": "%s"}' \
            "$status" "$(json_escape "$name")" "$(json_escape "$detail")" "$(json_escape "$fix")"
        (( index < ${#RESULTS[@]} - 1 )) && printf ','
        printf '\n'
    done
    printf ']\n'
else
    printf 'Pre-market host check: %s, interface %s, kernel %s\n\n' "$(hostname)" "$IFACE" "$(uname -r)"
    for result in "${RESULTS[@]}"; do
        IFS="$SEP" read -r status name detail fix <<<"$result"
        printf '[%s] %-28s %s\n' "$status" "$name" "$detail"
        if [[ -n "$fix" && "$status" != "PASS" ]]; then
            printf '       %-28s fix: %s\n' "" "$fix"
        fi
    done
    printf '\n%d passed, %d warnings, %d failed, %d skipped\n' "$PASSED" "$WARNED" "$FAILED" "$SKIPPED"
fi

if (( FAILED > 0 )) || (( STRICT && WARNED > 0 )); then
    exit 1
fi
exit 0
