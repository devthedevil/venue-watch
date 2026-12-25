"""Kernel-side evidence: what the host itself saw and dropped.

A sequence gap says a message went missing. It does not say where. These
readers answer that from the Linux kernel's own accounting:

  * per-socket receive drops (SO_MEMINFO): datagrams that reached this host
    and were thrown away because the socket's receive buffer was full,
  * /proc/net/snmp: host-wide UDP and TCP counters,
  * /proc/net/softnet_stat: packets dropped before they reached any socket,
  * /proc/net/igmp: which multicast groups the host has actually joined,
  * TCP_INFO: the kernel's view of one TCP connection.

Each parser takes text so it can be tested against captured samples. On a
platform without these files the readers return empty results and the monitor
carries on with less evidence.
"""

from __future__ import annotations

import socket
import struct
import sys
from dataclasses import dataclass
from pathlib import Path

# Not exported by Python's socket module. Values are from <asm-generic/socket.h>
# and <linux/in.h>, and are stable kernel ABI.
SO_RXQ_OVFL = 40
SO_MEMINFO = 55
IP_MULTICAST_ALL = 49

_MEMINFO = struct.Struct("9I")
_SK_MEMINFO_DROPS = 8

# Leading fields of struct tcp_info: eight one-byte fields, then 32-bit ones.
_TCP_INFO = struct.Struct("8B24I")


def _read(path: str) -> str:
    try:
        return Path(path).read_text()
    except OSError:
        return ""


def socket_drops(sock: socket.socket) -> int | None:
    """Datagrams the kernel dropped on this socket, or None if unavailable."""
    try:
        raw = sock.getsockopt(socket.SOL_SOCKET, SO_MEMINFO, _MEMINFO.size)
    except OSError:
        return None
    if len(raw) < _MEMINFO.size:
        return None
    return _MEMINFO.unpack(raw)[_SK_MEMINFO_DROPS]


def parse_snmp(text: str) -> dict[str, dict[str, int]]:
    """Parse /proc/net/snmp, which is pairs of header and value lines."""
    result: dict[str, dict[str, int]] = {}
    lines = text.splitlines()
    for header, values in zip(lines[0::2], lines[1::2], strict=False):
        protocol, _, names = header.partition(":")
        protocol_again, _, numbers = values.partition(":")
        if protocol != protocol_again:
            continue
        table: dict[str, int] = {}
        for name, number in zip(names.split(), numbers.split(), strict=False):
            try:
                table[name] = int(number)
            except ValueError:
                continue
        result[protocol] = table
    return result


def parse_softnet(text: str) -> dict[str, int]:
    """Sum /proc/net/softnet_stat across CPUs.

    Column 2 counts packets dropped because the per-CPU backlog queue was
    full. Column 3 counts times the receive softirq ran out of budget with
    work still queued. Both mean the host fell behind before any socket saw
    the packet.
    """
    dropped = squeezed = 0
    for line in text.splitlines():
        columns = line.split()
        if len(columns) < 3:
            continue
        try:
            dropped += int(columns[1], 16)
            squeezed += int(columns[2], 16)
        except ValueError:
            continue
    return {"backlog_dropped": dropped, "time_squeeze": squeezed}


def parse_igmp(text: str) -> dict[str, set[str]]:
    """Parse /proc/net/igmp into {device: {group address, ...}}."""
    groups: dict[str, set[str]] = {}
    device: str | None = None
    for line in text.splitlines()[1:]:
        if line[:1].isdigit():
            columns = line.split()
            device = columns[1] if len(columns) > 1 else None
            if device is not None:
                groups.setdefault(device, set())
        elif device is not None and line.strip():
            token = line.split()[0]
            try:
                # The kernel prints the big-endian address as a host-order integer.
                raw = int(token, 16).to_bytes(4, sys.byteorder)
            except (ValueError, OverflowError):
                continue
            groups[device].add(socket.inet_ntoa(raw))
    return groups


@dataclass(frozen=True, slots=True)
class HostCounters:
    udp_in_errors: int = 0
    udp_rcvbuf_errors: int = 0
    tcp_retrans_segs: int = 0
    softnet_backlog_dropped: int = 0
    softnet_time_squeeze: int = 0
    available: bool = False


def read_host_counters() -> HostCounters:
    snmp = parse_snmp(_read("/proc/net/snmp"))
    softnet_text = _read("/proc/net/softnet_stat")
    if not snmp and not softnet_text:
        return HostCounters()
    softnet = parse_softnet(softnet_text)
    udp = snmp.get("Udp", {})
    return HostCounters(
        udp_in_errors=udp.get("InErrors", 0),
        udp_rcvbuf_errors=udp.get("RcvbufErrors", 0),
        tcp_retrans_segs=snmp.get("Tcp", {}).get("RetransSegs", 0),
        softnet_backlog_dropped=softnet["backlog_dropped"],
        softnet_time_squeeze=softnet["time_squeeze"],
        available=True,
    )


def joined_groups() -> set[str] | None:
    """Every multicast group this host has joined, or None if unknown."""
    text = _read("/proc/net/igmp")
    if not text:
        return None
    joined: set[str] = set()
    for members in parse_igmp(text).values():
        joined |= members
    return joined


@dataclass(frozen=True, slots=True)
class TcpInfo:
    retransmits: int
    unacked: int
    rtt_us: int
    rttvar_us: int
    total_retrans: int


def parse_tcp_info(raw: bytes) -> TcpInfo | None:
    if len(raw) < _TCP_INFO.size:
        return None
    fields = _TCP_INFO.unpack_from(raw)
    words = fields[8:]
    return TcpInfo(
        retransmits=fields[2],
        unacked=words[4],
        rtt_us=words[15],
        rttvar_us=words[16],
        total_retrans=words[23],
    )


def tcp_info(sock: socket.socket) -> TcpInfo | None:
    """The kernel's statistics for a connected TCP socket, or None."""
    option = getattr(socket, "TCP_INFO", None)
    if option is None:
        return None
    try:
        return parse_tcp_info(sock.getsockopt(socket.IPPROTO_TCP, option, _TCP_INFO.size))
    except OSError:
        return None
