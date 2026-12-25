"""Market data feed monitoring: line arbitration and gap recovery.

A venue publishes the same sequenced stream on two multicast lines so that a
loss on one path is covered by the other. `Arbiter` merges the lines into one
in-order stream and keeps the accounting that makes a loss explainable later:

  * per line: how many messages that line failed to deliver,
  * overall: how many gaps the other line filled, how many needed a
    retransmission request, and how many could not be recovered at all.

`Arbiter` is pure logic with an injected clock, so every recovery path is unit
tested without sockets. `FeedMonitor` owns the sockets and feeds it.
"""

from __future__ import annotations

import asyncio
import contextlib
import heapq
import socket
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from venuewatch.config import Config, FeedLine
from venuewatch.monitor import hoststats
from venuewatch.protocol import moldudp64

# Source name for messages that arrived by retransmission, not on a line.
RETRANSMIT = "retransmit"

# Upper bound on messages asked for in one request. The publisher replies with
# as many as fit in one datagram and the arbiter asks again for the rest.
MAX_REQUEST = 1000

# Out-of-order messages held while waiting for a gap to fill. Past this the
# gap is abandoned: unbounded buffering during an outage is its own outage.
MAX_PENDING = 200_000

Deliver = Callable[[int, bytes, str, float], None]
Request = Callable[[int, int], None]
OnLost = Callable[[int, int], None]


@dataclass
class LineStats:
    name: str
    packets: int = 0
    messages: int = 0
    heartbeats: int = 0
    decode_errors: int = 0
    foreign_session: int = 0
    lost_messages: int = 0
    wins: int = 0
    kernel_drops: int = 0
    last_rx: float | None = None
    expected: int | None = None


@dataclass
class _Gap:
    start: int
    end: int
    first_seen: float
    requests: int = 0
    last_request: float = 0.0
    requested_from: int = 0


@dataclass
class ArbiterStats:
    delivered: int = 0
    duplicates: int = 0
    gaps_opened: int = 0
    filled_by_other_line: int = 0
    recovered_by_retransmit: int = 0
    unrecovered: int = 0
    rerequests_sent: int = 0
    rerequest_timeouts: int = 0


@dataclass
class Arbiter:
    session: bytes
    line_names: tuple[str, ...]
    arbitration_window_s: float
    rerequest_timeout_s: float
    rerequest_attempts: int
    deliver: Deliver
    request: Request
    on_lost: OnLost = lambda start, count: None
    max_pending: int = MAX_PENDING

    next_sequence: int | None = None
    high_sequence: int = 0
    stats: ArbiterStats = field(default_factory=ArbiterStats)
    lines: dict[str, LineStats] = field(init=False)

    def __post_init__(self) -> None:
        self.lines = {name: LineStats(name) for name in self.line_names}
        self._pending: dict[int, tuple[bytes, float]] = {}
        self._pending_order: list[int] = []
        self._gap: _Gap | None = None
        self._behind_since: float | None = None
        # First arrival time per sequence, kept briefly to measure how far
        # behind the slower line runs.
        self._first_seen: dict[int, tuple[str, float]] = {}
        self._first_seen_order: deque[int] = deque()
        self.lead_samples: deque[tuple[str, float]] = deque(maxlen=4096)

    # -- input --------------------------------------------------------------

    def on_packet(self, source: str, packet: moldudp64.Packet, now: float) -> None:
        """Handle one packet from a line, or from the retransmission server."""
        line = self.lines.get(source)
        if packet.session != self.session:
            if line is not None:
                line.foreign_session += 1
            return
        if line is not None:
            self._account_line(line, packet, now)
        if self.next_sequence is None:
            # Joining mid-stream: start from the first sequence we see.
            self.next_sequence = packet.sequence
        if packet.next_sequence > self.high_sequence:
            self.high_sequence = packet.next_sequence

        for offset, payload in enumerate(packet.messages):
            sequence = packet.sequence + offset
            if sequence == self.next_sequence:
                self._deliver(sequence, payload, source, now)
            elif sequence < self.next_sequence:
                self._duplicate(sequence, source, now)
            elif sequence in self._pending:
                self.stats.duplicates += 1
            else:
                self._pending[sequence] = (payload, now)
                heapq.heappush(self._pending_order, sequence)
                self._note_first(sequence, source, now)
        self._drain(now)
        self._service_gap(now)

    def tick(self, now: float) -> None:
        """Run the gap timers. Call this a few times per arbitration window."""
        self._service_gap(now)

    # -- per-line accounting -------------------------------------------------

    @staticmethod
    def _account_line(line: LineStats, packet: moldudp64.Packet, now: float) -> None:
        line.packets += 1
        line.last_rx = now
        if packet.is_heartbeat:
            line.heartbeats += 1
        if line.expected is None:
            line.expected = packet.sequence
        if packet.sequence > line.expected:
            # Each line carries every message, so a jump means this line lost them.
            line.lost_messages += packet.sequence - line.expected
        if packet.next_sequence > line.expected:
            line.expected = packet.next_sequence
        line.messages += len(packet.messages)

    def _note_first(self, sequence: int, source: str, now: float) -> None:
        if source not in self.lines:
            return
        self._first_seen[sequence] = (source, now)
        self._first_seen_order.append(sequence)
        if len(self._first_seen_order) > 8192:
            self._first_seen.pop(self._first_seen_order.popleft(), None)

    def _duplicate(self, sequence: int, source: str, now: float) -> None:
        self.stats.duplicates += 1
        first = self._first_seen.pop(sequence, None)
        if first is not None and source in self.lines and first[0] != source:
            self.lead_samples.append((first[0], now - first[1]))

    # -- delivery -----------------------------------------------------------

    def _deliver(self, sequence: int, payload: bytes, source: str, now: float) -> None:
        self.next_sequence = sequence + 1
        self.stats.delivered += 1
        line = self.lines.get(source)
        if line is not None:
            line.wins += 1
        gap = self._gap
        if gap is not None and gap.start <= sequence < gap.end:
            if source == RETRANSMIT:
                self.stats.recovered_by_retransmit += 1
            else:
                self.stats.filled_by_other_line += 1
        self._note_first(sequence, source, now)
        self.deliver(sequence, payload, source, now)

    def _drain(self, now: float) -> None:
        """Deliver buffered messages that are now in order."""
        while self.next_sequence in self._pending:
            payload, _ = self._pending.pop(self.next_sequence)
            # A buffered message arrived on a line; credit no line a second win.
            sequence = self.next_sequence
            self.next_sequence = sequence + 1
            self.stats.delivered += 1
            self.deliver(sequence, payload, "buffered", now)

    def _lowest_pending(self) -> int | None:
        order = self._pending_order
        while order and order[0] not in self._pending:
            heapq.heappop(order)
        return order[0] if order else None

    # -- gap handling -------------------------------------------------------

    def _service_gap(self, now: float) -> None:
        if self.next_sequence is None:
            return
        # A single give-up can expose the next gap, so loop until stable.
        while True:
            lowest = self._lowest_pending()
            if self.next_sequence >= self.high_sequence and lowest is None:
                self._gap = None
                self._behind_since = None
                return
            end = lowest if lowest is not None else self.high_sequence
            gap = self._gap
            if gap is None or self.next_sequence >= gap.end:
                # A new head gap. Its clock starts when the message beyond it
                # arrived, which may already be longer ago than the window.
                seen = self._pending[lowest][1] if lowest is not None else now
                gap = self._gap = _Gap(start=self.next_sequence, end=end, first_seen=seen)
                self.stats.gaps_opened += 1
                if self._behind_since is None:
                    self._behind_since = seen
            else:
                gap.end = end

            if len(self._pending) > self.max_pending:
                self._give_up(gap, now)
                continue
            if gap.requests == 0:
                if now - gap.first_seen < self.arbitration_window_s:
                    return  # still giving the other line its chance
                self._send_request(gap, now)
                return
            if self.next_sequence > gap.requested_from:
                # The last reply made progress but did not cover the gap.
                gap.requests = 0
                self._send_request(gap, now)
                return
            if now - gap.last_request < self.rerequest_timeout_s:
                return
            self.stats.rerequest_timeouts += 1
            if gap.requests >= self.rerequest_attempts:
                self._give_up(gap, now)
                continue
            self._send_request(gap, now)
            return

    def _send_request(self, gap: _Gap, now: float) -> None:
        assert self.next_sequence is not None
        gap.requests += 1
        gap.last_request = now
        gap.requested_from = self.next_sequence
        self.stats.rerequests_sent += 1
        self.request(self.next_sequence, min(gap.end - self.next_sequence, MAX_REQUEST))

    def _give_up(self, gap: _Gap, now: float) -> None:
        """Abandon the head gap and resume from the next message we do have."""
        assert self.next_sequence is not None
        start = self.next_sequence
        lost = gap.end - start
        self.stats.unrecovered += lost
        self.next_sequence = gap.end
        self._gap = None
        self.on_lost(start, lost)
        self._drain(now)

    @property
    def gap_open(self) -> bool:
        return self._gap is not None

    def behind_s(self, now: float) -> float:
        """How long the stream has been continuously short of some message.

        A gap that the other line fills takes microseconds. A long value means
        the consumer has been working from incomplete data for that long.
        """
        return 0.0 if self._behind_since is None else max(0.0, now - self._behind_since)

    @property
    def pending(self) -> int:
        return len(self._pending)


@dataclass
class _LineSocket:
    line: FeedLine
    sock: socket.socket
    rcvbuf_effective: int


def open_line_socket(line: FeedLine, interface: str, rcvbuf: int) -> socket.socket:
    """Create a receive socket for one multicast line."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if rcvbuf:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        # Binding to the group address, not 0.0.0.0, makes the kernel filter
        # out traffic for other groups that happen to share this port.
        sock.bind((line.group, line.port))
        # Join on a named interface. The default picks whichever interface
        # the routing table prefers, which on a multi-homed trading host is
        # often not the one the feed arrives on.
        membership = socket.inet_aton(line.group) + socket.inet_aton(interface)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        # Deliver only groups this socket joined, not every group joined by
        # any socket on the host. Linux enables the looser behaviour by default.
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.IPPROTO_IP, hoststats.IP_MULTICAST_ALL, 0)
        sock.setblocking(False)
    except OSError:
        sock.close()
        raise
    return sock


class FeedMonitor:
    """Receives every line, arbitrates, recovers gaps and exposes the numbers."""

    def __init__(
        self,
        config: Config,
        on_message: Deliver,
        on_lost: OnLost = lambda start, count: None,
    ) -> None:
        self._config = config
        timing = config.timing
        self.arbiter = Arbiter(
            session=config.feed.session.encode("ascii"),
            line_names=tuple(line.name for line in config.feed.lines),
            arbitration_window_s=timing.arbitration_window_ms / 1000.0,
            rerequest_timeout_s=timing.rerequest_timeout_ms / 1000.0,
            rerequest_attempts=timing.rerequest_attempts,
            deliver=on_message,
            request=self._send_request,
            on_lost=on_lost,
        )
        self._lines: dict[str, _LineSocket] = {}
        self._rerequest: socket.socket | None = None
        self._started = 0.0
        self._task: asyncio.Task[None] | None = None
        self.rcvbuf_clamped: dict[str, tuple[int, int]] = {}

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        feed = self._config.feed
        requested = self._config.monitor.rcvbuf
        for line in feed.lines:
            sock = open_line_socket(line, feed.interface, requested)
            effective = sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
            # Linux reports double the requested size. Less than that means
            # net.core.rmem_max silently capped the request.
            if requested and effective < 2 * requested:
                self.rcvbuf_clamped[line.name] = (requested, effective)
            self._lines[line.name] = _LineSocket(line, sock, effective)
            loop.add_reader(sock.fileno(), self._on_readable, line.name)
        rerequest = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        rerequest.bind((feed.interface, 0))
        rerequest.setblocking(False)
        self._rerequest = rerequest
        loop.add_reader(rerequest.fileno(), self._on_retransmit)
        self._started = time.monotonic()
        self._task = asyncio.ensure_future(self._run_timers())

    async def stop(self) -> None:
        loop = asyncio.get_running_loop()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        for entry in self._lines.values():
            loop.remove_reader(entry.sock.fileno())
            entry.sock.close()
        self._lines.clear()
        if self._rerequest is not None:
            loop.remove_reader(self._rerequest.fileno())
            self._rerequest.close()
            self._rerequest = None

    # -- socket callbacks ---------------------------------------------------

    def _on_readable(self, name: str) -> None:
        entry = self._lines[name]
        stats = self.arbiter.lines[name]
        # Bounded per wake-up so one busy line cannot starve the other, the
        # order session or the timers on the same event loop.
        for _ in range(256):
            try:
                data = entry.sock.recv(2048)
            except (BlockingIOError, OSError):
                return
            try:
                packet = moldudp64.decode(data)
            except moldudp64.ProtocolError:
                stats.decode_errors += 1
                continue
            self.arbiter.on_packet(name, packet, time.monotonic())

    def _on_retransmit(self) -> None:
        assert self._rerequest is not None
        for _ in range(256):
            try:
                data = self._rerequest.recv(2048)
            except (BlockingIOError, OSError):
                return
            try:
                packet = moldudp64.decode(data)
            except moldudp64.ProtocolError:
                continue
            self.arbiter.on_packet(RETRANSMIT, packet, time.monotonic())

    def _send_request(self, sequence: int, count: int) -> None:
        if self._rerequest is None:
            return
        endpoint = self._config.feed.rerequest
        request = moldudp64.encode_request(self.arbiter.session, sequence, count)
        # A failed send is covered by the request timeout and retry.
        with contextlib.suppress(OSError):
            self._rerequest.sendto(request, (endpoint.host, endpoint.port))

    async def _run_timers(self) -> None:
        interval = max(0.002, self._config.timing.arbitration_window_ms / 1000.0 / 2)
        while True:
            await asyncio.sleep(interval)
            self.arbiter.tick(time.monotonic())

    # -- reporting ----------------------------------------------------------

    def poll_kernel_drops(self) -> None:
        for name, entry in self._lines.items():
            drops = hoststats.socket_drops(entry.sock)
            if drops is not None:
                self.arbiter.lines[name].kernel_drops = drops

    def silent_for(self, name: str, now: float) -> float:
        """Seconds since the line last delivered anything, heartbeats included."""
        last = self.arbiter.lines[name].last_rx
        return now - (last if last is not None else self._started)

    def snapshot(self, now: float) -> dict[str, Any]:
        self.poll_kernel_drops()
        joined = hoststats.joined_groups()
        arbiter = self.arbiter
        lines = {}
        for name, entry in self._lines.items():
            stats = arbiter.lines[name]
            lines[name] = {
                "group": f"{entry.line.group}:{entry.line.port}",
                "packets": stats.packets,
                "messages": stats.messages,
                "heartbeats": stats.heartbeats,
                "lost_messages": stats.lost_messages,
                # Loss is only confirmed when the line's next packet arrives.
                # Until then, this is how far it trails the merged stream.
                "behind_messages": max(0, arbiter.high_sequence - stats.expected)
                if stats.expected is not None
                else 0,
                "wins": stats.wins,
                "kernel_drops": stats.kernel_drops,
                "decode_errors": stats.decode_errors,
                "foreign_session": stats.foreign_session,
                "silent_s": round(self.silent_for(name, now), 3),
                "rcvbuf_bytes": entry.rcvbuf_effective,
                "group_joined": None if joined is None else entry.line.group in joined,
            }
        return {
            "next_sequence": arbiter.next_sequence,
            "gap_open": arbiter.gap_open,
            "behind_s": round(arbiter.behind_s(now), 4),
            "pending": arbiter.pending,
            **vars(arbiter.stats),
            "lines": lines,
        }
