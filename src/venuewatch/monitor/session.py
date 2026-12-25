"""The order entry session: connect, log in, stay alive, recover.

`OrderSession` is a SoupBinTCP client with the behaviour an execution system
needs around the protocol itself:

  * a watchdog that distinguishes a quiet peer (STALE) from a dead one,
  * reconnection with exponential backoff and jitter,
  * resuming from the last sequence number it processed, so messages sent
    while it was disconnected are replayed and none are silently lost.

It reports every state change through a callback and never decides on its own
whether trading should continue. That decision belongs to the agent's gate.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import random
import socket
import time
from collections.abc import Callable
from typing import Any

from venuewatch.config import Config
from venuewatch.monitor import hoststats
from venuewatch.protocol import soupbintcp


class State(enum.Enum):
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    LOGGING_IN = "logging_in"
    ACTIVE = "active"
    STALE = "stale"
    BACKOFF = "backoff"


OnState = Callable[[State, State, str], None]
OnSequenced = Callable[[int, bytes], None]
OnNotice = Callable[[str], None]


class _Reconnect(Exception):
    """Internal: this connection is finished, with the reason as the message."""


def backoff_delay(attempt: int, base: float, cap: float, rng: random.Random) -> float:
    """Exponential backoff with full jitter.

    Jitter matters when many sessions lose the same gateway at once: without
    it they all retry at the same instants and arrive as a synchronized wave.
    """
    ceiling = min(cap, base * (2 ** max(0, attempt - 1)))
    return rng.uniform(ceiling / 2, ceiling)


class OrderSession:
    def __init__(
        self,
        config: Config,
        on_state: OnState,
        on_sequenced: OnSequenced,
        on_notice: OnNotice = lambda text: None,
        rng: random.Random | None = None,
    ) -> None:
        self._config = config
        self._on_state = on_state
        self._on_sequenced = on_sequenced
        self._on_notice = on_notice
        self._rng = rng or random.Random()
        self.state = State.DISCONNECTED
        # Next sequenced message expected. Survives reconnects: it is the
        # resume point sent in every login.
        self.next_sequence = 1
        self.connection_id = 0
        self.counters = {
            "connects": 0,
            "connect_failures": 0,
            "logins": 0,
            "login_rejects": 0,
            "login_timeouts": 0,
            "disconnects": 0,
            "stale_episodes": 0,
            "sequenced_received": 0,
            "heartbeats_received": 0,
            "heartbeats_sent": 0,
            "resume_mismatches": 0,
        }
        self.last_disconnect_reason = ""
        self._writer: asyncio.StreamWriter | None = None
        self._last_received = 0.0
        self._last_sent = 0.0
        self._abort_reason = ""
        self._task: asyncio.Task[None] | None = None

    # -- lifecycle ----------------------------------------------------------

    def start(self) -> None:
        self._task = asyncio.ensure_future(self._run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        self._close()

    def _set_state(self, state: State, reason: str = "") -> None:
        if state is self.state:
            return
        previous, self.state = self.state, state
        self._on_state(previous, state, reason)

    def _close(self) -> None:
        writer, self._writer = self._writer, None
        if writer is not None:
            # abort() rather than close(): after a failure there is nothing
            # worth flushing, and close() can wait on a peer that is gone.
            with contextlib.suppress(Exception):
                writer.transport.abort()

    # -- main loop ----------------------------------------------------------

    async def _run(self) -> None:
        timing = self._config.timing
        attempt = 0
        while True:
            reason = "closed"
            try:
                await self._connect_and_serve()
            except _Reconnect as exc:
                reason = str(exc)
            except (OSError, asyncio.IncompleteReadError) as exc:
                reason = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
            except soupbintcp.ProtocolError as exc:
                reason = f"protocol error: {exc}"
            was_active = self.state in (State.ACTIVE, State.STALE)
            self._close()
            self.last_disconnect_reason = reason
            if was_active:
                self.counters["disconnects"] += 1
                attempt = 0  # a session that worked earns a fast first retry
            attempt += 1
            delay = backoff_delay(attempt, timing.reconnect_base_s, timing.reconnect_max_s, self._rng)
            self._set_state(State.BACKOFF, f"{reason}; retry {attempt} in {delay:.2f}s")
            await asyncio.sleep(delay)

    async def _connect_and_serve(self) -> None:
        timing = self._config.timing
        gateway = self._config.gateway
        self._set_state(State.CONNECTING)
        self._abort_reason = ""
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(gateway.endpoint.host, gateway.endpoint.port),
                timing.login_timeout_s,
            )
        except TimeoutError:
            self.counters["connect_failures"] += 1
            raise _Reconnect("connect timed out") from None
        except OSError:
            self.counters["connect_failures"] += 1
            raise
        self._writer = writer
        self.counters["connects"] += 1
        sock = writer.get_extra_info("socket")
        if sock is not None:
            # Orders are small and latency-sensitive. Nagle's algorithm would
            # hold each one back waiting to coalesce it with the next.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        self._set_state(State.LOGGING_IN)
        self._send(
            soupbintcp.encode_login(gateway.username, gateway.password, gateway.session, self.next_sequence)
        )
        framer = soupbintcp.Framer()
        try:
            await asyncio.wait_for(self._await_login(reader, framer), timing.login_timeout_s)
        except TimeoutError:
            self.counters["login_timeouts"] += 1
            raise _Reconnect("login timed out: connected, but no reply") from None

        self.counters["logins"] += 1
        self._last_received = time.monotonic()
        self._set_state(State.ACTIVE, f"resumed at sequence {self.next_sequence}")
        watchdog = asyncio.ensure_future(self._watchdog())
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    raise _Reconnect(self._abort_reason or "connection closed by peer")
                self._received(framer.feed(data))
        finally:
            watchdog.cancel()

    async def _await_login(self, reader: asyncio.StreamReader, framer: soupbintcp.Framer) -> None:
        while True:
            data = await reader.read(65536)
            if not data:
                raise _Reconnect("connection closed by peer during login")
            packets = framer.feed(data)
            for index, (packet_type, payload) in enumerate(packets):
                if packet_type == soupbintcp.LOGIN_REJECTED:
                    self.counters["login_rejects"] += 1
                    raise _Reconnect(f"login rejected, reason {payload.decode('ascii', 'replace')}")
                if packet_type == soupbintcp.LOGIN_ACCEPTED:
                    _, sequence = soupbintcp.decode_login_accepted(payload)
                    if sequence != self.next_sequence:
                        # The venue could not resume where we asked. Anything
                        # between the two numbers will never be delivered.
                        self.counters["resume_mismatches"] += 1
                        self._on_notice(
                            f"asked to resume at sequence {self.next_sequence}, venue starts at {sequence}"
                        )
                        self.next_sequence = sequence
                    # A new connection id marks everything from here on, which
                    # lets the caller tell replayed messages from live ones.
                    self.connection_id += 1
                    # Replayed messages can share the read with the login reply.
                    self._received(packets[index + 1 :])
                    return

    def _received(self, packets: list[tuple[bytes, bytes]]) -> None:
        if not packets:
            return
        self._last_received = time.monotonic()
        if self.state is State.STALE:
            self._set_state(State.ACTIVE, "peer is responding again")
        for packet_type, payload in packets:
            if packet_type == soupbintcp.SEQUENCED:
                sequence = self.next_sequence
                self.next_sequence += 1
                self.counters["sequenced_received"] += 1
                self._on_sequenced(sequence, payload)
            elif packet_type == soupbintcp.SERVER_HEARTBEAT:
                self.counters["heartbeats_received"] += 1
            elif packet_type == soupbintcp.END_OF_SESSION:
                raise _Reconnect("venue ended the session")

    async def _watchdog(self) -> None:
        """Send client heartbeats and judge whether the peer is still there."""
        timing = self._config.timing
        while True:
            await asyncio.sleep(timing.session_heartbeat_s / 4)
            now = time.monotonic()
            if now - self._last_sent >= timing.session_heartbeat_s:
                self._send(soupbintcp.frame(soupbintcp.CLIENT_HEARTBEAT))
                self.counters["heartbeats_sent"] += 1
            quiet = now - self._last_received
            if quiet >= timing.session_dead_s:
                # The read loop is blocked on a peer that will not answer.
                # Closing the transport is what wakes it up to reconnect.
                self._abort_reason = f"no data from peer for {quiet:.1f}s; closed locally"
                self._close()
                return
            if quiet >= timing.session_stale_s and self.state is State.ACTIVE:
                self.counters["stale_episodes"] += 1
                self._set_state(State.STALE, f"no data from peer for {quiet:.1f}s")

    # -- sending ------------------------------------------------------------

    def _send(self, data: bytes) -> bool:
        writer = self._writer
        if writer is None or writer.is_closing():
            return False
        writer.write(data)
        self._last_sent = time.monotonic()
        return True

    def send_unsequenced(self, payload: bytes) -> bool:
        """Send an application message. Returns False unless the session is ACTIVE."""
        if self.state is not State.ACTIVE:
            return False
        return self._send(soupbintcp.frame(soupbintcp.UNSEQUENCED, payload))

    # -- reporting ----------------------------------------------------------

    def tcp_info(self) -> hoststats.TcpInfo | None:
        writer = self._writer
        if writer is None:
            return None
        sock = writer.get_extra_info("socket")
        return hoststats.tcp_info(sock) if sock is not None else None

    def snapshot(self, now: float) -> dict[str, Any]:
        info = self.tcp_info()
        connected = self.state in (State.ACTIVE, State.STALE)
        return {
            "state": self.state.value,
            "next_sequence": self.next_sequence,
            "connection_id": self.connection_id,
            "quiet_s": round(now - self._last_received, 3) if connected else None,
            "last_disconnect_reason": self.last_disconnect_reason,
            "tcp": None
            if info is None
            else {
                "rtt_us": info.rtt_us,
                "rttvar_us": info.rttvar_us,
                "unacked": info.unacked,
                "total_retrans": info.total_retrans,
            },
            **self.counters,
        }
