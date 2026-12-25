"""A simulated exchange to monitor and to break on purpose.

Three services run in one asyncio process:

  * a market data publisher that sends the same sequenced stream on two
    multicast lines (A and B) and answers retransmission requests,
  * an order entry gateway that speaks SoupBinTCP and acknowledges orders,
  * a control port that injects faults into either of them.

All market data is synthetic: prices are a seeded random walk.

Faults are injected here, in the application, because that works on any
machine without root. The effect on the wire is the same as the real fault:
a dropped datagram never reaches the receiver's socket, whoever dropped it.
The one fault that is not simulated is receive-buffer overflow. A burst from
the publisher makes the receiver's kernel really drop packets, and the
monitor reads those drops from the kernel's own counters.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import socket
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from venuewatch.config import Config
from venuewatch.protocol import messages, moldudp64, soupbintcp

log = logging.getLogger("venuewatch.exchange")


class CommandError(ValueError):
    """Raised for a control command that is unknown or has bad arguments."""


async def _close_server(server: asyncio.Server | None) -> None:
    """Stop listening. Bounded, because wait_closed also waits for clients."""
    if server is None:
        return
    server.close()
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(server.wait_closed(), 1.0)


@dataclass
class Faults:
    """The faults currently in force. Mutated by the control port."""

    line_drop_pct: dict[str, float] = field(default_factory=dict)
    lines_muted: set[str] = field(default_factory=set)
    rerequest_muted: bool = False
    gateway_stalled: bool = False
    ack_delay_ms: float = 0.0

    def clear(self) -> None:
        self.line_drop_pct.clear()
        self.lines_muted.clear()
        self.rerequest_muted = False
        self.gateway_stalled = False
        self.ack_delay_ms = 0.0

    def describe(self) -> dict[str, Any]:
        return {
            "line_drop_pct": dict(self.line_drop_pct),
            "lines_muted": sorted(self.lines_muted),
            "rerequest_muted": self.rerequest_muted,
            "gateway_stalled": self.gateway_stalled,
            "ack_delay_ms": self.ack_delay_ms,
        }


@dataclass
class LineCounters:
    sent_packets: int = 0
    sent_messages: int = 0
    withheld_messages: int = 0
    send_errors: int = 0


class FeedPublisher:
    """Publishes one sequenced quote stream on every configured line."""

    def __init__(self, config: Config, faults: Faults) -> None:
        self._config = config
        self._faults = faults
        self._rng = random.Random(config.exchange.seed)
        self._session = config.feed.session.encode("ascii")
        self._sockets: dict[str, socket.socket] = {}
        self._destinations = {line.name: (line.group, line.port) for line in config.feed.lines}
        self.lines = {line.name: LineCounters() for line in config.feed.lines}
        # Every published message is retained for retransmission, up to a cap.
        self._store: deque[bytes] = deque()
        self._store_base = 1
        self.next_sequence = 1
        self.published = 0
        self.skipped = 0
        self._last_send = dict.fromkeys(self.lines, 0.0)
        self._mid = {symbol: 1_000_000 + 37_500 * i for i, symbol in enumerate(config.exchange.symbols)}
        self.rerequests = {"received": 0, "answered": 0, "ignored": 0, "messages": 0}
        self._rerequest_transport: asyncio.DatagramTransport | None = None

    def open(self) -> None:
        interface = socket.inet_aton(self._config.feed.interface)
        for name in self.lines:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            # Choose the egress interface explicitly. Leaving it to the routing
            # table is how feeds end up leaving on the management network.
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, interface)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            sock.setblocking(False)
            self._sockets[name] = sock

    def close(self) -> None:
        for sock in self._sockets.values():
            sock.close()
        self._sockets.clear()
        if self._rerequest_transport is not None:
            self._rerequest_transport.close()

    # -- message generation -------------------------------------------------

    def _next_quote(self) -> bytes:
        symbol = self._rng.choice(self._config.exchange.symbols)
        mid = max(10_000, self._mid[symbol] + self._rng.choice((-100, 0, 0, 100)))
        self._mid[symbol] = mid
        quote = messages.Quote(
            symbol=symbol,
            bid_price=mid - 50,
            bid_size=self._rng.randrange(1, 50) * 100,
            ask_price=mid + 50,
            ask_size=self._rng.randrange(1, 50) * 100,
            exchange_ns=time.time_ns(),
        )
        return quote.encode()

    def _append(self, count: int) -> tuple[int, list[bytes]]:
        first = self.next_sequence
        batch = [self._next_quote() for _ in range(count)]
        self._store.extend(batch)
        self.next_sequence += count
        overflow = len(self._store) - self._config.exchange.retain_messages
        if overflow > 0:
            for _ in range(overflow):
                self._store.popleft()
            self._store_base += overflow
        return first, batch

    # -- sending ------------------------------------------------------------

    def _send(self, line: str, packet: bytes, message_count: int) -> None:
        counters = self.lines[line]
        if line in self._faults.lines_muted:
            counters.withheld_messages += message_count
            return
        drop_pct = self._faults.line_drop_pct.get(line, 0.0)
        if message_count and drop_pct and self._rng.random() * 100.0 < drop_pct:
            counters.withheld_messages += message_count
            return
        try:
            self._sockets[line].sendto(packet, self._destinations[line])
        except OSError:
            counters.send_errors += 1
            return
        counters.sent_packets += 1
        counters.sent_messages += message_count
        self._last_send[line] = time.monotonic()

    def publish(self, count: int) -> None:
        """Generate `count` messages and send them on every line."""
        if count <= 0:
            return
        sequence, batch = self._append(count)
        self.published += count
        per_packet = self._config.exchange.messages_per_packet
        for offset in range(0, count, per_packet):
            chunk = batch[offset : offset + per_packet]
            packet = moldudp64.encode(self._session, sequence + offset, chunk)
            for line in self.lines:
                self._send(line, packet, len(chunk))

    def skip(self, count: int) -> None:
        """Consume `count` sequence numbers without sending them on any line.

        This models a loss upstream of both lines. The messages are still
        retained, so a retransmission request can recover them.
        """
        self._append(count)
        self.skipped += count

    def heartbeat(self, now: float) -> None:
        interval = self._config.timing.feed_heartbeat_s
        packet = moldudp64.encode_heartbeat(self._session, self.next_sequence)
        for line in self.lines:
            if now - self._last_send[line] >= interval:
                self._send(line, packet, 0)
                # A muted line sends nothing, but must not spin on heartbeats.
                self._last_send[line] = now

    async def run(self) -> None:
        tick = 0.005
        rate = self._config.exchange.quote_rate
        owed = 0.0
        last = time.monotonic()
        while True:
            await asyncio.sleep(tick)
            now = time.monotonic()
            # Pay out by elapsed time, capped so a stall cannot become a burst.
            owed += min(now - last, 0.1) * rate
            last = now
            due = int(owed)
            owed -= due
            self.publish(due)
            self.heartbeat(now)

    # -- retransmission -----------------------------------------------------

    def retransmit(self, sequence: int, count: int) -> bytes | None:
        """Build the reply to a retransmission request, or None to stay silent."""
        last = self.next_sequence - 1
        if sequence < self._store_base or sequence > last:
            return None
        available = list(self._slice(sequence, min(count, last - sequence + 1)))
        fitted = moldudp64.pack_messages(available)
        return moldudp64.encode(self._session, sequence, available[:fitted])

    def _slice(self, sequence: int, count: int) -> list[bytes]:
        start = sequence - self._store_base
        return [self._store[index] for index in range(start, start + count)]

    def handle_request(self, data: bytes, address: tuple[str, int]) -> None:
        self.rerequests["received"] += 1
        try:
            session, sequence, count = moldudp64.decode_request(data)
        except moldudp64.ProtocolError:
            self.rerequests["ignored"] += 1
            return
        if self._faults.rerequest_muted or session != self._session or count == 0:
            self.rerequests["ignored"] += 1
            return
        reply = self.retransmit(sequence, count)
        if reply is None or self._rerequest_transport is None:
            self.rerequests["ignored"] += 1
            return
        self._rerequest_transport.sendto(reply, address)
        self.rerequests["answered"] += 1
        self.rerequests["messages"] += moldudp64.decode(reply).count

    async def serve_rerequests(self) -> None:
        loop = asyncio.get_running_loop()
        publisher = self

        class _Protocol(asyncio.DatagramProtocol):
            def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
                publisher.handle_request(data, addr)

        endpoint = self._config.feed.rerequest
        transport, _ = await loop.create_datagram_endpoint(
            _Protocol, local_addr=(endpoint.host, endpoint.port)
        )
        self._rerequest_transport = transport

    def status(self) -> dict[str, Any]:
        return {
            "next_sequence": self.next_sequence,
            "published": self.published,
            "skipped": self.skipped,
            "lines": {name: vars(counters).copy() for name, counters in self.lines.items()},
            "rerequests": dict(self.rerequests),
        }


@dataclass(eq=False)
class _Connection:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    muted: bool = False
    last_sent: float = 0.0
    last_received: float = 0.0
    closed: bool = False


class Gateway:
    """SoupBinTCP order entry gateway that acknowledges every order."""

    def __init__(self, config: Config, faults: Faults) -> None:
        self._config = config
        self._faults = faults
        # The sequenced stream outlives any one TCP connection. A client that
        # reconnects asks for it by sequence number and gets what it missed.
        self._stream: list[bytes] = []
        self._active: _Connection | None = None
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self.counters = {
            "connections": 0,
            "logins_accepted": 0,
            "logins_rejected": 0,
            "orders": 0,
            "acks_sent": 0,
            "acks_unsent": 0,
            "replayed": 0,
        }

    async def start(self) -> None:
        endpoint = self._config.gateway.endpoint
        self._server = await asyncio.start_server(
            self._handle, endpoint.host, endpoint.port, reuse_address=True
        )

    async def stop(self) -> None:
        if self._active is not None:
            self._abort(self._active)
        server, self._server = self._server, None
        await _close_server(server)
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _spawn(self, coroutine: Any) -> None:
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _abort(self, connection: _Connection) -> None:
        if not connection.closed:
            connection.closed = True
            connection.writer.transport.abort()

    def _write(self, connection: _Connection, data: bytes) -> bool:
        # A peer that has already hung up can still have bytes of its own
        # waiting to be read here. Nothing sent to it will arrive.
        if connection.closed or connection.muted or connection.reader.at_eof():
            return False
        connection.writer.write(data)
        connection.last_sent = time.monotonic()
        return True

    async def _while_stalled(self) -> None:
        while self._faults.gateway_stalled:
            await asyncio.sleep(0.01)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.counters["connections"] += 1
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        connection = _Connection(reader, writer, last_received=time.monotonic())
        framer = soupbintcp.Framer()
        logged_in = False
        heartbeat: asyncio.Task[None] | None = None
        try:
            while True:
                await self._while_stalled()
                data = await reader.read(4096)
                if not data:
                    return
                await self._while_stalled()
                connection.last_received = time.monotonic()
                for packet_type, payload in framer.feed(data):
                    if not logged_in:
                        # A login left behind by a client that gave up must not
                        # take the session away from the client's live connection.
                        if packet_type != soupbintcp.LOGIN_REQUEST or reader.at_eof():
                            return
                        if not self._login(connection, payload):
                            await writer.drain()
                            return
                        logged_in = True
                        heartbeat = asyncio.ensure_future(self._heartbeats(connection))
                    elif packet_type == soupbintcp.UNSEQUENCED:
                        self._on_order(connection, payload)
                    elif packet_type == soupbintcp.LOGOUT_REQUEST:
                        return
                    # Client heartbeats need no reply; receiving them is the point.
        except (ConnectionError, soupbintcp.ProtocolError, asyncio.IncompleteReadError):
            return
        finally:
            if heartbeat is not None:
                heartbeat.cancel()
            connection.closed = True
            if self._active is connection:
                self._active = None
            with contextlib.suppress(Exception):
                writer.close()

    def _login(self, connection: _Connection, payload: bytes) -> bool:
        gateway = self._config.gateway
        try:
            request = soupbintcp.decode_login(payload)
        except soupbintcp.ProtocolError:
            return False
        if (request.username, request.password) != (gateway.username, gateway.password):
            self.counters["logins_rejected"] += 1
            self._write(
                connection,
                soupbintcp.frame(soupbintcp.LOGIN_REJECTED, soupbintcp.REJECT_NOT_AUTHORIZED),
            )
            return False
        if request.session and request.session != gateway.session:
            self.counters["logins_rejected"] += 1
            self._write(
                connection,
                soupbintcp.frame(soupbintcp.LOGIN_REJECTED, soupbintcp.REJECT_SESSION_UNAVAILABLE),
            )
            return False
        live = len(self._stream) + 1
        # Sequence 0 means "start with the next live message".
        start = request.sequence if 1 <= request.sequence <= live else live
        if self._active is not None:
            self._abort(self._active)
        self._active = connection
        self.counters["logins_accepted"] += 1
        self._write(connection, soupbintcp.encode_login_accepted(gateway.session, start))
        for message in self._stream[start - 1 :]:
            self._write(connection, soupbintcp.frame(soupbintcp.SEQUENCED, message))
            self.counters["replayed"] += 1
        return True

    def _on_order(self, connection: _Connection, payload: bytes) -> None:
        try:
            order = messages.decode(payload)
        except messages.MessageError:
            return
        if not isinstance(order, messages.NewOrder):
            return
        self.counters["orders"] += 1
        self._spawn(self._acknowledge(connection, order.token))

    async def _acknowledge(self, connection: _Connection, token: int) -> None:
        delay = self._faults.ack_delay_ms / 1000.0
        if delay > 0:
            await asyncio.sleep(delay)
        ack = messages.OrderAccepted(token, time.time_ns()).encode()
        # The order is accepted the moment it joins the stream, whether or not
        # the acknowledgement can be delivered on this connection.
        self._stream.append(ack)
        if self._write(connection, soupbintcp.frame(soupbintcp.SEQUENCED, ack)):
            self.counters["acks_sent"] += 1
        else:
            self.counters["acks_unsent"] += 1

    async def _heartbeats(self, connection: _Connection) -> None:
        interval = self._config.timing.session_heartbeat_s
        while not connection.closed:
            await asyncio.sleep(interval / 4)
            if self._faults.gateway_stalled:
                continue
            now = time.monotonic()
            if now - connection.last_received > 15 * interval:
                self._abort(connection)
                return
            if now - connection.last_sent >= interval:
                self._write(connection, soupbintcp.frame(soupbintcp.SERVER_HEARTBEAT))

    async def disconnect(self, down_s: float) -> None:
        """Drop the client and refuse connections for `down_s` seconds.

        For a moment before the drop the gateway keeps accepting orders but
        sends nothing back, so some acknowledgements exist only in the stream.
        The client can learn their fate only by resuming the session.
        """
        connection = self._active
        if connection is not None:
            connection.muted = True
            await asyncio.sleep(0.15)
            self._abort(connection)
        server, self._server = self._server, None
        await _close_server(server)
        await asyncio.sleep(down_s)
        await self.start()

    def status(self) -> dict[str, Any]:
        return {
            **self.counters,
            "stream_length": len(self._stream),
            "client_connected": self._active is not None,
            "listening": self._server is not None,
        }


class Exchange:
    """The publisher, the gateway and the control port together."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.faults = Faults()
        self.feed = FeedPublisher(config, self.faults)
        self.gateway = Gateway(config, self.faults)
        self._control: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        self.feed.open()
        await self.feed.serve_rerequests()
        await self.gateway.start()
        control = self.config.exchange.control
        self._control = await asyncio.start_server(
            self._handle_control, control.host, control.port, reuse_address=True
        )
        self._spawn(self.feed.run())

    async def stop(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await _close_server(self._control)
        await self.gateway.stop()
        self.feed.close()

    def _spawn(self, coroutine: Any) -> None:
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def status(self) -> dict[str, Any]:
        return {
            "feed": self.feed.status(),
            "gateway": self.gateway.status(),
            "faults": self.faults.describe(),
        }

    # -- control port -------------------------------------------------------

    async def _handle_control(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                try:
                    request = json.loads(line)
                    if not isinstance(request, dict):
                        raise CommandError("a command must be a JSON object")
                    reply = {"ok": True, "result": self.execute(request)}
                except (json.JSONDecodeError, CommandError) as exc:
                    reply = {"ok": False, "error": str(exc)}
                writer.write(json.dumps(reply).encode() + b"\n")
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    def _line_arg(self, request: dict[str, Any], allow_all: bool = False) -> list[str]:
        line = request.get("line")
        if allow_all and line == "all":
            return list(self.feed.lines)
        if line not in self.feed.lines:
            choices = sorted(self.feed.lines) + (["all"] if allow_all else [])
            raise CommandError(f"line must be one of {choices}, got {line!r}")
        return [line]

    @staticmethod
    def _number(request: dict[str, Any], key: str, low: float, high: float) -> float:
        value = request.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CommandError(f"{key} must be a number")
        if not low <= value <= high:
            raise CommandError(f"{key} must be between {low:g} and {high:g}")
        return float(value)

    def execute(self, request: dict[str, Any]) -> dict[str, Any]:
        """Apply one control command and return the resulting status."""
        command = request.get("cmd")
        if command == "status":
            pass
        elif command == "clear":
            self.faults.clear()
        elif command == "feed.drop":
            (line,) = self._line_arg(request)
            pct = self._number(request, "pct", 0, 100)
            if pct:
                self.faults.line_drop_pct[line] = pct
            else:
                self.faults.line_drop_pct.pop(line, None)
        elif command == "feed.mute":
            self.faults.lines_muted.update(self._line_arg(request, allow_all=True))
        elif command == "feed.unmute":
            self.faults.lines_muted.clear()
        elif command == "feed.skip":
            self.feed.skip(int(self._number(request, "count", 1, 100_000)))
        elif command == "feed.burst":
            self.feed.publish(int(self._number(request, "count", 1, 100_000)))
        elif command == "rerequest.mute":
            self.faults.rerequest_muted = True
        elif command == "rerequest.unmute":
            self.faults.rerequest_muted = False
        elif command == "gw.stall":
            self.faults.gateway_stalled = True
        elif command == "gw.unstall":
            self.faults.gateway_stalled = False
        elif command == "gw.delay":
            self.faults.ack_delay_ms = self._number(request, "ms", 0, 10_000)
        elif command == "gw.disconnect":
            down_s = self._number(request, "down_s", 0, 300) if "down_s" in request else 1.0
            self._spawn(self.gateway.disconnect(down_s))
        else:
            raise CommandError(f"unknown command {command!r}")
        log.info("control: %s", json.dumps(request, sort_keys=True))
        return self.status()


async def run(config: Config) -> None:
    """Run the exchange until cancelled."""
    exchange = Exchange(config)
    await exchange.start()
    log.info(
        "exchange up: feed %s, gateway %s, control %s",
        ", ".join(f"{line.name}={line.group}:{line.port}" for line in config.feed.lines),
        config.gateway.endpoint,
        config.exchange.control,
    )
    try:
        await asyncio.Event().wait()
    finally:
        await exchange.stop()


async def send_command(host: str, port: int, request: dict[str, Any], timeout: float = 3.0) -> dict[str, Any]:
    """Send one command to a running exchange's control port."""
    reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
    try:
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout)
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
    if not line:
        raise ConnectionError("control port closed the connection without replying")
    reply = json.loads(line)
    if not reply.get("ok"):
        raise CommandError(reply.get("error", "command failed"))
    return reply["result"]
