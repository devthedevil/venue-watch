"""The feed monitor against a real publisher over loopback multicast."""

import asyncio
import socket
import sys

import pytest

from tests.conftest import run
from venuewatch.monitor.feed import FeedMonitor
from venuewatch.protocol import messages
from venuewatch.sim.exchange import Exchange

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="needs Linux multicast")


class Receiver:
    def __init__(self, config):
        self.sequences: list[int] = []
        self.quotes: list[messages.Quote] = []
        self.lost: list[tuple[int, int]] = []
        self.monitor = FeedMonitor(config, self._on_message, lambda s, c: self.lost.append((s, c)))

    def _on_message(self, sequence, payload, source, now):
        self.sequences.append(sequence)
        self.quotes.append(messages.decode(payload))

    async def until(self, condition, timeout=5.0):
        async def poll():
            while not condition():
                await asyncio.sleep(0.005)

        await asyncio.wait_for(poll(), timeout)


def with_feed(config, body):
    async def scenario():
        exchange = Exchange(config)
        exchange.feed.open()
        await exchange.feed.serve_rerequests()
        receiver = Receiver(config)
        receiver.monitor.start()
        try:
            return await body(exchange, receiver)
        finally:
            await receiver.monitor.stop()
            exchange.feed.close()

    return run(scenario())


def test_both_lines_deliver_one_ordered_stream(config):
    async def body(exchange, receiver):
        exchange.feed.publish(200)
        await receiver.until(lambda: len(receiver.sequences) == 200)
        await asyncio.sleep(0.05)
        return receiver, receiver.monitor.snapshot(0.0)

    receiver, snapshot = with_feed(config, body)
    assert receiver.sequences == list(range(1, 201))
    assert all(isinstance(quote, messages.Quote) for quote in receiver.quotes)
    assert snapshot["duplicates"] == 200  # every message arrived twice, once per line
    assert snapshot["lines"]["A"]["messages"] == snapshot["lines"]["B"]["messages"] == 200
    assert snapshot["lines"]["A"]["group_joined"] is True
    assert snapshot["lines"]["A"]["kernel_drops"] == 0
    assert snapshot["rerequests_sent"] == 0


def test_multi_message_packets(config):
    config = config.with_overrides(exchange={"messages_per_packet": 7})

    async def body(exchange, receiver):
        exchange.feed.publish(100)
        await receiver.until(lambda: len(receiver.sequences) == 100)
        return receiver

    assert with_feed(config, body).sequences == list(range(1, 101))


def test_muted_line_is_covered_by_the_other(config):
    async def body(exchange, receiver):
        exchange.feed.publish(10)
        exchange.execute({"cmd": "feed.mute", "line": "A"})
        exchange.feed.publish(50)
        exchange.execute({"cmd": "clear"})
        exchange.feed.publish(10)
        await receiver.until(lambda: len(receiver.sequences) == 70)
        await asyncio.sleep(0.05)
        return receiver, receiver.monitor.snapshot(0.0), exchange.status()["feed"]

    receiver, snapshot, truth = with_feed(config, body)
    assert receiver.sequences == list(range(1, 71))
    assert snapshot["lines"]["A"]["lost_messages"] == truth["lines"]["A"]["withheld_messages"] == 50
    assert snapshot["lines"]["A"]["behind_messages"] == 0
    assert snapshot["lines"]["B"]["lost_messages"] == 0
    assert snapshot["rerequests_sent"] == 0 and snapshot["unrecovered"] == 0


def test_silent_line_is_shown_as_behind_before_its_loss_is_confirmed(config):
    async def body(exchange, receiver):
        exchange.feed.publish(10)
        exchange.execute({"cmd": "feed.mute", "line": "A"})
        exchange.feed.publish(40)
        await receiver.until(lambda: len(receiver.sequences) == 50)
        return receiver.monitor.snapshot(0.0)

    snapshot = with_feed(config, body)
    # Line A has sent nothing since, so nothing proves the loss yet.
    assert snapshot["lines"]["A"]["lost_messages"] == 0
    assert snapshot["lines"]["A"]["behind_messages"] == 40
    assert snapshot["lines"]["B"]["behind_messages"] == 0


def test_gap_on_both_lines_is_recovered_by_retransmission(config):
    async def body(exchange, receiver):
        exchange.feed.publish(5)
        exchange.feed.skip(120)  # more than one reply datagram can carry
        exchange.feed.publish(5)
        await receiver.until(lambda: len(receiver.sequences) == 130)
        return receiver, receiver.monitor.snapshot(0.0), exchange.status()["feed"]

    receiver, snapshot, truth = with_feed(config, body)
    assert receiver.sequences == list(range(1, 131))
    assert snapshot["recovered_by_retransmit"] == 120
    assert snapshot["unrecovered"] == 0
    assert truth["rerequests"]["answered"] >= 2
    assert truth["rerequests"]["messages"] == 120


def test_dead_retransmission_server_means_reported_loss(config):
    async def body(exchange, receiver):
        exchange.execute({"cmd": "rerequest.mute"})
        exchange.feed.publish(5)
        exchange.feed.skip(40)
        exchange.feed.publish(5)
        await receiver.until(lambda: len(receiver.sequences) == 10, timeout=5.0)
        return receiver, receiver.monitor.snapshot(0.0)

    receiver, snapshot = with_feed(config, body)
    assert receiver.sequences == [1, 2, 3, 4, 5, 46, 47, 48, 49, 50]
    assert receiver.lost == [(6, 40)]
    assert snapshot["unrecovered"] == 40
    assert snapshot["rerequests_sent"] == config.timing.rerequest_attempts


def test_heartbeats_keep_an_idle_line_alive_and_expose_a_tail_gap(config):
    async def body(exchange, receiver):
        exchange.feed.publish(3)
        exchange.feed.skip(4)  # lost, and nothing is published after them
        await receiver.until(lambda: len(receiver.sequences) == 3)
        assert not receiver.monitor.arbiter.gap_open
        exchange.feed.heartbeat(now=1e12)  # force a heartbeat on every line
        await receiver.until(lambda: len(receiver.sequences) == 7)
        return receiver, receiver.monitor.snapshot(0.0)

    receiver, snapshot = with_feed(config, body)
    assert receiver.sequences == [1, 2, 3, 4, 5, 6, 7]
    assert snapshot["lines"]["A"]["heartbeats"] == 1
    assert snapshot["recovered_by_retransmit"] == 4


def test_burst_into_a_small_buffer_is_dropped_by_the_kernel_and_recovered(config):
    """The loss here is real: the kernel discards datagrams and counts them."""
    config = config.with_overrides(monitor={"rcvbuf": 8192})

    async def body(exchange, receiver):
        # Sent in one go on this event loop, so the receiver cannot drain in time.
        exchange.feed.publish(1500)
        await asyncio.sleep(0.05)
        # Nothing follows the burst, so only a heartbeat can show how far it went.
        exchange.feed.heartbeat(now=1e12)
        await receiver.until(lambda: len(receiver.sequences) == 1500, timeout=15.0)
        return receiver, receiver.monitor.snapshot(0.0)

    receiver, snapshot = with_feed(config, body)
    assert receiver.sequences == list(range(1, 1501))
    drops = snapshot["lines"]["A"]["kernel_drops"] + snapshot["lines"]["B"]["kernel_drops"]
    assert drops > 0
    # Per line, everything sent was either received or counted as dropped.
    for line in snapshot["lines"].values():
        assert line["messages"] + line["kernel_drops"] == 1500
    assert snapshot["recovered_by_retransmit"] > 0 and snapshot["unrecovered"] == 0


def test_garbage_datagrams_are_counted_not_fatal(config):
    async def body(exchange, receiver):
        line = config.feed.lines[0]
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton("127.0.0.1"))
            sock.sendto(b"not a packet", (line.group, line.port))
        exchange.feed.publish(3)
        await receiver.until(lambda: len(receiver.sequences) == 3)
        return receiver.monitor.snapshot(0.0)

    snapshot = with_feed(config, body)
    assert snapshot["lines"]["A"]["decode_errors"] == 1
