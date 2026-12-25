"""The simulator itself: it is the ground truth the monitor is checked against."""

import asyncio

import pytest

from tests.conftest import run
from venuewatch.protocol import moldudp64 as mold
from venuewatch.sim.exchange import CommandError, Exchange, send_command


def test_publisher_counts_what_it_sends_and_withholds(config):
    async def scenario():
        exchange = Exchange(config)
        exchange.feed.open()
        try:
            exchange.feed.publish(10)
            exchange.execute({"cmd": "feed.mute", "line": "A"})
            exchange.feed.publish(5)
            exchange.execute({"cmd": "clear"})
            exchange.feed.skip(7)
            exchange.feed.publish(1)
            return exchange.status()["feed"]
        finally:
            exchange.feed.close()

    feed = run(scenario())
    assert feed["next_sequence"] == 24
    assert feed["published"] == 16 and feed["skipped"] == 7
    assert feed["lines"]["A"]["sent_messages"] == 11
    assert feed["lines"]["A"]["withheld_messages"] == 5
    assert feed["lines"]["B"]["sent_messages"] == 16
    assert feed["lines"]["B"]["withheld_messages"] == 0


def test_retransmission_serves_only_what_exists(config):
    exchange = Exchange(config)
    exchange.feed.skip(100)
    reply = mold.decode(exchange.feed.retransmit(40, 5))
    assert (reply.sequence, reply.count) == (40, 5)
    # A request running past the end is answered with what there is.
    assert mold.decode(exchange.feed.retransmit(99, 50)).count == 2
    # A large request is cut to one datagram; the client asks again for the rest.
    assert 1 < mold.decode(exchange.feed.retransmit(1, 100)).count < 100
    assert exchange.feed.retransmit(101, 1) is None
    assert exchange.feed.retransmit(0, 1) is None


def test_retained_messages_are_capped(config):
    exchange = Exchange(config.with_overrides(exchange={"retain_messages": 50}))
    exchange.feed.skip(200)
    assert exchange.feed.retransmit(150, 1) is None  # aged out
    assert mold.decode(exchange.feed.retransmit(151, 1)).sequence == 151


def test_synthetic_prices_are_reproducible(config):
    first, second = Exchange(config), Exchange(config)
    first.feed.skip(50)
    second.feed.skip(50)
    strip = slice(None, -8)  # all but the wall-clock timestamp
    assert [m[strip] for m in first.feed._store] == [m[strip] for m in second.feed._store]


@pytest.mark.parametrize(
    ("request_", "message"),
    [
        ({"cmd": "feed.explode"}, "unknown command"),
        ({}, "unknown command"),
        ({"cmd": "feed.drop", "line": "C", "pct": 10}, "line must be one of"),
        ({"cmd": "feed.drop", "line": "all", "pct": 10}, "line must be one of"),
        ({"cmd": "feed.drop", "line": "A", "pct": 150}, "between 0 and 100"),
        ({"cmd": "feed.drop", "line": "A"}, "pct must be a number"),
        ({"cmd": "feed.skip", "count": 0}, "between 1 and"),
        ({"cmd": "feed.burst", "count": "many"}, "count must be a number"),
        ({"cmd": "gw.delay", "ms": -1}, "between 0 and"),
        ({"cmd": "gw.delay", "ms": True}, "ms must be a number"),
    ],
)
def test_bad_control_commands_are_refused(config, request_, message):
    with pytest.raises(CommandError, match=message):
        Exchange(config).execute(request_)


def test_faults_can_be_set_and_cleared(config):
    exchange = Exchange(config)
    exchange.execute({"cmd": "feed.drop", "line": "A", "pct": 25})
    exchange.execute({"cmd": "feed.mute", "line": "all"})
    exchange.execute({"cmd": "rerequest.mute"})
    exchange.execute({"cmd": "gw.stall"})
    faults = exchange.execute({"cmd": "gw.delay", "ms": 40})["faults"]
    assert faults == {
        "line_drop_pct": {"A": 25.0},
        "lines_muted": ["A", "B"],
        "rerequest_muted": True,
        "gateway_stalled": True,
        "ack_delay_ms": 40.0,
    }
    exchange.execute({"cmd": "feed.drop", "line": "A", "pct": 0})
    assert exchange.faults.line_drop_pct == {}
    cleared = exchange.execute({"cmd": "clear"})["faults"]
    assert cleared["lines_muted"] == [] and not cleared["gateway_stalled"]


def test_control_port_speaks_json_lines(config):
    async def scenario():
        exchange = Exchange(config)
        await exchange.start()
        control = config.exchange.control
        try:
            status = await send_command(control.host, control.port, {"cmd": "status"})
            with pytest.raises(CommandError, match="unknown command"):
                await send_command(control.host, control.port, {"cmd": "nope"})
            reader, writer = await asyncio.open_connection(control.host, control.port)
            writer.write(b"this is not json\n[1, 2]\n")
            first = await reader.readline()
            second = await reader.readline()
            writer.close()
            return status, first, second
        finally:
            await exchange.stop()

    status, first, second = run(scenario())
    assert status["gateway"]["listening"] is True
    assert b'"ok": false' in first
    assert b"must be a JSON object" in second
