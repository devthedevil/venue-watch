"""The order session against a real in-process gateway over loopback TCP."""

import asyncio
import random

import pytest

from tests.conftest import run
from venuewatch.monitor.session import OrderSession, State, backoff_delay
from venuewatch.protocol import messages
from venuewatch.sim.exchange import Exchange


class Client:
    """An OrderSession plus a record of everything it reported."""

    def __init__(self, config):
        self.states: list[tuple[State, str]] = []
        self.acks: list[tuple[int, int]] = []  # (sequence, token)
        self.notices: list[str] = []
        self.session = OrderSession(
            config,
            on_state=lambda previous, state, reason: self.states.append((state, reason)),
            on_sequenced=lambda seq, payload: self.acks.append((seq, messages.decode(payload).token)),
            on_notice=self.notices.append,
            rng=random.Random(1),
        )

    def order(self, token: int) -> bool:
        order = messages.NewOrder(token, messages.BUY, "ALFA", 100, 1_000_000, 0)
        return self.session.send_unsequenced(order.encode())

    async def until(self, condition, timeout=5.0):
        async def poll():
            while not condition():
                await asyncio.sleep(0.01)

        await asyncio.wait_for(poll(), timeout)

    async def until_state(self, state, timeout=5.0):
        await self.until(lambda: self.session.state is state, timeout)


def with_lab(config, body):
    async def scenario():
        exchange = Exchange(config)
        await exchange.start()
        client = Client(config)
        client.session.start()
        try:
            return await body(exchange, client)
        finally:
            await client.session.stop()
            await exchange.stop()

    return run(scenario())


def test_login_then_orders_are_acknowledged_in_sequence(config):
    async def body(exchange, client):
        await client.until_state(State.ACTIVE)
        for token in (101, 102, 103):
            assert client.order(token)
        await client.until(lambda: len(client.acks) == 3)
        return exchange.status()["gateway"], client.session.snapshot(0.0)

    gateway, snapshot = with_lab(config, body)
    assert gateway["orders"] == 3 and gateway["acks_sent"] == 3
    assert snapshot["next_sequence"] == 4
    assert snapshot["tcp"]["total_retrans"] == 0


def test_orders_are_refused_while_not_active(config):
    client = Client(config)
    assert client.session.state is State.DISCONNECTED
    assert client.order(1) is False


def test_resume_replays_what_was_missed_while_disconnected(config):
    async def body(exchange, client):
        await client.until_state(State.ACTIVE)
        client.order(1)
        await client.until(lambda: len(client.acks) == 1)
        first_connection = client.session.connection_id

        # The gateway accepts two more orders but drops the session before
        # their acknowledgements go out, then refuses connections for a while.
        drop = asyncio.ensure_future(exchange.gateway.disconnect(down_s=0.5))
        await asyncio.sleep(0.02)
        client.order(2)
        client.order(3)
        await client.until(lambda: client.session.state is State.BACKOFF)
        assert len(client.acks) == 1
        await drop
        await client.until_state(State.ACTIVE)
        await client.until(lambda: len(client.acks) == 3)
        return exchange.status()["gateway"], client, first_connection

    gateway, client, first_connection = with_lab(config, body)
    assert client.acks == [(1, 1), (2, 2), (3, 3)]
    assert gateway["acks_unsent"] == 2 and gateway["replayed"] == 2
    assert client.session.connection_id == first_connection + 1
    assert client.session.counters["disconnects"] == 1
    # While the gateway was down, attempts were refused, not hung.
    assert client.session.counters["connect_failures"] >= 1
    assert client.notices == []


def test_wrong_password_is_rejected_and_retried_with_backoff(config):
    bad = config.with_overrides(gateway={"password": "wrong"})

    async def scenario():
        exchange = Exchange(config)
        await exchange.start()
        client = Client(bad)
        client.session.start()
        try:
            await client.until(lambda: client.session.counters["login_rejects"] >= 2)
            return exchange.status()["gateway"], client
        finally:
            await client.session.stop()
            await exchange.stop()

    gateway, client = run(scenario())
    assert gateway["logins_accepted"] == 0 and gateway["logins_rejected"] >= 2
    assert State.ACTIVE not in [state for state, _ in client.states]
    assert any("login rejected, reason A" in reason for _, reason in client.states)


def test_stalled_gateway_goes_stale_then_recovers_without_reconnecting(config):
    async def body(exchange, client):
        await client.until_state(State.ACTIVE)
        exchange.execute({"cmd": "gw.stall"})
        await client.until_state(State.STALE, timeout=3.0)
        exchange.execute({"cmd": "gw.unstall"})
        await client.until_state(State.ACTIVE, timeout=3.0)
        return client

    client = with_lab(config, body)
    assert client.session.counters["stale_episodes"] == 1
    assert client.session.counters["disconnects"] == 0
    assert client.session.counters["logins"] == 1


def test_dead_gateway_is_abandoned_and_the_session_resumes_later(config):
    async def body(exchange, client):
        await client.until_state(State.ACTIVE)
        exchange.execute({"cmd": "gw.stall"})
        # Past the dead timeout the client closes the connection itself.
        await client.until(lambda: client.session.counters["disconnects"] == 1, timeout=5.0)
        # Reconnects complete the TCP handshake, but the hung process never answers.
        await client.until(lambda: client.session.counters["login_timeouts"] >= 1, timeout=5.0)
        exchange.execute({"cmd": "gw.unstall"})
        await client.until_state(State.ACTIVE, timeout=5.0)
        return client

    client = with_lab(config, body)
    reasons = [reason for _, reason in client.states]
    assert any("no data from peer" in reason and "closed locally" in reason for reason in reasons)
    assert any("login timed out" in reason for reason in reasons)
    assert client.session.counters["logins"] == 2


def test_gateway_that_never_listens_is_retried(config):
    async def scenario():
        client = Client(config)
        client.session.start()
        try:
            await client.until(lambda: client.session.counters["connect_failures"] >= 3)
        finally:
            await client.session.stop()
        return client

    client = run(scenario())
    assert client.session.counters["logins"] == 0
    assert any("ConnectionRefusedError" in reason for _, reason in client.states)


def test_resume_mismatch_is_reported(config):
    async def body(exchange, client):
        # Pretend we had already processed 50 messages the venue never sent.
        client.session.next_sequence = 51
        await client.until_state(State.ACTIVE)
        return client

    client = with_lab(config, body)
    assert client.notices == ["asked to resume at sequence 51, venue starts at 1"]
    assert client.session.next_sequence == 1
    assert client.session.counters["resume_mismatches"] == 1


@pytest.mark.parametrize("attempt", [1, 2, 3, 6, 30])
def test_backoff_grows_then_caps_and_always_jitters(attempt):
    rng = random.Random(attempt)
    ceiling = min(5.0, 0.25 * 2 ** (attempt - 1))
    delays = [backoff_delay(attempt, 0.25, 5.0, rng) for _ in range(200)]
    assert all(ceiling / 2 <= delay <= ceiling for delay in delays)
    assert max(delays) - min(delays) > ceiling / 4, "delays should be spread, not synchronized"
