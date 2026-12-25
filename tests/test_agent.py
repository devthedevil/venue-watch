"""The whole agent against an in-process exchange: gate, alerts, incidents."""

import asyncio
import sys

import pytest

from tests.conftest import run
from venuewatch import report
from venuewatch.monitor.agent import Agent
from venuewatch.monitor.events import EventLog
from venuewatch.sim.exchange import Exchange

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="needs Linux multicast")


async def until(condition, timeout=10.0):
    async def poll():
        while not condition():
            await asyncio.sleep(0.02)

    await asyncio.wait_for(poll(), timeout)


def kinds(log):
    return [event.kind for event in log.events]


def with_lab(config, body, timeout=40.0):
    async def scenario():
        exchange = Exchange(config)
        await exchange.start()
        log = EventLog()
        agent = Agent(config, log)
        await agent.start()
        stopped = False
        try:
            await until(lambda: agent.gate_open)
            result = await body(exchange, agent, log)
            await agent.stop()
            stopped = True
            return result, log
        finally:
            if not stopped:
                await agent.stop()
            await exchange.stop()

    return run(scenario(), timeout=timeout)


def test_healthy_lab_trades_and_raises_nothing(config):
    async def body(exchange, agent, log):
        await until(lambda: agent.orders["acked"] >= 20)
        return agent.status, agent.registry.render()

    (status, metrics), log = with_lab(config, body)
    assert status["gate"] == {"open": True, "closed_reasons": []}
    assert status["alerts"] == {} and status["incident"] is None
    assert status["session"]["state"] == "active"
    assert status["feed"]["unrecovered"] == 0
    assert status["orders"]["ack_p99_ms"] is not None
    assert status["host"]["counters_available"] is True
    assert "venuewatch_gate_open 1" in metrics
    assert 'venuewatch_session_state{state="active"} 1' in metrics
    assert 'venuewatch_alert_firing{alert="FeedDown",severity="critical"} 0' in metrics
    assert "venuewatch_order_ack_latency_seconds_count" in metrics
    assert "alert.firing" not in kinds(log)
    assert kinds(log)[0] == "agent.started" and kinds(log)[-1] == "agent.stopped"


def test_gate_holds_orders_while_the_session_is_down_then_resumes(config):
    async def body(exchange, agent, log):
        await until(lambda: agent.orders["acked"] >= 5)
        drop = asyncio.ensure_future(exchange.gateway.disconnect(down_s=1.0))
        await until(lambda: not agent.gate_open)
        sent_while_closed = agent.orders["sent"]
        held_before = agent.orders["held"]
        await asyncio.sleep(0.5)
        # Nothing is sent into a session whose state is unknown.
        assert agent.orders["sent"] == sent_while_closed
        assert agent.orders["held"] > held_before
        await drop
        await until(lambda: agent.gate_open)
        await until(lambda: agent.orders["sent"] > sent_while_closed)
        await until(lambda: "incident.closed" in kinds(log), timeout=15.0)
        return agent.status, exchange.status()["gateway"]

    (status, gateway), log = with_lab(config, body)
    (incident,) = report.build_incidents(log.events)
    assert incident.resolved and incident.causes == ["peer_closed_session"]
    assert "SessionDown" in incident.alerts
    assert incident.gate_closed_s > 1.0
    closed = next(e for e in log.events if e.kind == "gate.closed")
    assert closed.data["reasons"] == ["session_not_active"]
    # Every acknowledgement the gateway could not deliver came back on resume.
    assert status["orders"]["replayed"] == gateway["acks_unsent"] > 0
    assert incident.evidence["acks_replayed"] == gateway["acks_unsent"]


def test_feed_outage_closes_the_gate_and_is_diagnosed(config):
    async def body(exchange, agent, log):
        await asyncio.sleep(0.5)
        exchange.execute({"cmd": "feed.mute", "line": "all"})
        await until(lambda: "FeedDown" in agent.status.get("alerts", {}))
        assert not agent.gate_open
        assert "feed_stale" in agent.status["gate"]["closed_reasons"]
        exchange.execute({"cmd": "clear"})
        await until(lambda: "incident.closed" in kinds(log), timeout=20.0)
        return agent.status

    status, log = with_lab(config, body)
    (incident,) = report.build_incidents(log.events)
    assert incident.causes == ["feed_outage_upstream"]
    assert status["gate"]["open"] is True
    # Everything published during the outage was fetched afterwards.
    assert status["feed"]["unrecovered"] == 0
    assert status["feed"]["recovered_by_retransmit"] > 0


def test_incident_still_open_at_shutdown_is_recorded_as_unresolved(config):
    async def body(exchange, agent, log):
        await asyncio.sleep(0.5)
        exchange.execute({"cmd": "feed.mute", "line": "A"})
        await until(lambda: "FeedLineSilent:A" in agent.status.get("alerts", {}))
        return None

    _, log = with_lab(config, body)
    (incident,) = report.build_incidents(log.events)
    assert incident.resolved is False
    assert incident.causes == ["line_down_upstream"]
    assert "not resolved when the monitor stopped" in report.render(log.events)


def test_clamped_receive_buffer_is_called_out(config):
    with open("/proc/sys/net/core/rmem_max") as handle:
        rmem_max = int(handle.read())
    config = config.with_overrides(monitor={"rcvbuf": rmem_max * 4})

    async def body(exchange, agent, log):
        return None

    _, log = with_lab(config, body)
    clamped = [e for e in log.events if e.kind == "feed.rcvbuf.clamped"]
    assert len(clamped) == 2
    assert f"kernel granted {rmem_max}" in clamped[0].message
