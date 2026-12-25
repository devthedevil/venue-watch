"""Scripted fault scenarios: break one thing, watch it get handled.

Each scenario starts a fresh exchange and monitor, injects a fault through
the exchange's control port, waits for the monitor to detect it, recover and
close the incident, then checks the outcome against what should have
happened. The same scenarios are the demo and the end-to-end test suite.

Where the exchange knows the ground truth, such as exactly how many messages
it withheld from a line, the monitor's own count is checked against it.
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from venuewatch import report
from venuewatch.config import AlertConfig, Config, TimingConfig, validate
from venuewatch.monitor.agent import Agent
from venuewatch.monitor.events import EventLog
from venuewatch.sim.exchange import CommandError, Exchange, send_command


def demo_config() -> Config:
    """Timings shortened so that a scenario takes seconds, not minutes.

    The shipped defaults follow venue conventions (one-second heartbeats).
    This profile scales every timer down by about five. config/demo.toml
    holds the same values for running the pieces by hand.
    """
    config = Config(
        timing=TimingConfig(
            feed_heartbeat_s=0.2,
            line_silent_s=0.8,
            arbitration_window_ms=10.0,
            rerequest_timeout_ms=50.0,
            rerequest_attempts=3,
            session_heartbeat_s=0.2,
            session_stale_s=0.6,
            session_dead_s=1.5,
            login_timeout_s=1.0,
            reconnect_base_s=0.2,
            reconnect_max_s=1.0,
            gate_reopen_s=1.0,
        ),
        alerts=AlertConfig(
            eval_interval_s=0.1,
            window_s=3.0,
            quiet_s=2.0,
            line_loss_messages=50,
            ack_latency_p99_ms=25.0,
            session_down_for_s=0.5,
        ),
    )
    validate(config)
    return config


@dataclass(frozen=True, slots=True)
class Step:
    at: float
    command: dict[str, Any]
    note: str
    clears: bool = False


Check = Callable[["Outcome"], tuple[str, bool, str]]


@dataclass(frozen=True, slots=True)
class Scenario:
    name: str
    summary: str
    steps: tuple[Step, ...]
    expect_alerts: frozenset[str]
    expect_cause: str
    expect_gate_closed: bool
    overrides: dict[str, dict[str, Any]] = field(default_factory=dict)
    extra_checks: tuple[Check, ...] = ()


@dataclass
class Outcome:
    """Everything known when a scenario ends."""

    scenario: Scenario
    incidents: list[report.Incident]
    monitor: dict[str, Any]
    exchange: dict[str, Any]
    events_path: Path
    report_path: Path
    checks: list[tuple[str, bool, str]] = field(default_factory=list)
    timed_out: bool = False

    @property
    def passed(self) -> bool:
        return not self.timed_out and all(ok for _, ok, _ in self.checks)


def _line_loss_matches_exchange(line: str) -> Check:
    def check(outcome: Outcome) -> tuple[str, bool, str]:
        seen = outcome.monitor["feed"]["lines"][line]["lost_messages"]
        truth = outcome.exchange["feed"]["lines"][line]["withheld_messages"]
        detail = f"monitor counted {seen} lost on line {line}; exchange withheld {truth}"
        return "line loss matches the exchange", seen == truth, detail

    return check


def _no_data_lost(outcome: Outcome) -> tuple[str, bool, str]:
    lost = outcome.monitor["feed"]["unrecovered"]
    delivered = outcome.monitor["feed"]["delivered"]
    detail = f"{delivered} messages delivered in order, {lost} unrecovered"
    return "no market data lost", lost == 0, detail


def _unrecovered_equals(count: int) -> Check:
    def check(outcome: Outcome) -> tuple[str, bool, str]:
        lost = outcome.monitor["feed"]["unrecovered"]
        detail = f"monitor reported {lost} unrecovered; exchange skipped {count}"
        return "loss counted exactly", lost == count, detail

    return check


def _retransmitted_at_least(count: int) -> Check:
    def check(outcome: Outcome) -> tuple[str, bool, str]:
        recovered = outcome.monitor["feed"]["recovered_by_retransmit"]
        detail = f"{recovered} messages recovered by retransmission"
        return "gap recovered by retransmission", recovered >= count, detail

    return check


def _kernel_drops_seen(outcome: Outcome) -> tuple[str, bool, str]:
    lines = outcome.monitor["feed"]["lines"]
    drops = {name: line["kernel_drops"] for name, line in lines.items()}
    text = ", ".join(f"{name}={count}" for name, count in drops.items())
    detail = f"kernel socket drops {text}"
    return "drops read from the kernel", any(drops.values()), detail


def _acks_replayed(outcome: Outcome) -> tuple[str, bool, str]:
    replayed = outcome.monitor["orders"]["replayed"]
    unsent = outcome.exchange["gateway"]["acks_unsent"]
    detail = f"{replayed} acknowledgements recovered by replay; gateway had {unsent} undelivered"
    return "missed acknowledgements replayed", replayed == unsent and replayed > 0, detail


def _session_resumed(outcome: Outcome) -> tuple[str, bool, str]:
    session = outcome.monitor["session"]
    detail = f"session {session['state']} after {session['logins']} logins"
    return "session re-established", session["state"] == "active" and session["logins"] >= 2, detail


SCENARIOS: tuple[Scenario, ...] = (
    Scenario(
        name="line-loss",
        summary="Line A drops 30% of its packets. Line B should cover every one.",
        steps=(
            Step(0.0, {"cmd": "feed.drop", "line": "A", "pct": 30}, "30% packet loss on line A"),
            Step(3.0, {"cmd": "clear"}, "loss on line A cleared", clears=True),
        ),
        expect_alerts=frozenset({"FeedLineLoss:A"}),
        expect_cause="line_loss_upstream",
        expect_gate_closed=False,
        extra_checks=(_line_loss_matches_exchange("A"), _no_data_lost),
    ),
    Scenario(
        name="line-down",
        summary="Line A goes silent. The feed should continue on line B alone.",
        steps=(
            Step(0.0, {"cmd": "feed.mute", "line": "A"}, "line A stops publishing"),
            Step(2.5, {"cmd": "clear"}, "line A restored", clears=True),
        ),
        expect_alerts=frozenset({"FeedLineSilent:A"}),
        expect_cause="line_down_upstream",
        expect_gate_closed=False,
        extra_checks=(_line_loss_matches_exchange("A"), _no_data_lost),
    ),
    Scenario(
        name="feed-outage",
        summary="Both lines go silent. Order flow should halt, then resume after catch-up.",
        steps=(
            Step(0.0, {"cmd": "feed.mute", "line": "all"}, "both feed lines stop publishing"),
            Step(2.0, {"cmd": "clear"}, "both feed lines restored", clears=True),
        ),
        expect_alerts=frozenset({"FeedDown"}),
        expect_cause="feed_outage_upstream",
        expect_gate_closed=True,
        extra_checks=(_no_data_lost,),
    ),
    Scenario(
        name="publisher-gap",
        summary="200 messages never reach either line. Retransmission should recover them.",
        steps=(Step(0.0, {"cmd": "feed.skip", "count": 200}, "publisher skips 200 messages on both lines"),),
        expect_alerts=frozenset({"FeedRetransmits"}),
        expect_cause="loss_common_to_all_lines",
        expect_gate_closed=False,
        extra_checks=(_retransmitted_at_least(200), _no_data_lost),
    ),
    Scenario(
        name="host-drops",
        summary="A burst overflows an undersized receive buffer. The kernel, not the venue, drops.",
        steps=(Step(0.0, {"cmd": "feed.burst", "count": 3000}, "publisher sends a 3000-message burst"),),
        expect_alerts=frozenset({"KernelReceiveDrops"}),
        expect_cause="local_receive_buffer_overflow",
        expect_gate_closed=False,
        overrides={"monitor": {"rcvbuf": 32768}},
        extra_checks=(_kernel_drops_seen, _no_data_lost),
    ),
    Scenario(
        name="unrecoverable-gap",
        summary="150 messages are lost and the retransmission server does not answer.",
        steps=(
            Step(0.0, {"cmd": "rerequest.mute"}, "retransmission server stops answering"),
            Step(0.1, {"cmd": "feed.skip", "count": 150}, "publisher skips 150 messages on both lines"),
            Step(2.0, {"cmd": "clear"}, "retransmission server restored", clears=True),
        ),
        expect_alerts=frozenset({"FeedDataLost"}),
        expect_cause="feed_data_lost",
        expect_gate_closed=True,
        extra_checks=(_unrecovered_equals(150),),
    ),
    Scenario(
        name="gateway-stall",
        summary="The gateway process hangs with its TCP connection still open.",
        steps=(
            Step(0.0, {"cmd": "gw.stall"}, "order gateway stops responding"),
            Step(4.0, {"cmd": "clear"}, "order gateway responsive again", clears=True),
        ),
        expect_alerts=frozenset({"SessionStale", "SessionDown"}),
        expect_cause="gateway_unresponsive",
        expect_gate_closed=True,
        extra_checks=(_session_resumed,),
    ),
    Scenario(
        name="gateway-slow",
        summary="The gateway takes 60 ms to acknowledge orders. The network is healthy.",
        steps=(
            Step(0.0, {"cmd": "gw.delay", "ms": 60}, "order gateway delays acknowledgements by 60 ms"),
            Step(3.0, {"cmd": "clear"}, "acknowledgement delay removed", clears=True),
        ),
        expect_alerts=frozenset({"AckLatencyHigh"}),
        expect_cause="gateway_slow",
        expect_gate_closed=False,
    ),
    Scenario(
        name="session-drop",
        summary="The gateway drops the session and refuses connections for 1.5 seconds.",
        steps=(
            Step(
                0.0, {"cmd": "gw.disconnect", "down_s": 1.5}, "order gateway drops the session and restarts"
            ),
        ),
        expect_alerts=frozenset({"SessionDown"}),
        expect_cause="peer_closed_session",
        expect_gate_closed=True,
        extra_checks=(_acks_replayed, _session_resumed),
    ),
)

BY_NAME = {scenario.name: scenario for scenario in SCENARIOS}


async def _wait_for(condition: Callable[[], bool], timeout: float, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        await asyncio.sleep(interval)
    return condition()


class _ExchangeHandle:
    """An exchange either in this process or in a child process."""

    def __init__(self, config: Config, spawn: bool) -> None:
        self._config = config
        self._spawn = spawn
        self._exchange: Exchange | None = None
        self._process: asyncio.subprocess.Process | None = None

    async def start(self) -> None:
        if not self._spawn:
            self._exchange = Exchange(self._config)
            await self._exchange.start()
            return
        self._process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "venuewatch",
            "exchange",
            "--profile",
            "demo",
            "--quiet",
            stdout=asyncio.subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 10.0
        while True:
            try:
                await self.command({"cmd": "status"})
                return
            except (TimeoutError, OSError):
                if self._process.returncode is not None:
                    raise RuntimeError(
                        f"exchange exited with code {self._process.returncode}; "
                        "is another exchange already using these ports?"
                    ) from None
                if time.monotonic() > deadline:
                    raise RuntimeError("exchange did not start within 10 seconds") from None
                await asyncio.sleep(0.05)

    async def command(self, request: dict[str, Any]) -> dict[str, Any]:
        if self._exchange is not None:
            return self._exchange.execute(request)
        control = self._config.exchange.control
        return await send_command(control.host, control.port, request)

    async def stop(self) -> None:
        if self._exchange is not None:
            await self._exchange.stop()
        if self._process is not None and self._process.returncode is None:
            self._process.terminate()
            try:
                await asyncio.wait_for(self._process.wait(), 5.0)
            except TimeoutError:
                self._process.kill()
                await self._process.wait()


async def run_scenario(
    scenario: Scenario,
    out_dir: Path,
    spawn: bool = True,
    say: Callable[[str], None] = lambda text: None,
    timeout_s: float = 45.0,
) -> Outcome:
    """Run one scenario from a clean start and return what happened."""
    config = demo_config().with_overrides(**scenario.overrides)
    out_dir.mkdir(parents=True, exist_ok=True)
    events_path = out_dir / f"{scenario.name}.jsonl"
    report_path = out_dir / f"{scenario.name}.md"
    events_path.unlink(missing_ok=True)

    exchange = _ExchangeHandle(config, spawn)
    await exchange.start()
    log = EventLog(events_path)
    agent = Agent(config, log)
    timed_out = False
    monitor_status: dict[str, Any] = {}
    exchange_status: dict[str, Any] = {}
    try:
        await agent.start()
        if not await _wait_for(lambda: agent.gate_open, 10.0):
            raise RuntimeError("monitor did not reach a healthy state within 10 seconds")
        # Let a baseline build up, so the incident's counters start from zero.
        await asyncio.sleep(1.0)
        say("healthy: session active, both feed lines live, order flow enabled")

        started = time.monotonic()
        for step in scenario.steps:
            await asyncio.sleep(max(0.0, started + step.at - time.monotonic()))
            kind = "cleared" if step.clears else "injected"
            agent.events.emit(f"fault.{kind}", step.note, command=step.command)
            await exchange.command(step.command)
            say(f"fault {kind}: {step.note}")

        def closed() -> bool:
            return any(e.kind == "incident.closed" for e in log.events)

        timed_out = not await _wait_for(closed, timeout_s)
        # One more evaluation after the incident, for final counters.
        await asyncio.sleep(2 * config.alerts.eval_interval_s)
        monitor_status = agent.status
        with contextlib.suppress(OSError, CommandError, asyncio.TimeoutError):
            exchange_status = await exchange.command({"cmd": "status"})
    finally:
        await agent.stop()
        log.close()
        await exchange.stop()

    incidents = report.build_incidents(log.events)
    report_path.write_text(report.render(log.events, source=events_path.name), encoding="utf-8")
    outcome = Outcome(
        scenario, incidents, monitor_status, exchange_status, events_path, report_path,
        timed_out=timed_out,
    )  # fmt: skip
    _check(outcome, log)
    return outcome


def _check(outcome: Outcome, log: EventLog) -> None:
    scenario = outcome.scenario
    checks = outcome.checks
    incidents = outcome.incidents
    resolved = [i for i in incidents if i.resolved]
    checks.append(
        (
            "incident detected and resolved",
            len(resolved) == 1 and len(incidents) == 1,
            f"{len(incidents)} incident(s), {len(resolved)} resolved",
        )
    )
    if not incidents:
        return
    incident = incidents[0]
    missing = sorted(scenario.expect_alerts - set(incident.alerts))
    checks.append(
        (
            "expected alerts fired",
            not missing,
            ", ".join(incident.alerts) + (f" (missing {', '.join(missing)})" if missing else ""),
        )
    )
    checks.append(
        (
            "root cause classified",
            scenario.expect_cause in incident.causes,
            f"{', '.join(incident.causes) or 'unclassified'} (expected {scenario.expect_cause})",
        )
    )
    gate_closed = any(e.kind == "gate.closed" for e in log.events)
    if scenario.expect_gate_closed:
        detail = f"halted for {incident.gate_closed_s:.1f} s, then resumed" if gate_closed else "never halted"
        checks.append(
            ("order flow halted while unsafe", gate_closed and outcome.monitor["gate"]["open"], detail)
        )
    else:
        checks.append(
            ("order flow kept running", not gate_closed, "halted" if gate_closed else "never halted")
        )
    if outcome.monitor and outcome.exchange:
        checks.extend(check(outcome) for check in scenario.extra_checks)
