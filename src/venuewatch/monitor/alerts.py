"""Alert rules and the engine that turns conditions into firing alerts.

A rule is a named condition over the agent's periodic snapshot. The engine
adds the two things that make alerts usable on call:

  * `for_s`: the condition must hold this long before the alert fires, so a
    single bad sample does not page anyone,
  * `clear_s`: the condition must be false this long before the alert
    resolves, so an alert does not flap at a threshold.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from venuewatch.config import Config
from venuewatch.monitor.events import CRITICAL, WARNING

Snapshot = dict[str, Any]
Check = Callable[[Snapshot], str | None]

FIRING = "firing"
RESOLVED = "resolved"


@dataclass(frozen=True, slots=True)
class Rule:
    name: str
    severity: str
    meaning: str
    check: Check
    for_s: float = 0.0
    clear_s: float = 0.0


@dataclass(frozen=True, slots=True)
class Transition:
    rule: Rule
    status: str
    detail: str
    at: float
    since: float


@dataclass
class _Tracking:
    pending_since: float | None = None
    firing_since: float | None = None
    false_since: float | None = None
    detail: str = ""


class AlertEngine:
    def __init__(self, rules: list[Rule]) -> None:
        names = [rule.name for rule in rules]
        if len(names) != len(set(names)):
            raise ValueError("alert rule names must be unique")
        self.rules = rules
        self._state = {rule.name: _Tracking() for rule in rules}

    def evaluate(self, now: float, snapshot: Snapshot) -> list[Transition]:
        """Check every rule once and return the alerts that changed status."""
        transitions: list[Transition] = []
        for rule in self.rules:
            tracking = self._state[rule.name]
            detail = rule.check(snapshot)
            if detail is not None:
                tracking.false_since = None
                tracking.detail = detail
                if tracking.firing_since is not None:
                    continue
                if tracking.pending_since is None:
                    tracking.pending_since = now
                if now - tracking.pending_since >= rule.for_s:
                    tracking.firing_since = now
                    transitions.append(Transition(rule, FIRING, detail, now, now))
                continue
            tracking.pending_since = None
            if tracking.firing_since is None:
                continue
            if tracking.false_since is None:
                tracking.false_since = now
            if now - tracking.false_since >= rule.clear_s:
                since = tracking.firing_since
                tracking.firing_since = None
                tracking.false_since = None
                transitions.append(Transition(rule, RESOLVED, tracking.detail, now, since))
        return transitions

    def firing(self) -> dict[str, dict[str, Any]]:
        return {
            rule.name: {
                "severity": rule.severity,
                "since": self._state[rule.name].firing_since,
                "detail": self._state[rule.name].detail,
            }
            for rule in self.rules
            if self._state[rule.name].firing_since is not None
        }


def build_rules(config: Config) -> list[Rule]:
    """The rule set for one venue, with thresholds from the configuration."""
    timing = config.timing
    alerts = config.alerts
    line_names = [line.name for line in config.feed.lines]
    clear_s = 2 * alerts.eval_interval_s
    rules: list[Rule] = []

    def line_silent(name: str) -> Check:
        def check(snapshot: Snapshot) -> str | None:
            silent = snapshot["feed"]["lines"][name]["silent_s"]
            if silent >= timing.line_silent_s:
                return f"line {name} silent for {silent:.1f}s (no data, no heartbeats)"
            return None

        return check

    def line_loss(name: str) -> Check:
        def check(snapshot: Snapshot) -> str | None:
            lost = snapshot["feed"]["lines"][name]["lost_in_window"]
            if lost >= alerts.line_loss_messages:
                return f"line {name} missed {lost} messages in the last {alerts.window_s:g}s"
            return None

        return check

    for name in line_names:
        rules.append(
            Rule(
                f"FeedLineSilent:{name}",
                WARNING,
                "One feed line has stopped. The other line is carrying the feed alone.",
                line_silent(name),
                clear_s=clear_s,
            )
        )
        rules.append(
            Rule(
                f"FeedLineLoss:{name}",
                WARNING,
                "One feed line is losing messages. Arbitration is covering the loss.",
                line_loss(name),
                clear_s=clear_s,
            )
        )

    def feed_down(snapshot: Snapshot) -> str | None:
        lines = snapshot["feed"]["lines"]
        if all(lines[name]["silent_s"] >= timing.line_silent_s for name in line_names):
            quietest = min(lines[name]["silent_s"] for name in line_names)
            return f"every feed line silent for at least {quietest:.1f}s"
        return None

    def retransmits(snapshot: Snapshot) -> str | None:
        count = snapshot["feed"]["retransmitted_in_window"]
        if count > 0:
            return f"{count} messages missing on every line, recovered by retransmission"
        return None

    def data_lost(snapshot: Snapshot) -> str | None:
        count = snapshot["feed"]["unrecovered_in_window"]
        if count > 0:
            return f"{count} messages could not be recovered; market data state is incomplete"
        return None

    def kernel_drops(snapshot: Snapshot) -> str | None:
        lines = snapshot["feed"]["lines"]
        dropped = {name: lines[name]["kernel_drops_in_window"] for name in line_names}
        if any(dropped.values()):
            parts = ", ".join(f"{name}={count}" for name, count in dropped.items())
            return f"this host dropped feed datagrams at the socket ({parts})"
        return None

    def session_stale(snapshot: Snapshot) -> str | None:
        session = snapshot["session"]
        if session["state"] == "stale":
            return f"order session connected but silent for {session['quiet_s']:.1f}s"
        return None

    def session_down(snapshot: Snapshot) -> str | None:
        session = snapshot["session"]
        if session["state"] not in ("active", "stale"):
            return (
                f"no order session for {session['not_active_s']:.1f}s (state: {session['state']}): "
                f"{session['last_disconnect_reason'] or 'not yet connected'}"
            )
        return None

    def ack_latency(snapshot: Snapshot) -> str | None:
        orders = snapshot["orders"]
        p99 = orders["ack_p99_ms"]
        if p99 is not None and orders["acks_in_window"] >= 20 and p99 >= alerts.ack_latency_p99_ms:
            return (
                f"order acknowledgement p99 {p99:.1f} ms over {alerts.window_s:g}s "
                f"(threshold {alerts.ack_latency_p99_ms:g} ms)"
            )
        return None

    rules += [
        Rule(
            "FeedDown",
            CRITICAL,
            "No market data on any line. Prices held by the trading system are going stale.",
            feed_down,
            clear_s=clear_s,
        ),
        Rule(
            "FeedRetransmits",
            WARNING,
            "Messages were missing on every line at once and had to be requested again.",
            retransmits,
            clear_s=clear_s,
        ),
        Rule(
            "FeedDataLost",
            CRITICAL,
            "A gap could not be recovered. Market data state must be rebuilt before trading on it.",
            data_lost,
            clear_s=clear_s,
        ),
        Rule(
            "KernelReceiveDrops",
            WARNING,
            "Datagrams reached this host and were dropped because a receive buffer was full.",
            kernel_drops,
            clear_s=clear_s,
        ),
        Rule(
            "SessionStale",
            WARNING,
            "The order gateway has stopped sending, though the TCP connection is still up.",
            session_stale,
            clear_s=clear_s,
        ),
        Rule(
            "SessionDown",
            CRITICAL,
            "There is no usable order session. Orders cannot be sent or cancelled.",
            session_down,
            for_s=alerts.session_down_for_s,
            clear_s=clear_s,
        ),
        Rule(
            "AckLatencyHigh",
            WARNING,
            "The venue is acknowledging orders slowly.",
            ack_latency,
            for_s=2 * alerts.eval_interval_s,
            clear_s=clear_s,
        ),
    ]
    return rules
