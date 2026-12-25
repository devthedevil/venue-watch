"""The monitoring agent: wires the feed, the session, alerts and recovery.

One asyncio process does four jobs:

  1. watches the market data feed and the order session,
  2. evaluates alert rules against a periodic snapshot,
  3. acts on what it sees: it closes a trading gate when it is not safe to
     send orders and reopens it when the venue has been healthy for a while,
  4. tracks incidents and, when one ends, classifies its likely root cause
     from the counters that moved while it was open.

The gate is the automated action that matters most. The rule is conservative
on purpose: an order sent on stale prices, or into a session whose state is
unknown, costs more than a few seconds without trading.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from venuewatch.config import Config, describe
from venuewatch.monitor import hoststats, rca
from venuewatch.monitor.alerts import FIRING, AlertEngine, build_rules
from venuewatch.monitor.events import CRITICAL, INFO, WARNING, EventLog
from venuewatch.monitor.feed import RETRANSMIT, FeedMonitor
from venuewatch.monitor.metrics import DeltaWindow, Registry, SampleWindow
from venuewatch.monitor.session import OrderSession, State
from venuewatch.protocol import messages

_LATENCY_BUCKETS = (
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0,
)  # fmt: skip

# Orders with no acknowledgement after this long stop being tracked.
_PENDING_ORDER_TTL_S = 120.0


@dataclass
class _Incident:
    number: int
    opened_ts: float
    opened_mono: float
    baseline_at: float
    baseline: dict[str, Any]
    alerts: set[str]
    worst_ack_p99_ms: float | None = None
    last_rtt_us: int | None = None
    group_joined: dict[str, bool | None] | None = None
    last_resolved_ts: float = 0.0
    quiet_since: float | None = None
    gate_closed_s: float = 0.0


class Agent:
    def __init__(self, config: Config, events: EventLog | None = None) -> None:
        self.config = config
        self.events = events or EventLog()
        self.registry = Registry()
        self.feed = FeedMonitor(config, self._on_feed_message, self._on_feed_lost)
        self.session = OrderSession(
            config, self._on_session_state, self._on_sequenced, self._on_session_notice
        )
        self.alerts = AlertEngine(build_rules(config))
        self._line_names = [line.name for line in config.feed.lines]

        window = config.alerts.window_s
        self._lost_windows = {name: DeltaWindow(window) for name in self._line_names}
        self._drop_windows = {name: DeltaWindow(window) for name in self._line_names}
        self._retransmit_window = DeltaWindow(window)
        self._unrecovered_window = DeltaWindow(window)
        self._ack_window = SampleWindow(window)

        self._pending_orders: dict[int, tuple[float, int]] = {}
        self._next_token = 1
        self.orders = {"sent": 0, "acked": 0, "replayed": 0, "held": 0, "expired": 0}

        self._gate_open = False
        self._gate_reasons: dict[str, float] = {}
        self._gate_clear_since: float | None = None
        self._gate_closed_at: float | None = None
        self._data_lost_at: float | None = None
        self._not_active_since: float | None = None
        self._session_losses: deque[tuple[float, str]] = deque(maxlen=64)

        self._session_retransmits = 0
        self._last_tcp: tuple[int, int] | None = None  # (connection id, total_retrans)

        self._history: deque[tuple[float, dict[str, Any]]] = deque()
        self._incident: _Incident | None = None
        self._incident_count = 0
        self._last_incident_closed: float | None = None
        self._last_feed: dict[str, Any] = {}
        self.status: dict[str, Any] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self._started_mono = 0.0
        self._build_metrics()

    # -- lifecycle ----------------------------------------------------------

    async def start(self) -> None:
        self._started_mono = time.monotonic()
        self._not_active_since = self._started_mono
        self.events.emit(
            "agent.started",
            "monitor started",
            config={k: v for k, v in describe(self.config).items() if k in ("feed", "timing", "alerts")},
        )
        self.feed.start()
        for name, (requested, effective) in self.feed.rcvbuf_clamped.items():
            self.events.emit(
                "feed.rcvbuf.clamped",
                f"line {name}: asked for a {requested}-byte receive buffer, kernel granted "
                f"{effective // 2}; net.core.rmem_max is capping it",
                WARNING,
                line=name,
                requested=requested,
                effective=effective,
            )
        self.session.start()
        self._tasks = [
            asyncio.ensure_future(self._evaluate_loop()),
            asyncio.ensure_future(self._order_loop()),
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        await self.session.stop()
        await self.feed.stop()
        if self._incident is not None:
            self._close_incident(time.monotonic(), resolved=False)
        self.events.emit("agent.stopped", "monitor stopped")

    # -- feed callbacks -----------------------------------------------------

    def _on_feed_message(self, sequence: int, payload: bytes, source: str, now: float) -> None:
        if source == RETRANSMIT or source == "buffered":
            return
        # Feed latency compares the venue's clock with ours. That is only
        # meaningful when both are disciplined to the same source (PTP).
        try:
            message = messages.decode(payload)
        except messages.MessageError:
            return
        if isinstance(message, messages.Quote):
            delay = (time.time_ns() - message.exchange_ns) / 1e9
            self._feed_latency.observe(max(delay, 0.0))

    def _on_feed_lost(self, start: int, count: int) -> None:
        self._data_lost_at = time.monotonic()
        self.events.emit(
            "feed.gap.unrecovered",
            f"gave up on sequences {start}-{start + count - 1}: {count} messages lost",
            CRITICAL,
            first_sequence=start,
            count=count,
        )

    # -- session callbacks --------------------------------------------------

    def _on_session_state(self, previous: State, state: State, reason: str) -> None:
        now = time.monotonic()
        if state is State.ACTIVE:
            self._not_active_since = None
        elif state is not State.STALE and self._not_active_since is None:
            # Kept through every reconnect attempt, so it measures the outage.
            self._not_active_since = now
        if previous in (State.ACTIVE, State.STALE) and state is State.BACKOFF:
            # Why a working session ended. Kept as a history so an incident
            # can name its first loss: later ones are usually consequences.
            self._session_losses.append((now, reason.split("; retry")[0]))
        severity = WARNING if state in (State.STALE, State.BACKOFF) else INFO
        text = f"order session {previous.value} -> {state.value}"
        self.events.emit(
            "session.state",
            f"{text}: {reason}" if reason else text,
            severity,
            previous=previous.value,
            state=state.value,
            reason=reason,
        )
        if state is not State.ACTIVE and self._gate_open:
            # Do not wait for the next evaluation: stop order flow the moment
            # the session stops being usable.
            self._gate_reasons.setdefault("session_not_active", now)
            self._close_gate(now, [self._session_gate_text()], ["session_not_active"])

    def _session_gate_text(self) -> str:
        return f"order session is not active (state: {self.session.state.value})"

    def _close_gate(self, now: float, texts: list[str], reasons: list[str]) -> None:
        self._gate_open = False
        self._gate_closed_at = now
        self._gate_clear_since = None
        self.events.emit(
            "gate.closed", "order flow halted: " + "; ".join(texts), WARNING, reasons=sorted(reasons)
        )

    def _on_session_notice(self, text: str) -> None:
        self.events.emit("session.resume.mismatch", text, WARNING)

    def _on_sequenced(self, sequence: int, payload: bytes) -> None:
        try:
            message = messages.decode(payload)
        except messages.MessageError:
            return
        if not isinstance(message, messages.OrderAccepted):
            return
        pending = self._pending_orders.pop(message.token, None)
        if pending is None:
            return
        sent_at, connection_id = pending
        self.orders["acked"] += 1
        if connection_id != self.session.connection_id:
            # Sent on an earlier connection, learned about on this one: the
            # acknowledgement only exists for us because the session resumed.
            self.orders["replayed"] += 1
            return
        now = time.monotonic()
        latency = now - sent_at
        self._ack_latency.observe(latency)
        self._ack_window.add(now, latency)

    # -- order flow ---------------------------------------------------------

    async def _order_loop(self) -> None:
        """Send a steady stream of small orders while the gate is open.

        This stands in for the trading system. Its acknowledgement latency is
        the session's health signal, and it is what the gate protects.
        """
        interval = 1.0 / self.config.monitor.order_rate
        symbol = self.config.exchange.symbols[0]
        while True:
            await asyncio.sleep(interval)
            if not self._gate_open:
                self.orders["held"] += 1
                continue
            token = self._next_token
            order = messages.NewOrder(
                token=token,
                side=messages.BUY if token % 2 else messages.SELL,
                symbol=symbol,
                quantity=100,
                price=1_000_000,
                send_ns=time.time_ns(),
            )
            if self.session.send_unsequenced(order.encode()):
                self._next_token += 1
                self._pending_orders[token] = (time.monotonic(), self.session.connection_id)
                self.orders["sent"] += 1

    def _expire_orders(self, now: float) -> None:
        cutoff = now - _PENDING_ORDER_TTL_S
        expired = [token for token, (sent, _) in self._pending_orders.items() if sent < cutoff]
        for token in expired:
            del self._pending_orders[token]
        self.orders["expired"] += len(expired)

    # -- the gate -----------------------------------------------------------

    def _update_gate(self, now: float, feed: dict[str, Any]) -> None:
        timing = self.config.timing
        reasons: dict[str, str] = {}
        if self.session.state is not State.ACTIVE:
            reasons["session_not_active"] = self._session_gate_text()
        if all(feed["lines"][name]["silent_s"] >= timing.line_silent_s for name in self._line_names):
            reasons["feed_stale"] = "no market data on any line"
        if self._data_lost_at is not None:
            if now - self._data_lost_at < timing.gate_reopen_s:
                reasons["feed_data_lost"] = "an unrecovered gap left market data incomplete"
            else:
                self._data_lost_at = None
        # A gap the other line fills is over in microseconds. Being behind for
        # longer than two retransmission timeouts means prices are incomplete.
        if feed["behind_s"] >= 2 * timing.rerequest_timeout_ms / 1000.0:
            reasons["feed_recovering"] = "a feed gap is still being recovered"

        for reason in reasons:
            self._gate_reasons.setdefault(reason, now)
        for reason in list(self._gate_reasons):
            if reason not in reasons:
                del self._gate_reasons[reason]

        if reasons:
            self._gate_clear_since = None
            if self._gate_open:
                self._close_gate(now, list(reasons.values()), list(reasons))
            return
        if self._gate_open:
            return
        if self._gate_clear_since is None:
            self._gate_clear_since = now
        # At startup there is no history of trouble to wait out.
        hold = timing.gate_reopen_s if self._gate_closed_at is not None else 0.0
        if now - self._gate_clear_since >= hold:
            self._gate_open = True
            if self._gate_closed_at is None:
                self.events.emit("gate.opened", "order flow enabled: session active, feed live")
            else:
                halted = now - self._gate_closed_at
                if self._incident is not None:
                    self._incident.gate_closed_s += halted
                self.events.emit(
                    "gate.opened",
                    f"order flow resumed after {halted:.1f}s: venue healthy for {hold:g}s",
                    halted_s=round(halted, 3),
                )

    # -- evaluation ---------------------------------------------------------

    def _totals(self, feed: dict[str, Any], host: hoststats.HostCounters) -> dict[str, Any]:
        session = self.session.counters
        return {
            "line_lost": {n: feed["lines"][n]["lost_messages"] for n in self._line_names},
            "line_kernel_drops": {n: feed["lines"][n]["kernel_drops"] for n in self._line_names},
            "filled_by_other_line": feed["filled_by_other_line"],
            "retransmitted": feed["recovered_by_retransmit"],
            "unrecovered": feed["unrecovered"],
            "rerequest_timeouts": feed["rerequest_timeouts"],
            "host_udp_rcvbuf_errors": host.udp_rcvbuf_errors,
            "host_softnet_dropped": host.softnet_backlog_dropped,
            "session_disconnects": session["disconnects"],
            "session_stale_episodes": session["stale_episodes"],
            "session_connect_failures": session["connect_failures"],
            "session_login_rejects": session["login_rejects"],
            "session_login_timeouts": session["login_timeouts"],
            "session_retransmits": self._session_retransmits,
            "acks_replayed": self.orders["replayed"],
        }

    def _sample_tcp(self) -> hoststats.TcpInfo | None:
        info = self.session.tcp_info()
        if info is None:
            return None
        connection = self.session.connection_id
        if self._last_tcp is not None and self._last_tcp[0] == connection:
            self._session_retransmits += max(0, info.total_retrans - self._last_tcp[1])
        else:
            self._session_retransmits += info.total_retrans
        self._last_tcp = (connection, info.total_retrans)
        return info

    def evaluate(self, now: float | None = None) -> dict[str, Any]:
        """Take one snapshot, update the gate, alerts and incident state."""
        now = time.monotonic() if now is None else now
        feed = self.feed.snapshot(now)
        host = hoststats.read_host_counters()
        tcp = self._sample_tcp()
        session = self.session.snapshot(now)
        self._expire_orders(now)

        for name in self._line_names:
            line = feed["lines"][name]
            line["lost_in_window"] = int(self._lost_windows[name].update(now, line["lost_messages"]))
            line["kernel_drops_in_window"] = int(self._drop_windows[name].update(now, line["kernel_drops"]))
        feed["retransmitted_in_window"] = int(
            self._retransmit_window.update(now, feed["recovered_by_retransmit"])
        )
        feed["unrecovered_in_window"] = int(self._unrecovered_window.update(now, feed["unrecovered"]))

        session["not_active_s"] = (
            0.0 if self._not_active_since is None else round(now - self._not_active_since, 3)
        )
        p50 = self._ack_window.quantile(now, 0.5)
        p99 = self._ack_window.quantile(now, 0.99)
        orders = {
            **self.orders,
            "pending": len(self._pending_orders),
            "acks_in_window": self._ack_window.count(now),
            "ack_p50_ms": None if p50 is None else round(p50 * 1000, 3),
            "ack_p99_ms": None if p99 is None else round(p99 * 1000, 3),
        }

        self._last_feed = feed
        self._update_gate(now, feed)
        snapshot = {"feed": feed, "session": session, "orders": orders}
        totals = self._totals(feed, host)
        self._history.append((now, totals))
        horizon = now - 2 * self.config.alerts.window_s - 5.0
        while len(self._history) > 2 and self._history[1][0] < horizon:
            self._history.popleft()

        for transition in self.alerts.evaluate(now, snapshot):
            rule = transition.rule
            if transition.status == FIRING:
                self.events.emit(
                    "alert.firing",
                    f"{rule.name}: {transition.detail}",
                    rule.severity,
                    alert=rule.name,
                    meaning=rule.meaning,
                )
                self._on_alert_firing(now, rule.name)
            else:
                self.events.emit(
                    "alert.resolved",
                    f"{rule.name} resolved after {transition.at - transition.since:.1f}s",
                    INFO,
                    alert=rule.name,
                    duration_s=round(transition.at - transition.since, 3),
                )
                if self._incident is not None:
                    self._incident.last_resolved_ts = time.time()
        self._track_incident(now, orders, tcp, feed)
        self._update_metrics(now, feed, session, orders, tcp)
        return {
            "gate": {"open": self._gate_open, "closed_reasons": sorted(self._gate_reasons)},
            "alerts": self.alerts.firing(),
            "incident": None if self._incident is None else self._incident.number,
            "incidents_total": self._incident_count,
            **snapshot,
            "host": {
                "counters_available": host.available,
                "udp_rcvbuf_errors": host.udp_rcvbuf_errors,
                "udp_in_errors": host.udp_in_errors,
                "softnet_backlog_dropped": host.softnet_backlog_dropped,
                "softnet_time_squeeze": host.softnet_time_squeeze,
                "tcp_retrans_segs": host.tcp_retrans_segs,
            },
        }

    async def _evaluate_loop(self) -> None:
        interval = self.config.alerts.eval_interval_s
        while True:
            await asyncio.sleep(interval)
            self.status = self.evaluate()

    # -- incidents ----------------------------------------------------------

    def _baseline(self, now: float) -> tuple[float, dict[str, Any]]:
        """Counters from just before the trouble started.

        Windowed alerts fire some time after the first bad sample, so the
        baseline is taken from one alert window before the incident opened.
        """
        target = now - self.config.alerts.window_s - self.config.alerts.eval_interval_s
        if self._last_incident_closed is not None:
            # Never reach back into the previous incident's counters.
            target = max(target, self._last_incident_closed)
        chosen = self._history[0]
        for entry in self._history:
            if entry[0] > target:
                break
            chosen = entry
        return chosen

    def _on_alert_firing(self, now: float, name: str) -> None:
        if self._incident is None:
            self._incident_count += 1
            baseline_at, baseline = self._baseline(now)
            self._incident = _Incident(
                number=self._incident_count,
                opened_ts=time.time(),
                opened_mono=now,
                baseline_at=baseline_at,
                baseline=baseline,
                alerts=set(),
            )
            self.events.emit(
                "incident.opened",
                f"incident {self._incident_count} opened by {name}",
                WARNING,
                incident=self._incident_count,
            )
        self._incident.alerts.add(name)
        self._incident.quiet_since = None

    def _track_incident(
        self,
        now: float,
        orders: dict[str, Any],
        tcp: hoststats.TcpInfo | None,
        feed: dict[str, Any],
    ) -> None:
        incident = self._incident
        if incident is None:
            return
        p99 = orders["ack_p99_ms"]
        if p99 is not None and (incident.worst_ack_p99_ms is None or p99 > incident.worst_ack_p99_ms):
            incident.worst_ack_p99_ms = p99
        if tcp is not None:
            incident.last_rtt_us = tcp.rtt_us
        joined = {n: feed["lines"][n]["group_joined"] for n in self._line_names}
        if incident.group_joined is None:
            incident.group_joined = joined
        else:
            # Remember a missing membership even if it comes back later.
            for name, value in joined.items():
                if value is False:
                    incident.group_joined[name] = False
        if self.alerts.firing():
            incident.quiet_since = None
            return
        if incident.quiet_since is None:
            incident.quiet_since = now
        if now - incident.quiet_since >= self.config.alerts.quiet_s:
            self._close_incident(now, resolved=True)

    def _close_incident(self, now: float, resolved: bool) -> None:
        incident = self._incident
        assert incident is not None
        self._incident = None
        self._last_incident_closed = now
        current = self._history[-1][1] if self._history else incident.baseline
        base = incident.baseline

        def delta(key: str) -> int:
            return int(current[key] - base[key])

        def line_delta(key: str) -> dict[str, int]:
            return {n: int(current[key][n] - base[key][n]) for n in self._line_names}

        if not self._gate_open and self._gate_closed_at is not None:
            incident.gate_closed_s += now - self._gate_closed_at
        evidence = rca.Evidence(
            alerts=frozenset(incident.alerts),
            line_lost=line_delta("line_lost"),
            line_kernel_drops=line_delta("line_kernel_drops"),
            line_group_joined=incident.group_joined or {},
            line_rcvbuf_bytes={
                n: self._last_feed["lines"][n]["rcvbuf_bytes"]
                for n in self._line_names
                if n in self._last_feed.get("lines", {})
            },
            filled_by_other_line=delta("filled_by_other_line"),
            retransmitted=delta("retransmitted"),
            unrecovered=delta("unrecovered"),
            rerequest_timeouts=delta("rerequest_timeouts"),
            host_udp_rcvbuf_errors=delta("host_udp_rcvbuf_errors"),
            host_softnet_dropped=delta("host_softnet_dropped"),
            session_disconnects=delta("session_disconnects"),
            session_stale_episodes=delta("session_stale_episodes"),
            session_connect_failures=delta("session_connect_failures"),
            session_login_rejects=delta("session_login_rejects"),
            session_login_timeouts=delta("session_login_timeouts"),
            disconnect_reason=next(
                (reason for at, reason in self._session_losses if at >= incident.baseline_at),
                self.session.last_disconnect_reason,
            ),
            tcp_retransmits=delta("session_retransmits"),
            tcp_rtt_us=incident.last_rtt_us,
            ack_p99_ms=incident.worst_ack_p99_ms,
            acks_replayed=delta("acks_replayed"),
        )
        diagnoses = rca.classify(evidence)
        ended_ts = incident.last_resolved_ts if resolved and incident.last_resolved_ts else time.time()
        titles = "; ".join(d.title for d in diagnoses) or "no rule matched the evidence"
        self.events.emit(
            "incident.closed",
            f"incident {incident.number} {'resolved' if resolved else 'still open at shutdown'}: {titles}",
            INFO if resolved else WARNING,
            incident=incident.number,
            resolved=resolved,
            opened_ts=round(incident.opened_ts, 6),
            ended_ts=round(ended_ts, 6),
            duration_s=round(ended_ts - incident.opened_ts, 3),
            alerts=sorted(incident.alerts),
            gate_closed_s=round(incident.gate_closed_s, 3),
            diagnoses=[d.to_dict() for d in diagnoses],
            evidence={
                "line_lost": evidence.line_lost,
                "line_kernel_drops": evidence.line_kernel_drops,
                "filled_by_other_line": evidence.filled_by_other_line,
                "retransmitted": evidence.retransmitted,
                "unrecovered": evidence.unrecovered,
                "session_disconnects": evidence.session_disconnects,
                "acks_replayed": evidence.acks_replayed,
                "tcp_retransmits": evidence.tcp_retransmits,
                "tcp_rtt_us": evidence.tcp_rtt_us,
                "worst_ack_p99_ms": evidence.ack_p99_ms,
            },
        )

    # -- metrics ------------------------------------------------------------

    def _build_metrics(self) -> None:
        r = self.registry
        self._m_line_messages = r.counter(
            "venuewatch_feed_line_messages_total", "Messages received per feed line.", ("line",)
        )
        self._m_line_lost = r.counter(
            "venuewatch_feed_line_lost_messages_total",
            "Messages a feed line failed to deliver, by its own sequence numbers.",
            ("line",),
        )
        self._m_line_drops = r.counter(
            "venuewatch_feed_kernel_drops_total",
            "Datagrams the kernel dropped at a feed socket (receive buffer full).",
            ("line",),
        )
        self._m_line_silent = r.gauge(
            "venuewatch_feed_line_silent_seconds",
            "Seconds since a feed line last delivered data or a heartbeat.",
            ("line",),
        )
        self._m_delivered = r.counter(
            "venuewatch_feed_delivered_messages_total", "Messages delivered in order after arbitration."
        )
        self._m_gap = r.counter(
            "venuewatch_feed_gap_messages_total",
            "Messages that arrived out of order, by how the gap was resolved.",
            ("resolution",),
        )
        self._m_rerequests = r.counter("venuewatch_feed_rerequests_total", "Retransmission requests sent.")
        self._feed_latency = r.histogram(
            "venuewatch_feed_latency_seconds",
            "Venue timestamp to receipt, for messages delivered live.",
            _LATENCY_BUCKETS,
        )
        self._m_session_state = r.gauge(
            "venuewatch_session_state", "1 for the order session's current state.", ("state",)
        )
        self._m_session_disconnects = r.counter(
            "venuewatch_session_disconnects_total", "Times an established order session was lost."
        )
        self._m_session_rtt = r.gauge(
            "venuewatch_session_tcp_rtt_seconds", "Kernel smoothed round-trip time of the session."
        )
        self._m_session_retrans = r.counter(
            "venuewatch_session_tcp_retransmits_total", "TCP segments retransmitted on the session."
        )
        self._m_orders = r.counter("venuewatch_orders_total", "Orders by outcome.", ("outcome",))
        self._ack_latency = r.histogram(
            "venuewatch_order_ack_latency_seconds",
            "Order sent to acknowledgement received.",
            _LATENCY_BUCKETS,
        )
        self._m_gate = r.gauge("venuewatch_gate_open", "1 when order flow is allowed.")
        self._m_alert = r.gauge(
            "venuewatch_alert_firing", "1 while an alert is firing.", ("alert", "severity")
        )
        self._m_incidents = r.counter("venuewatch_incidents_total", "Incidents opened.")

    def _update_metrics(
        self,
        now: float,
        feed: dict[str, Any],
        session: dict[str, Any],
        orders: dict[str, Any],
        tcp: hoststats.TcpInfo | None,
    ) -> None:
        for name in self._line_names:
            line = feed["lines"][name]
            self._m_line_messages.set_total(line["messages"], line=name)
            self._m_line_lost.set_total(line["lost_messages"], line=name)
            self._m_line_drops.set_total(line["kernel_drops"], line=name)
            self._m_line_silent.set(line["silent_s"], line=name)
        self._m_delivered.set_total(feed["delivered"])
        self._m_gap.set_total(feed["filled_by_other_line"], resolution="other_line")
        self._m_gap.set_total(feed["recovered_by_retransmit"], resolution="retransmit")
        self._m_gap.set_total(feed["unrecovered"], resolution="unrecovered")
        self._m_rerequests.set_total(feed["rerequests_sent"])
        for state in State:
            self._m_session_state.set(1 if session["state"] == state.value else 0, state=state.value)
        self._m_session_disconnects.set_total(session["disconnects"])
        self._m_session_retrans.set_total(self._session_retransmits)
        if tcp is not None:
            self._m_session_rtt.set(tcp.rtt_us / 1e6)
        for outcome in ("sent", "acked", "replayed", "held", "expired"):
            self._m_orders.set_total(orders[outcome], outcome=outcome)
        self._m_gate.set(1 if self._gate_open else 0)
        firing = self.alerts.firing()
        for rule in self.alerts.rules:
            self._m_alert.set(1 if rule.name in firing else 0, alert=rule.name, severity=rule.severity)
        self._m_incidents.set_total(self._incident_count)

    @property
    def gate_open(self) -> bool:
        return self._gate_open
