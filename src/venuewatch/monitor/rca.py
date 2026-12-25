"""Root cause classification from the evidence gathered during an incident.

The classifier answers the first question on any incident call: is this us,
the network, or the venue? It is a small set of explicit rules, ordered from
the strongest evidence to the weakest, and each diagnosis lists the evidence
it rests on so a person can check the reasoning rather than trust it.

It is a first hypothesis for the engineer on call, not a verdict. Confidence
is "high" only where a kernel counter directly records the cause.
"""

from __future__ import annotations

from dataclasses import dataclass, field

LOCAL = "this host"
NETWORK = "network path"
VENUE = "venue"
VENUE_OR_NETWORK = "venue or network path"


@dataclass(frozen=True, slots=True)
class Evidence:
    """What changed between the start and the end of one incident."""

    alerts: frozenset[str] = frozenset()
    line_lost: dict[str, int] = field(default_factory=dict)
    line_kernel_drops: dict[str, int] = field(default_factory=dict)
    line_group_joined: dict[str, bool | None] = field(default_factory=dict)
    line_rcvbuf_bytes: dict[str, int] = field(default_factory=dict)
    filled_by_other_line: int = 0
    retransmitted: int = 0
    unrecovered: int = 0
    rerequest_timeouts: int = 0
    host_udp_rcvbuf_errors: int = 0
    host_softnet_dropped: int = 0
    session_disconnects: int = 0
    session_stale_episodes: int = 0
    session_connect_failures: int = 0
    session_login_rejects: int = 0
    session_login_timeouts: int = 0
    disconnect_reason: str = ""
    tcp_retransmits: int = 0
    tcp_rtt_us: int | None = None
    ack_p99_ms: float | None = None
    acks_replayed: int = 0


@dataclass(frozen=True, slots=True)
class Diagnosis:
    cause: str
    title: str
    where: str
    confidence: str
    evidence: tuple[str, ...]
    next_steps: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "cause": self.cause,
            "title": self.title,
            "where": self.where,
            "confidence": self.confidence,
            "evidence": list(self.evidence),
            "next_steps": list(self.next_steps),
        }


def _silent_lines(evidence: Evidence) -> list[str]:
    prefix = "FeedLineSilent:"
    return sorted(name[len(prefix) :] for name in evidence.alerts if name.startswith(prefix))


def _recovery_summary(evidence: Evidence) -> str:
    parts = []
    if evidence.filled_by_other_line:
        parts.append(f"{evidence.filled_by_other_line} gap messages filled by the other line")
    if evidence.retransmitted:
        parts.append(f"{evidence.retransmitted} recovered by retransmission")
    if evidence.unrecovered:
        parts.append(f"{evidence.unrecovered} not recovered")
    return ", ".join(parts) if parts else "no messages needed recovery"


def classify_feed(evidence: Evidence) -> Diagnosis | None:
    lines = sorted(evidence.line_lost)
    dropped = {name: count for name, count in evidence.line_kernel_drops.items() if count}
    silent = _silent_lines(evidence)
    not_joined = sorted(n for n, joined in evidence.line_group_joined.items() if joined is False)
    lossy = [name for name in lines if evidence.line_lost.get(name, 0) > 0]

    if dropped:
        buffers = ", ".join(
            f"{name}={evidence.line_rcvbuf_bytes[name]} bytes"
            for name in sorted(dropped)
            if name in evidence.line_rcvbuf_bytes
        )
        proof = [
            "kernel socket drop counter rose: "
            + ", ".join(f"line {name} +{count}" for name, count in sorted(dropped.items())),
            f"host-wide UDP RcvbufErrors rose by {evidence.host_udp_rcvbuf_errors}",
            f"recovery: {_recovery_summary(evidence)}",
        ]
        if buffers:
            proof.append(f"receive buffer as the kernel reports it: {buffers}")
        return Diagnosis(
            cause="local_receive_buffer_overflow",
            title="This host dropped feed datagrams: a socket receive buffer overflowed",
            where=LOCAL,
            confidence="high",
            evidence=tuple(proof),
            next_steps=(
                "Raise the feed sockets' SO_RCVBUF, and net.core.rmem_max so the kernel honours it.",
                "Size the buffer for the venue's peak burst, not its average rate.",
                "Check the feed handler was not starved: CPU pinning, IRQ affinity, noisy neighbours.",
                "If bursts keep outrunning the consumer, consider busy polling or kernel bypass.",
            ),
        )

    if evidence.host_softnet_dropped and (evidence.retransmitted or evidence.unrecovered or lossy):
        return Diagnosis(
            cause="local_backlog_drops",
            title="This host dropped packets before they reached a socket",
            where=LOCAL,
            confidence="medium",
            evidence=(
                f"softnet backlog drops rose by {evidence.host_softnet_dropped}",
                "no per-socket drops, so the loss was earlier in the receive path",
                f"recovery: {_recovery_summary(evidence)}",
            ),
            next_steps=(
                "Raise net.core.netdev_max_backlog and check net.core.netdev_budget.",
                "Check NIC ring sizes and drop counters with ethtool -g and ethtool -S.",
                "Check which CPU handles the NIC's interrupts and what else runs there.",
            ),
        )

    if evidence.unrecovered:
        return Diagnosis(
            cause="feed_data_lost",
            title="Messages were lost on every line and retransmission did not recover them",
            where=VENUE_OR_NETWORK,
            confidence="medium",
            evidence=(
                f"{evidence.unrecovered} messages never arrived on any line",
                f"{evidence.rerequest_timeouts} retransmission requests timed out",
                "no local socket or backlog drops, so the datagrams did not reach this host",
            ),
            next_steps=(
                "Treat market data state as incomplete: rebuild it from a snapshot before trading on it.",
                "Check the retransmission server is reachable from this host (routing, firewall).",
                "Raise it with the venue, quoting the missing sequence range from the event log.",
            ),
        )

    if "FeedDown" in evidence.alerts or (silent and silent == lines):
        if not_joined:
            return Diagnosis(
                cause="local_membership_lost",
                title="This host is no longer a member of the feed's multicast groups",
                where=LOCAL,
                confidence="high",
                evidence=(
                    f"group membership missing in /proc/net/igmp for line(s) {', '.join(not_joined)}",
                    "every line went silent, heartbeats included",
                ),
                next_steps=(
                    "Check whether the feed interface was reconfigured or bounced.",
                    "Restart the feed handler to rejoin, then find what removed the membership.",
                ),
            )
        return Diagnosis(
            cause="feed_outage_upstream",
            title="Every feed line went silent at once, heartbeats included",
            where=VENUE_OR_NETWORK,
            confidence="medium",
            evidence=(
                "no data and no heartbeats on any line",
                "no local socket or backlog drops during the silence",
                "this host is still joined to every group",
            ),
            next_steps=(
                "Check the venue's status notices: a publisher outage silences both lines.",
                "Capture on the feed interface (tcpdump) to confirm nothing is arriving.",
                "If only this host is affected, check IGMP snooping and the querier on the switch:"
                " a membership that silently times out looks exactly like this.",
            ),
        )

    if silent:
        name = silent[0]
        if evidence.line_group_joined.get(name) is False:
            return Diagnosis(
                cause="local_membership_lost",
                title=f"This host is no longer a member of line {name}'s multicast group",
                where=LOCAL,
                confidence="high",
                evidence=(f"group for line {name} missing in /proc/net/igmp",),
                next_steps=("Rejoin the group and find what removed the membership.",),
            )
        return Diagnosis(
            cause="line_down_upstream",
            title=f"Feed line {name} stopped; the other line carried the feed alone",
            where=VENUE_OR_NETWORK,
            confidence="medium",
            evidence=(
                f"line {name}: no data and no heartbeats",
                "the other line stayed healthy, so the publisher itself was up",
                f"this host is still joined to line {name}'s group",
                f"recovery: {_recovery_summary(evidence)}",
            ),
            next_steps=(
                f"Redundancy is gone until line {name} returns: a loss on the other line now costs data.",
                f"Check line {name}'s path: switch port, cross-connect, IGMP snooping for its group.",
                "Ask the venue whether that line's publisher is down.",
            ),
        )

    if evidence.retransmitted and lossy == lines:
        return Diagnosis(
            cause="loss_common_to_all_lines",
            title="The same messages were missing on every line",
            where=VENUE_OR_NETWORK,
            confidence="medium",
            evidence=(
                f"{evidence.retransmitted} messages arrived on no line and were retransmitted",
                "no local socket or backlog drops",
                "independent line failures rarely lose the same sequence numbers",
            ),
            next_steps=(
                "Look for what the lines share: the publisher, or a common switch or NIC on this side.",
                "Check NIC-level drop counters (ethtool -S), which sit below what this tool can see.",
            ),
        )

    if lossy:
        name = max(lossy, key=lambda line: evidence.line_lost[line])
        return Diagnosis(
            cause="line_loss_upstream",
            title=f"Feed line {name} lost messages; arbitration covered every one",
            where=NETWORK,
            confidence="medium",
            evidence=(
                f"line {name} missed {evidence.line_lost[name]} messages",
                f"recovery: {_recovery_summary(evidence)}",
                "no local socket or backlog drops, so the loss was before this host",
            ),
            next_steps=(
                f"Check line {name}'s path for errors: switch port discards, CRC errors, optics.",
                "No data was lost, but a simultaneous loss on the other line would not be covered.",
            ),
        )
    return None


def classify_session(evidence: Evidence) -> Diagnosis | None:
    rtt = "unknown" if evidence.tcp_rtt_us is None else f"{evidence.tcp_rtt_us} us"
    tcp_healthy = evidence.tcp_retransmits == 0
    reason = evidence.disconnect_reason
    replay = f"{evidence.acks_replayed} acknowledgements recovered by session replay"

    if evidence.session_login_rejects:
        return Diagnosis(
            cause="login_rejected",
            title="The venue rejected the session login",
            where=VENUE,
            confidence="high",
            evidence=(f"{evidence.session_login_rejects} login(s) rejected: {reason}",),
            next_steps=(
                "Check credentials and the session name with the venue.",
                "Check no other process is logged in with the same session.",
            ),
        )

    if evidence.session_stale_episodes and "no data from peer" in reason:
        if tcp_healthy:
            proof = [
                "heartbeats stopped; the session was closed locally after the timeout",
                f"zero TCP retransmissions and RTT {rtt}: the peer's kernel kept acknowledging",
            ]
            if evidence.session_login_timeouts:
                proof.append(
                    f"{evidence.session_login_timeouts} reconnect attempt(s) completed the TCP "
                    "handshake but got no login reply"
                )
            proof.append("a live TCP stack with a silent application points at a hung process")
            proof.append(replay)
            return Diagnosis(
                cause="gateway_unresponsive",
                title="The gateway stopped responding while its TCP connection stayed up",
                where=VENUE,
                confidence="medium",
                evidence=tuple(proof),
                next_steps=(
                    "Orders sent just before the stall have unknown status until replay: reconcile them.",
                    "Report it to the venue with the time heartbeats stopped.",
                ),
            )
        return Diagnosis(
            cause="path_blackhole",
            title="The path to the gateway stopped passing traffic",
            where=NETWORK,
            confidence="medium",
            evidence=(
                "heartbeats stopped; the session was closed locally after the timeout",
                f"{evidence.tcp_retransmits} TCP retransmissions: our segments were not acknowledged",
            ),
            next_steps=(
                "Check the route and the link to the venue; try the backup gateway.",
                "Reconcile orders sent before the stall once a session is back.",
            ),
        )

    if evidence.session_disconnects:
        refused = evidence.session_connect_failures
        proof = [f"session ended: {reason or 'connection closed'}"]
        if refused:
            proof.append(f"{refused} reconnect attempt(s) failed first, which fits a gateway restarting")
        proof.append(replay)
        return Diagnosis(
            cause="peer_closed_session",
            title="The gateway closed the order session",
            where=VENUE,
            confidence="medium",
            evidence=tuple(proof),
            next_steps=(
                "Confirm with the venue whether the gateway restarted or failed over.",
                "Check venue-side cancel-on-disconnect settings against what the desk expects.",
            ),
        )

    if "AckLatencyHigh" in evidence.alerts:
        p99 = "unknown" if evidence.ack_p99_ms is None else f"{evidence.ack_p99_ms:.1f} ms"
        if tcp_healthy:
            return Diagnosis(
                cause="gateway_slow",
                title="The venue acknowledged orders slowly; the network was not the cause",
                where=VENUE,
                confidence="medium",
                evidence=(
                    f"acknowledgement p99 reached {p99}",
                    f"TCP round trip stayed at {rtt} with zero retransmissions",
                    "a fast network round trip with slow replies puts the delay in the application",
                ),
                next_steps=(
                    "Compare with other sessions to the same venue: one slow gateway or all of them?",
                    "Check our own send path is not queueing before blaming the venue.",
                ),
            )
        return Diagnosis(
            cause="path_loss_latency",
            title="Orders were acknowledged slowly and TCP was retransmitting",
            where=NETWORK,
            confidence="medium",
            evidence=(
                f"acknowledgement p99 reached {p99}",
                f"{evidence.tcp_retransmits} TCP retransmissions during the incident",
            ),
            next_steps=("Check the path to the venue for loss: interface errors, switch discards.",),
        )

    if "SessionDown" in evidence.alerts:
        return Diagnosis(
            cause="gateway_unreachable",
            title="The order gateway could not be reached",
            where=VENUE_OR_NETWORK,
            confidence="low",
            evidence=(f"{evidence.session_connect_failures} connection attempt(s) failed: {reason}",),
            next_steps=("Check the gateway address and port, the route to it and any firewall change.",),
        )
    return None


def classify(evidence: Evidence) -> list[Diagnosis]:
    """Diagnose the feed and the order session independently."""
    return [d for d in (classify_feed(evidence), classify_session(evidence)) if d is not None]
