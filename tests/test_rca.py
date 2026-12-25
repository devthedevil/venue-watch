import pytest

from venuewatch.monitor import rca
from venuewatch.monitor.rca import Evidence

LINES_OK = {"A": True, "B": True}


def causes(evidence):
    return [d.cause for d in rca.classify(evidence)]


CASES = [
    (
        "kernel drops outrank every other feed explanation",
        Evidence(
            alerts=frozenset({"KernelReceiveDrops", "FeedRetransmits", "FeedLineLoss:A"}),
            line_lost={"A": 900, "B": 950},
            line_kernel_drops={"A": 900, "B": 950},
            line_group_joined=LINES_OK,
            line_rcvbuf_bytes={"A": 65536, "B": 65536},
            retransmitted=400,
            host_udp_rcvbuf_errors=1850,
        ),
        ["local_receive_buffer_overflow"],
    ),
    (
        "backlog drops without socket drops",
        Evidence(line_lost={"A": 10, "B": 12}, host_softnet_dropped=40, retransmitted=8),
        ["local_backlog_drops"],
    ),
    (
        "unrecovered gap with no local drops",
        Evidence(
            alerts=frozenset({"FeedDataLost"}),
            line_lost={"A": 150, "B": 150},
            unrecovered=150,
            rerequest_timeouts=3,
        ),
        ["feed_data_lost"],
    ),
    (
        "both lines silent, still joined",
        Evidence(
            alerts=frozenset({"FeedDown", "FeedLineSilent:A", "FeedLineSilent:B", "FeedRetransmits"}),
            line_lost={"A": 4000, "B": 4000},
            line_group_joined=LINES_OK,
            retransmitted=4000,
        ),
        ["feed_outage_upstream"],
    ),
    (
        "both lines silent because the membership is gone",
        Evidence(
            alerts=frozenset({"FeedDown"}),
            line_lost={"A": 0, "B": 0},
            line_group_joined={"A": False, "B": False},
        ),
        ["local_membership_lost"],
    ),
    (
        "one line silent",
        Evidence(
            alerts=frozenset({"FeedLineSilent:A", "FeedLineLoss:A"}),
            line_lost={"A": 5000, "B": 0},
            line_group_joined=LINES_OK,
        ),
        ["line_down_upstream"],
    ),
    (
        "one line silent because its group was left",
        Evidence(
            alerts=frozenset({"FeedLineSilent:B"}),
            line_lost={"A": 0, "B": 0},
            line_group_joined={"A": True, "B": False},
        ),
        ["local_membership_lost"],
    ),
    (
        "same messages missing on every line",
        Evidence(alerts=frozenset({"FeedRetransmits"}), line_lost={"A": 200, "B": 200}, retransmitted=200),
        ["loss_common_to_all_lines"],
    ),
    (
        "loss on one line only, even if a stray retransmission happened",
        Evidence(
            alerts=frozenset({"FeedLineLoss:A"}),
            line_lost={"A": 1800, "B": 0},
            filled_by_other_line=600,
            retransmitted=1,
        ),
        ["line_loss_upstream"],
    ),
    (
        "gateway hung: silent application over a healthy TCP connection",
        Evidence(
            alerts=frozenset({"SessionStale", "SessionDown"}),
            session_stale_episodes=1,
            session_disconnects=1,
            session_login_timeouts=2,
            disconnect_reason="no data from peer for 1.5s; closed locally",
            tcp_retransmits=0,
            tcp_rtt_us=210,
        ),
        ["gateway_unresponsive"],
    ),
    (
        "silence with TCP retransmissions points at the path",
        Evidence(
            alerts=frozenset({"SessionStale", "SessionDown"}),
            session_stale_episodes=1,
            session_disconnects=1,
            disconnect_reason="no data from peer for 1.5s; closed locally",
            tcp_retransmits=7,
        ),
        ["path_blackhole"],
    ),
    (
        "peer reset the connection",
        Evidence(
            alerts=frozenset({"SessionDown"}),
            session_disconnects=1,
            session_connect_failures=3,
            disconnect_reason="ConnectionResetError: [Errno 104] Connection reset by peer",
            acks_replayed=8,
        ),
        ["peer_closed_session"],
    ),
    (
        "slow acknowledgements over a fast network",
        Evidence(alerts=frozenset({"AckLatencyHigh"}), ack_p99_ms=61.0, tcp_rtt_us=250),
        ["gateway_slow"],
    ),
    (
        "slow acknowledgements with retransmissions",
        Evidence(alerts=frozenset({"AckLatencyHigh"}), ack_p99_ms=61.0, tcp_retransmits=4),
        ["path_loss_latency"],
    ),
    (
        "login rejected",
        Evidence(
            alerts=frozenset({"SessionDown"}),
            session_login_rejects=2,
            disconnect_reason="login rejected, reason A",
        ),
        ["login_rejected"],
    ),
    (
        "never connected",
        Evidence(
            alerts=frozenset({"SessionDown"}),
            session_connect_failures=5,
            disconnect_reason="ConnectionRefusedError",
        ),
        ["gateway_unreachable"],
    ),
    ("nothing happened", Evidence(line_lost={"A": 0, "B": 0}), []),
    (
        "independent feed and session problems are both reported",
        Evidence(
            alerts=frozenset({"FeedLineLoss:A", "AckLatencyHigh"}),
            line_lost={"A": 300, "B": 0},
            ack_p99_ms=80.0,
        ),
        ["line_loss_upstream", "gateway_slow"],
    ),
]


@pytest.mark.parametrize(("label", "evidence", "expected"), CASES, ids=[c[0] for c in CASES])
def test_classification(label, evidence, expected):
    assert causes(evidence) == expected


def test_only_kernel_counters_earn_high_confidence():
    for _, evidence, _ in CASES:
        for diagnosis in rca.classify(evidence):
            direct = diagnosis.cause in {
                "local_receive_buffer_overflow",
                "local_membership_lost",
                "login_rejected",
            }
            assert (diagnosis.confidence == "high") == direct, diagnosis.cause


def test_every_diagnosis_is_actionable():
    for _, evidence, _ in CASES:
        for diagnosis in rca.classify(evidence):
            assert diagnosis.evidence and diagnosis.next_steps
            assert diagnosis.where in {rca.LOCAL, rca.NETWORK, rca.VENUE, rca.VENUE_OR_NETWORK}
            assert diagnosis.to_dict()["cause"] == diagnosis.cause


def test_overflow_diagnosis_quotes_the_counters():
    diagnosis = rca.classify_feed(CASES[0][1])
    text = " ".join(diagnosis.evidence)
    assert "line A +900" in text and "line B +950" in text
    assert "1850" in text and "400 recovered by retransmission" in text
