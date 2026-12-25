"""Line arbitration and gap recovery, driven with a fake clock and no sockets."""

from __future__ import annotations

import random

import pytest

from venuewatch.monitor.feed import MAX_REQUEST, RETRANSMIT, Arbiter
from venuewatch.protocol import moldudp64 as mold

SESSION = b"SIM0000001"
WINDOW = 0.010
TIMEOUT = 0.050


def message(sequence: int) -> bytes:
    return f"m{sequence}".encode()


class Harness:
    def __init__(self, **overrides):
        self.delivered: list[tuple[int, bytes, str]] = []
        self.requests: list[tuple[int, int]] = []
        self.lost: list[tuple[int, int]] = []
        settings = {
            "session": SESSION,
            "line_names": ("A", "B"),
            "arbitration_window_s": WINDOW,
            "rerequest_timeout_s": TIMEOUT,
            "rerequest_attempts": 3,
            "deliver": lambda seq, payload, source, now: self.delivered.append((seq, payload, source)),
            "request": lambda seq, count: self.requests.append((seq, count)),
            "on_lost": lambda start, count: self.lost.append((start, count)),
        }
        settings.update(overrides)
        self.arbiter = Arbiter(**settings)

    def data(self, source: str, sequence: int, count: int = 1, now: float = 0.0) -> None:
        payloads = [message(sequence + i) for i in range(count)]
        self.arbiter.on_packet(source, mold.decode(mold.encode(SESSION, sequence, payloads)), now)

    def heartbeat(self, source: str, next_sequence: int, now: float = 0.0) -> None:
        self.arbiter.on_packet(source, mold.decode(mold.encode_heartbeat(SESSION, next_sequence)), now)

    @property
    def sequences(self) -> list[int]:
        return [seq for seq, _, _ in self.delivered]


def test_single_line_delivers_in_order():
    h = Harness()
    for sequence in range(1, 6):
        h.data("A", sequence)
    assert h.sequences == [1, 2, 3, 4, 5]
    assert h.requests == []
    assert h.arbiter.lines["A"].wins == 5


def test_second_copy_is_dropped_as_a_duplicate():
    h = Harness()
    h.data("A", 1)
    h.data("B", 1)
    h.data("B", 2)
    h.data("A", 2)
    assert h.sequences == [1, 2]
    assert h.arbiter.stats.duplicates == 2
    assert h.arbiter.lines["A"].wins == 1
    assert h.arbiter.lines["B"].wins == 1


def test_joining_mid_stream_starts_at_the_first_sequence_seen():
    h = Harness()
    h.data("A", 5000)
    h.data("A", 5001)
    assert h.sequences == [5000, 5001]
    assert h.lost == []
    assert h.arbiter.lines["A"].lost_messages == 0


def test_loss_on_one_line_is_filled_by_the_other_without_a_request():
    h = Harness()
    h.data("A", 1, now=0.000)
    h.data("B", 1, now=0.000)
    # Line A loses 2. Its 3 arrives before line B's 2.
    h.data("A", 3, now=0.001)
    assert h.sequences == [1]
    assert h.arbiter.gap_open
    h.arbiter.tick(0.002)
    assert h.requests == []  # still inside the arbitration window
    h.data("B", 2, now=0.003)
    assert h.sequences == [1, 2, 3]
    assert not h.arbiter.gap_open
    assert h.requests == []
    assert h.arbiter.stats.filled_by_other_line == 1
    assert h.arbiter.lines["A"].lost_messages == 1
    assert h.arbiter.lines["B"].lost_messages == 0


def test_gap_on_both_lines_is_requested_only_after_the_window():
    h = Harness()
    h.data("A", 1, now=0.0)
    h.data("A", 5, now=0.001)
    h.data("B", 5, now=0.001)
    h.arbiter.tick(0.001 + WINDOW - 0.001)
    assert h.requests == []
    h.arbiter.tick(0.001 + WINDOW + 0.0001)
    assert h.requests == [(2, 3)]
    h.arbiter.on_packet(
        RETRANSMIT, mold.decode(mold.encode(SESSION, 2, [message(2), message(3), message(4)])), 0.02
    )
    assert h.sequences == [1, 2, 3, 4, 5]
    assert h.arbiter.stats.recovered_by_retransmit == 3
    assert h.arbiter.stats.filled_by_other_line == 0
    assert h.lost == []
    assert not h.arbiter.gap_open


def test_partial_retransmission_is_followed_up_immediately():
    h = Harness()
    h.data("A", 1, now=0.0)
    h.data("A", 100, now=0.0)
    h.arbiter.tick(WINDOW + 0.0001)
    assert h.requests == [(2, 98)]
    # The server answers with only the first 30 messages.
    reply = mold.encode(SESSION, 2, [message(s) for s in range(2, 32)])
    h.arbiter.on_packet(RETRANSMIT, mold.decode(reply), WINDOW + 0.001)
    # No waiting for the timeout: the rest is asked for at once.
    assert h.requests == [(2, 98), (32, 68)]
    assert h.sequences == list(range(1, 32))


def test_requests_are_capped_at_the_protocol_friendly_size():
    h = Harness()
    h.data("A", 1, now=0.0)
    h.data("A", 5000, now=0.0)
    h.arbiter.tick(WINDOW + 0.0001)
    assert h.requests == [(2, MAX_REQUEST)]


def test_unanswered_requests_are_retried_then_abandoned():
    h = Harness()
    h.data("A", 10, now=0.0)
    h.data("A", 15, now=0.0)
    h.data("A", 16, now=0.0)
    now = WINDOW + 0.0001
    h.arbiter.tick(now)
    assert len(h.requests) == 1
    h.arbiter.tick(now + TIMEOUT - 0.001)
    assert len(h.requests) == 1
    # Each tick lands just past a timeout, clear of floating-point edges.
    h.arbiter.tick(now + TIMEOUT + 0.0001)
    h.arbiter.tick(now + 2 * TIMEOUT + 0.0002)
    assert h.requests == [(11, 4)] * 3
    assert h.lost == []
    h.arbiter.tick(now + 3 * TIMEOUT + 0.0003)
    # Given up: the loss is reported exactly, and the stream carries on.
    assert h.lost == [(11, 4)]
    assert h.sequences == [10, 15, 16]
    assert h.arbiter.stats.unrecovered == 4
    assert h.arbiter.stats.rerequest_timeouts == 3
    assert not h.arbiter.gap_open
    h.data("A", 17, now=1.0)
    assert h.sequences[-1] == 17


def test_heartbeat_reveals_a_gap_at_the_tail():
    h = Harness()
    h.data("A", 1, now=0.0)
    # Messages 2-4 were lost on both lines and nothing follows them.
    h.heartbeat("A", 5, now=0.5)
    assert h.arbiter.gap_open
    h.arbiter.tick(0.5 + WINDOW + 0.0001)
    assert h.requests == [(2, 3)]
    assert h.arbiter.lines["A"].lost_messages == 3
    assert h.arbiter.lines["A"].heartbeats == 1


def test_heartbeat_with_nothing_missing_opens_no_gap():
    h = Harness()
    h.data("A", 1)
    h.heartbeat("A", 2)
    h.heartbeat("B", 2)
    assert not h.arbiter.gap_open
    assert h.arbiter.lines["B"].lost_messages == 0


def test_packet_overlapping_the_expected_sequence_delivers_only_the_new_part():
    h = Harness()
    h.data("A", 1, count=3)
    h.data("B", 2, count=4)  # 2 and 3 are duplicates, 4 and 5 are new
    assert h.sequences == [1, 2, 3, 4, 5]
    assert h.arbiter.stats.duplicates == 2


def test_other_sessions_are_ignored():
    h = Harness()
    h.data("A", 1)
    other = mold.decode(mold.encode(b"OTHERSESSN", 2, [b"x"]))
    h.arbiter.on_packet("A", other, 0.0)
    assert h.sequences == [1]
    assert h.arbiter.lines["A"].foreign_session == 1


def test_pending_buffer_is_bounded():
    h = Harness(max_pending=10)
    h.data("A", 1, now=0.0)
    for sequence in range(100, 112):
        h.data("A", sequence, now=0.0)
    # Rather than buffer without limit, the gap is abandoned and reported.
    assert h.lost == [(2, 98)]
    assert h.sequences == [1, *range(100, 112)]
    assert h.arbiter.pending == 0


def test_behind_time_measures_continuous_incompleteness():
    h = Harness()
    h.data("A", 1, now=0.0)
    assert h.arbiter.behind_s(5.0) == 0.0
    h.data("A", 3, now=1.0)
    assert h.arbiter.behind_s(1.25) == pytest.approx(0.25)
    h.data("B", 2, now=1.3)
    assert h.arbiter.behind_s(2.0) == 0.0


def test_lead_time_between_lines_is_sampled():
    h = Harness()
    h.data("A", 1, now=1.000)
    h.data("B", 1, now=1.004)
    assert list(h.arbiter.lead_samples) == [("A", pytest.approx(0.004))]


@pytest.mark.parametrize("seed", range(40))
def test_random_loss_reordering_and_flaky_retransmission_never_corrupt_the_stream(seed):
    """Whatever the network does, the output is in order, with no duplicates,
    and every message is either delivered or reported lost. Never neither."""
    rng = random.Random(seed)
    total = 1500
    drop = {"A": rng.choice([0.0, 0.05, 0.3]), "B": rng.choice([0.0, 0.05, 0.3])}
    common_drop = rng.choice([0.0, 0.02])
    answer_rate = rng.choice([1.0, 0.7, 0.0])
    h = Harness()

    # Build the arrival schedule: each line delays every packet independently.
    arrivals: list[tuple[float, str, int, int]] = []
    sequence = 1
    clock = 0.0
    while sequence <= total:
        count = min(rng.randint(1, 3), total - sequence + 1)
        clock += 0.0005
        lost_upstream = rng.random() < common_drop
        for line in ("A", "B"):
            if lost_upstream or rng.random() < drop[line]:
                continue
            arrivals.append((clock + rng.uniform(0, 0.003), line, sequence, count))
        sequence += count
    arrivals.sort()

    def serve_requests(now: float) -> None:
        while h.requests:
            start, count = h.requests.pop(0)
            if rng.random() >= answer_rate:
                continue
            count = min(count, rng.randint(1, 40), total - start + 1)
            if count > 0:
                payloads = [message(start + i) for i in range(count)]
                packet = mold.decode(mold.encode(SESSION, start, payloads))
                h.arbiter.on_packet(RETRANSMIT, packet, now)

    now = 0.0
    for now, line, start, count in arrivals:
        h.data(line, start, count, now=now)
        h.arbiter.tick(now)
        serve_requests(now)
    # After the last data, heartbeats announce the true end of the stream.
    # With a dead retransmission server each gap takes three timeouts to
    # abandon, so allow plenty of simulated time for the backlog to clear.
    for step in range(6000):
        now += 0.005
        h.heartbeat("A", total + 1, now=now)
        h.arbiter.tick(now)
        serve_requests(now)
        if step > 10 and not h.arbiter.gap_open:
            break

    sequences = h.sequences
    assert sequences == sorted(set(sequences)), "delivery must be in order without duplicates"
    assert all(payload == message(seq) for seq, payload, _ in h.delivered)
    lost = {seq for start, count in h.lost for seq in range(start, start + count)}
    assert not lost & set(sequences), "a message cannot be both delivered and lost"
    first = sequences[0]
    assert set(sequences) | lost == set(range(first, total + 1)), "every message is accounted for"
    assert h.arbiter.stats.delivered == len(sequences)
    assert h.arbiter.stats.unrecovered == len(lost)
    assert not h.arbiter.gap_open
    if answer_rate == 1.0:
        assert not lost, "a reliable retransmission server means nothing is lost"
