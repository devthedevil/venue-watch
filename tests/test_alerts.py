import copy

from venuewatch.monitor.alerts import FIRING, RESOLVED, AlertEngine, Rule, build_rules
from venuewatch.scenarios import demo_config


def make_engine(for_s=0.0, clear_s=0.0):
    rule = Rule(
        "Hot", "warning", "too hot", lambda s: f"t={s['t']}" if s["t"] > 100 else None, for_s, clear_s
    )
    return AlertEngine([rule])


def statuses(transitions):
    return [(t.rule.name, t.status) for t in transitions]


def test_fires_once_and_resolves_once():
    engine = make_engine()
    assert statuses(engine.evaluate(0.0, {"t": 50})) == []
    assert statuses(engine.evaluate(1.0, {"t": 150})) == [("Hot", FIRING)]
    assert statuses(engine.evaluate(2.0, {"t": 160})) == []
    assert engine.firing()["Hot"]["detail"] == "t=160"
    resolved = engine.evaluate(3.0, {"t": 50})
    assert statuses(resolved) == [("Hot", RESOLVED)]
    assert resolved[0].since == 1.0
    assert engine.firing() == {}


def test_condition_must_hold_before_firing():
    engine = make_engine(for_s=2.0)
    assert engine.evaluate(0.0, {"t": 150}) == []
    assert engine.evaluate(1.0, {"t": 150}) == []
    # A dip resets the clock: one bad sample is not an alert.
    assert engine.evaluate(1.5, {"t": 50}) == []
    assert engine.evaluate(2.0, {"t": 150}) == []
    assert engine.evaluate(3.9, {"t": 150}) == []
    assert statuses(engine.evaluate(4.0, {"t": 150})) == [("Hot", FIRING)]


def test_condition_must_stay_clear_before_resolving():
    engine = make_engine(clear_s=2.0)
    engine.evaluate(0.0, {"t": 150})
    assert engine.evaluate(1.0, {"t": 50}) == []
    # Flapping back keeps the alert firing without a second notification.
    assert engine.evaluate(2.0, {"t": 150}) == []
    assert engine.evaluate(3.0, {"t": 50}) == []
    assert engine.evaluate(4.9, {"t": 50}) == []
    assert statuses(engine.evaluate(5.0, {"t": 50})) == [("Hot", RESOLVED)]


HEALTHY = {
    "feed": {
        "lines": {
            "A": {"silent_s": 0.0, "lost_in_window": 0, "kernel_drops_in_window": 0},
            "B": {"silent_s": 0.0, "lost_in_window": 0, "kernel_drops_in_window": 0},
        },
        "retransmitted_in_window": 0,
        "unrecovered_in_window": 0,
    },
    "session": {"state": "active", "quiet_s": 0.0, "not_active_s": 0.0, "last_disconnect_reason": ""},
    "orders": {"ack_p99_ms": 0.4, "acks_in_window": 150},
}


def firing_after(mutate, seconds=5.0):
    """Names of alerts firing after the mutated snapshot has held for a while."""
    config = demo_config()
    engine = AlertEngine(build_rules(config))
    snapshot = copy.deepcopy(HEALTHY)
    mutate(snapshot)
    now = 0.0
    while now <= seconds:
        engine.evaluate(now, snapshot)
        now += config.alerts.eval_interval_s
    return set(engine.firing())


def test_healthy_snapshot_fires_nothing():
    assert firing_after(lambda s: None) == set()


def test_one_silent_line_warns_but_is_not_feed_down():
    def mutate(s):
        s["feed"]["lines"]["A"]["silent_s"] = 2.0

    assert firing_after(mutate) == {"FeedLineSilent:A"}


def test_all_lines_silent_is_feed_down():
    def mutate(s):
        for line in s["feed"]["lines"].values():
            line["silent_s"] = 2.0

    assert firing_after(mutate) == {"FeedLineSilent:A", "FeedLineSilent:B", "FeedDown"}


def test_line_loss_needs_to_reach_the_threshold():
    def below(s):
        s["feed"]["lines"]["B"]["lost_in_window"] = 49

    def at(s):
        s["feed"]["lines"]["B"]["lost_in_window"] = 50

    assert firing_after(below) == set()
    assert firing_after(at) == {"FeedLineLoss:B"}


def test_feed_recovery_alerts():
    def retransmitted(s):
        s["feed"]["retransmitted_in_window"] = 3

    def lost(s):
        s["feed"]["unrecovered_in_window"] = 1

    def dropped(s):
        s["feed"]["lines"]["A"]["kernel_drops_in_window"] = 12

    assert firing_after(retransmitted) == {"FeedRetransmits"}
    assert firing_after(lost) == {"FeedDataLost"}
    assert firing_after(dropped) == {"KernelReceiveDrops"}


def test_session_alerts():
    def stale(s):
        s["session"].update(state="stale", quiet_s=0.9)

    def down(s):
        s["session"].update(state="backoff", not_active_s=3.0, last_disconnect_reason="reset")

    assert firing_after(stale) == {"SessionStale"}
    assert firing_after(down) == {"SessionDown"}


def test_session_down_waits_out_a_brief_reconnect():
    def down(s):
        s["session"].update(state="connecting", not_active_s=0.1)

    assert firing_after(down, seconds=0.3) == set()


def test_ack_latency_needs_enough_samples():
    def slow(s):
        s["orders"].update(ack_p99_ms=60.0, acks_in_window=150)

    def slow_but_sparse(s):
        s["orders"].update(ack_p99_ms=60.0, acks_in_window=5)

    def no_samples(s):
        s["orders"].update(ack_p99_ms=None, acks_in_window=0)

    assert firing_after(slow) == {"AckLatencyHigh"}
    assert firing_after(slow_but_sparse) == set()
    assert firing_after(no_samples) == set()
