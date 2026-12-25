import pytest

from venuewatch import report
from venuewatch.monitor.events import CRITICAL, INFO, WARNING, Event, EventLog, read_events


def test_event_round_trip():
    event = Event(1766600000.123456, "alert.firing", WARNING, "FeedDown: silent", {"alert": "FeedDown"})
    assert Event.from_json(event.to_json()) == event


def test_log_appends_one_json_object_per_line(tmp_path):
    path = tmp_path / "logs" / "events.jsonl"
    ticks = iter([10.0, 11.5])
    log = EventLog(path, clock=lambda: next(ticks))
    log.emit("gate.closed", "halted", WARNING, reasons=["feed_stale"])
    log.emit("gate.opened", "resumed")
    log.close()
    events = read_events(path)
    assert [e.kind for e in events] == ["gate.closed", "gate.opened"]
    assert events[0].ts == 10.0 and events[0].data == {"reasons": ["feed_stale"]}
    assert events[1].severity == INFO


def test_unknown_severity_is_refused():
    with pytest.raises(ValueError):
        EventLog().emit("x", "y", "catastrophic")


def test_reader_survives_a_truncated_last_line(tmp_path):
    path = tmp_path / "events.jsonl"
    good = Event(1.0, "agent.started", INFO, "up").to_json()
    path.write_text(good + "\n\n" + '{"ts": 2.0, "kind": "alert.fir')
    assert [e.kind for e in read_events(path)] == ["agent.started"]


def closed_event(ts, number, opened, ended, **extra):
    data = {
        "incident": number,
        "resolved": True,
        "opened_ts": opened,
        "ended_ts": ended,
        "duration_s": ended - opened,
        "alerts": ["FeedLineLoss:A"],
        "gate_closed_s": 0.0,
        "diagnoses": [
            {
                "cause": "line_loss_upstream",
                "title": "Feed line A lost messages; arbitration covered every one",
                "where": "network path",
                "confidence": "medium",
                "evidence": ["line A missed 1800 messages"],
                "next_steps": ["Check line A's path | switch port"],
            }
        ],
        "evidence": {"line_lost": {"A": 1800, "B": 0}},
    }
    data.update(extra)
    return Event(ts, "incident.closed", INFO, f"incident {number} resolved", data)


def sample_events():
    return [
        Event(100.0, "agent.started", INFO, "monitor started"),
        Event(101.0, "gate.opened", INFO, "order flow enabled"),
        Event(110.0, "fault.injected", INFO, "30% packet loss on line A"),
        Event(110.5, "alert.firing", WARNING, "FeedLineLoss:A: line A missed 60 messages"),
        Event(110.5, "incident.opened", WARNING, "incident 1 opened by FeedLineLoss:A"),
        Event(113.0, "fault.cleared", INFO, "loss on line A cleared"),
        Event(116.0, "alert.resolved", INFO, "FeedLineLoss:A resolved after 5.5s"),
        closed_event(118.0, 1, 110.5, 116.0),
        Event(200.0, "alert.firing", CRITICAL, "SessionDown: order session backoff"),
        Event(203.0, "alert.resolved", INFO, "SessionDown resolved after 3.0s"),
        closed_event(205.0, 2, 200.0, 203.0, alerts=["SessionDown"], gate_closed_s=4.2, diagnoses=[]),
    ]


def test_incidents_are_rebuilt_with_their_fault_and_timeline():
    first, second = report.build_incidents(sample_events())
    assert first.fault_text == "30% packet loss on line A"
    assert first.time_to_detect_s == 0.5
    assert first.causes == ["line_loss_upstream"]
    assert [e.kind for e in first.timeline] == [
        "fault.injected",
        "alert.firing",
        "incident.opened",
        "fault.cleared",
        "alert.resolved",
    ]
    # The second incident had no injected fault: nothing to measure detection against.
    assert second.fault_ts is None and second.time_to_detect_s is None
    assert [e.kind for e in second.timeline] == ["alert.firing", "alert.resolved"]


def test_rendered_report_has_the_facts_an_on_call_handover_needs():
    text = report.render(sample_events(), source="events.jsonl")
    assert text.startswith("# Incident report\n")
    assert "## Incident 1: Feed line A lost messages; arbitration covered every one" in text
    assert "| Time to detect | 500 ms |" in text
    assert "| Alerting for | 5.5 s |" in text
    assert "| Order flow halted for | not halted |" in text
    assert "Where: network path. Confidence: medium." in text
    assert "- line A missed 1800 messages" in text
    assert "## Incident 2: Cause not classified" in text
    assert "| Order flow halted for | 4.2 s |" in text
    assert "No rule matched the evidence" in text
    assert "| +0.00 s | warning | FeedLineLoss:A: line A missed 60 messages |" in text
    assert "-0.00" not in text


def test_table_cells_escape_pipes():
    events = sample_events()
    events[3] = Event(110.5, "alert.firing", WARNING, "a | b")
    assert "a \\| b" in report.render(events)


def test_report_without_incidents_or_events():
    assert "No incidents were recorded" in report.render(sample_events()[:2])
    assert "is empty" in report.render([])


def test_summary_line():
    first, second = report.build_incidents(sample_events())
    assert report.summary_line(first) == (
        "incident 1  cause=line_loss_upstream  detect=500 ms  alerting=5.5 s  halted=no  "
        "alerts=FeedLineLoss:A"
    )
    assert "cause=unclassified  detect=n/a" in report.summary_line(second)
    assert "halted=4.2 s" in report.summary_line(second)
