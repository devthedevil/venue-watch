import json

import pytest

from venuewatch import cli, scenarios
from venuewatch.monitor.events import INFO, WARNING, Event


def test_scenario_list(capsys):
    assert cli.main(["scenario", "list"]) == 0
    out = capsys.readouterr().out
    for scenario in scenarios.SCENARIOS:
        assert scenario.name in out


def test_unknown_scenario_is_a_usage_error(capsys):
    assert cli.main(["scenario", "meteor-strike"]) == 2
    assert "unknown scenario" in capsys.readouterr().err


def test_every_scenario_is_well_formed():
    names = [s.name for s in scenarios.SCENARIOS]
    assert len(names) == len(set(names))
    for scenario in scenarios.SCENARIOS:
        assert scenario.steps and scenario.expect_alerts and scenario.expect_cause
        assert [step.at for step in scenario.steps] == sorted(step.at for step in scenario.steps)
        scenarios.demo_config().with_overrides(**scenario.overrides)


def test_report_command(tmp_path, capsys):
    events = tmp_path / "events.jsonl"
    events.write_text(
        "\n".join(
            [
                Event(1.0, "alert.firing", WARNING, "FeedDown: silent").to_json(),
                Event(
                    9.0,
                    "incident.closed",
                    INFO,
                    "incident 1 resolved",
                    {
                        "incident": 1,
                        "resolved": True,
                        "opened_ts": 1.0,
                        "ended_ts": 6.0,
                        "duration_s": 5.0,
                        "alerts": ["FeedDown"],
                        "gate_closed_s": 5.5,
                        "diagnoses": [],
                        "evidence": {},
                    },
                ).to_json(),
            ]
        )
    )
    assert cli.main(["report", str(events)]) == 0
    assert "## Incident 1: Cause not classified" in capsys.readouterr().out
    out_file = tmp_path / "report.md"
    assert cli.main(["report", str(events), "-o", str(out_file)]) == 0
    assert "| Order flow halted for | 5.5 s |" in out_file.read_text()


def test_report_of_a_missing_file_fails_cleanly(capsys):
    assert cli.main(["report", "/nonexistent/events.jsonl"]) == 1
    assert "cannot read" in capsys.readouterr().err


def test_bad_config_is_a_usage_error(tmp_path, capsys):
    path = tmp_path / "bad.toml"
    path.write_text("[monitor]\nrcvbuf = -1\n")
    assert cli.main(["status", "--config", str(path)]) == 2
    assert "cannot be negative" in capsys.readouterr().err


def test_inject_validates_arguments_before_connecting(capsys):
    assert cli.main(["inject", "feed.drop", "line"]) == 2
    assert "expected key=value" in capsys.readouterr().err


def test_inject_and_status_report_an_unreachable_lab(config, tmp_path, capsys):
    path = tmp_path / "c.toml"
    path.write_text(
        f'[exchange]\ncontrol = "{config.exchange.control}"\n[monitor]\nhttp = "{config.monitor.http}"\n'
    )
    assert cli.main(["inject", "--config", str(path), "status"]) == 1
    assert "cannot reach the exchange control port" in capsys.readouterr().err
    assert cli.main(["status", "--config", str(path)]) == 1
    assert "cannot reach the monitor" in capsys.readouterr().err


def test_argument_values_are_typed():
    assert cli._parse_value("30") == 30
    assert cli._parse_value("1.5") == 1.5
    assert cli._parse_value("A") == "A"


STATUS = {
    "gate": {"open": False, "closed_reasons": ["feed_stale", "session_not_active"]},
    "alerts": {"FeedDown": {"severity": "critical", "since": 1.0, "detail": "every feed line silent"}},
    "session": {
        "state": "backoff",
        "next_sequence": 76,
        "disconnects": 1,
        "tcp": None,
    },
    "orders": {
        "sent": 75, "acked": 75, "replayed": 8, "held": 40, "ack_p50_ms": None, "ack_p99_ms": None,
    },
    "feed": {
        "next_sequence": 9001,
        "delivered": 9000,
        "filled_by_other_line": 12,
        "recovered_by_retransmit": 200,
        "unrecovered": 0,
        "lines": {
            "A": {
                "group": "239.192.77.1:31001", "messages": 8800, "lost_messages": 200,
                "behind_messages": 4100, "kernel_drops": 0, "silent_s": 2.5, "group_joined": True,
            },
            "B": {
                "group": "239.192.77.2:31002", "messages": 9000, "lost_messages": 0,
                "behind_messages": 0, "kernel_drops": 3, "silent_s": 0.0, "group_joined": False,
            },
        },
    },
}  # fmt: skip


def test_status_view():
    text = cli.format_status(json.loads(json.dumps(STATUS)))
    lines = text.splitlines()
    assert lines[0] == "order flow  CLOSED (feed_stale, session_not_active)"
    assert "session     backoff, next sequence 76, 1 disconnects, no connection" in lines
    assert any("8 replayed, 40 held; no samples" in line for line in lines)
    assert any(
        line.split() == ["A", "239.192.77.1:31001", "8800", "200", "4100", "0", "2.50s", "yes"]
        for line in lines
    )
    assert any(line.split()[-1] == "NO" for line in lines)
    assert "  [critical] FeedDown: every feed line silent" in lines


def test_status_view_before_the_first_snapshot():
    assert "starting" in cli.format_status({})


def test_version(capsys):
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--version"])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out.startswith("venuewatch ")
