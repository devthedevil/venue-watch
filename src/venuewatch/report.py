"""Incident reports built from the event log.

The report answers what an on-call handover needs: what broke, when it was
noticed, what the system did by itself, what the likely cause is and what a
person should do next. It reads only the JSONL event log, so it can be run
after the fact on a file copied from the host.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from venuewatch.monitor.events import Event

# Event kinds shown in an incident timeline, in the order they are worth reading.
_TIMELINE_KINDS = (
    "fault.injected",
    "fault.cleared",
    "alert.firing",
    "alert.resolved",
    "gate.closed",
    "gate.opened",
    "session.state",
    "session.resume.mismatch",
    "feed.gap.unrecovered",
    "feed.rcvbuf.clamped",
    "incident.opened",
)


@dataclass
class Incident:
    number: int
    opened_ts: float
    ended_ts: float
    resolved: bool
    duration_s: float
    alerts: list[str]
    gate_closed_s: float
    diagnoses: list[dict[str, Any]]
    evidence: dict[str, Any]
    fault_ts: float | None = None
    fault_text: str | None = None
    timeline: list[Event] = field(default_factory=list)

    @property
    def causes(self) -> list[str]:
        return [str(d["cause"]) for d in self.diagnoses]

    @property
    def time_to_detect_s(self) -> float | None:
        """Seconds from the injected fault to the first alert, when known."""
        if self.fault_ts is None:
            return None
        return max(0.0, self.opened_ts - self.fault_ts)


def build_incidents(events: list[Event]) -> list[Incident]:
    """Reconstruct every closed incident and the events around it."""
    incidents: list[Incident] = []
    previous_end = float("-inf")
    for event in events:
        if event.kind != "incident.closed":
            continue
        data = event.data
        incident = Incident(
            number=int(data["incident"]),
            opened_ts=float(data["opened_ts"]),
            ended_ts=float(data["ended_ts"]),
            resolved=bool(data["resolved"]),
            duration_s=float(data["duration_s"]),
            alerts=list(data["alerts"]),
            gate_closed_s=float(data["gate_closed_s"]),
            diagnoses=list(data["diagnoses"]),
            evidence=dict(data["evidence"]),
        )
        # A fault injected since the previous incident, before this one was
        # detected, is this incident's ground truth.
        faults = [
            e for e in events if e.kind == "fault.injected" and previous_end < e.ts <= incident.opened_ts
        ]
        start = incident.opened_ts
        if faults:
            incident.fault_ts = faults[0].ts
            incident.fault_text = faults[0].message
            start = faults[0].ts
        incident.timeline = [
            e for e in events if e.kind in _TIMELINE_KINDS and start - 0.001 <= e.ts <= event.ts
        ]
        incidents.append(incident)
        previous_end = event.ts
    return incidents


def _clock(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%H:%M:%S.%f")[:-3]


def _seconds(value: float) -> str:
    return f"{value:.1f} s" if value >= 0.95 else f"{value * 1000:.0f} ms"


def _cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ")


def render_incident(incident: Incident) -> str:
    title = incident.diagnoses[0]["title"] if incident.diagnoses else "Cause not classified"
    lines = [f"## Incident {incident.number}: {title}", ""]
    rows = [("Detected", f"{_clock(incident.opened_ts)} UTC")]
    if incident.fault_ts is not None:
        rows.insert(
            0, ("Fault injected (test input)", f"{_clock(incident.fault_ts)} UTC, {incident.fault_text}")
        )
        detect = incident.time_to_detect_s
        assert detect is not None
        rows.append(("Time to detect", _seconds(detect)))
    ended = (
        f"{_clock(incident.ended_ts)} UTC" if incident.resolved else "not resolved when the monitor stopped"
    )
    rows.append(("Last alert resolved", ended))
    rows.append(("Alerting for", _seconds(incident.duration_s)))
    rows.append(
        (
            "Order flow halted for",
            _seconds(incident.gate_closed_s) if incident.gate_closed_s else "not halted",
        )
    )
    rows.append(("Alerts", ", ".join(incident.alerts)))
    lines += ["| | |", "|---|---|"]
    lines += [f"| {name} | {_cell(value)} |" for name, value in rows]
    lines.append("")

    if not incident.diagnoses:
        lines += ["### Likely cause", "", "No rule matched the evidence. Start from the timeline below.", ""]
    for diagnosis in incident.diagnoses:
        lines += [
            "### Likely cause",
            "",
            f"**{diagnosis['title']}.**",
            "",
            f"Where: {diagnosis['where']}. Confidence: {diagnosis['confidence']}.",
            "",
            "Evidence:",
            "",
        ]
        lines += [f"- {item}" for item in diagnosis["evidence"]]
        lines += ["", "Next steps:", ""]
        lines += [f"- {item}" for item in diagnosis["next_steps"]]
        lines.append("")

    lines += ["### Timeline", "", "| Time (UTC) | Offset | Severity | Event |", "|---|---|---|---|"]
    for event in incident.timeline:
        offset = round(event.ts - incident.opened_ts, 2) + 0.0  # no "-0.00"
        lines.append(f"| {_clock(event.ts)} | {offset:+.2f} s | {event.severity} | {_cell(event.message)} |")
    lines.append("")
    return "\n".join(lines)


def render(events: list[Event], source: str = "event log") -> str:
    """Render the whole event log as a Markdown report."""
    incidents = build_incidents(events)
    lines = ["# Incident report", ""]
    if not events:
        return "\n".join([*lines, f"The {source} is empty.", ""])
    span = f"{_clock(events[0].ts)} to {_clock(events[-1].ts)} UTC"
    day = datetime.fromtimestamp(events[0].ts, UTC).strftime("%Y-%m-%d")
    lines += [f"Source: {source}, {len(events)} events, {day} {span}.", ""]
    if not incidents:
        lines += ["No incidents were recorded in this period.", ""]
        return "\n".join(lines)
    lines += [render_incident(incident) for incident in incidents]
    return "\n".join(lines)


def summary_line(incident: Incident) -> str:
    """One line per incident for terminal output."""
    cause = ", ".join(incident.causes) or "unclassified"
    detect = incident.time_to_detect_s
    parts = [
        f"incident {incident.number}",
        f"cause={cause}",
        f"detect={_seconds(detect)}" if detect is not None else "detect=n/a",
        f"alerting={_seconds(incident.duration_s)}",
        f"halted={_seconds(incident.gate_closed_s)}" if incident.gate_closed_s else "halted=no",
        f"alerts={','.join(incident.alerts)}",
    ]
    return "  ".join(parts)
