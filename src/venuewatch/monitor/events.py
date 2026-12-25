"""The event log: an append-only record of what happened and when.

Every state change, alert, automated action and injected fault is one JSON
object on one line. The incident report is built from this file alone, so the
report can be regenerated later and an incident can be reconstructed without
the process that saw it.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

INFO = "info"
WARNING = "warning"
CRITICAL = "critical"
SEVERITIES = (INFO, WARNING, CRITICAL)


@dataclass(frozen=True, slots=True)
class Event:
    ts: float
    kind: str
    severity: str
    message: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> str:
        record = {
            "ts": round(self.ts, 6),
            "kind": self.kind,
            "severity": self.severity,
            "message": self.message,
            "data": self.data,
        }
        return json.dumps(record, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_json(cls, line: str) -> Event:
        record = json.loads(line)
        return cls(
            ts=float(record["ts"]),
            kind=str(record["kind"]),
            severity=str(record["severity"]),
            message=str(record["message"]),
            data=dict(record.get("data", {})),
        )


class EventLog:
    """Keeps events in memory and, optionally, appends them to a JSONL file."""

    def __init__(self, path: str | Path | None = None, clock: Any = time.time) -> None:
        self._clock = clock
        self.events: list[Event] = []
        self._file: IO[str] | None = None
        if path is not None:
            target = Path(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            # Line buffered: an event is on disk before the next one is handled.
            self._file = open(target, "a", buffering=1, encoding="utf-8")  # noqa: SIM115

    def emit(self, kind: str, message: str, severity: str = INFO, **data: Any) -> Event:
        if severity not in SEVERITIES:
            raise ValueError(f"unknown severity {severity!r}")
        event = Event(self._clock(), kind, severity, message, data)
        self.events.append(event)
        if self._file is not None:
            self._file.write(event.to_json() + "\n")
        return event

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


def read_events(path: str | Path) -> list[Event]:
    """Load a JSONL event log, skipping lines that are not valid events.

    A process that died mid-write leaves a truncated last line. That must not
    stop anyone from reading the rest of the incident.
    """
    events: list[Event] = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(Event.from_json(line))
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                continue
    return events
