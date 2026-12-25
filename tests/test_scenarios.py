"""End-to-end: every fault scenario, with the exchange in its own process.

These start real processes and real sockets and take several seconds each.
Run only the fast tests with:  pytest -m "not scenario"
"""

import sys

import pytest

from tests.conftest import run
from venuewatch import scenarios

pytestmark = [
    pytest.mark.scenario,
    pytest.mark.skipif(not sys.platform.startswith("linux"), reason="needs Linux multicast"),
]


@pytest.mark.parametrize("scenario", scenarios.SCENARIOS, ids=lambda s: s.name)
def test_scenario(scenario, tmp_path):
    outcome = run(scenarios.run_scenario(scenario, tmp_path, spawn=True), timeout=90.0)
    failures = [f"{label}: {detail}" for label, ok, detail in outcome.checks if not ok]
    assert not outcome.timed_out, "the incident never closed"
    assert not failures, "\n".join(failures)
    assert outcome.passed
    assert outcome.report_path.read_text().startswith("# Incident report")
    assert outcome.events_path.stat().st_size > 0
