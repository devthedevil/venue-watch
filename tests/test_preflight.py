"""The Bash pre-market check, run as a real process."""

import json
import shutil
import socket
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "preflight.sh"

pytestmark = pytest.mark.skipif(
    not sys.platform.startswith("linux") or shutil.which("bash") is None,
    reason="needs Linux and bash",
)


def preflight(*args):
    return subprocess.run(["bash", str(SCRIPT), *args], capture_output=True, text=True, timeout=30)


def test_text_report_has_a_line_per_check_and_a_summary():
    result = preflight("-i", "lo")
    assert result.returncode in (0, 1)
    lines = result.stdout.splitlines()
    assert lines[0].startswith("Pre-market host check:")
    assert any(line.startswith("[PASS] interface lo") for line in lines)
    assert any("net.core.rmem_max" in line for line in lines)
    assert lines[-1].endswith("skipped") and "passed" in lines[-1]


def test_json_output_is_valid_and_complete():
    results = json.loads(preflight("-i", "lo", "--json").stdout)
    assert len(results) >= 12
    assert {r["status"] for r in results} <= {"PASS", "WARN", "FAIL", "SKIP"}
    assert all(set(r) == {"status", "check", "detail", "fix"} for r in results)
    # Anything that is not a pass or a skip must say how to fix it.
    assert all(r["fix"] for r in results if r["status"] == "WARN")


def test_unjoined_group_fails_and_joined_group_passes():
    group = "239.192.79.9"
    missing = preflight("-i", "lo", "-g", group, "--json")
    assert missing.returncode == 1
    by_check = {r["check"]: r for r in json.loads(missing.stdout)}
    assert by_check[f"membership {group}"]["status"] == "FAIL"

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        membership = socket.inet_aton(group) + socket.inet_aton("127.0.0.1")
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        joined = preflight("-i", "lo", "-g", group, "--json")
    by_check = {r["check"]: r for r in json.loads(joined.stdout)}
    assert by_check[f"membership {group}"] == {
        "status": "PASS", "check": f"membership {group}", "detail": "joined", "fix": "",
    }  # fmt: skip


def test_rmem_threshold_is_configurable():
    low = {r["check"]: r for r in json.loads(preflight("-i", "lo", "-m", "1", "--json").stdout)}
    high = {r["check"]: r for r in json.loads(preflight("-i", "lo", "-m", "99999999999", "--json").stdout)}
    assert low["net.core.rmem_max"]["status"] == "PASS"
    assert high["net.core.rmem_max"]["status"] == "WARN"
    assert "sysctl -w net.core.rmem_max=99999999999" in high["net.core.rmem_max"]["fix"]


def test_strict_mode_fails_on_warnings():
    relaxed = preflight("-i", "lo", "-m", "99999999999")
    strict = preflight("-i", "lo", "-m", "99999999999", "--strict")
    assert strict.returncode == 1

    # Compare outcomes, not text: details such as the clock offset are live
    # readings and change from one run to the next.
    def outcomes(result):
        return [line[:35] for line in result.stdout.splitlines() if line.startswith("[")]

    assert outcomes(relaxed) == outcomes(strict) != []


def test_missing_interface_fails():
    result = preflight("-i", "nosuchif0", "--json")
    assert result.returncode == 1
    first = json.loads(result.stdout)[0]
    assert first["status"] == "FAIL" and first["detail"] == "no such interface"


@pytest.mark.parametrize("args", [["--bogus"], ["-m", "lots"], ["-i"]])
def test_usage_errors(args):
    result = preflight(*args)
    assert result.returncode == 2
    assert result.stderr.strip()


def test_help():
    result = preflight("--help")
    assert result.returncode == 0
    assert "Usage: preflight.sh" in result.stdout and "Exit status" in result.stdout
