from pathlib import Path

import pytest

from venuewatch import config as cfg
from venuewatch.scenarios import demo_config

ROOT = Path(__file__).resolve().parent.parent


def test_defaults_are_valid():
    assert cfg.load(None) == cfg.Config()


def test_shipped_files_match_the_built_in_profiles():
    # The files document the profiles. They must not drift from the code.
    assert cfg.load(ROOT / "config" / "default.toml") == cfg.Config()
    assert cfg.load(ROOT / "config" / "demo.toml") == demo_config()


def test_partial_file_keeps_other_defaults(tmp_path):
    path = tmp_path / "c.toml"
    path.write_text('[monitor]\nrcvbuf = 1048576\n[feed.lines.X]\ngroup = "239.1.1.1"\nport = 4000\n')
    loaded = cfg.load(path)
    assert loaded.monitor.rcvbuf == 1048576
    assert loaded.feed.lines == (cfg.FeedLine("X", "239.1.1.1", 4000),)
    assert loaded.timing == cfg.TimingConfig()


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("[nonsense]\nx = 1\n", "unknown section"),
        ("[monitor]\nrcvbuff = 1\n", "unknown setting"),
        ('[monitor]\nhttp = "localhost:9108"\n', "not an IPv4 address"),
        ('[monitor]\nhttp = "127.0.0.1"\n', "expected host:port"),
        ('[monitor]\nhttp = "127.0.0.1:99999"\n', "out of range"),
        ("[monitor]\nrcvbuf = -1\n", "cannot be negative"),
        ('[monitor]\nrcvbuf = "big"\n', "must be an integer"),
        ('[feed.lines.A]\ngroup = "10.0.0.1"\nport = 31001\n', "not multicast"),
        ('[feed.lines.A]\ngroup = "239.1.1.1"\n', "needs exactly"),
        ('[feed]\nsession = "SHORT"\n', "exactly 10"),
        ("[timing]\nsession_stale_s = 0.5\n", "longer than session_heartbeat_s"),
        ("[timing]\nsession_dead_s = 1.0\n", "longer than session_stale_s"),
        ("[timing]\nline_silent_s = 0.5\n", "longer than feed_heartbeat_s"),
        ("[timing]\nrerequest_attempts = 0\n", "greater than zero"),
        ("[exchange]\nquote_rate = true\n", "must be a number"),
        ("[exchange]\nsymbols = []\n", "cannot be empty"),
        ('[gateway]\nusername = "TOOLONGNAME"\n', "1 to 6"),
        ("this is not toml", "c.toml"),
    ],
)
def test_invalid_files_fail_with_a_clear_message(tmp_path, text, message):
    path = tmp_path / "c.toml"
    path.write_text(text)
    with pytest.raises(cfg.ConfigError, match=message):
        cfg.load(path)


def test_two_lines_cannot_share_a_group_and_port(tmp_path):
    path = tmp_path / "c.toml"
    path.write_text(
        '[feed.lines.A]\ngroup = "239.1.1.1"\nport = 4000\n[feed.lines.B]\ngroup = "239.1.1.1"\nport = 4000\n'
    )
    with pytest.raises(cfg.ConfigError, match="duplicates"):
        cfg.load(path)


def test_missing_file():
    with pytest.raises(cfg.ConfigError, match="not found"):
        cfg.load("/nonexistent/venuewatch.toml")


def test_overrides_are_validated():
    assert cfg.Config().with_overrides(monitor={"rcvbuf": 4096}).monitor.rcvbuf == 4096
    with pytest.raises(cfg.ConfigError):
        cfg.Config().with_overrides(monitor={"rcvbuf": -5})


def test_describe_hides_the_password():
    described = cfg.describe(cfg.Config())
    assert described["gateway"]["password"] == "***"
    assert described["gateway"]["endpoint"] == "127.0.0.1:31020"
    assert described["feed"]["lines"][0] == {"name": "A", "group": "239.192.77.1", "port": 31001}
