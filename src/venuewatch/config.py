"""Configuration loading and validation.

Settings come from a TOML file. Everything is validated up front so that a bad
address or a negative timeout fails at startup with a clear message, instead
of as a confusing socket error ten minutes into a session.
"""

from __future__ import annotations

import ipaddress
import tomllib
from dataclasses import dataclass, field, fields, is_dataclass, replace
from pathlib import Path
from typing import Any


class ConfigError(ValueError):
    """Raised when the configuration file is missing, malformed or invalid."""


@dataclass(frozen=True, slots=True)
class Endpoint:
    host: str
    port: int

    @classmethod
    def parse(cls, text: str, what: str) -> Endpoint:
        host, sep, port_text = text.rpartition(":")
        if not sep or not host:
            raise ConfigError(f"{what}: expected host:port, got {text!r}")
        try:
            port = int(port_text)
        except ValueError:
            raise ConfigError(f"{what}: port is not a number in {text!r}") from None
        if not 0 <= port <= 65535:
            raise ConfigError(f"{what}: port {port} is out of range")
        _require_ipv4(host, what)
        return cls(host, port)

    def __str__(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass(frozen=True, slots=True)
class FeedLine:
    name: str
    group: str
    port: int


@dataclass(frozen=True, slots=True)
class FeedConfig:
    session: str = "SIM0000001"
    interface: str = "127.0.0.1"
    rerequest: Endpoint = Endpoint("127.0.0.1", 31010)
    lines: tuple[FeedLine, ...] = (
        FeedLine("A", "239.192.77.1", 31001),
        FeedLine("B", "239.192.77.2", 31002),
    )


@dataclass(frozen=True, slots=True)
class GatewayConfig:
    endpoint: Endpoint = Endpoint("127.0.0.1", 31020)
    username: str = "VWATCH"
    # Credential for the bundled simulator only. It protects nothing.
    password: str = "simulator"
    session: str = "ORDERS0001"


@dataclass(frozen=True, slots=True)
class ExchangeConfig:
    control: Endpoint = Endpoint("127.0.0.1", 31030)
    quote_rate: float = 2000.0
    messages_per_packet: int = 1
    seed: int = 7
    symbols: tuple[str, ...] = ("ALFA", "BRVO", "CHRL", "DLTA", "ECHO", "FXTR")
    retain_messages: int = 500_000


@dataclass(frozen=True, slots=True)
class MonitorConfig:
    http: Endpoint = Endpoint("127.0.0.1", 9108)
    # Receive buffer per feed socket in bytes. 0 keeps the kernel default.
    rcvbuf: int = 0
    order_rate: float = 50.0
    event_log: str = "venuewatch-events.jsonl"


@dataclass(frozen=True, slots=True)
class TimingConfig:
    feed_heartbeat_s: float = 1.0
    line_silent_s: float = 3.0
    arbitration_window_ms: float = 5.0
    rerequest_timeout_ms: float = 100.0
    rerequest_attempts: int = 3
    session_heartbeat_s: float = 1.0
    session_stale_s: float = 2.5
    session_dead_s: float = 5.0
    login_timeout_s: float = 3.0
    reconnect_base_s: float = 0.25
    reconnect_max_s: float = 5.0
    gate_reopen_s: float = 2.0


@dataclass(frozen=True, slots=True)
class AlertConfig:
    eval_interval_s: float = 0.5
    window_s: float = 10.0
    quiet_s: float = 5.0
    line_loss_messages: int = 50
    ack_latency_p99_ms: float = 25.0
    session_down_for_s: float = 1.0


@dataclass(frozen=True, slots=True)
class Config:
    feed: FeedConfig = field(default_factory=FeedConfig)
    gateway: GatewayConfig = field(default_factory=GatewayConfig)
    exchange: ExchangeConfig = field(default_factory=ExchangeConfig)
    monitor: MonitorConfig = field(default_factory=MonitorConfig)
    timing: TimingConfig = field(default_factory=TimingConfig)
    alerts: AlertConfig = field(default_factory=AlertConfig)

    def with_overrides(self, **sections: dict[str, Any]) -> Config:
        """Return a copy with fields replaced, e.g. monitor={"rcvbuf": 8192}."""
        changes = {}
        for section, values in sections.items():
            changes[section] = replace(getattr(self, section), **values)
        config = replace(self, **changes)
        validate(config)
        return config


def _require_ipv4(text: str, what: str) -> ipaddress.IPv4Address:
    try:
        return ipaddress.IPv4Address(text)
    except ipaddress.AddressValueError:
        raise ConfigError(f"{what}: {text!r} is not an IPv4 address") from None


def _positive(value: float, what: str) -> None:
    if not value > 0:
        raise ConfigError(f"{what} must be greater than zero, got {value}")


def _port(value: int, what: str) -> None:
    if not 1 <= value <= 65535:
        raise ConfigError(f"{what}: port {value} is out of range")


def validate(config: Config) -> None:
    feed = config.feed
    if len(feed.session.encode("ascii", "replace")) != 10:
        raise ConfigError("feed.session must be exactly 10 ASCII characters")
    _require_ipv4(feed.interface, "feed.interface")
    if not feed.lines:
        raise ConfigError("feed.lines needs at least one line")
    seen: set[tuple[str, int]] = set()
    for line in feed.lines:
        group = _require_ipv4(line.group, f"feed.lines.{line.name}.group")
        if not group.is_multicast:
            raise ConfigError(f"feed.lines.{line.name}.group {line.group} is not multicast")
        _port(line.port, f"feed.lines.{line.name}")
        if (line.group, line.port) in seen:
            raise ConfigError(f"feed line {line.name} duplicates another line's group and port")
        seen.add((line.group, line.port))

    gateway = config.gateway
    _port(gateway.endpoint.port, "gateway.endpoint")
    if not 0 < len(gateway.username) <= 6:
        raise ConfigError("gateway.username must be 1 to 6 characters")
    if len(gateway.password) > 10:
        raise ConfigError("gateway.password must be at most 10 characters")
    if not 0 < len(gateway.session) <= 10:
        raise ConfigError("gateway.session must be 1 to 10 characters")

    exchange = config.exchange
    _positive(exchange.quote_rate, "exchange.quote_rate")
    if not 1 <= exchange.messages_per_packet <= 30:
        raise ConfigError("exchange.messages_per_packet must be between 1 and 30")
    if not exchange.symbols:
        raise ConfigError("exchange.symbols cannot be empty")
    for symbol in exchange.symbols:
        if not 0 < len(symbol) <= 8 or not symbol.isascii():
            raise ConfigError(f"exchange.symbols: {symbol!r} must be 1 to 8 ASCII characters")
    _positive(exchange.retain_messages, "exchange.retain_messages")

    monitor = config.monitor
    if monitor.rcvbuf < 0:
        raise ConfigError("monitor.rcvbuf cannot be negative")
    _positive(monitor.order_rate, "monitor.order_rate")

    timing = config.timing
    for item in fields(timing):
        _positive(getattr(timing, item.name), f"timing.{item.name}")
    if timing.session_stale_s <= timing.session_heartbeat_s:
        raise ConfigError("timing.session_stale_s must be longer than session_heartbeat_s")
    if timing.session_dead_s <= timing.session_stale_s:
        raise ConfigError("timing.session_dead_s must be longer than session_stale_s")
    if timing.line_silent_s <= timing.feed_heartbeat_s:
        raise ConfigError("timing.line_silent_s must be longer than feed_heartbeat_s")

    alerts = config.alerts
    for item in fields(alerts):
        _positive(getattr(alerts, item.name), f"alerts.{item.name}")


def _build(cls: type, raw: dict[str, Any], path: str) -> Any:
    """Build a config dataclass from a TOML table, rejecting unknown keys."""
    known = {item.name: item for item in fields(cls)}
    unknown = sorted(set(raw) - set(known))
    if unknown:
        raise ConfigError(f"unknown setting(s) in [{path}]: {', '.join(unknown)}")
    values: dict[str, Any] = {}
    for name, value in raw.items():
        target = known[name].type
        where = f"{path}.{name}"
        if target == "Endpoint":
            if not isinstance(value, str):
                raise ConfigError(f"{where} must be a host:port string")
            values[name] = Endpoint.parse(value, where)
        elif name == "lines":
            if not isinstance(value, dict):
                raise ConfigError(f"{where} must be a table of lines")
            lines = []
            for line_name, table in value.items():
                if not isinstance(table, dict) or set(table) != {"group", "port"}:
                    raise ConfigError(f"{where}.{line_name} needs exactly 'group' and 'port'")
                if not isinstance(table["group"], str) or not isinstance(table["port"], int):
                    raise ConfigError(f"{where}.{line_name}: group is a string, port an integer")
                lines.append(FeedLine(str(line_name), table["group"], table["port"]))
            values[name] = tuple(lines)
        elif name == "symbols":
            if not isinstance(value, list) or not all(isinstance(s, str) for s in value):
                raise ConfigError(f"{where} must be a list of strings")
            values[name] = tuple(value)
        elif target == "float":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ConfigError(f"{where} must be a number")
            values[name] = float(value)
        elif target == "int":
            if isinstance(value, bool) or not isinstance(value, int):
                raise ConfigError(f"{where} must be an integer")
            values[name] = value
        elif target == "str":
            if not isinstance(value, str):
                raise ConfigError(f"{where} must be a string")
            values[name] = value
        else:  # pragma: no cover - guards against a field type added without a parser
            raise ConfigError(f"{where}: unsupported setting type {target}")
    return cls(**values)


_SECTIONS = {
    "feed": FeedConfig,
    "gateway": GatewayConfig,
    "exchange": ExchangeConfig,
    "monitor": MonitorConfig,
    "timing": TimingConfig,
    "alerts": AlertConfig,
}


def from_dict(raw: dict[str, Any]) -> Config:
    unknown = sorted(set(raw) - set(_SECTIONS))
    if unknown:
        raise ConfigError(f"unknown section(s): {', '.join(unknown)}")
    sections = {}
    for name, cls in _SECTIONS.items():
        table = raw.get(name, {})
        if not isinstance(table, dict):
            raise ConfigError(f"[{name}] must be a table")
        sections[name] = _build(cls, table, name)
    config = Config(**sections)
    validate(config)
    return config


def load(path: str | Path | None) -> Config:
    """Load a TOML file, or return the defaults when `path` is None."""
    if path is None:
        config = Config()
        validate(config)
        return config
    try:
        with open(path, "rb") as handle:
            raw = tomllib.load(handle)
    except FileNotFoundError:
        raise ConfigError(f"config file not found: {path}") from None
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"{path}: {exc}") from None
    return from_dict(raw)


def describe(config: Config) -> dict[str, Any]:
    """Plain-dict view of the config for logs and the status endpoint."""

    def convert(value: Any) -> Any:
        if isinstance(value, Endpoint):
            return str(value)
        if is_dataclass(value):
            return {item.name: convert(getattr(value, item.name)) for item in fields(value)}
        if isinstance(value, tuple):
            return [convert(item) for item in value]
        return value

    described = convert(config)
    described["gateway"]["password"] = "***"
    return described
