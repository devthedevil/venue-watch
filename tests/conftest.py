"""Shared test helpers."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import Coroutine
from typing import Any

import pytest

from venuewatch.config import Config, Endpoint, FeedConfig, FeedLine
from venuewatch.scenarios import demo_config


def free_port(kind: int = socket.SOCK_STREAM) -> int:
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run(coroutine: Coroutine[Any, Any, Any], timeout: float = 20.0) -> Any:
    """Run a coroutine to completion with a hard timeout."""

    async def bounded() -> Any:
        return await asyncio.wait_for(coroutine, timeout)

    return asyncio.run(bounded())


@pytest.fixture
def config() -> Config:
    """Demo timings on ports nothing else is using, so tests can run beside a lab."""
    base = demo_config()
    feed = FeedConfig(
        session=base.feed.session,
        interface="127.0.0.1",
        rerequest=Endpoint("127.0.0.1", free_port(socket.SOCK_DGRAM)),
        lines=(
            FeedLine("A", "239.192.78.1", free_port(socket.SOCK_DGRAM)),
            FeedLine("B", "239.192.78.2", free_port(socket.SOCK_DGRAM)),
        ),
    )
    return Config(
        feed=feed,
        timing=base.timing,
        alerts=base.alerts,
    ).with_overrides(
        gateway={"endpoint": Endpoint("127.0.0.1", free_port())},
        exchange={"control": Endpoint("127.0.0.1", free_port())},
        monitor={"http": Endpoint("127.0.0.1", free_port())},
    )
