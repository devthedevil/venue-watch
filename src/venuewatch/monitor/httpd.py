"""A minimal HTTP endpoint for scraping and health checks.

Three read-only GET routes:

    /metrics   Prometheus text format
    /status    the agent's latest snapshot as JSON
    /healthz   200 while order flow is allowed, 503 while the gate is closed

It runs on the agent's own event loop, so a scrape reads a consistent
snapshot without locks. It binds to loopback by default and has no
authentication: it is meant to sit behind the host's existing access controls.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Callable
from typing import Any

from venuewatch.config import Endpoint

_MAX_REQUEST = 8192
_REASONS = {200: "OK", 404: "Not Found", 405: "Method Not Allowed", 503: "Service Unavailable"}


class HttpServer:
    def __init__(
        self,
        endpoint: Endpoint,
        metrics: Callable[[], str],
        status: Callable[[], dict[str, Any]],
        healthy: Callable[[], bool],
    ) -> None:
        self._endpoint = endpoint
        self._metrics = metrics
        self._status = status
        self._healthy = healthy
        self._server: asyncio.Server | None = None
        self.port = endpoint.port

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle, self._endpoint.host, self._endpoint.port, reuse_address=True
        )
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._server.wait_closed(), 1.0)
            self._server = None

    def _route(self, method: str, path: str) -> tuple[int, str, str]:
        if method not in ("GET", "HEAD"):
            return 405, "text/plain; charset=utf-8", "method not allowed\n"
        path = path.split("?", 1)[0]
        if path == "/metrics":
            return 200, "text/plain; version=0.0.4; charset=utf-8", self._metrics()
        if path == "/status":
            return 200, "application/json", json.dumps(self._status(), indent=2, sort_keys=True) + "\n"
        if path == "/healthz":
            if self._healthy():
                return 200, "text/plain; charset=utf-8", "ok\n"
            return 503, "text/plain; charset=utf-8", "gate closed\n"
        return 404, "text/plain; charset=utf-8", "not found\n"

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5.0)
            request_line = head.split(b"\r\n", 1)[0].decode("latin-1")
            parts = request_line.split()
            if len(parts) != 3 or len(head) > _MAX_REQUEST:
                return
            method, path, _ = parts
            code, content_type, body = self._route(method, path)
            payload = body.encode("utf-8")
            header = (
                f"HTTP/1.1 {code} {_REASONS[code]}\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(payload)}\r\n"
                "Connection: close\r\n\r\n"
            )
            writer.write(header.encode("latin-1") + (b"" if method == "HEAD" else payload))
            await writer.drain()
        except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            return
        except ConnectionError:
            return
        finally:
            with contextlib.suppress(Exception):
                writer.close()
