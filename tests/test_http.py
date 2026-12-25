import asyncio
import json

from tests.conftest import run
from venuewatch.config import Endpoint
from venuewatch.monitor.httpd import HttpServer


def fetch_all(requests, healthy=True):
    async def scenario():
        server = HttpServer(
            Endpoint("127.0.0.1", 0),
            metrics=lambda: "venuewatch_gate_open 1\n",
            status=lambda: {"gate": {"open": healthy}},
            healthy=lambda: healthy,
        )
        await server.start()
        replies = []
        try:
            for request in requests:
                reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
                writer.write(request)
                await writer.drain()
                replies.append(await asyncio.wait_for(reader.read(-1), 3.0))
                writer.close()
        finally:
            await server.stop()
        return replies

    return run(scenario())


def get(path):
    return f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode()


def split(reply):
    head, _, body = reply.partition(b"\r\n\r\n")
    return head.decode().split("\r\n"), body.decode()


def test_routes():
    metrics, status, health, missing = fetch_all(
        [get("/metrics"), get("/status?pretty=1"), get("/healthz"), get("/nope")]
    )
    head, body = split(metrics)
    assert head[0] == "HTTP/1.1 200 OK"
    assert "Content-Type: text/plain; version=0.0.4; charset=utf-8" in head
    assert f"Content-Length: {len(body)}" in head
    assert body == "venuewatch_gate_open 1\n"
    head, body = split(status)
    assert head[0] == "HTTP/1.1 200 OK" and json.loads(body) == {"gate": {"open": True}}
    assert split(health) == (
        [
            "HTTP/1.1 200 OK",
            "Content-Type: text/plain; charset=utf-8",
            "Content-Length: 3",
            "Connection: close",
        ],
        "ok\n",
    )
    assert split(missing)[0][0] == "HTTP/1.1 404 Not Found"


def test_health_is_503_while_the_gate_is_closed():
    (reply,) = fetch_all([get("/healthz")], healthy=False)
    head, body = split(reply)
    assert head[0] == "HTTP/1.1 503 Service Unavailable" and body == "gate closed\n"


def test_only_reads_are_allowed():
    post, head_request = fetch_all(
        [b"POST /metrics HTTP/1.1\r\nHost: x\r\n\r\n", b"HEAD /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]
    )
    assert split(post)[0][0] == "HTTP/1.1 405 Method Not Allowed"
    head, body = split(head_request)
    assert head[0] == "HTTP/1.1 200 OK" and body == ""


def test_malformed_requests_get_no_reply_and_do_not_break_the_server():
    garbage, good = fetch_all([b"\x00\x01garbage\r\n\r\n", get("/healthz")])
    assert garbage == b""
    assert split(good)[1] == "ok\n"
