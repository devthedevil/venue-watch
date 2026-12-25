"""SoupBinTCP framing for the order entry session.

Every packet is a 2-byte big-endian length, a 1-byte type, then the payload.
The length counts the type byte and the payload.

    client -> server   L login request     U unsequenced data
                       R client heartbeat  O logout request
    server -> client   A login accepted    J login rejected
                       S sequenced data    H server heartbeat
                       Z end of session

Sequenced messages carry no sequence number on the wire. The client counts
them, starting from the number in the login accepted packet, and asks to
resume from its own count when it logs in again. That is how a client
recovers messages it missed while disconnected.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

LENGTH = struct.Struct(">H")

LOGIN_REQUEST = b"L"
LOGIN_ACCEPTED = b"A"
LOGIN_REJECTED = b"J"
SEQUENCED = b"S"
UNSEQUENCED = b"U"
SERVER_HEARTBEAT = b"H"
CLIENT_HEARTBEAT = b"R"
LOGOUT_REQUEST = b"O"
END_OF_SESSION = b"Z"

REJECT_NOT_AUTHORIZED = b"A"
REJECT_SESSION_UNAVAILABLE = b"S"

_LOGIN = struct.Struct(">6s10s10s20s")
_ACCEPTED = struct.Struct(">10s20s")

# Largest payload this implementation will accept. A length above this is far
# more likely to be a framing error than a real message.
MAX_PACKET = 4096


class ProtocolError(ValueError):
    """Raised when the byte stream cannot be valid SoupBinTCP."""


def frame(packet_type: bytes, payload: bytes = b"") -> bytes:
    if len(packet_type) != 1:
        raise ProtocolError("packet type must be one byte")
    size = 1 + len(payload)
    if size > MAX_PACKET:
        raise ProtocolError(f"packet of {size} bytes exceeds the {MAX_PACKET}-byte limit")
    return LENGTH.pack(size) + packet_type + payload


class Framer:
    """Reassembles packets from a TCP byte stream.

    TCP delivers bytes, not messages: one read can hold half a packet or
    several. Feed every read into `feed` and it returns the complete packets.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> list[tuple[bytes, bytes]]:
        self._buffer += data
        packets: list[tuple[bytes, bytes]] = []
        while len(self._buffer) >= LENGTH.size:
            (size,) = LENGTH.unpack_from(self._buffer)
            if size == 0 or size > MAX_PACKET:
                raise ProtocolError(f"invalid packet length {size}")
            end = LENGTH.size + size
            if len(self._buffer) < end:
                break
            packet_type = bytes(self._buffer[LENGTH.size : LENGTH.size + 1])
            payload = bytes(self._buffer[LENGTH.size + 1 : end])
            del self._buffer[:end]
            packets.append((packet_type, payload))
        return packets


@dataclass(frozen=True, slots=True)
class LoginRequest:
    username: str
    password: str
    session: str
    sequence: int


def encode_login(username: str, password: str, session: str, sequence: int) -> bytes:
    """Login request. `sequence` is the next sequenced message the client wants."""
    if len(username) > 6 or len(password) > 10 or len(session) > 10:
        raise ProtocolError("username, password or session is too long")
    if sequence < 0:
        raise ProtocolError("sequence cannot be negative")
    payload = _LOGIN.pack(
        username.ljust(6).encode("ascii"),
        password.ljust(10).encode("ascii"),
        session.ljust(10).encode("ascii"),
        str(sequence).rjust(20).encode("ascii"),
    )
    return frame(LOGIN_REQUEST, payload)


def decode_login(payload: bytes) -> LoginRequest:
    if len(payload) != _LOGIN.size:
        raise ProtocolError(f"login request must be {_LOGIN.size} bytes, got {len(payload)}")
    username, password, session, sequence = _LOGIN.unpack(payload)
    try:
        return LoginRequest(
            username.decode("ascii").strip(),
            password.decode("ascii").strip(),
            session.decode("ascii").strip(),
            int(sequence.decode("ascii").strip() or "0"),
        )
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProtocolError(f"malformed login request: {exc}") from exc


def encode_login_accepted(session: str, sequence: int) -> bytes:
    payload = _ACCEPTED.pack(session.ljust(10).encode("ascii"), str(sequence).rjust(20).encode("ascii"))
    return frame(LOGIN_ACCEPTED, payload)


def decode_login_accepted(payload: bytes) -> tuple[str, int]:
    if len(payload) != _ACCEPTED.size:
        raise ProtocolError(f"login accepted must be {_ACCEPTED.size} bytes, got {len(payload)}")
    session, sequence = _ACCEPTED.unpack(payload)
    try:
        return session.decode("ascii").strip(), int(sequence.decode("ascii").strip())
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProtocolError(f"malformed login accepted: {exc}") from exc
