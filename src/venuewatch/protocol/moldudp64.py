"""MoldUDP64 framing for the multicast market data feed.

A downstream packet is a 20-byte header followed by message blocks:

    session          10 bytes  ASCII, identifies the sequence space
    sequence number   8 bytes  big-endian, sequence of the first message
    message count     2 bytes  big-endian

    then `message count` blocks of: length (2 bytes, big-endian) + payload

Two message counts are special. 0 is a heartbeat, and its sequence number is
the next sequence the publisher will send, which is what lets a receiver see a
gap at the tail of the stream. 0xFFFF marks the end of the session.

A retransmission request is the same 20-byte header sent unicast to the
publisher: session, first sequence wanted, number of messages wanted.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

HEADER = struct.Struct(">10sQH")
BLOCK_LEN = struct.Struct(">H")

HEARTBEAT = 0
END_OF_SESSION = 0xFFFF

# Keep every datagram under a 1500-byte Ethernet MTU after IP and UDP headers,
# so the feed never depends on IP fragmentation.
MAX_PAYLOAD = 1400


class ProtocolError(ValueError):
    """Raised when a datagram cannot be a valid MoldUDP64 packet."""


@dataclass(frozen=True, slots=True)
class Packet:
    session: bytes
    sequence: int
    count: int
    messages: tuple[bytes, ...]

    @property
    def is_heartbeat(self) -> bool:
        return self.count == HEARTBEAT

    @property
    def is_end_of_session(self) -> bool:
        return self.count == END_OF_SESSION

    @property
    def next_sequence(self) -> int:
        """Sequence number that should follow this packet."""
        return self.sequence + len(self.messages)


def _check_session(session: bytes) -> bytes:
    if len(session) != 10:
        raise ProtocolError(f"session must be 10 bytes, got {len(session)}")
    return session


def encode(session: bytes, sequence: int, messages: list[bytes] | tuple[bytes, ...]) -> bytes:
    """Build a data packet carrying `messages`, the first numbered `sequence`."""
    _check_session(session)
    if not messages:
        raise ProtocolError("a data packet needs at least one message; use encode_heartbeat")
    if len(messages) >= END_OF_SESSION:
        raise ProtocolError("too many messages for one packet")
    parts = [HEADER.pack(session, sequence, len(messages))]
    for message in messages:
        parts.append(BLOCK_LEN.pack(len(message)))
        parts.append(message)
    packet = b"".join(parts)
    if len(packet) > HEADER.size + MAX_PAYLOAD:
        raise ProtocolError(f"packet of {len(packet)} bytes exceeds the MTU budget")
    return packet


def encode_heartbeat(session: bytes, next_sequence: int) -> bytes:
    return HEADER.pack(_check_session(session), next_sequence, HEARTBEAT)


def encode_end_of_session(session: bytes, next_sequence: int) -> bytes:
    return HEADER.pack(_check_session(session), next_sequence, END_OF_SESSION)


def encode_request(session: bytes, sequence: int, count: int) -> bytes:
    if not 0 < count < END_OF_SESSION:
        raise ProtocolError(f"request count out of range: {count}")
    return HEADER.pack(_check_session(session), sequence, count)


def decode_request(data: bytes) -> tuple[bytes, int, int]:
    if len(data) != HEADER.size:
        raise ProtocolError(f"request must be {HEADER.size} bytes, got {len(data)}")
    return HEADER.unpack(data)


def decode(data: bytes) -> Packet:
    """Parse one datagram. Raises ProtocolError on any truncation or overrun."""
    if len(data) < HEADER.size:
        raise ProtocolError(f"datagram of {len(data)} bytes is shorter than the header")
    session, sequence, count = HEADER.unpack_from(data)
    if count in (HEARTBEAT, END_OF_SESSION):
        return Packet(session, sequence, count, ())
    messages: list[bytes] = []
    offset = HEADER.size
    for _ in range(count):
        if offset + BLOCK_LEN.size > len(data):
            raise ProtocolError("message block header runs past the end of the datagram")
        (length,) = BLOCK_LEN.unpack_from(data, offset)
        offset += BLOCK_LEN.size
        if offset + length > len(data):
            raise ProtocolError("message block payload runs past the end of the datagram")
        messages.append(data[offset : offset + length])
        offset += length
    if offset != len(data):
        raise ProtocolError(f"{len(data) - offset} trailing bytes after the last message block")
    return Packet(session, sequence, count, tuple(messages))


def pack_messages(messages: list[bytes], limit: int = MAX_PAYLOAD) -> int:
    """Return how many of `messages` fit in one packet's payload budget."""
    used = 0
    fitted = 0
    for message in messages:
        size = BLOCK_LEN.size + len(message)
        if used + size > limit:
            break
        used += size
        fitted += 1
    return fitted
