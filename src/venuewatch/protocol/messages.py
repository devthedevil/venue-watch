"""Application messages carried inside the feed and order session.

These three messages are invented for this lab. They are deliberately small:
the project is about the transport and its failure modes, not about a venue's
message catalogue. Prices are integers in units of 1/10000 of a dollar.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

_QUOTE = struct.Struct(">c8sIIIIQ")
_NEW_ORDER = struct.Struct(">cQc8sIIQ")
_ACCEPTED = struct.Struct(">cQQ")

QUOTE = b"Q"
NEW_ORDER = b"O"
ORDER_ACCEPTED = b"A"

BUY = b"B"
SELL = b"S"


class MessageError(ValueError):
    """Raised when a payload is not one of the known messages."""


def _symbol(text: str) -> bytes:
    raw = text.encode("ascii")
    if not 0 < len(raw) <= 8:
        raise MessageError(f"symbol must be 1 to 8 ASCII characters: {text!r}")
    return raw.ljust(8)


@dataclass(frozen=True, slots=True)
class Quote:
    symbol: str
    bid_price: int
    bid_size: int
    ask_price: int
    ask_size: int
    exchange_ns: int

    def encode(self) -> bytes:
        return _QUOTE.pack(
            QUOTE,
            _symbol(self.symbol),
            self.bid_price,
            self.bid_size,
            self.ask_price,
            self.ask_size,
            self.exchange_ns,
        )


@dataclass(frozen=True, slots=True)
class NewOrder:
    token: int
    side: bytes
    symbol: str
    quantity: int
    price: int
    send_ns: int

    def encode(self) -> bytes:
        if self.side not in (BUY, SELL):
            raise MessageError(f"side must be B or S, got {self.side!r}")
        return _NEW_ORDER.pack(
            NEW_ORDER,
            self.token,
            self.side,
            _symbol(self.symbol),
            self.quantity,
            self.price,
            self.send_ns,
        )


@dataclass(frozen=True, slots=True)
class OrderAccepted:
    token: int
    exchange_ns: int

    def encode(self) -> bytes:
        return _ACCEPTED.pack(ORDER_ACCEPTED, self.token, self.exchange_ns)


def decode(payload: bytes) -> Quote | NewOrder | OrderAccepted:
    if not payload:
        raise MessageError("empty payload")
    kind = payload[:1]
    try:
        if kind == QUOTE:
            _, symbol, bid_px, bid_sz, ask_px, ask_sz, ts = _QUOTE.unpack(payload)
            return Quote(symbol.decode("ascii").strip(), bid_px, bid_sz, ask_px, ask_sz, ts)
        if kind == NEW_ORDER:
            _, token, side, symbol, qty, price, ts = _NEW_ORDER.unpack(payload)
            return NewOrder(token, side, symbol.decode("ascii").strip(), qty, price, ts)
        if kind == ORDER_ACCEPTED:
            _, token, ts = _ACCEPTED.unpack(payload)
            return OrderAccepted(token, ts)
    except (struct.error, UnicodeDecodeError) as exc:
        raise MessageError(f"malformed {kind!r} message: {exc}") from exc
    raise MessageError(f"unknown message type {kind!r}")
