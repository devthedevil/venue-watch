import pytest

from venuewatch.protocol import messages


def test_quote_round_trip():
    quote = messages.Quote("ALFA", 999_950, 300, 1_000_050, 500, 1_700_000_000_123_456_789)
    assert messages.decode(quote.encode()) == quote


def test_new_order_round_trip():
    order = messages.NewOrder(17, messages.SELL, "BRVO", 100, 1_000_000, 123)
    assert messages.decode(order.encode()) == order


def test_order_accepted_round_trip():
    ack = messages.OrderAccepted(17, 456)
    assert messages.decode(ack.encode()) == ack


def test_bad_side_is_rejected():
    with pytest.raises(messages.MessageError, match="side"):
        messages.NewOrder(1, b"X", "ALFA", 1, 1, 1).encode()


@pytest.mark.parametrize("symbol", ["", "NINECHARS"])
def test_bad_symbol_is_rejected(symbol):
    with pytest.raises(messages.MessageError, match="symbol"):
        messages.Quote(symbol, 1, 1, 1, 1, 1).encode()


def test_unknown_and_malformed_payloads_are_rejected():
    with pytest.raises(messages.MessageError, match="empty"):
        messages.decode(b"")
    with pytest.raises(messages.MessageError, match="unknown"):
        messages.decode(b"Zxxxx")
    with pytest.raises(messages.MessageError, match="malformed"):
        messages.decode(b"Q-too-short")
