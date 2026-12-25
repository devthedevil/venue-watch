import pytest

from venuewatch.protocol import moldudp64 as mold

SESSION = b"SIM0000001"


def test_data_packet_round_trip():
    packet = mold.decode(mold.encode(SESSION, 42, [b"alpha", b"", b"gamma!"]))
    assert packet.session == SESSION
    assert packet.sequence == 42
    assert packet.messages == (b"alpha", b"", b"gamma!")
    assert packet.next_sequence == 45
    assert not packet.is_heartbeat


def test_heartbeat_carries_next_sequence_and_no_messages():
    packet = mold.decode(mold.encode_heartbeat(SESSION, 1000))
    assert packet.is_heartbeat
    assert packet.messages == ()
    # A heartbeat's sequence is the next one the publisher will use.
    assert packet.next_sequence == 1000


def test_end_of_session():
    packet = mold.decode(mold.encode_end_of_session(SESSION, 7))
    assert packet.is_end_of_session
    assert packet.next_sequence == 7


def test_request_round_trip():
    assert mold.decode_request(mold.encode_request(SESSION, 500, 25)) == (SESSION, 500, 25)


@pytest.mark.parametrize("count", [0, 0xFFFF, 70000])
def test_request_count_must_be_in_range(count):
    with pytest.raises(mold.ProtocolError):
        mold.encode_request(SESSION, 1, count)


def test_short_datagram_is_rejected():
    with pytest.raises(mold.ProtocolError, match="shorter than the header"):
        mold.decode(b"\x00" * 19)


def test_truncated_message_block_is_rejected():
    packet = mold.encode(SESSION, 1, [b"0123456789"])
    with pytest.raises(mold.ProtocolError, match="payload runs past"):
        mold.decode(packet[:-3])
    with pytest.raises(mold.ProtocolError, match="block header runs past"):
        mold.decode(packet[: mold.HEADER.size + 1])


def test_trailing_bytes_are_rejected():
    with pytest.raises(mold.ProtocolError, match="trailing"):
        mold.decode(mold.encode(SESSION, 1, [b"x"]) + b"junk")


def test_session_must_be_ten_bytes():
    with pytest.raises(mold.ProtocolError):
        mold.encode(b"short", 1, [b"x"])


def test_empty_data_packet_is_rejected():
    with pytest.raises(mold.ProtocolError):
        mold.encode(SESSION, 1, [])


def test_packet_must_fit_the_mtu_budget():
    with pytest.raises(mold.ProtocolError, match="MTU"):
        mold.encode(SESSION, 1, [b"x" * 800, b"y" * 800])


def test_pack_messages_stops_at_the_budget():
    messages = [b"x" * 98] * 30  # 100 bytes each with the length prefix
    assert mold.pack_messages(messages, limit=1000) == 10
    assert mold.pack_messages(messages, limit=99) == 0
    assert mold.pack_messages([], limit=1000) == 0
