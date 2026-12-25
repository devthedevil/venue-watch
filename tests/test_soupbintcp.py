import pytest

from venuewatch.protocol import soupbintcp as soup


def test_frame_layout():
    assert soup.frame(soup.SEQUENCED, b"abc") == b"\x00\x04Sabc"
    assert soup.frame(soup.SERVER_HEARTBEAT) == b"\x00\x01H"


def test_framer_reassembles_a_stream_delivered_one_byte_at_a_time():
    stream = (
        soup.frame(soup.SEQUENCED, b"first")
        + soup.frame(soup.SERVER_HEARTBEAT)
        + soup.frame(soup.SEQUENCED, b"second")
    )
    framer = soup.Framer()
    packets = []
    for index in range(len(stream)):
        packets += framer.feed(stream[index : index + 1])
    assert packets == [(b"S", b"first"), (b"H", b""), (b"S", b"second")]


def test_framer_returns_several_packets_from_one_read():
    framer = soup.Framer()
    data = soup.frame(soup.SEQUENCED, b"a") + soup.frame(soup.SEQUENCED, b"b") + b"\x00"
    assert framer.feed(data) == [(b"S", b"a"), (b"S", b"b")]
    # The dangling byte is the start of the next length prefix.
    assert framer.feed(b"\x02Sc") == [(b"S", b"c")]


@pytest.mark.parametrize("length", [b"\x00\x00", b"\xff\xff"])
def test_framer_rejects_impossible_lengths(length):
    with pytest.raises(soup.ProtocolError, match="invalid packet length"):
        soup.Framer().feed(length + b"S")


def test_login_round_trip_pads_and_strips_fields():
    packet = soup.encode_login("VW", "pw", "ORDERS", 1234)
    ((packet_type, payload),) = soup.Framer().feed(packet)
    assert packet_type == soup.LOGIN_REQUEST
    assert len(payload) == 46
    assert payload[:6] == b"VW    "
    assert payload[-20:] == b"                1234"
    assert soup.decode_login(payload) == soup.LoginRequest("VW", "pw", "ORDERS", 1234)


def test_login_with_blank_sequence_means_zero():
    payload = b"VW    " + b"pw        " + b"ORDERS    " + b" " * 20
    assert soup.decode_login(payload).sequence == 0


def test_login_rejects_bad_input():
    with pytest.raises(soup.ProtocolError):
        soup.encode_login("TOOLONGNAME", "pw", "S", 1)
    with pytest.raises(soup.ProtocolError):
        soup.encode_login("VW", "pw", "S", -1)
    with pytest.raises(soup.ProtocolError):
        soup.decode_login(b"short")
    with pytest.raises(soup.ProtocolError, match="malformed"):
        soup.decode_login(b"VW    " + b"pw        " + b"ORDERS    " + b"not-a-number".rjust(20))


def test_login_accepted_round_trip():
    ((packet_type, payload),) = soup.Framer().feed(soup.encode_login_accepted("ORDERS0001", 77))
    assert packet_type == soup.LOGIN_ACCEPTED
    assert soup.decode_login_accepted(payload) == ("ORDERS0001", 77)


def test_oversized_packet_is_refused():
    with pytest.raises(soup.ProtocolError):
        soup.frame(soup.SEQUENCED, b"x" * soup.MAX_PACKET)
