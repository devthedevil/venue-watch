import socket
import struct
import sys

import pytest

from venuewatch.monitor import hoststats

SNMP = """\
Ip: Forwarding DefaultTTL InReceives
Ip: 2 64 2360
Tcp: RtoAlgorithm RtoMin RtoMax MaxConn ActiveOpens PassiveOpens AttemptFails EstabResets CurrEstab InSegs OutSegs RetransSegs InErrs OutRsts InCsumErrors
Tcp: 1 200 120000 -1 310 305 4 9 6 88123 88140 17 0 13 0
Udp: InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors SndbufErrors InCsumErrors IgnoredMulti MemErrors
Udp: 905120 3 4690 911004 4690 0 0 0 0
"""

SOFTNET = """\
00000167 00000000 00000000 00000000 00000000
000007d2 0000000a 00000003 00000000 00000000
garbage
"""

IGMP = """\
Idx\tDevice    : Count Querier\tGroup    Users Timer\tReporter
1\tlo        :     2      V3
\t\t\t\t014DC0EF     1 0:00000000\t\t0
\t\t\t\t010000E0     1 0:00000000\t\t0
4\teth0      :     1      V3
\t\t\t\t010000E0     1 0:00000000\t\t0
"""


def test_parse_snmp():
    snmp = hoststats.parse_snmp(SNMP)
    assert snmp["Udp"]["RcvbufErrors"] == 4690
    assert snmp["Udp"]["InDatagrams"] == 905120
    assert snmp["Tcp"]["RetransSegs"] == 17
    assert snmp["Tcp"]["MaxConn"] == -1


def test_parse_snmp_tolerates_garbage():
    assert hoststats.parse_snmp("") == {}
    assert hoststats.parse_snmp("Udp: A B\nTcp: 1 2\n") == {}


def test_parse_softnet_sums_cpus():
    assert hoststats.parse_softnet(SOFTNET) == {"backlog_dropped": 10, "time_squeeze": 3}


@pytest.mark.skipif(sys.byteorder != "little", reason="sample captured on a little-endian host")
def test_parse_igmp_decodes_group_addresses():
    groups = hoststats.parse_igmp(IGMP)
    assert groups == {"lo": {"239.192.77.1", "224.0.0.1"}, "eth0": {"224.0.0.1"}}


def test_parse_tcp_info():
    words = [0] * 24
    words[4], words[15], words[16], words[23] = 3, 212, 40, 9
    raw = struct.pack("8B24I", 1, 0, 2, 0, 0, 0, 0, 0, *words)
    info = hoststats.parse_tcp_info(raw + b"\x00" * 50)
    assert info == hoststats.TcpInfo(retransmits=2, unacked=3, rtt_us=212, rttvar_us=40, total_retrans=9)
    assert hoststats.parse_tcp_info(b"short") is None


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads Linux kernel counters")
def test_live_kernel_readers():
    counters = hoststats.read_host_counters()
    assert counters.available
    assert counters.udp_rcvbuf_errors >= 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        assert hoststats.socket_drops(sock) == 0
    joined = hoststats.joined_groups()
    assert joined is not None and "224.0.0.1" in joined


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads Linux kernel counters")
def test_socket_drop_counter_sees_a_real_overflow():
    """Overflow a tiny receive buffer and read the loss back from the kernel."""
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender,
    ):
        receiver.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        receiver.bind(("127.0.0.1", 0))
        for _ in range(500):
            sender.sendto(b"x" * 200, receiver.getsockname())
        receiver.setblocking(False)
        received = 0
        while True:
            try:
                receiver.recv(2048)
                received += 1
            except BlockingIOError:
                break
        drops = hoststats.socket_drops(receiver)
        assert drops is not None and drops > 0
        assert received + drops == 500


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads Linux kernel counters")
def test_tcp_info_on_a_live_connection():
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        with socket.create_connection(server.getsockname()) as client:
            peer, _ = server.accept()
            with peer:
                client.sendall(b"ping")
                assert peer.recv(4) == b"ping"
                info = hoststats.tcp_info(client)
    assert info is not None
    assert info.total_retrans == 0
    assert info.rtt_us > 0
