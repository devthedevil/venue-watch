# venue-watch

[![ci](https://github.com/devthedevil/venue-watch/actions/workflows/ci.yml/badge.svg)](https://github.com/devthedevil/venue-watch/actions/workflows/ci.yml)

A trading-connectivity lab. It runs a simulated exchange (a redundant
multicast market data feed and a TCP order session), breaks it in nine
realistic ways, and shows a monitor detecting each fault, recovering from it
without a person, and writing an incident report that says whether the cause
was this host, the network or the venue.

It is for practising the first ten minutes of an exchange connectivity
incident: what do the counters say, is it us or them, and is it safe to keep
trading?

```
$ venuewatch scenario host-drops

== host-drops: A burst overflows an undersized receive buffer. The kernel, not the venue, drops.
  healthy: session active, both feed lines live, order flow enabled
  fault injected: publisher sends a 3000-message burst
  incident 1  cause=local_receive_buffer_overflow  detect=11 ms  alerting=3.3 s  halted=no  alerts=FeedLineLoss:A,FeedLineLoss:B,FeedRetransmits,KernelReceiveDrops
  cause: This host dropped feed datagrams: a socket receive buffer overflowed
         where: this host; confidence: high
  ok    incident detected and resolved: 1 incident(s), 1 resolved
  ok    expected alerts fired: FeedLineLoss:A, FeedLineLoss:B, FeedRetransmits, KernelReceiveDrops
  ok    root cause classified: local_receive_buffer_overflow (expected local_receive_buffer_overflow)
  ok    order flow kept running: never halted
  ok    drops read from the kernel: kernel socket drops A=1392, B=1449
  ok    no market data lost: 16367 messages delivered in order, 0 unrecovered
  report: out/host-drops.md
```

That is real output from one run. The drops in it are real too: the Linux
kernel discarded those datagrams and the monitor read the count back from
the socket. All market data is synthetic, and every latency figure in this
repository measures Python on a loopback interface, not a trading system.

## What it does

- **Simulated exchange.** One process publishes a sequenced quote stream on
  two multicast lines (MoldUDP64 framing), answers retransmission requests,
  and runs an order gateway (SoupBinTCP framing) that acknowledges orders.
- **Fault injection.** A control port drops packets on one line, silences a
  line or both, skips sequence numbers, sends bursts, stalls or slows the
  gateway, or drops the session and refuses reconnects.
- **Monitor.** One process merges the two feed lines into an ordered stream,
  runs the order session, reads the kernel's own drop and TCP counters,
  evaluates alert rules, and serves Prometheus metrics.
- **Automated recovery.** Gaps are filled from the other line, then by
  retransmission. A lost session reconnects with backoff and resumes by
  sequence number, so missed acknowledgements are replayed. A trading gate
  halts order flow whenever the feed is stale or incomplete or the session is
  not usable, and reopens it once the venue has been healthy for a while.
- **Incident reports.** Every incident becomes a Markdown report: time to
  detect, what was done automatically, the likely cause with its evidence,
  next steps, and a timeline.
- **Pre-market host check.** A read-only Bash script that flags the host
  settings behind most packet loss: socket buffer ceilings, reverse-path
  filtering, NIC rings and offloads, clock sync, CPU isolation.

## The nine scenarios

`venuewatch scenario all` runs these from a clean start, one after another,
in about 75 seconds. Each one checks the outcome, and where the exchange
knows the true number, checks the monitor's count against it.

| Scenario | Fault | What the monitor does | Diagnosis |
|---|---|---|---|
| `line-loss` | Line A drops 30% of its packets | Fills every gap from line B; trading continues | Loss on line A's path |
| `line-down` | Line A goes silent | Runs on line B alone; trading continues | Line A down upstream |
| `feed-outage` | Both lines go silent | Halts order flow; re-requests the backlog when data returns | Outage at the venue or on a shared path |
| `publisher-gap` | 200 messages reach neither line | Recovers all 200 by retransmission | Loss common to both lines |
| `host-drops` | A burst overflows a small receive buffer | Recovers by arbitration and retransmission | **This host**: receive buffer overflow |
| `unrecoverable-gap` | 150 messages lost, retransmission server silent | Retries, gives up, halts order flow, reports the exact range | Feed data lost |
| `gateway-stall` | Gateway hangs with TCP still connected | Flags the silence, halts, reconnects, resumes | Gateway application hung |
| `gateway-slow` | Gateway takes 60 ms to acknowledge | Alerts on p99; trading continues | Venue slow, network healthy |
| `session-drop` | Gateway drops the session and restarts | Halts, backs off, resumes, replays missed acknowledgements | Gateway closed the session |

The full console output of one run is in
[docs/sample-run.txt](docs/sample-run.txt), and the nine reports it produced
are in [docs/sample-reports](docs/sample-reports).

## A sample incident report

From the `gateway-stall` run, trimmed. The whole file is
[docs/sample-reports/gateway-stall.md](docs/sample-reports/gateway-stall.md).

> ## Incident 1: The gateway stopped responding while its TCP connection stayed up
>
> | | |
> |---|---|
> | Fault injected (test input) | 01:43:01.171 UTC, order gateway stops responding |
> | Detected | 01:43:01.892 UTC |
> | Time to detect | 720 ms |
> | Alerting for | 4.2 s |
> | Order flow halted for | 5.1 s |
> | Alerts | SessionDown, SessionStale |
>
> **Likely cause.** Where: venue. Confidence: medium.
>
> - heartbeats stopped; the session was closed locally after the timeout
> - zero TCP retransmissions and RTT 219 us: the peer's kernel kept acknowledging
> - 2 reconnect attempt(s) completed the TCP handshake but got no login reply
> - a live TCP stack with a silent application points at a hung process
> - 30 acknowledgements recovered by session replay
>
> **Next steps.**
>
> - Orders sent just before the stall have unknown status until replay: reconcile them.
> - Report it to the venue with the time heartbeats stopped.

## Architecture

```mermaid
flowchart LR
    subgraph EX["Simulated exchange"]
        PUB["Feed publisher"]
        RTX["Retransmission server"]
        GW["Order gateway"]
        CTL["Control port"]
    end
    subgraph MON["Monitor"]
        ARB["Line arbitration and gap recovery"]
        SES["Order session"]
        KRN["Kernel counters"]
        ALR["Alert rules"]
        GATE["Trading gate"]
        INC["Incident tracker and root-cause rules"]
    end
    PUB -- "line A, multicast" --> ARB
    PUB -- "line B, multicast" --> ARB
    ARB -- "re-request, UDP" --> RTX
    SES -- "orders and heartbeats, TCP" --> GW
    ARB --> ALR
    SES --> ALR
    KRN --> ALR
    ALR --> GATE
    ALR --> INC
    GATE -- "allow or hold orders" --> SES
    INC --> LOG[("events.jsonl")]
    LOG --> REP["Incident report"]
    INJ["venuewatch inject"] --> CTL
```

| Part | File | Role |
|---|---|---|
| Wire formats | `src/venuewatch/protocol/` | MoldUDP64 and SoupBinTCP framing, plus three small invented application messages |
| Exchange | `src/venuewatch/sim/exchange.py` | Publisher, retransmission server, gateway, fault control port |
| Arbitration | `src/venuewatch/monitor/feed.py` | A/B merge, gap detection, re-request, per-line loss accounting |
| Session | `src/venuewatch/monitor/session.py` | Watchdog, backoff, resume by sequence number |
| Kernel evidence | `src/venuewatch/monitor/hoststats.py` | Socket drops (`SO_MEMINFO`), `/proc/net/snmp`, softnet, IGMP membership, `TCP_INFO` |
| Alerts | `src/venuewatch/monitor/alerts.py` | Rules with hold and clear times |
| Agent | `src/venuewatch/monitor/agent.py` | Trading gate, incident tracking, metrics |
| Root cause | `src/venuewatch/monitor/rca.py` | Ordered rules from evidence to diagnosis |
| Reports | `src/venuewatch/report.py` | Markdown incident report from the event log |
| Scenarios | `src/venuewatch/scenarios.py` | The nine scripted faults and their checks |
| Host check | `scripts/preflight.sh` | Read-only pre-market checks, text or JSON |
| Lab control | `scripts/labctl.sh` | Start, stop and status with pid files and health probes |

**Tech stack:** Python 3.11+ (standard library only at runtime, `asyncio`),
Bash, Linux sockets and `/proc`, Prometheus text format, pytest, ruff,
shellcheck, GitHub Actions.

## Quick start

Needs Linux, Python 3.11 or newer, Bash and `make`. No root, no containers
and no third-party runtime packages. Everything stays on loopback.

```
git clone https://github.com/devthedevil/venue-watch.git
cd venue-watch
make install        # virtualenv in .venv, package plus pytest and ruff
make demo           # all nine scenarios, about 75 seconds, reports in out/
make test           # 247 tests, about 90 seconds
make test-fast      # all but the nine end-to-end scenarios, about 20 seconds
```

To drive it by hand, start the lab and break something:

```
source .venv/bin/activate
./scripts/labctl.sh start
venuewatch status --profile demo
venuewatch inject --profile demo feed.mute line=A
venuewatch status --profile demo
```

```
order flow  OPEN
session     active, next sequence 211, 0 disconnects, rtt 231 us, retransmits 0
orders      210 sent, 210 acked, 0 replayed, 4 held; ack p50 0.26 ms, p99 0.47 ms
feed        next sequence 9120, 8912 delivered; gap messages: 0 filled by other line, 0 retransmitted, 0 unrecovered
  line group                   messages    lost  behind  kernel drops   silent  joined
  A    239.192.77.1:31001          4859       0    4053             0    2.03s  yes
  B    239.192.77.2:31002          8912       0       0             0    0.00s  yes
alerts
  [warning] FeedLineSilent:A: line A silent for 2.0s (no data, no heartbeats)
```

Then clear the fault, look at the metrics, stop the lab and read the report:

```
venuewatch inject --profile demo clear
curl -s localhost:9108/metrics | grep venuewatch_feed_line_lost
./scripts/labctl.sh stop
venuewatch report run/events.jsonl
```

`venuewatch inject --help` lists every fault. `--profile demo` uses timers
about five times shorter than the defaults so that faults play out in
seconds. Without it, the defaults in
[config/default.toml](config/default.toml) apply (one-second heartbeats).

### Pre-market host check

```
$ ./scripts/preflight.sh
Pre-market host check: vm, interface eth0, kernel 6.18.44-fc-v5705

[PASS] interface eth0               up (operstate up), mtu 1400
[PASS] multicast on eth0            interface accepts multicast
[PASS] reverse-path filter          not strict (all=0, eth0=0)
[SKIP] multicast membership         no groups given; pass -g GROUP to verify a join
[WARN] net.core.rmem_max            4194304 bytes, below 8388608: larger SO_RCVBUF requests are capped without an error
                                    fix: sysctl -w net.core.rmem_max=8388608
[WARN] net.core.netdev_max_backlog  1000 packets: a burst can overflow the per-CPU queue before any socket sees it
                                    fix: sysctl -w net.core.netdev_max_backlog=10000
[WARN] UDP receive-buffer drops     64442 datagrams dropped since boot because a socket buffer was full (InErrors 64442)
                                    fix: find the socket with: grep -v ' 0 *$' /proc/net/udp   (last column is drops)
[PASS] softnet backlog drops        none since boot (time_squeeze 0)
[PASS] NIC drop counters            eth0: no receive drops or errors
[SKIP] NIC offload and rings        ethtool is not installed
[SKIP] clock sync                   no ptp4l, chronyc or timedatectl to ask
[SKIP] CPU governor                 no cpufreq interface (common in virtual machines)
[WARN] isolated CPUs                none: latency-critical threads share cores with everything else
                                    fix: boot with isolcpus=/nohz_full= for the trading cores
[PASS] irqbalance                   not running
[PASS] transparent huge pages       madvise
[SKIP] kernel bypass                none detected: sockets on this host go through the kernel stack
[PASS] open file limit              20000

8 passed, 4 warnings, 0 failed, 5 skipped
```

The script only reads `/proc` and `/sys` and changes nothing. `--json` gives
the same results for a scheduler or dashboard, `-g GROUP` verifies that a
multicast group is joined, and `--strict` makes warnings fail the run. The
drops it reports above are the ones the test suite caused on purpose.

## Design decisions and trade-offs

**Ask the kernel where the loss happened.** A sequence gap says a message is
missing, not who lost it. The monitor reads each feed socket's drop counter
(`SO_MEMINFO`), which counts datagrams that reached this host and were
discarded because the receive buffer was full. If that counter moved, the
cause is local and the fix is ours. If it did not, the datagrams never
arrived. The `host-drops` run above shows why per-line accounting matters as
well: each line dropped about 1,400 datagrams, but only 215 messages were
dropped on both lines and needed retransmission.

**The gate is conservative.** Order flow halts when no line has data, when a
gap has been open longer than two retransmission timeouts, after an
unrecovered gap, and whenever the session is not active. It reopens only
after the venue has been healthy for a set time. This costs seconds of
trading after a recovery. The alternative is sending orders on prices known
to be incomplete.

**Arbitration is pure logic.** `Arbiter` has no sockets and takes its clock
as an argument, so every recovery path is tested deterministically. One test
runs 40 seeded random schedules of loss, reordering, duplication and a flaky
retransmission server, and asserts that output is always in order, never
duplicated, and that every message is either delivered or reported lost.

**In-order delivery, bounded buffering.** Messages behind a gap are held
until the gap is filled or abandoned, which delays them by up to three
request timeouts. A latency-critical handler might deliver out of order and
repair state on the side. Holding is simpler to reason about, and the buffer
is capped so a long outage cannot exhaust memory.

**Faults are injected in the application.** The exchange withholds packets
itself, which needs no root and works on any machine. The cost is that
nothing here exercises `tc netem`, a real switch or a NIC. Receive-buffer
overflow is the exception: the kernel really drops those packets.

**Resume by sequence number.** After a disconnect the session logs in asking
for the next sequence it has not processed. Orders whose acknowledgements
were lost with the connection are learned about by replay, never assumed.
The reports call out how many were recovered this way.

**Rules, with stated confidence.** Root-cause classification is an ordered
list of explicit rules, and each diagnosis lists the evidence it used.
Confidence is "high" only where a kernel counter records the cause directly.
Everything else is "medium" or "low" and is meant as a first hypothesis for
the person on call.

**One process, standard library only.** The monitor is a single `asyncio`
process with no runtime dependencies, so a metrics scrape reads a consistent
snapshot without locks and there is nothing to install on a host. Python is
the right tool for this monitoring and control plane. It would be the wrong
one for the feed handler's hot path.

## Limitations

- **Loopback only.** There is no NIC or switch in the path, so NIC offloads,
  ring sizes, IGMP snooping and kernel bypass (Onload, DPDK) are not
  exercised. The host check reports those settings but cannot test them here.
- **Protocol fidelity.** MoldUDP64 and SoupBinTCP framing was implemented
  from the public specifications and has not been tested against a real
  venue. The quote and order messages are invented.
- **No state rebuild.** After an unrecovered gap a real feed handler must
  resynchronize from a snapshot. This lab has no snapshot service: the gate
  simply stays closed until the feed has been clean for a while.
- **One venue, one session.** There is no failover to a backup gateway.
- **Latency numbers are not meaningful** beyond showing the method. Feed
  latency also compares two clocks, which only works here because both are
  the same host.
- **Alerts go to the event log and the metrics endpoint only.** There is no
  paging or chat integration, and the HTTP endpoint has no authentication.
- **Linux only.** Developed on Ubuntu 24.04 with Python 3.13. CI runs Python
  3.11 and 3.13.
- **End-to-end tests depend on timing.** They passed repeatedly here,
  including with both CPU cores saturated, but a much slower machine could
  time out.

## Next steps

- Inject faults at the network layer with `tc netem` in a network namespace.
- Replay captured feed traffic from pcap files.
- Add a snapshot channel and rebuild state after an unrecovered gap.
- Add a backup gateway and session failover.
- Send alerts to Alertmanager.

## More

- [docs/runbook.md](docs/runbook.md): one entry per alert, with what to check by hand
- [config/default.toml](config/default.toml): every setting, with comments

## License

MIT. See [LICENSE](LICENSE).
