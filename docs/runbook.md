# Alert runbook

One entry per alert: what it means, what the monitor has already done, and
what to check by hand. Commands assume the feed interface is `eth0`; replace
it with yours.

The monitor's own view is always the first stop:

```
venuewatch status
venuewatch report venuewatch-events.jsonl
```

## Feed alerts

### FeedLineLoss:A, FeedLineLoss:B (warning)

One line is missing messages that the other line delivered.

- **Already done:** arbitration filled every gap from the other line. No data
  was lost and order flow was not halted.
- **Risk:** redundancy is degraded. A simultaneous loss on the other line
  would need a retransmission, or lose data.
- **Check:**
  - Is the loss local? `venuewatch status` shows kernel drops per line. Zero
    means the datagrams never reached this host.
  - NIC and switch counters on that line's path:
    `ethtool -S eth0 | grep -iE 'drop|miss|discard|crc'`
  - Whether the loss is steady (a bad optic or cable) or in bursts (a
    congested port).

### FeedLineSilent:A, FeedLineSilent:B (warning)

One line has delivered nothing, heartbeats included, for `line_silent_s`.

- **Already done:** nothing was needed. The other line is carrying the feed.
- **Risk:** no redundancy until the line returns.
- **Check:**
  - Is this host still joined? `ip maddr show dev eth0`, or the `joined`
    column of `venuewatch status`.
  - Is anything arriving at all?
    `tcpdump -ni eth0 -c 5 udp and dst host <group>`
  - If the join is present and nothing arrives: IGMP snooping or the querier
    on the switch, then the venue's line status.

### FeedDown (critical)

Every line is silent.

- **Already done:** order flow is halted (`feed_stale`). When data returns,
  the monitor requests everything it missed and reopens the gate after the
  feed has been complete for `gate_reopen_s`.
- **Check:**
  - The venue's status page or operations line: a publisher outage silences
    both lines at once.
  - Other feeds on the same interface. If they are silent too, the problem
    is on this side: the interface, the switch, or a lost IGMP membership.
  - `tcpdump` on the feed interface, as above.

### FeedRetransmits (warning)

Messages were missing on every line and were recovered by asking the venue's
retransmission server.

- **Already done:** the gap was recovered. If recovery took longer than two
  request timeouts, order flow was halted for that time (`feed_recovering`).
- **Check:**
  - Whether `KernelReceiveDrops` fired too. If so, this host dropped them;
    see that entry.
  - Otherwise look for what both lines share: the publisher, or a common NIC
    or switch on this side. Independent paths rarely lose the same sequence
    numbers.

### FeedDataLost (critical)

A gap was requested `rerequest_attempts` times and never recovered. The
event log has the exact sequence range.

- **Already done:** order flow is halted (`feed_data_lost`) and the stream
  continues from the next message that did arrive.
- **Do:** treat any state built from this feed as incomplete. A real feed
  handler must rebuild it from the venue's snapshot or recovery service
  before it is traded on. This lab has no snapshot service; its gate reopens
  after the feed has been clean for `gate_reopen_s`.
- **Check:** that the retransmission server is reachable from this host:
  routing, firewall, the configured address.

### KernelReceiveDrops (warning)

Datagrams reached this host and the kernel discarded them because a feed
socket's receive buffer was full. This is the one loss that is certainly
local.

- **Already done:** gaps were filled from the other line where it had the
  message, and by retransmission where both lines dropped it.
- **Check:**
  - Buffer size in force and drops per socket: `ss -uamn` (in the `skmem`
    field, `rb` is the buffer size and `d` the drop count).
  - Host totals: `nstat -az UdpRcvbufErrors UdpInErrors`
  - The ceiling on what a process can ask for: `sysctl net.core.rmem_max`.
    The kernel caps `SO_RCVBUF` at this value without returning an error.
    The monitor logs `feed.rcvbuf.clamped` when that happens.
  - Whether the consumer was starved: which CPU it runs on, what else runs
    there, where the NIC's interrupts land (`/proc/interrupts`).
- **Fix:** raise `SO_RCVBUF` and `net.core.rmem_max`, sized for the venue's
  peak burst. `scripts/preflight.sh` flags a low ceiling before the open.

## Session alerts

### SessionStale (warning)

The order session's TCP connection is up, but the gateway has sent nothing,
heartbeats included, for `session_stale_s`.

- **Already done:** order flow is halted. At `session_dead_s` the monitor
  closes the connection and reconnects.
- **Check:** the kernel's view of the connection: `ss -tin dst <gateway>`.
  A normal RTT with no retransmissions means the peer's TCP stack is alive
  and its application is not answering.

### SessionDown (critical)

There is no usable order session.

- **Already done:** order flow is halted. The session reconnects with
  exponential backoff and jitter, and logs in asking for the next sequence
  number it has not yet processed, so anything the gateway sent while it was
  away is replayed.
- **Check:**
  - The reason for the first disconnect, in the event log. "Connection
    refused" on retries means nothing is listening: the gateway process is
    down or restarting. "Login timed out" after a successful connect means
    it is listening but hung.
  - Orders sent just before the drop. Their status is unknown until the
    session resumes and replays their acknowledgements. Reconcile before
    assuming they did or did not reach the venue.
  - The venue's cancel-on-disconnect setting, which decides what happened
    to resting orders while the session was away.

### AckLatencyHigh (warning)

The p99 time from sending an order to receiving its acknowledgement is over
`ack_latency_p99_ms`.

- **Already done:** nothing. Order flow continues.
- **Check:**
  - `ss -tin dst <gateway>`: if RTT is normal and there are no
    retransmissions, the delay is inside the venue's gateway, not on the
    network.
  - Other sessions to the same venue: one slow gateway, or all of them?
  - This host's own send path, before blaming the venue.
