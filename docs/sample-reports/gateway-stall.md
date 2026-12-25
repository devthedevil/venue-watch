# Incident report

Source: gateway-stall.jsonl, 27 events, 2026-12-25 01:43:00.069 to 01:43:08.308 UTC.

## Incident 1: The gateway stopped responding while its TCP connection stayed up

| | |
|---|---|
| Fault injected (test input) | 01:43:01.171 UTC, order gateway stops responding |
| Detected | 01:43:01.892 UTC |
| Time to detect | 720 ms |
| Last alert resolved | 01:43:06.050 UTC |
| Alerting for | 4.2 s |
| Order flow halted for | 5.1 s |
| Alerts | SessionDown, SessionStale |

### Likely cause

**The gateway stopped responding while its TCP connection stayed up.**

Where: venue. Confidence: medium.

Evidence:

- heartbeats stopped; the session was closed locally after the timeout
- zero TCP retransmissions and RTT 219 us: the peer's kernel kept acknowledging
- 2 reconnect attempt(s) completed the TCP handshake but got no login reply
- a live TCP stack with a silent application points at a hung process
- 30 acknowledgements recovered by session replay

Next steps:

- Orders sent just before the stall have unknown status until replay: reconcile them.
- Report it to the venue with the time heartbeats stopped.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:43:01.171 | -0.72 s | info | order gateway stops responding |
| 01:43:01.791 | -0.10 s | warning | order session active -> stale: no data from peer for 0.6s |
| 01:43:01.791 | -0.10 s | warning | order flow halted: order session is not active (state: stale) |
| 01:43:01.892 | +0.00 s | warning | SessionStale: order session connected but silent for 0.7s |
| 01:43:01.892 | +0.00 s | warning | incident 1 opened by SessionStale |
| 01:43:02.703 | +0.81 s | warning | order session stale -> backoff: no data from peer for 1.5s; closed locally; retry 1 in 0.16s |
| 01:43:02.860 | +0.97 s | info | order session backoff -> connecting |
| 01:43:02.860 | +0.97 s | info | order session connecting -> logging_in |
| 01:43:03.007 | +1.12 s | info | SessionStale resolved after 1.1s |
| 01:43:03.311 | +1.42 s | critical | SessionDown: no order session for 0.6s (state: logging_in): no data from peer for 1.5s; closed locally |
| 01:43:03.861 | +1.97 s | warning | order session logging_in -> backoff: login timed out: connected, but no reply; retry 2 in 0.28s |
| 01:43:04.137 | +2.25 s | info | order session backoff -> connecting |
| 01:43:04.137 | +2.25 s | info | order session connecting -> logging_in |
| 01:43:05.138 | +3.25 s | warning | order session logging_in -> backoff: login timed out: connected, but no reply; retry 3 in 0.67s |
| 01:43:05.172 | +3.28 s | info | order gateway responsive again |
| 01:43:05.807 | +3.91 s | info | order session backoff -> connecting |
| 01:43:05.807 | +3.92 s | info | order session connecting -> logging_in |
| 01:43:05.807 | +3.92 s | info | order session logging_in -> active: resumed at sequence 52 |
| 01:43:06.049 | +4.16 s | info | SessionDown resolved after 2.7s |
| 01:43:06.858 | +4.97 s | info | order flow resumed after 5.1s: venue healthy for 1s |
