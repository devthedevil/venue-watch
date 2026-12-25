# Incident report

Source: session-drop.jsonl, 23 events, 2026-12-25 01:43:18.182 to 01:43:23.889 UTC.

## Incident 1: The gateway closed the order session

| | |
|---|---|
| Fault injected (test input) | 01:43:19.285 UTC, order gateway drops the session and restarts |
| Detected | 01:43:20.005 UTC |
| Time to detect | 721 ms |
| Last alert resolved | 01:43:21.628 UTC |
| Alerting for | 1.6 s |
| Order flow halted for | 3.0 s |
| Alerts | SessionDown |

### Likely cause

**The gateway closed the order session.**

Where: venue. Confidence: medium.

Evidence:

- session ended: connection closed by peer
- 3 reconnect attempt(s) failed first, which fits a gateway restarting
- 8 acknowledgements recovered by session replay

Next steps:

- Confirm with the venue whether the gateway restarted or failed over.
- Check venue-side cancel-on-disconnect settings against what the desk expects.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:43:19.285 | -0.72 s | info | order gateway drops the session and restarts |
| 01:43:19.437 | -0.57 s | warning | order session active -> backoff: connection closed by peer; retry 1 in 0.11s |
| 01:43:19.437 | -0.57 s | warning | order flow halted: order session is not active (state: backoff) |
| 01:43:19.550 | -0.46 s | info | order session backoff -> connecting |
| 01:43:19.550 | -0.46 s | warning | order session connecting -> backoff: ConnectionRefusedError: [Errno 111] Connect call failed ('127.0.0.1', 31020); retry 2 in 0.27s |
| 01:43:19.821 | -0.18 s | info | order session backoff -> connecting |
| 01:43:19.821 | -0.18 s | warning | order session connecting -> backoff: ConnectionRefusedError: [Errno 111] Connect call failed ('127.0.0.1', 31020); retry 3 in 0.66s |
| 01:43:20.005 | +0.00 s | critical | SessionDown: no order session for 0.6s (state: backoff): ConnectionRefusedError: [Errno 111] Connect call failed ('127.0.0.1', 31020) |
| 01:43:20.005 | +0.00 s | warning | incident 1 opened by SessionDown |
| 01:43:20.486 | +0.48 s | info | order session backoff -> connecting |
| 01:43:20.486 | +0.48 s | warning | order session connecting -> backoff: ConnectionRefusedError: [Errno 111] Connect call failed ('127.0.0.1', 31020); retry 4 in 0.85s |
| 01:43:21.340 | +1.33 s | info | order session backoff -> connecting |
| 01:43:21.341 | +1.34 s | info | order session connecting -> logging_in |
| 01:43:21.341 | +1.34 s | info | order session logging_in -> active: resumed at sequence 55 |
| 01:43:21.628 | +1.62 s | info | SessionDown resolved after 1.6s |
| 01:43:22.440 | +2.43 s | info | order flow resumed after 3.0s: venue healthy for 1s |
