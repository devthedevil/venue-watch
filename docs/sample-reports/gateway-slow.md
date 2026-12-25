# Incident report

Source: gateway-slow.jsonl, 12 events, 2026-12-25 01:43:08.432 to 01:43:18.053 UTC.

## Incident 1: The venue acknowledged orders slowly; the network was not the cause

| | |
|---|---|
| Fault injected (test input) | 01:43:09.535 UTC, order gateway delays acknowledgements by 60 ms |
| Detected | 01:43:09.850 UTC |
| Time to detect | 315 ms |
| Last alert resolved | 01:43:15.823 UTC |
| Alerting for | 6.0 s |
| Order flow halted for | not halted |
| Alerts | AckLatencyHigh |

### Likely cause

**The venue acknowledged orders slowly; the network was not the cause.**

Where: venue. Confidence: medium.

Evidence:

- acknowledgement p99 reached 61.5 ms
- TCP round trip stayed at 233 us with zero retransmissions
- a fast network round trip with slow replies puts the delay in the application

Next steps:

- Compare with other sessions to the same venue: one slow gateway or all of them?
- Check our own send path is not queueing before blaming the venue.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:43:09.535 | -0.31 s | info | order gateway delays acknowledgements by 60 ms |
| 01:43:09.850 | +0.00 s | warning | AckLatencyHigh: order acknowledgement p99 61.2 ms over 3s (threshold 25 ms) |
| 01:43:09.850 | +0.00 s | warning | incident 1 opened by AckLatencyHigh |
| 01:43:12.536 | +2.69 s | info | acknowledgement delay removed |
| 01:43:15.823 | +5.97 s | info | AckLatencyHigh resolved after 6.0s |
