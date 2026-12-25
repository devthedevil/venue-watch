# Incident report

Source: line-down.jsonl, 14 events, 2026-12-25 01:42:21.394 to 01:42:30.510 UTC.

## Incident 1: Feed line A stopped; the other line carried the feed alone

| | |
|---|---|
| Fault injected (test input) | 01:42:22.497 UTC, line A stops publishing |
| Detected | 01:42:23.316 UTC |
| Time to detect | 818 ms |
| Last alert resolved | 01:42:28.284 UTC |
| Alerting for | 5.0 s |
| Order flow halted for | not halted |
| Alerts | FeedLineLoss:A, FeedLineSilent:A |

### Likely cause

**Feed line A stopped; the other line carried the feed alone.**

Where: venue or network path. Confidence: medium.

Evidence:

- line A: no data and no heartbeats
- the other line stayed healthy, so the publisher itself was up
- this host is still joined to line A's group
- recovery: no messages needed recovery

Next steps:

- Redundancy is gone until line A returns: a loss on the other line now costs data.
- Check line A's path: switch port, cross-connect, IGMP snooping for its group.
- Ask the venue whether that line's publisher is down.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:42:22.497 | -0.82 s | info | line A stops publishing |
| 01:42:23.315 | +0.00 s | warning | FeedLineSilent:A: line A silent for 0.8s (no data, no heartbeats) |
| 01:42:23.316 | +0.00 s | warning | incident 1 opened by FeedLineSilent:A |
| 01:42:24.998 | +1.68 s | info | line A restored |
| 01:42:25.041 | +1.73 s | warning | FeedLineLoss:A: line A missed 5009 messages in the last 3s |
| 01:42:25.244 | +1.93 s | info | FeedLineSilent:A resolved after 1.9s |
| 01:42:28.284 | +4.97 s | info | FeedLineLoss:A resolved after 3.2s |
