# Incident report

Source: line-loss.jsonl, 12 events, 2026-12-25 01:42:11.743 to 01:42:21.268 UTC.

## Incident 1: Feed line A lost messages; arbitration covered every one

| | |
|---|---|
| Fault injected (test input) | 01:42:12.846 UTC, 30% packet loss on line A |
| Detected | 01:42:12.961 UTC |
| Time to detect | 115 ms |
| Last alert resolved | 01:42:19.038 UTC |
| Alerting for | 6.1 s |
| Order flow halted for | not halted |
| Alerts | FeedLineLoss:A |

### Likely cause

**Feed line A lost messages; arbitration covered every one.**

Where: network path. Confidence: medium.

Evidence:

- line A missed 1794 messages
- recovery: 910 gap messages filled by the other line
- no local socket or backlog drops, so the loss was before this host

Next steps:

- Check line A's path for errors: switch port discards, CRC errors, optics.
- No data was lost, but a simultaneous loss on the other line would not be covered.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:42:12.846 | -0.12 s | info | 30% packet loss on line A |
| 01:42:12.961 | +0.00 s | warning | FeedLineLoss:A: line A missed 85 messages in the last 3s |
| 01:42:12.961 | +0.00 s | warning | incident 1 opened by FeedLineLoss:A |
| 01:42:15.846 | +2.89 s | info | loss on line A cleared |
| 01:42:19.038 | +6.08 s | info | FeedLineLoss:A resolved after 6.1s |
