# Incident report

Source: publisher-gap.jsonl, 15 events, 2026-12-25 01:42:39.387 to 01:42:46.111 UTC.

## Incident 1: The same messages were missing on every line

| | |
|---|---|
| Fault injected (test input) | 01:42:40.489 UTC, publisher skips 200 messages on both lines |
| Detected | 01:42:40.501 UTC |
| Time to detect | 12 ms |
| Last alert resolved | 01:42:43.842 UTC |
| Alerting for | 3.3 s |
| Order flow halted for | not halted |
| Alerts | FeedLineLoss:A, FeedLineLoss:B, FeedRetransmits |

### Likely cause

**The same messages were missing on every line.**

Where: venue or network path. Confidence: medium.

Evidence:

- 200 messages arrived on no line and were retransmitted
- no local socket or backlog drops
- independent line failures rarely lose the same sequence numbers

Next steps:

- Look for what the lines share: the publisher, or a common switch or NIC on this side.
- Check NIC-level drop counters (ethtool -S), which sit below what this tool can see.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:42:40.489 | -0.01 s | info | publisher skips 200 messages on both lines |
| 01:42:40.501 | +0.00 s | warning | FeedLineLoss:A: line A missed 200 messages in the last 3s |
| 01:42:40.501 | +0.00 s | warning | incident 1 opened by FeedLineLoss:A |
| 01:42:40.501 | +0.00 s | warning | FeedLineLoss:B: line B missed 200 messages in the last 3s |
| 01:42:40.603 | +0.10 s | warning | FeedRetransmits: 200 messages missing on every line, recovered by retransmission |
| 01:42:43.741 | +3.24 s | info | FeedLineLoss:A resolved after 3.2s |
| 01:42:43.741 | +3.24 s | info | FeedLineLoss:B resolved after 3.2s |
| 01:42:43.842 | +3.34 s | info | FeedRetransmits resolved after 3.2s |
