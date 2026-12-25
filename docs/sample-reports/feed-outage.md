# Incident report

Source: feed-outage.jsonl, 24 events, 2026-12-25 01:42:30.635 to 01:42:39.260 UTC.

## Incident 1: Every feed line went silent at once, heartbeats included

| | |
|---|---|
| Fault injected (test input) | 01:42:31.738 UTC, both feed lines stop publishing |
| Detected | 01:42:32.559 UTC |
| Time to detect | 821 ms |
| Last alert resolved | 01:42:37.011 UTC |
| Alerting for | 4.5 s |
| Order flow halted for | 2.2 s |
| Alerts | FeedDown, FeedLineLoss:A, FeedLineLoss:B, FeedLineSilent:A, FeedLineSilent:B, FeedRetransmits |

### Likely cause

**Every feed line went silent at once, heartbeats included.**

Where: venue or network path. Confidence: medium.

Evidence:

- no data and no heartbeats on any line
- no local socket or backlog drops during the silence
- this host is still joined to every group

Next steps:

- Check the venue's status notices: a publisher outage silences both lines.
- Capture on the feed interface (tcpdump) to confirm nothing is arriving.
- If only this host is affected, check IGMP snooping and the querier on the switch: a membership that silently times out looks exactly like this.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:42:31.738 | -0.82 s | info | both feed lines stop publishing |
| 01:42:32.559 | +0.00 s | warning | order flow halted: no market data on any line |
| 01:42:32.559 | +0.00 s | warning | FeedLineSilent:A: line A silent for 0.8s (no data, no heartbeats) |
| 01:42:32.559 | +0.00 s | warning | incident 1 opened by FeedLineSilent:A |
| 01:42:32.559 | +0.00 s | warning | FeedLineSilent:B: line B silent for 0.8s (no data, no heartbeats) |
| 01:42:32.559 | +0.00 s | critical | FeedDown: every feed line silent for at least 0.8s |
| 01:42:33.738 | +1.18 s | info | both feed lines restored |
| 01:42:33.775 | +1.22 s | warning | FeedLineLoss:A: line A missed 3992 messages in the last 3s |
| 01:42:33.775 | +1.22 s | warning | FeedLineLoss:B: line B missed 3992 messages in the last 3s |
| 01:42:33.775 | +1.22 s | warning | FeedRetransmits: 3992 messages missing on every line, recovered by retransmission |
| 01:42:33.977 | +1.42 s | info | FeedLineSilent:A resolved after 1.4s |
| 01:42:33.977 | +1.42 s | info | FeedLineSilent:B resolved after 1.4s |
| 01:42:33.977 | +1.42 s | info | FeedDown resolved after 1.4s |
| 01:42:34.787 | +2.23 s | info | order flow resumed after 2.2s: venue healthy for 1s |
| 01:42:37.011 | +4.45 s | info | FeedLineLoss:A resolved after 3.2s |
| 01:42:37.011 | +4.45 s | info | FeedLineLoss:B resolved after 3.2s |
| 01:42:37.011 | +4.45 s | info | FeedRetransmits resolved after 3.2s |
