# Incident report

Source: unrecoverable-gap.jsonl, 20 events, 2026-12-25 01:42:53.039 to 01:42:59.942 UTC.

## Incident 1: Messages were lost on every line and retransmission did not recover them

| | |
|---|---|
| Fault injected (test input) | 01:42:54.142 UTC, retransmission server stops answering |
| Detected | 01:42:54.255 UTC |
| Time to detect | 112 ms |
| Last alert resolved | 01:42:57.697 UTC |
| Alerting for | 3.4 s |
| Order flow halted for | 2.1 s |
| Alerts | FeedDataLost, FeedLineLoss:A, FeedLineLoss:B |

### Likely cause

**Messages were lost on every line and retransmission did not recover them.**

Where: venue or network path. Confidence: medium.

Evidence:

- 150 messages never arrived on any line
- 3 retransmission requests timed out
- no local socket or backlog drops, so the datagrams did not reach this host

Next steps:

- Treat market data state as incomplete: rebuild it from a snapshot before trading on it.
- Check the retransmission server is reachable from this host (routing, firewall).
- Raise it with the venue, quoting the missing sequence range from the event log.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:42:54.142 | -0.11 s | info | retransmission server stops answering |
| 01:42:54.242 | -0.01 s | info | publisher skips 150 messages on both lines |
| 01:42:54.255 | +0.00 s | warning | FeedLineLoss:A: line A missed 150 messages in the last 3s |
| 01:42:54.255 | +0.00 s | warning | incident 1 opened by FeedLineLoss:A |
| 01:42:54.255 | +0.00 s | warning | FeedLineLoss:B: line B missed 150 messages in the last 3s |
| 01:42:54.356 | +0.10 s | warning | order flow halted: a feed gap is still being recovered |
| 01:42:54.410 | +0.16 s | critical | gave up on sequences 2458-2607: 150 messages lost |
| 01:42:54.458 | +0.20 s | critical | FeedDataLost: 150 messages could not be recovered; market data state is incomplete |
| 01:42:56.143 | +1.89 s | info | retransmission server restored |
| 01:42:56.484 | +2.23 s | info | order flow resumed after 2.1s: venue healthy for 1s |
| 01:42:57.495 | +3.24 s | info | FeedLineLoss:A resolved after 3.2s |
| 01:42:57.495 | +3.24 s | info | FeedLineLoss:B resolved after 3.2s |
| 01:42:57.697 | +3.44 s | info | FeedDataLost resolved after 3.2s |
