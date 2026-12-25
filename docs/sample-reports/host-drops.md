# Incident report

Source: host-drops.jsonl, 17 events, 2026-12-25 01:42:46.234 to 01:42:52.919 UTC.

## Incident 1: This host dropped feed datagrams: a socket receive buffer overflowed

| | |
|---|---|
| Fault injected (test input) | 01:42:47.337 UTC, publisher sends a 3000-message burst |
| Detected | 01:42:47.348 UTC |
| Time to detect | 11 ms |
| Last alert resolved | 01:42:50.688 UTC |
| Alerting for | 3.3 s |
| Order flow halted for | not halted |
| Alerts | FeedLineLoss:A, FeedLineLoss:B, FeedRetransmits, KernelReceiveDrops |

### Likely cause

**This host dropped feed datagrams: a socket receive buffer overflowed.**

Where: this host. Confidence: high.

Evidence:

- kernel socket drop counter rose: line A +1392, line B +1449
- host-wide UDP RcvbufErrors rose by 2841
- recovery: 215 recovered by retransmission
- receive buffer as the kernel reports it: A=65536 bytes, B=65536 bytes

Next steps:

- Raise the feed sockets' SO_RCVBUF, and net.core.rmem_max so the kernel honours it.
- Size the buffer for the venue's peak burst, not its average rate.
- Check the feed handler was not starved: CPU pinning, IRQ affinity, noisy neighbours.
- If bursts keep outrunning the consumer, consider busy polling or kernel bypass.

### Timeline

| Time (UTC) | Offset | Severity | Event |
|---|---|---|---|
| 01:42:47.337 | -0.01 s | info | publisher sends a 3000-message burst |
| 01:42:47.348 | +0.00 s | warning | FeedLineLoss:A: line A missed 266 messages in the last 3s |
| 01:42:47.348 | +0.00 s | warning | incident 1 opened by FeedLineLoss:A |
| 01:42:47.348 | +0.00 s | warning | FeedLineLoss:B: line B missed 478 messages in the last 3s |
| 01:42:47.348 | +0.00 s | warning | KernelReceiveDrops: this host dropped feed datagrams at the socket (A=409, B=478) |
| 01:42:47.449 | +0.10 s | warning | FeedRetransmits: 215 messages missing on every line, recovered by retransmission |
| 01:42:50.688 | +3.34 s | info | FeedLineLoss:A resolved after 3.3s |
| 01:42:50.688 | +3.34 s | info | FeedLineLoss:B resolved after 3.3s |
| 01:42:50.688 | +3.34 s | info | FeedRetransmits resolved after 3.2s |
| 01:42:50.688 | +3.34 s | info | KernelReceiveDrops resolved after 3.3s |
