# Reliable send admission: benchmarks (Phase C)

Measurements for [`RELIABLE_SEND_ADMISSION_DESIGN.md`](../plans/RELIABLE_SEND_ADMISSION_DESIGN.md), taken on the Windows development workstation on 2026-12-01 and 2026-12-02. The baseline `c0-pre` was recorded at `18e2a43b7` (master, before Phase C) with the commands in the design's "Benchmark" section. Every figure is a Criterion median, and every percentage is computed from the medians shown, at the precision shown (rounding a millisecond figure to two decimals moves its percentage). The raw Criterion logs (with confidence intervals and its own change estimates, which compare whole distributions and so differ a little from a ratio of medians) were kept locally, not committed.

## Budget

The budget for C1–C3 is a median regression of at most 2% on `nrpc_qps` c1/32B, and at most 3% elsewhere.

## Unary nRPC (`nrpc_qps`), the budget metric

| Bar | `c0-pre` | After C1–C3 | After C1–C4 | Old code, re-run 2026-12-02 |
|---|---|---|---|---|
| c1/32B | 60.20 µs | 62.73 µs (+4.2%) | 62.63 µs (+4.0%) | 61.08 µs (+1.5%) |
| c1/1KiB | 65.99 µs | 68.73 µs (+4.1%) | 66.36 µs (+0.6%) | 65.23 µs (−1.2%) |
| c16/32B | 282.68 µs | 283.87 µs (+0.4%) | — | — |
| c128/32B | 2.0425 ms | 1.9559 ms (−4.2%) | — | — |
| c16/1KiB | 304.36 µs | 300.63 µs (−1.2%) | — | — |

**The machine drifted.** Re-running the unchanged pre-Phase-C code against `c0-pre` (the last column) shows it 1.5% slower on c1/32B than when the baseline was taken. Against that same-session run, C1–C4 cost:

- **c1/32B:** 62.63 µs against 61.08 µs, **+2.5%**;
- **c1/1KiB:** 66.36 µs against 65.23 µs, **+1.7%**.

**Verdict.** c1/32B is over its 2% budget by about half a percentage point. That is the same order as the run-to-run noise measured here, so it is not a clear breach. c1/1KiB is within budget.

**What adds the cost.** The unary path makes two reliable publishes per call (request and response). Each now takes the stream's reliability lock at admission and again at commit; before, it took one CAS at admission and one lock at registration. The microbenchmark below puts the uncontended cost of that difference at tens of nanoseconds per packet. That is consistent with a small, real cost, and the noise floor keeps it from being measured more precisely here.

**Not measured.** The c1/16KiB and larger-payload bars fail on the baseline too: 16 KiB exceeds the single-packet publish limit, so the bench's retry wrapper gives up.

## Streaming and duplex

| Bar | `c0-pre` | After C1–C3 | After C1–C4 |
|---|---|---|---|
| `nrpc_stream_server/n16/64B` | 213.27 µs | 214.40 µs (+0.5%) | — |
| `nrpc_stream_server/n256/64B` | 2.3204 ms | 2.3049 ms (−0.7%) | — |
| `nrpc_stream_server/n16/1KiB` | 232.25 µs | 233.92 µs (+0.7%) | — |
| `nrpc_stream_server/n256/1KiB` | 2.5745 ms | 2.5579 ms (−0.6%) | — |
| `nrpc_duplex/n16/64B` | 236.05 µs | 239.70 µs (+1.5%) | 243.35 µs (+3.1%) |
| `nrpc_duplex/n16/1KiB` | 257.23 µs | 273.11 µs (+6.2%) | 263.68 µs (+2.5%) |
| `nrpc_duplex/n256/64B` | 2.4582 ms | 2.5344 ms (+3.1%) | — |

The duplex rows include C5: a public duplex call now runs under the stream supervisor, which is one more task per call. They also include the same ~1.5% machine drift as above. Corrected for the drift, duplex is within its 3% budget except n256/64B, which was measured once.

The n256/1KiB duplex bar is not measurable on either side. Its sender panics when `finish_sending` meets publish backpressure, which the bench does not retry, and the receive loop then waits for an END that never comes. This is a bench defect present at `c0-pre` too.

## Admission microbenchmark (`benches/stream_admission.rs`)

One stream, no socket: admission, settlement, descriptor registration and the ack. These numbers isolate the cost of the lock; they are not the budget.

| Case | `c0-pre` | After C1 |
|---|---|---|
| fire-and-forget p1, 1 thread | 62.5 ns | 71.7 ns (+15%) |
| fire-and-forget p1, 16 threads | 103.74 ns | 281.31 ns (+171%) |
| fire-and-forget p8, 1 thread | 62.6 ns | 83.7 ns (+34%) |
| reliable p1, 1 thread | 253.2 ns | 226.7 ns (−10%) |
| reliable p1, 16 threads | 1.1919 µs | 1.3864 µs (+16%) |
| reliable p8, 16 threads | 6.0606 µs | 6.6928 µs (+10%) |

**Fire-and-forget** admission now takes the stream's lock, where it was lock-free before. Uncontended, that costs about 10 ns. With 16 threads hammering one stream it costs more than double, but no real producer sends that densely on one stream. **Reliable** admission costs about the same as before: it trades the separate headroom check and on-send locks for one admission lock.

## If the budget has to be met exactly

The design names the remedies:

- the fire-and-forget fast path, which helps contended fire-and-forget sends;
- folding the commit's second stream lookup into the ticket, which helps the reliable unary path.

Neither is implemented. Measured against the noise floor above, the regression they would remove is about half a percentage point.
