# Stream windows and congestion control (audit issue 59)

**Status:** approved 2026-12-20, with every recommendation below. All three
steps are built.

## Summary

Every stream may have 64 KiB in flight, so it moves at most 64 KiB per round
trip: 0.6 MB/s at 100 ms. A larger window alone fixes that for one stream on a
good link and breaks several streams on a narrow one. Nothing limits what a
*session* has in flight: each stream has its own congestion window and starts
with a burst of 32 packets.

The proposal, in this order:

1. Learn the round trip per session, also from short streams.
2. One congestion window per session, shared by its streams.
3. Then let a stream's window grow, from 64 KiB up to 1 MiB.

## What was measured

Release build, Linux container, two nodes with a UDP proxy between them that
delays, drops and limits the rate. Socket buffers of 8 MiB, so that they are
not the limit. One run per figure unless stated. The fixed windows stand in for
grown ones.

**One stream, no loss, no rate limit** (MB/s):

| Round trip | 64 KiB | 256 KiB | 1 MiB | 4 MiB |
|---|---|---|---|---|
| 10 ms | 5.1 | 19.5 | 61.6 | 108 |
| 50 ms | 1.2 | 4.9 | 16.1 | 28.1 |
| 100 ms | 0.6 | 2.2 | **2.6** | **2.6** |
| 100 ms, round trip known | 0.6 | 2.5 | 8.4 | 14.6 |
| 200 ms | 0.3 | 1.0 | **1.1** | **1.0** |
| 200 ms, round trip known | 0.3 | 1.3 | 4.3 | 7.5 |

The bold rows stop at a second limit. A stream starts with a 50 ms timeout. On
a longer path its first burst times out and is sent again, which cuts its
congestion window to the floor and leaves it to grow by one packet per round
trip. A session should know better by its second stream (issue 53), but a resent
packet gives no round-trip sample, and a stream of one window has no others. 20
streams of 64 KB taught it nothing; two of 2 MB did.

**8 streams on a narrow link** (MB/s of goodput, and share of packets resent):

| Link | 8 × 16 KiB | 8 × 64 KiB (today) | 8 × 256 KiB |
|---|---|---|---|
| 5 MB/s, 50 ms, 50 ms of queue | 2.3, 1% | 4.0–4.4, 6% | 1.6, 70% |
| 2 MB/s, 30 ms, 100 ms of queue | 2.0, 0% | 1.7, 15% | 0.2–0.8, 100% |
| 1 MB/s, 30 ms, 100 ms of queue | 1.0, 0% | **streams fail** | did not finish |

Two runs each. The 64 KiB column is the default of every stream today. At
1 MB/s one or two of the eight ran out of retries and were reset. What matters
is the total: it has to be near what the link holds.

**Blob transfers, 8 chunks at once**, as for a large file. Failed chunks out of
8, three runs each:

| Link | 64 KiB windows | 256 KB windows (since #1662) |
|---|---|---|
| no rate limit, 50 ms | 0 (one run, 9.5 MB/s) | 0 (one run, 35.7 MB/s) |
| 3 MB/s, 30 ms | 0, 0, 0 | 0, 0, 4 |
| 2 MB/s, 30 ms | 3, 3, 3 | 0, 4, 0 |
| 1 MB/s, 30 ms | 1, 2, 1 | 3 or more in each |

1–2 MB/s is an ordinary home upload. Directory and file fetches try a chunk
three times, which hides some of this; a single chunk fetch is not retried.
#1662 moved the edge from 2 to 3 MB/s.

**A larger window at the sender only** works, at a price. With 1% loss at 50 ms,
1 MiB against a receiver with 64 KiB gives 1.9 MB/s and 8% resent, against 2.7
and 1% when both have 1 MiB, and 1.2 when both have 64 KiB. A receiver refuses
what does not fit behind a lost packet.

## Design

### Step 1: learn the round trip

- Until a session knows its round trip, its streams time out after 300 ms, not
  50.
- An acknowledgement of a *resent* packet gives an upper bound, the time since
  its first transmission. Until a real round trip is measured, the session's
  timeout is raised to twice that. It is what short streams have to offer.

Small. Alone it saves every new stream on a path over 50 ms its resent first
burst. With step 3 it makes the difference between 2.6 and 8.4 MB/s at 100 ms.

The first draft took a sample from the handshake instead. Its answer can be
held back for seconds, and it would serve the connecting side only.

The price: a lost last packet of a session's very first exchange is sent again
after 300 ms, not 50, and a peer that never acknowledged anything is given up
on after 12 s, not 7.

Measured with step 1 against master, 1 MiB windows: 2.6 → 8.4 MB/s at 100 ms,
1.1 → 4.3 at 200 ms, on the first stream of a session too. On the narrow links
above, with loss and on loopback there is no difference beyond the noise.

### Step 2: one congestion window per session

- The congestion window moves from `ReliableStream` to the session
  (`wire/src/path.rs`). It counts bytes, not packets, as packets differ a
  hundredfold in size. A loss on any stream cuts it, once per round trip.
- It starts at 256 KiB, 32 full packets, which is what each stream started with.
- Each packet asks for room just before it is sent, so a large event no longer
  goes out as a burst of eight.
- A stream with nothing in flight may always send one packet, so no stream
  starves and none can deadlock on the others. One with less than its share of
  the window has a claim on what the larger ones get acknowledged.
- Lost packets are held to it too, and go before new ones. All of them used to
  be sent again at once. The oldest one of a stream never waits.
- It applies to every reliable sender that can wait. Publishes and RPC replies
  wait up to the limits they already have for a full window (5 s and 30 s).
  RPC requests now wait as well, up to the call's deadline; they used to fail
  on a full window. Raw batches (`send_to_peer_node`, `send_routed`) and browser
  peers do not ask, but what they send counts.
- Slow start ends when the round trip grows clearly above the session's
  minimum, not only at the first loss.
- While the round trip shows no queue, a loss is taken for a bad link: the
  window gives up an eighth, not half, and grows by a sixteenth per round trip
  if that is more than a packet. With Reno's rules alone, one window for eight
  streams fell from 9.4 to 2.2 MB/s at 1% loss and 50 ms.

Fire-and-forget traffic stays outside: it has no acknowledgements to count
with. It keeps its own window.

### Step 3: windows that grow

- A reliable stream with the default window starts at 64 KiB and doubles after
  a round trip in which the window was what held it back. The limit is 1 MiB.
  Losses need no look of their own: the congestion window is asked first, so a
  send refused for a full stream window found room in it.
- A window the caller chose stays as chosen. So does that of a fire-and-forget
  stream, which no congestion window holds back.
- The receiver makes room to match: up to 1 MiB per stream for what arrives
  behind a lost packet, from a pool of 4 MiB per session. Each stream keeps the
  window it has outside the pool. A small packet counts as 512 bytes, as in the
  retransmit window, so many small ones are bounded too.
- The receiver announces it with the tag `net.reliable.reorder_pool@1`. Towards
  a peer without it, windows stay at 64 KiB. Browser peers do not announce it.
- Blob transfers use default streams and no longer send their window with the
  request. That was added after the last release, so no peer depends on it.
  Migration keeps its fixed 512 KiB on both ends: it knows the peer supports it,
  and a snapshot gains nothing from starting smaller.

There is no new message on the wire in any step.

### Step 2, measured

Against master with step 1, 8 streams with 64 KiB windows or 8 blob chunks,
two or three runs each:

| Case | Before | With step 2 |
|---|---|---|
| 8 streams, 5 MB/s, 50 ms of queue | 4.0–4.6 MB/s, 5% resent | 4.4–4.8, 2% |
| 8 streams, 5 MB/s, 5 ms of queue | streams fail | 3.0–3.5, 4% |
| 8 streams, 2 MB/s | 1.7–1.9, 18% | 1.9–2.0, 0.4% |
| 8 streams, 1 MB/s | streams fail | 1.0, 2% |
| 8 chunks, 3 MB/s, 50 ms of queue | 0 and 2 of 8 fail, 36% | none fail, 1.5% |
| 8 chunks, 3 MB/s, 5 ms of queue | 6 and 7 of 8 fail | none fail, 6% |
| 8 chunks, 1 MB/s | 4 and 6 of 8 fail | none fail, 2.5% |
| 1 stream, 1 MiB window, 1% loss, 50 ms | 2.3–2.5 MB/s | 7.6–9.8 |
| **8 streams, 1% loss, 50 ms** | 9.3–9.5 MB/s | **5.6–6.3** |
| **8 chunks, 50 ms, no limit** | 36 MB/s | **29** |
| 8 streams, loopback, 4 MiB buffers | 736 MB/s | 706 |
| **8 streams, loopback, 208 KiB buffers** | 557 MB/s | **444** |
| 64 streams, loopback, 208 KiB buffers | 119 MB/s | 302 |

The bold rows are the price. Eight windows recover from random loss, and fill a
fast link, sooner than one.

### Step 3, measured

Against step 2, same setup, one run each unless stated:

| Case | Step 2 | With step 3 |
|---|---|---|
| 1 stream, 10 / 50 / 100 / 200 ms | 5.1 / 1.2 / 0.6 / 0.3 MB/s | 55 / 14 / 7.0 / 3.6 |
| 1 stream, 1% loss, 50 ms, 3 runs | 1.2 | 6.3–9.3 |
| 8 streams, 1% loss, 50 ms, 3 runs | 5.2–6.8 | 6.3–9.2 |
| 1 stream, 5 MB/s link | 1.2, 0.1% resent | 4.6, 7% |
| 1 stream, 20 MB/s link, 64 MiB | 2.8 | 17–18, 1–3% |
| 8 streams, 1–5 MB/s links, 2 runs each | at the link's rate | the same |
| 8 blob chunks, 1–3 MB/s, 2 runs each | none fail | none fail |
| 8 blob chunks, 3 MB/s, 5 ms of queue, 128 runs | none fail | none fail |
| 8 blob chunks, 50 ms | 29 MB/s | 51 |
| 1 blob chunk at a time, 50 ms | 4.6 MB/s | 9.7 |
| 1 stream, loopback, 3 runs | 330 MB/s | 860–880 |
| 8 streams, loopback, 3 runs | 713–727 MB/s | 876–906 |
| 8 streams, loopback, 208 KiB buffers, 3 runs | 483–491 MB/s | 495–524 |
| **32 blob chunks, loopback, 208 KiB buffers** | 467 MB/s | **364** |

The bold row is the price: many large windows at once overrun a small socket
buffer before the congestion window learns it.

## Memory

A session can make a receiver hold 64 KiB for each of 4,096 streams, 256 MiB,
as before. The pool adds 4 MiB at most. The sender keeps what is unacknowledged,
up to the session's congestion window.

## Not in this plan

- A better algorithm after a loss. The window then grows by one packet per
  round trip, which is slow on long paths: 1% loss at 50 ms limits a stream to
  2.7 MB/s whatever its window. CUBIC would fit into step 2's one place later.
- Pacing.
- Throttling by how fast the application reads. Credit still returns on
  receipt.

## Tests

The proxy used here becomes a test fixture, with a fixed seed. Each step is
accepted on these, on Linux:

| Case | Today | Wanted |
|---|---|---|
| 1 stream, 100 ms | 0.6 MB/s | at least 6 |
| 8 streams, 5 MB/s link | 4.0–4.4 MB/s, 6% resent | at least 4, under 5% |
| 8 streams, 1 MB/s link | streams fail | at least 0.8 MB/s, none fail |
| 8 blob chunks, 1–3 MB/s links | some fail | none fail |
| 64 streams, loopback, 208 KiB buffers | 302 MB/s | no worse |
| Peer without the tag, 1% loss | 1.2 MB/s | no worse |

## Order and size

Three pull requests, one per step. Step 2 is the large one: it changes who may
send and when, for every reliable stream. Step 3 must not land before it.

## Decisions needed

1. **Build step 2 at all?** Without it, step 3 would speed up single streams on
   good links and break parallel ones on narrow links. Recommended: yes.
2. **Publishes and RPC replies under congestion control?** Recommended: yes.
   Exempt, they can still overrun the link for everything else. They would get
   slower on a congested link, and fail less.
3. **1 MiB as the limit?** 4 MiB is about 1.7 times faster at 100 ms and costs
   four times the memory. Recommended: 1 MiB.
4. **Blob transfers until then.** #1662 is not in a release. If step 2 might
   miss the next one, cap what all transfers of a node have in flight at 512
   KiB: 8 at once then behave as before #1662, and up to 2 at once keep the
   full gain.
