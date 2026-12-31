# Packets that fit the path

## Status

**Built** (2026-12-29, revision 5), on `LZL0/path-sized-packets`. All three phases, on by
default, and [proven on cables](#with-nothing-configured). Still open: a real 0.51 node,
the leaf and the bindings, and `UDP_SEGMENT`.

## The gap

Net fills packets up to 8,192 bytes (`MAX_PACKET_SIZE`, `wire/src/protocol.rs`) and leaves
it to IP to cut them. On Ethernet, with 1,500 bytes in a frame, a full packet is six IP
fragments. That has two costs:

- **Loss counts six times.** One lost fragment loses the packet, and all of it is sent
  again (item 126 of
  [`PERF_AUDIT_2026_12_23_FAILURE_MODES.md`](../misc/PERF_AUDIT_2026_12_23_FAILURE_MODES.md)).
- **On Linux, large packets stop altogether.** The kernel keeps the rest of a broken
  datagram for 30 s, in at most 4 MiB. About 360 of them fill that. From then on every
  datagram over 1,500 bytes to that host is dropped until the old ones time out.
  Reliable streams give up in the meantime. Small calls go on, so the node looks well.

The vehicle testbed measured the second one, with an update of 117 MB/s through the
gateway ([numbers](../performance/VEHICLE_TESTBED_SCENARIOS.md#an-update-over-cables-that-lose-packets)):

| Packets | Frames lost | Result |
|---|---|---|
| 8 KB | 0.1 % | streams fail |
| 1.3 KB | 0.5 % | 117 MB/s, a sender waits 27 ms at most |
| 1.3 KB | 2 % | 117 MB/s, a sender waits 52 ms at most |

It needs no fault of the network. Any path that loses 12 large packets a second for 30 s
gets there, such as Wi-Fi or a busy switch.

## The design

**A session has a packet size, and nothing it sends is larger.** Announcement parts
already work like this: they are at most 1,232 bytes.

1. **How large.** 1,232 bytes until the path is known to take more. That fits every IPv6
   path. A loopback address starts at 8,192. For others the sender tries the size
   of an Ethernet frame, and later larger ones, with a padded packet that must not be
   fragmented; an answer raises the size. Across a relay the size is found from end to
   end, as a relay forwards the packet as it is.
2. **Batches** are filled up to that size and not to `MAX_PAYLOAD_SIZE`. This needs
   nothing from the receiver: it takes smaller packets today.
3. **An event that is larger than a packet** is cut into pieces with the fields the header
   has for that (`fragment_id`, `fragment_offset`, `frag_flags`). Each piece is a packet
   with its own sequence, so only the lost one is sent again. A browser peer is sent
   pieces already (`flush_stream_fragment_group`), and `rtc/fragment.rs` puts them together.
   Over UDP nothing does. A receiver that can says so with a tag.
4. **To a peer without the tag** an event goes as it does today, in one large packet.

### Limits that had to change

- A group has at most 8 pieces, because a piece was 8 KB. An event of 8,104 bytes needs
  7 pieces at 1,232.
- A session has at most 8 groups open and drops one after 2 s. A fast transfer has far
  more than 8 events on the way. The limit has to be in bytes, and tied to the stream's
  window.
- Reassembly is done only for `PeerAddr::Rtc`, to keep a lookup off the UDP path. A test
  of `frag_flags`, which is in the header already, costs less than that.

### What phase 2 does about them

Over UDP, `net_wire::pieces` puts events together, and not `rtc/fragment.rs`:

- **A reliable stream has one event open at most.** Its packets are taken in order, so
  the next piece is always the next one. It needs no table and no limit of its own,
  and nothing is dropped for age: the pieces have been acknowledged.
- **Everything else shares 1 MiB for each session**, and the oldest event goes first. A piece
  counts as 1,024 bytes at least, so tiny ones are not free.
- **A piece has 1,024 bytes at least**, except the last. So an event of 8,104 bytes has
  eight at most, whatever the sender does.
- **`fragment_id` is the low half of the first piece's sequence.** With the piece's own
  sequence that gives all of it. A counter of 16 bits comes round again in seconds on
  a fast stream, and could join two events.
- **A stream's credit has room for one event in pieces**, some 600 bytes more than a full
  packet. A stream that was closed and opened again could otherwise wait for good. A
  stream with a smaller window than that sends its events whole.

### What it costs

About six times as many packets for bulk data, so more seals and more system calls per
byte. Linux can send many of one size with one call (`UDP_SEGMENT`). The cost has not been
measured: the runs above are limited to 117 MB/s. Phase 1 measures it before anything
changes by default.

### Measured in phase 1

`examples/packet_size.rs` on an M1 Max with macOS: two nodes on loopback, one stream, the
median of three runs that took turns. The machine had other work. Processor time is that of both
nodes.

| Datagrams up to | Blob | | Events of 200 bytes | |
|---|---|---|---|---|
| 1,232 bytes | 132 MB/s | 7.7 s per GB | 137 MB/s | 8.5 s per GB |
| 1,472 bytes | 147 MB/s | 6.9 s per GB | 149 MB/s | 8.1 s per GB |
| 8,210 bytes | 272 MB/s | 3.6 s per GB | 356 MB/s | 3.1 s per GB |

- **It costs half the speed of a stream and twice the processor time**, where nothing is
  lost. It still fills a gigabit link.
- **The cost is the system calls**, one to send and one to receive each packet. Net's own
  code hardly shows in a profile. So `UDP_SEGMENT` is what helps on Linux.
- **Loopback has to keep large packets**, and a size cannot be small by default before
  phase 3 can tell loopback from a cable.

### Measured in phase 2

The same way, with events of 8,000 bytes, which are cut below 8,210:

| Datagrams up to | Events of 8,000 bytes | |
|---|---|---|
| 1,232 bytes | 214 MB/s | 10.5 s per GB |
| 1,472 bytes | 260 MB/s | 8.6 s per GB |
| 8,210 bytes | 678 MB/s | 2.9 s per GB |

And the G90 on loopback, against `master`, three runs that took turns:

| | `master` | This branch | With 1,232 bytes |
|---|---|---|---|
| Public call, typical | 40 µs | 38 µs | 38 µs |
| Protected call, typical | 115 µs | 113 µs | 113 µs |
| Cameras and an update of 117 MB/s | all whole, 117 MB/s | the same | the same |
| An update with no limit | 858–962 MB/s | 914–1,032 MB/s | 157–170 MB/s |

- **Calls cost the same**, as most fit one small datagram anyway.
- **Bulk data costs three to four times the processor time**, again for the system calls.
  A gigabit link is still filled. A faster one is not, and needs `UDP_SEGMENT` or a
  larger size that the path is known to take.

### Measured on cables

The G90 on Linux in Docker, a gigabit network for each domain, the kernel's default
settings: its cameras and an update of 117 MB/s to every node for 5 s. Three runs that
took turns, except for 1,472 bytes, which ran after them. `Failed` is a stream that gave up.

| Frames lost | 8,210 bytes | 1,472 bytes | 1,232 bytes |
|---|---|---|---|
| none | 116–117 MB/s | 89–113 MB/s | 96–107 MB/s |
| 0.5 % | **failed, 3 of 3** | 110–112 MB/s | 106–108 MB/s |
| 2 % | **failed, 3 of 3** | 108–110 MB/s | 97–104 MB/s |

- **The update survives loss**, with nothing changed on the host.
- **Without loss it is slower**, as the headers of small packets take 7 to 12 % of a
  gigabit link and the update asks for nearly all of it. Two of the runs at 1,472 bytes also
  had a sender wait for more than half a second, which is not explained.
- **Calls wait longer on a full link.** Their p99 was 4 to 7 ms at 1,232 bytes without
  loss, and about 2 ms at 8,210.

**Found on the way: a lossy stream slows down when packets are lost.** The cameras send
without repair. At 0.5 % loss, with no update, they get out this much of the 918
pictures due in 5 s, two runs each:

| | Sent | Arrived whole |
|---|---|---|
| 8,210 bytes | 101–111 | 49–54 |
| 1,472 bytes | 410–431 | 187–188 |
| 1,232 bytes | 402–426 | 155–172 |

Small packets help, but half the pictures are still never sent. The cause was
the stream's credit: bytes that were lost held their part of the window until the sender
wrote them off, 2 to 4 s later. That is fixed since: see "Cameras over cables that lose
packets" in [the measurements](../performance/VEHICLE_TESTBED_SCENARIOS.md).

### With nothing configured

The same test after phase 3, with no setting on any node:

| Frames lost | Update | Runs that passed |
|---|---|---|
| none | 112 MB/s | 3 of 3 |
| 0.5 % | 110–112 MB/s | 3 of 3 |
| 2 % | 108–110 MB/s | 3 of 3 |

Without loss no sender waited longer than 43 ms, and all pictures arrived whole. The p99
of control calls was 2.3 to 2.5 ms, against about 2 ms with 8 KB packets.

### How phase 3 finds the size

- **It starts at 1,232 bytes**, or at `max_datagram_bytes` towards a peer on loopback.
  Then it asks for 1,392, 1,452, 1,472 and the maximum, one after the other.
- **It asks with the session probe there is** (`0x0A03`), with bytes added behind the nonce.
  A receiver ignores those, so nothing changes on the wire and, from the source, a 0.51 node
  answers. The probe may not be fragmented, and a relay passes it on in the same way.
- **An answer raises the size. Silence alone proves nothing**, as the peer may be gone. A size
  is too large when three tries went unanswered and two of the small probes sent with
  them came back. One can be the first to arrive after an outage.
- **The size is confirmed** every 15 s, or a second after the last proof when packets
  time out. If that fails, it goes back to 1,232 bytes and searches again. A size that was
  too large is tried again after ten minutes.
- **It stays at 1,232 bytes** where the system cannot forbid fragmenting for one packet,
  and for peers behind a TURN relay.
- `find_datagram_size(false)` turns it off, and every packet may then be as large as
  `max_datagram_bytes`, as in 0.51.

**A resend is as large as the packet it repeats.** What was lost just before the size
fell goes out again at the old size, and IPv4 fragments it.

### What small packets broke

A reliable stream kept 32 to 128 packets for resending, whatever their size, and a call
needed a place for each of its packets at once. With 8 KB packets that refused calls over
about 1 MB for good, on `master` as well. With small ones it was about 180 KB. A stream now
keeps 1,024 packets or more, and a call with more than fit goes in parts. Batches are
not held back by credit, so they stop at the bytes that they stopped at before.

## Alternatives considered

- **Tell people to change the kernel's settings.** `TRANSFER.md` does. It needs root on
  every host, and loss still counts six times.
- **Cut a sealed packet into datagrams below Net's own packets.** Less to change, and all
  kinds of packets get it at once. But a lost piece still loses all 8 KB, and the pieces
  would have to be kept before anything proves who sent them, which is the kernel's
  problem again in our memory.
- **1,232 bytes always.** Simplest, and the wrong choice for loopback and for networks
  with 9,000-byte frames.

## Phases

1. **Batches, and the cost.** Points 1 and 2 with a size set by configuration, no
   discovery. Off by default.
   - **Proof:** no datagram of a batch of small events is over the size. Throughput and
     processor time at 1,232, 1,472 and 8,210 bytes, on loopback and on the
     testbed's cables.
   - **Built**, as `max_datagram_bytes`. A size includes a routing header, so a packet
     that is sent again through a relay still fits. Blob transfers are part of it: their
     receiver appends events of any length, so they needed no new format, and a 0.51
     node takes them. [What it costs](#measured-in-phase-1) is measured on loopback, and
     not yet on cables.
2. **Large events over UDP.** Points 3 and 4 with the new limits.
   - **Built**, for peers that announce `net.event_pieces@1`: stream sends, publications,
     nRPC, batches and control messages, directly and across a relay. The limit is still
     `max_datagram_bytes`. `tests/event_pieces.rs` sends all of them over a wire that
     loses datagrams and measures the largest. All unit tests and 16 integration suites
     also pass with 1,232 bytes as the default.
   - **Not cut:** sensing frames, of up to 4 KB. Each goes through a queue that keeps
     them in order and settles one packet at a time.
   - **Proven** on the testbed's cables ([numbers](#measured-on-cables)). Not proven with a
     real 0.51 node: the test for older peers uses a node that has announced nothing.
   - **Proof:** the testbed's update runs at 0.5 % loss with the kernel's default
     settings. A 0.51 node still takes every event. The limits hold against a peer that
     opens groups and never ends them.
3. **Finding the size**, and on by default.
   - **Built** ([how](#how-phase-3-finds-the-size)). `tests/path_size.rs` finds the size
     directly, through a relay and after it fell. On Linux it does so over real links of
     9,000 and 1,500 bytes which then shrink; that test needs the rights to make networks, so
     CI does not run it.
   - **Not tested:** the code for Windows is only compiled, by CI.
   - **Proof:** a path whose size falls while it is in use goes on working. A relay
     between two sizes works.

## Decisions to make

1. **Is it on by default in 0.52?** Built so. Loopback keeps its large packets. Bulk data on
   a network with 1,500-byte frames costs more processor time than before, which a link
   faster than a gigabit will show. `UDP_SEGMENT` on Linux is the way to win that back.
2. **What about the leaf and the bindings?** A leaf speaks through a data channel, which has
   its own packet size. Nodes made by the bindings find the size, as it is the default,
   but the bindings have no setting for it.

## Not in scope

- A limit on how fast a node sends; that is the congestion window's job.
- Correcting losses without sending again.
