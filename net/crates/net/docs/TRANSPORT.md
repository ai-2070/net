# Transport Layer

The foundational layer of the Net mesh. Encrypted UDP with zero-allocation hot paths, multi-hop forwarding, adaptive batching, fair scheduling, failure detection, and swarm discovery.

## Wire Format

Every Net packet starts with a 64-byte header aligned to a single CPU cache line. Forwarding nodes read one cache line, make a routing decision, and forward without decrypting the payload.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         MAGIC (0x4E45)        |     VER       |     FLAGS     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   PRIORITY    |    HOP_TTL    |   HOP_COUNT   |  FRAG_FLAGS   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       SUBPROTOCOL_ID          |        CHANNEL_HASH           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         NONCE (12 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       SESSION_ID (8 bytes)                    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       STREAM_ID (8 bytes)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       SEQUENCE (8 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      SUBNET_ID (4 bytes)      |     ORIGIN_HASH (4 bytes)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       FRAGMENT_ID             |        FRAGMENT_OFFSET        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       PAYLOAD_LEN             |        EVENT_COUNT            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**Constants:**
- Magic: `0x4E45` (ASCII "NE")
- Version: 1
- Max packet: 8,192 bytes
- Max datagram: 8,244 bytes (a full packet, a routing header of 18 bytes, and the 34 of a protected hop). Receive buffers have this size, so a relay can forward any packet. Before 0.52 they had 8,192, and a relay cut a full packet short.
- Max payload: 8,096 bytes (packet - header - Poly1305 tag)
- Nonce: 12 bytes (counter-based)
- Tag: 16 bytes (Poly1305)

**Packet flags:** `RELIABLE`, `NACK`, `PRIORITY`, `FIN`, `HANDSHAKE`, `HEARTBEAT`

## Encryption

**Handshake:** Noise NKpsk0 pattern via the `snow` crate. The initiator is anonymous, the responder's static key is known in advance. A pre-shared key adds symmetric authentication. Direct UDP is the default path (`MeshNode::connect`), but when two peers have no direct path, `MeshNode::connect_via(relay_addr, …)` carries the Noise messages through a relay — the relay sees authenticated Noise bytes but cannot forge them or derive the post-handshake session keys. A relayed handshake is **not** a subprotocol: it rides as an ordinary routed Net packet with the `HANDSHAKE` bit set in the header's `PacketFlags`, sharing the forwarding path with data packets. (It used to consume subprotocol `0x0601`; that ID is now unallocated. The design plan was removed in `a6beba551`, so this paragraph is the surviving description.)

**Payload encryption:** ChaCha20-Poly1305 AEAD with counter-based nonces. Each session derives separate TX/RX `SessionKeys` from the Noise handshake. The header is never encrypted -- only the payload.

```rust
pub struct SessionKeys {
    pub tx_key: [u8; 32],
    pub rx_key: [u8; 32],
    pub session_id: u64,
    pub remote_static_pub: [u8; 32],
    pub route_hop_tx_key: [u8; 32],
    pub route_hop_rx_key: [u8; 32],
}
```

`session_id` is the first eight bytes of the Noise handshake hash -- a session *name*, not a binding. The **full** 32-byte handshake hash is the session binding: `NoiseHandshake::into_session_keys_with_binding` returns it beside the keys before the handshake state is consumed (the older `into_session_keys` is a compatible wrapper that drops it), `NetSession::with_binding(keys, hash)` stores it, and `NetSession::handshake_binding()` / `MeshNode::peer_session_binding(node_id)` read it back. Hand-built sessions (`NetSession::new`) carry no binding and read as `None` -- anything requiring an established-session binding must fail closed on them. A re-handshake always produces a different binding, so state signed for one establishment cannot ride the next.

The four keys are expanded from the Noise `Split()` outputs -- the secret the handshake's DH results feed through the chaining key -- one output per direction, each under its own direction-named label (`net-packet-i2r-v2`, `net-route-hop-r2i-v2`, ...), with the handshake hash appended to the KDF info purely as channel binding. The handshake hash is never key material on its own: a PSK holder with the negotiated prologue, the responder's static public key and msg1/msg2 can recompute it, so keys derived from it alone would be readable by every PSK holder and would lose forward secrecy. The prologue tag `net-handshake-v2` versions this derivation on every handshake path: the mesh's direct and routed handshakes use `net-handshake-v2 ‖ routing_id(src_node_id) ‖ routing_id(dest_node_id)` (`handshake_prologue`, each id a u64 LE), where `routing_id(x) = (x as u32) as u64` -- the low 32 bits, zero-extended, because the routing header carries only 32-bit ids; the full node id travels inside the AEAD-protected msg1 payload -- and the default constructors (`NoiseHandshake::initiator` / `responder`, used by the point-to-point `NetAdapter`) use the 16-byte tag alone. A peer on the earlier hash-only derivation (`net-handshake-v1`, or no prologue) therefore fails the handshake at msg1 rather than establishing a session it cannot decrypt.

`PacketCipher` wraps the AEAD primitive with a monotonic counter for nonce generation, eliminating nonce-reuse risk without randomness.

## Packet Pools

Zero-allocation on the hot path. `PacketPool` pre-allocates reusable `BytesMut` buffers. `ThreadLocalPool` eliminates contention entirely -- each thread has its own pool.

```rust
PacketPool::new(capacity: usize)        // Shared pool (Arc<ArrayQueue>)
ThreadLocalPool::new(capacity: usize)   // Per-thread, zero contention
```

`PacketBuilder` constructs packets from pre-allocated buffers, batching multiple `EventFrame`s into a single packet. Events are length-prefixed (4-byte LE length + payload).

**Benchmark:** Thread-local pools achieve **23x contention advantage** over shared pools at 32 threads.

## Sessions

`NetSession` holds post-handshake state: the RX cipher, the thread-local TX packet pool, per-stream sequence numbers, route-hop keys, and activity timestamps. The optional `handshake_binding` is the full Noise handshake hash of the establishment that created the session -- `None` on hand-built sessions (see the binding paragraph under **Encryption**).

```rust
pub struct NetSession {
    session_id: u64,
    handshake_binding: Option<[u8; 32]>,
    rx_cipher: PacketCipher,
    streams: DashMap<u64, StreamState>,
    thread_local_pool: SharedLocalPool,
    route_hop_tx_key: [u8; 32],
    route_hop_rx_key: [u8; 32],
    // ...
}
```

`SessionManager` holds the current session and validates session health and handles timeouts. Sessions are long-lived -- new sessions only form on handshake, and every new handshake is a new `session_id` *and* a new binding.

## Stream Routing & Fair Scheduling

`FairScheduler` provides round-robin fairness across streams. Each stream gets a configurable quantum of packets per round, multiplied by an opt-in per-stream `fairness_weight` (default 1). Priority streams can bypass the fairness queue.

```rust
pub struct RouterConfig {
    pub max_queue_depth: usize,   // Per-stream queue limit
    pub fair_quantum: usize,      // Base packets per stream per round
}
```

Stream IDs are opaque `u64` values. `stream_id_from_key(&str)` is the canonical helper for deterministic derivation from a name; callers are free to use anything.

## Streams (caller contract)

A stream is one logical channel within an encrypted session to a single peer. Multiple streams share the session's cipher and socket; they have independent sequence numbers, reliability state, and fair-scheduler weight.

**Opening and closing.**

```rust
let stream = mesh.open_stream(peer_node_id, stream_id, StreamConfig::new()
    .with_reliability(Reliability::Reliable)
    .with_fairness_weight(1)
    .with_close_behavior(CloseBehavior::DropAndClose))?;

mesh.send_on_stream(&stream, &events).await?;

mesh.close_stream(&stream)?;
```

- `open_stream` is **idempotent** for a given `(peer_node_id, stream_id)`. Re-opening returns a handle backed by the same underlying state; a config argument that differs from the first open is logged and ignored (first-open wins).
- `close_stream` takes the **handle**, drops the `StreamState` and stops inbound delivery for the stream. `CloseBehavior::DrainThenClose` is honored to the extent the scheduler has already flushed; there is no wire "drain" signal in v1. `close_stream_id(peer_node_id, stream_id)` is the unfenced form for callers that hold no handle (an inbound `StreamReset`, a receive-side teardown, the id-addressed language bindings).

**Handle identity.** A `Stream` handle names four things: the peer, the **session incarnation** the stream was opened on, the stream id, and the stream's epoch within that session. All three of `send_on_stream`, `close_stream` and the credit admission refuse with `StreamError::SessionSuperseded` once the peer's session is not the incarnation the handle was minted against — a handle is inert for good at that point, and the stream id it names may be live on the successor session with a different config. The epoch alone cannot express this: it is allocated by a counter that restarts at 1 for every session, so a successor's first stream carries exactly the epoch the predecessor's first stream carried. The case that makes it reachable is the RTC responder displacing a *busy* incumbent the peer itself superseded.

**Lifecycle.**

- `StreamState` carries a `last_activity_ns` timestamp refreshed on every send and receive.
- The `MeshNode` heartbeat loop periodically evicts streams idle longer than `MeshNodeConfig::stream_idle_timeout` (default 5 min) and enforces the `max_streams` cap (default 4096) via LRU eviction, both logged (`reason=idle_timeout` or `reason=cap_exceeded`). The receive path enforces the same cap as packets create streams, so a peer that names a new stream id in every packet stays within 1/16 of it.

**Ordering contract.**

- `Reliability::Reliable` — FIFO delivery within the stream. Gaps trigger NACK-driven retransmission; the receive side reorders into sequence.
- `Reliability::FireAndForget` — best-effort. Sequence numbers are monotonic on the wire so callers who care can detect loss / reorder themselves, but the transport performs no recovery.
- **No ordering across streams.** A later-sent packet on stream A may arrive before an earlier-sent packet on stream B. Fair scheduling prevents starvation; cross-stream timing is unsynchronized.
- **Where the ordering ends.** The guarantee is on *delivery*, and it survives as far as dispatch: the unary nRPC server drains its inbound receiver from a single task and `RpcServerFold::apply_frame` disposes of each delivered frame — deadline refusal, duplicate refusal, in-flight registration, handler dispatch — before it looks at the next one, so one source's requests are admitted in the order the stream delivered them. It stops there. Each call is then its own `tokio::spawn`, so which handler *body* starts first, and how bodies interleave, is the runtime's and is not a contract: work that must be observed in request order belongs in something with one owner (a channel the handler sends to, an actor, a lock), not in the order handlers happen to be polled (`adapter/net/cortex/rpc.rs`, `RpcServerFold`; `RpcHandler::call`'s ordering note).

**Stream IDs are opaque.** No range has reserved meaning at the transport layer. Subprotocol dispatch uses the `subprotocol_id` field in the header; do not conflate.

**Not multicast.** A stream is one flow to one peer. Sending the same payload to multiple peers is an application / daemon / channel-layer concern, not transport.

**Payload size, and it is refused rather than dropped.** One event must fit one packet. The bound is `MAX_EVENT_SIZE` (8 104 B = `MAX_PAYLOAD_SIZE` 8 108 − the event frame's 4-byte length prefix), re-exported from `net::adapter::net` so a caller can check before sending. A batch is split across packets by the batching layer, and **one event is split only by a fragmenting producer toward a peer that reassembles** (see below); for every other peer `send_on_stream` refuses any event above `MAX_EVENT_SIZE` with `StreamError::EventTooLarge { size, limit }` — before the peer is resolved, before a sequence is consumed, and whole, so the fitting prefix of a mixed batch never reaches the wire either. Retrying cannot help; split at the application layer or open a second stream.

*Why a refusal and not fragmentation toward a peer that does not reassemble.* `NetHeader` carries `fragment_id` / `fragment_offset` / `frag_flags` and two receivers interpret them for events above one packet: the browser leaf (`net-mesh-leaf`'s `frame` module, which fragments **and** reassembles) and the native RTC ingress (`adapter/net/rtc/fragment.rs`, which reassembles what a leaf sent). Over UDP a node puts together only events that would have fitted one packet (see "Events larger than such a packet"), and nodes before 0.52 none at all. Fragmenting in a transport-agnostic send would therefore hand such a peer's application N partial events as if each were a message: a silent corruption in place of a silent drop. The refusal is uniform and discoverable instead.

*Who fragments, and to whom.* The gate is two-factor (`MeshNode::peer_reassembles_fragments`): the peer must advertise `net.stream.fragment_reassembly@1` **and** the resolved address must be `PeerAddr::Rtc`, because the native receive arm is RTC-only by design. So the leaf fragments always — up to 8 pieces, 64 832 B, and above that it refuses with a typed `LeafError::Wire` naming streams — and the native sender fragments for an RTC peer that advertises the tag (a leaf, or a `webrtc`-built native node). The same peer reached over UDP does **not** reassemble, whatever it advertises, so it is refused at `MAX_EVENT_SIZE`; a peer that does reassemble is refused above `MAX_FRAGMENTED_EVENT_SIZE` (64 832 B). Neither direction truncates, and neither answers `Ok` for bytes it will not deliver.

**Packets that fit the path.** A full packet is six IP fragments on Ethernet, and one lost fragment loses all of it. So a node finds out for each session how large a datagram its path takes whole. It starts at 1,232 bytes, which every path takes, or at the maximum towards a peer on loopback. It then asks with session probes (`0x0A03`) of 1,392, 1,452 and 1,472 bytes and of the maximum, which must not be fragmented; an answer raises the size. A size is too large when three tries went unanswered and two of the small probes sent with them came back, so an outage does not count. The size is confirmed every 15 s, and sooner when packets time out, and falls back to 1,232 bytes if that fails. Relays pass such a probe on unfragmented, so the size holds from end to end. `MeshNode::datagram_size_towards` tells what was found. `MeshNodeConfig::max_datagram_bytes` is the maximum, from 1,232 bytes to the default of about 8 KB. `with_find_datagram_size(false)` turns the search off, and every datagram may then have the maximum. Where the system cannot forbid fragmenting, and behind a TURN relay, the size stays at the smallest.

**Events larger than such a packet.** Batches are filled no further. An event that is larger is cut into pieces (`net_wire::pieces`), each a packet with its own sequence, seal and tag, so only the lost one is sent again. All pieces but the last are of one size, at least 1,024 bytes. `fragment_id` is the low half of the first piece's sequence, `fragment_offset` its place in the event, and `frag_flags` says that it is a piece and whether it is the last. The receiver goes on with the event when all of it is there, so streams, publications, nRPC and announcements see no difference. A reliable stream has at most one event incomplete, as its packets are taken in order. For everything else a session keeps up to 1 MiB of pieces and drops the oldest. This goes to a peer that announces `net.event_pieces@1`; any other gets the event whole in one larger datagram, as before. Sensing frames are not cut, and may have up to 4 KB. The size limit of an event stays what it is.

**Acknowledgements share a datagram.** A `StreamWindow` is the only positive acknowledgement, so a call used to take four datagrams: the request, the response, and one acknowledgement for each. The acknowledgement of a small message now waits up to 2 ms for the next packet to the same peer and goes in front of it, in the same UDP datagram. Both are ordinary packets with their own header, seal and tag, and the first one's `payload_len` says where the second begins. Only a `StreamWindow` may come first, and only one packet may follow it. Nothing waits once a full packet's worth of bytes, a quarter of the stream's window, or eight packets are unacknowledged on a stream, or when a packet is missing, so bulk data is acknowledged as it comes. The shared datagram stays within 1,200 bytes. This goes only over UDP, and to a peer that announces `net.reliable.shared_datagram@1`; an older one would drop the datagram as malformed. To a peer behind a relay both packets go behind one routing header, if it announces `net.reliable.routed_shared_datagram@1`, as nodes after 0.52.0 do. The relay passes the datagram on as it is, and has two to carry for a call instead of four. `MeshNodeConfig::with_shared_datagrams(false)` turns it off.

**What nobody waits for is not repaired.** A reliable stream sends a packet again until it arrives, and everything behind it waits. Calls of a service share a stream, so after an outage the server used to get every request that had timed out meanwhile, then its CANCEL, and only then the calls that somebody still waited for; on a slow computer those timed out as well. Now a call that ends without an answer withdraws its request (`NetSession::withdraw`). It is not sent again, and once it is late enough to have been lost, a `StreamSkip` (`0x0B05`) tells the receiver to go on without it. One names the sequence below which nothing more will come, however many requests that is. It is repeated until the cumulative acknowledgement has passed it, and answers a NACK for what was withdrawn. The receiver delivers what it held behind the gaps, and no reader is told of a failure, unlike for a reset. A withdrawn request may have arrived all the same, so its CANCEL follows when the server has got or skipped it, 28 to a packet. This goes to a peer that announces `net.reliable.stream_skip@1`. It makes no difference how the call ended: by its deadline, cancelled, or dropped by the caller. Requests of more than one packet and streaming calls are repaired as before.

**Back-pressure.** `send_on_stream` returns `StreamError::Backpressure` when the stream's remaining send credit is below the payload size it wants to push. Credit is measured in **bytes**, seeded at open time from `StreamConfig::window_bytes` (default 64 KB, which a reliable stream doubles up to 1 MiB while it is the limit; `0` disables backpressure entirely), decremented on each socket send, and replenished by receiver-driven `StreamWindow` grants (subprotocol `0x0B00`). The signal catches both concurrent callers racing on the same window AND a serial sender outrunning a slow receiver across the network — the latter no longer surfaces as `StreamError::Transport(String)` when the kernel buffer fills.

**What a lossy stream loses gives its credit back.** Nothing sends a fire-and-forget packet again, so its bytes are never reported as consumed. A grant for such a stream also names the highest sequence the receiver has seen. The sender knows how much it had sent up to there (to within a 32nd of the window), and what the receiver did not count of that is lost and written off at once. If a packet was only overtaken, its arrival takes that back. What was lost last is overtaken by nothing. It is written off after four round trips, but at least 20 ms, and the wait doubles up to 2 s while the peer stays silent. A receiver older than 0.51 names no sequence and is always waited for 2 s.

*A queue on the path changes that.* A lossy stream has no congestion window, so if loss cost it nothing, it would keep the queue of an overloaded path full for everyone else. While its round trips are longer than the shortest by 10 ms or a quarter, whichever is more, what it loses stays charged: until the queue has been gone for a second, or for 2 to 4 s if it stays. Its window narrows, down to nothing if it loses that much. One slow moment is no queue: something that was sent after the slowness showed has to be slow as well.

*Backpressure is a signal, not a policy.* The transport never retries, sleeps, or buffers on its own. Daemons pick one of three patterns per stream:

```rust
// 1. Drop on pressure — best for telemetry / sampled streams.
match mesh.send_on_stream(&stream, &[event]).await {
    Ok(()) => {}
    Err(StreamError::Backpressure) => metrics.inc("dropped_under_pressure"),
    Err(StreamError::Transport(e)) => tracing::warn!(error = %e, "send failed"),
    Err(StreamError::NotConnected) => {/* peer gone */}
    Err(StreamError::SessionSuperseded) => {/* re-open against the current session */}
    Err(StreamError::EventTooLarge { size, limit }) => {
        // Nothing was sent, and retrying is futile — split it.
        tracing::error!(size, limit, "event exceeds what one packet carries");
    }
    Err(e) => tracing::warn!(error = %e, "send failed"), // non_exhaustive
}

// 2. Retry with backoff — best for important events.
mesh.send_with_retry(&stream, &[event], 8).await?;
// or: mesh.send_blocking(&stream, &[event]).await?;

// 3. App-level buffer — daemon-local VecDeque drained by a background
// task. Transport stays out of the policy; the app decides its own cap.
```

`send_with_retry(stream, events, max_retries)` and `send_blocking(stream, events)` retry `Backpressure` only: as soon as a grant or ack from the receiver moves the stream's window, and otherwise on a 5 ms → 200 ms exponential backoff that also bounds the total wait; `Transport` errors are returned immediately. `StreamStats` surfaces `backpressure_events`, `tx_credit_remaining`, `tx_window`, `credit_grants_received`, and `credit_grants_sent` for observability — a daemon author watching `tx_credit_remaining` approach zero with `backpressure_events` climbing can distinguish "local concurrent-caller pile-up" from "receiver grants exhausted."

**Fairness weight.** `StreamConfig::fairness_weight` is a quantum multiplier on the `FairScheduler`. It takes effect when a packet for this stream transits this node as a forwarder. Local outbound traffic currently bypasses the scheduler; the weight is still persisted so that a future refactor routing local outbound through the scheduler makes it load-bearing end-to-end without API churn.

**Statistics.** `mesh.stream_stats(peer, stream_id) -> Option<StreamStats>` and `mesh.all_stream_stats(peer) -> Vec<(u64, StreamStats)>` snapshot per-stream counters (tx/rx seq, inbound queue depth, last-activity timestamp, active flag).

## Multi-Hop Forwarding

`NetProxy` forwards packets without decrypting payloads. Reads the 64-byte header, decrements TTL, increments hop count, and forwards.

```rust
pub struct RoutingHeader {  // 16 bytes
    pub dest_id: u64,
    pub src_id: u64,
    // TTL, hop_count, flags packed in remaining bytes
}
```

`MultiHopPacketBuilder` constructs routed packets with layered routing headers. Per-hop latency tracking is optional.

**Benchmark:** 30.4 ns per hop (64B payload), 291 ns for a 5-hop chain.

## Routing

`send_routed(dest_id, batch)` consults `RoutingTable::lookup(dest_id)` to get the next-hop `SocketAddr`. The routing table is the **single source of truth** for "how do I reach X?" — `ProximityGraph` is an input (pingwaves feed into it), never a second truth about routing.

**Pingwave-driven install.** When node X receives a pingwave originated by Y via direct peer Z, X calls `RoutingTable::add_route_with_metric(Y, next_hop=Z, metric=hop_count+2)`. The metric policy keeps the better (lower) entry, so direct routes (metric 1) always beat pingwave-installed routes. Routes age out via `RoutingTable::sweep_stale` on the heartbeat-loop tick; graph edges age out in lockstep via `ProximityGraph::sweep_stale_edges`.

**Three cheap loop-avoidance rules** (applied in `mesh.rs` on pingwave receipt):

1. **Origin self-check** — a pingwave with `origin_id == self_id` is dropped and installs no route. Defends against a peer echoing our own origin back at us, or a stale buffered pingwave replayed by a partitioned-then-healed peer.
2. **`MAX_HOPS` cap** — a pingwave with `hop_count >= 16` is dropped on receipt. TTL bounds forwarding at the emitter; `MAX_HOPS` is the receive-time counterpart that keeps an inflated-hop-count advertisement out of the routing table.
3. **Split horizon on re-broadcast** — before forwarding a pingwave to peer P, check `RoutingTable::lookup(origin)`. If the installed next-hop for `origin` is P's address, skip P. Prevents P from learning "we can reach origin in N+1 hops" and installing a backward loop.

**Metric.** Primary: `hop_count + 2`. Secondary tie-break: EWMA latency per `(origin, next_hop)` edge, fed by `now_us − pw.origin_timestamp_us` with `α = 1/8`. Clock-skew-sensitive, so advisory only; unreliable estimates degrade to "arbitrary equal-hop choice", which is acceptable.

**Forwarding.** The receive task does not send forwarded pingwaves itself. It checks each one as above and queues an accepted one; a forwarder task wakes when the queue goes non-empty, gathers for 50 ms, and sends everything gathered to each peer the rules allow. A peer that announces `net.pingwave.batch@1` gets up to 16 pingwaves per datagram: magic `0x5750`, a version byte (`1`), a count byte, then the 72-byte pingwaves. Every other peer gets one pingwave per datagram, as before, and a node from before batches drops a batch as an unrecognised prefix. Sends are `try_send`, and the queue holds at most 4,096 pingwaves; past either limit a pingwave is dropped, because the origin's next one carries the same information. On a hub with P peers this replaces P sends per accepted pingwave on the receive task with about one datagram per peer per 50 ms. The wait adds up to 50 ms per hop to the latency the metric's tie-break averages, the same for every path of a given hop count.

**Event-triggered pingwaves (RT-4).** Pingwaves are not heartbeat-locked: a node also floods on session open (connect *and* accept), on failure-detector recovery, and after each change-driven capability announce, so a topology change propagates at flood speed instead of waiting up to `heartbeat_interval` per hop. Each event emits **two** flood rounds (fresh seq each, 50 ms apart, peers re-snapshotted) — round 1 of a responder-side session-open emission can reach the initiator before its post-handshake bookkeeping lands and be dropped by the unregistered-source gate; the re-flood closes that race. `event_pingwave_min_gap` (default 250 ms) floors per-node emission with a trailing-edge catch-up (an in-window event re-emits at window end, never silently drops); `Duration::MAX` disables event emission entirely. The heartbeat-tick pingwave remains as the anti-entropy floor.

**Route withdrawal (RT-5, `SUBPROTOCOL_ROUTE_WITHDRAW = 0x0C01`).** When the failure detector marks a peer `Failed`, the node floods a 16-byte `RouteWithdrawal { dest, seq }` to its peers over the encrypted subprotocol path (session-authenticated — the withdrawing hop is always the resolved sender, never a wire field). A receiver drops what the sender actually OWNS toward `dest` via `remove_route_if_from_hop` — its own identity binding (address-independent, so a rebind race that left the binding on the old address is still withdrawable) or an ordinary candidate at an address the forward and reverse indexes both confirm it owns directly, never another peer's binding at a reused or shared relay tuple — drops the `(sender → dest)` proximity edge, promotes an alternate (an actually-direct session, else `path_to` through a different first hop), and otherwise cascades its own withdrawal with split horizon. Ordering is strictly-newer per `(sender, dest)` (LRU-bounded gate); a 1 s per-dest damper bounds re-emission (each hop re-authors, so no seen-cache). `enable_route_withdraw` (default `true`) gates both emit and receive; with it off, routes age out via the sweep as before. Withdrawal makes route *death* event-driven, matching RT-4's event-driven route *birth*.

**What counts as alive.** Any authenticated packet of a session, and a heartbeat every `heartbeat_interval` when there is nothing else to send. A heartbeat speaks for the session, not for the hop: behind a relay it goes with a routing header, like all else on that session, and the relay passes it on unread. Before 0.52 it went bare, the relay dropped it, and two nodes that had nothing to say to each other through a relay took each other for failed after three session timeouts. Both ends must be 0.52: an older one ignores a heartbeat with a routing header, and sends none.

**Failure invalidation.** When the failure detector marks a peer failed, `ReroutePolicy::on_failure` walks the affected destinations — identity-qualified: a *protected* candidate is affected iff it is bound to the failed peer (even at a drifted address), an *ordinary* candidate by address match — and **removes** exactly those candidates, atomically per destination. That is all failure handling does. It does not select or synthesize a replacement: a surviving candidate simply wins the next `lookup` at its own provenance, and a destination left with no candidate becomes unreachable — the truthful answer — until discovery (a pingwave, an authenticated capability announcement, a handshake) produces fresh evidence. The RT-5 withdrawal flood and RT-4 event pingwaves make that re-learning event-driven rather than age-out-bound.

**Recovery.** When the failed peer recovers, exactly one route is written: the route to the recovered peer **itself**, read from its live session — protected when the session is a direct adjacency, ordinary when the peer is reached through a relay. This hook exists because recovery is not always a reconnection: a false-positive suspicion recovers on the *same* session, so no handshake reruns to reinstall what the failure removed. Downstream routes are **not** restored — a peer answering heartbeats again proves the peer is alive, not that anything beyond it is still reachable, still advertised, or still at the metric it once had. Those return through discovery, like any other route birth.

Both writes are **compare-and-set** (`RoutingTable::observe` → `remove_failed_candidates_if_unchanged` / `install_metered_if_unchanged`, or `install_metered_if_absent` when the failure removed the destination outright): the callbacks run asynchronously, so an unconditional write could act on a peer state that changed mid-callback. A peer-incarnation probe abandons any decision whose subject session has since been replaced, and detector verdict ordering rejects a callback that a later verdict for the same session has superseded — an epoch check alone cannot, because a failure and the recovery that supersedes it name the same session.

### Routing philosophy

Net's routing plane is deliberately minimal: pingwaves drive installation, the `RoutingTable` holds **one best route per destination per provenance**, and `ProximityGraph` is a helper that can *recompute* paths when needed — never a second source of truth for the fast path. This is a design choice, not an unfinished optimization.

The provenance split is a security boundary, not a ranking cache. Each destination carries at most one *ordinary* candidate (pingwaves — unauthenticated datagrams — routed end-to-end installs, manual installs) and at most one *protected* candidate (identity-bound; the next-hop identity came from an authenticated adjacent session). `lookup` takes the lowest-metric live candidate, ties going to the protected one; `lookup_authenticated`, which protected forwarding uses, reads the protected slot **only**. Keeping them separate is what stops a spoofable pingwave from replacing an authenticated route by claiming a better metric, from keeping one fresh forever, or from occupying a destination so a legitimate authenticated route can never restore protected reachability.

**What this gives us.** Fast multi-hop routing with no separate control plane. Routing state that fits in a single `DashMap` entry per destination. Recomputation from pingwaves that completes in microseconds at our target scales. A fast path (`send_routed`) that only ever consults one data structure — no ranking, no cache-miss fallback, no stale-vs-fresh reconciliation.

**Why one route per destination, deliberately.** The tempting alternative is a ranked alternates list, or a full TCP-Cubic-style persistent path cache, or an IGP-style link-state database where every node holds the whole topology. We chose not to go there. The reasoning:

- In the **common case** (99% of the time), recomputing a path from fresh pingwaves + the local graph is so cheap that cached alternates save nanoseconds of decision time at the cost of real state. Not worth it.
- In the **catastrophic case** (the 1% that actually matter — a vehicle losing its primary compute, a site losing half its links in a storm, an RF environment going hostile), an entire class of previously-good routes can become wrong at once. A deep cache of alternates is now a liability: it surfaces **stale confidence** into the fast path, hides the fact that there is currently no safe route, and delays convergence while the cache ages out entry by entry.

Our bias: **"I don't know how to route this right now" is a better answer than "here's a route that was fine 5 seconds ago."** Recompute converges in a heartbeat interval; stale confidence can hide for as long as the TTL allows.

The failure mode this defends against is not "routing loops" or "black holes" specifically — those are bounded by TTL, `MAX_HOPS`, and split horizon regardless of table depth. The failure mode is **stale confidence**: the system holding a plausible-looking wrong answer for longer than convergence would have taken to produce a correct one.

**Graph as helper, not second truth.** `ProximityGraph` is an input to `RoutingTable` (pingwaves update both). It is never consulted on the fast path, and failure handling does not consult it either — a pre-failure graph snapshot is not evidence that a path is currently live, which is exactly the stale confidence this design refuses to surface. There are not two sources of truth about routing — only one, with a derivation path that feeds it.

**What we are not building.** Persistent multi-route caches (TCP-Cubic-style), link-state databases (OSPF-style — every node holding the whole graph), path-vector attribute lists (BGP-style), or ECMP ranking tables. All of these trade recomputation cost for cached state. At Net's scale the trade doesn't pencil out, and the cache's behavior under fast-changing topology is exactly where these systems tend to ship bugs. A simple, recomputable routing plane is cheaper to reason about and safer under the failures we actually care about.

**Behavior under failure, summarized.**

- Next-hop peer dies → its candidates are removed; a surviving candidate takes over immediately, otherwise the destination is unreachable until discovery re-advertises it. Fast-path callers get `Err` until convergence; `send_with_retry` / `send_blocking` absorb the gap.
- Half the mesh disappears → most cached routes are invalid anyway; pingwaves from the surviving subset rebuild a fresh picture within a few heartbeat intervals; the interim state is "no route," which is honest.
- Origin goes quiet → route for that origin ages out via `sweep_stale`; graph edges age out via `sweep_stale_edges` in lockstep. No separate invalidation message needed.

Predictable in the common case, safer in the catastrophic one.

## Reliability

Two modes implementing the `ReliabilityMode` trait:

| Mode | Overhead | Use case |
|------|----------|----------|
| `FireAndForget` | Zero | Sensor streams, telemetry |
| `ReliableStream` | Per-stream tracking | Commands, state updates |

`ReliableStream` uses selective NACKs: the receiver identifies missing sequence numbers and sends a `NackPayload` listing gaps. The sender retransmits only the missing packets. Timeout-driven retransmission handles lost NACKs.

The last packet of a burst has nothing behind it by which the receiver could notice its loss. If its acknowledgement is about a round trip and 4 ms late, the sender sends it once more, without taking it for lost (`tail_probe_packets_sent` in `ControlPlaneStats`). So a lost nRPC request or response on a local network costs about 10 ms. The timeout, which is at least 25 ms longer than the round trip and is checked every 25 ms, is for what the probe does not repair.

**When a sender gives up.** After its last resend times out, a sender stops, normally because the link is down. It then repeats a `StreamReset` naming the next sequence it will use until the receiver acknowledges it, so the receiver learns of the loss within about half a second of the link returning. An application stream stays failed for that session. The streams that carry nRPC requests and replies resume at the named sequence, because every call of a service shares one. The calls that were open on such a stream end with `RpcError::Transport`: part of them was lost, and they may have run. A caller also ends its calls to a peer that has been silent for three heartbeats.

## Adaptive Batching

`AdaptiveBatcher` dynamically sizes packet batches based on observed latency and queue depth.

- Target latency: 100 us (default)
- Batch range: 1 KB - 8 KB
- Burst detection: queue depth > 100 triggers larger batches
- EMA smoothing of batch latency for stable adaptation

**Benchmark:** +15-30% throughput for bursty workloads.

## Failure Detection

`FailureDetector` tracks node health via heartbeats.

```rust
pub enum NodeStatus {
    Healthy,
    Suspected,    // Missed heartbeats but not yet declared failed
    Failed,
    Unknown,
}
```

`RecoveryManager` handles route failover when nodes fail. `CircuitBreaker` prevents cascading failures by temporarily blocking traffic to failing nodes.

**Benchmark:** 32.4 ns per heartbeat processing, 362 ns for a full recovery cycle.

## Reconnection

A node is *reconnected* at a peer when the peer's capability view holds its current set and the peer's call to it executes. The aim is the physical floor: one one-way delay for the view, one round trip for a call (`docs/internal/plans/RECONNECTION_LATENCY_PLAN.md`; the measurements are `tests/reconnect_latency.rs`).

**A recovery restores the recovered peer's own state.** A `Failed` verdict evicts the peer's capability union and pin. When the same session recovers, the union goes back from the entries still held (they are the peer's own signed, unexpired claims), and each side resends its whole announcement to the other, which re-pins it. As with the route restored to the recovered peer itself, nothing downstream is restored.

**Keep-attached redial.** A Noise NK handshake can only be started by the side that holds the other's static key, so both halves exist:

- `MeshNodeConfig::peer_store` records every peer this node dials (node id, Noise key, the address dialed), keeps it attached, and redials all of them when a node starts on the same store. Register handlers before `start`: the session push carries what is registered at that moment.
- `MeshNode::keep_attached` / `keep_attached_via` keep a peer attached. A supervisor redials it when its session is missing; probes it (`0x0A03`) and redials when it leaves an owed answer out for half a second (a resend or a probe went unanswered; a node with sensing probes an attached peer that has said nothing for a second), is silent for three heartbeats, is suspected by the failure detector, or a newer capability era from it arrives (its process was replaced); and redials it at a new address when its authenticated traffic arrives from one (a NAT rebind — the handshake completes only with the peer's own key, so a forged source cannot move the session).

**Restart proof.** A routed msg1 may carry the initiator's entity, its persisted monotonic boot incarnation, and the entity's signature over (domain, responder static key, node id, incarnation) (`FLAG_RESTART`). A responder holding a session from an older incarnation of that entity replaces it at once instead of probing it; a repeated or older incarnation falls back to the probe round. On an open mesh, where nobody gets in without it, it is also dated (`FLAG_DATED`: Unix seconds, signed with the rest), and a responder refuses one more than five minutes from its own clock. The incarnation is `MeshNodeConfig::sensing_incarnation` when set, else a counter kept beside the peer store.

**Born-authenticated sessions.** A routed msg2 carries the responder's entity signed over the initiator's ephemeral key (`FLAG_IDENTITY`); the initiator pins it before `connect_via` returns, and the responder pins the initiator from its restart proof. A single-hop routed handshake (the relay is the destination) pushes announcements both ways, the responder's on the initiator's first authenticated packet. Older peers ignore both trailers.

**Handshake resends.** An unanswered routed msg1 is sent again, byte for byte, after 50 ms and then on a doubling wait of at most 1 s, within one `handshake_timeout`. A responder that already answered it says the same msg2 again, to the address the first one went to, so one lost datagram costs a short wait instead of the whole attempt. A copy installs nothing and never reaches the rotation gate. The responder goes on for as long as the initiator asks, whatever the retry settings of the two are. It stops when the peer has used the session, when the session is gone, or when no copy has come for the longer of its own dial budget (`handshake_retries` times `handshake_timeout`, and the pauses between) and its `session_timeout`. One msg2 is sent at most every 25 ms, and at most 1,024 are held; a new one then replaces the oldest. The direct handshake (`connect` / `accept`) resends the same way. `accept` returns once it has sent its msg2, so before `start` a short-lived task repeats that msg2 whenever no other `accept` or `connect` reads the socket. It sets every other datagram aside, in order, for the receive loop. It ends when no msg2 may be asked for any more, or when it has set aside as much as the socket's receive buffer holds. An `accept` or `connect` that reads the socket itself does the same with what it cannot use, so packets of peers connected earlier are not lost. A handshake it has no use for stays for one second for another `accept`. Past the same limit it drops what it reads, and what strangers sent goes before anything from a connected peer.

**Announce burst.** `MeshNodeConfig::announce_burst` (default 4) lets in-window announces go out at once while a token remains, one token per `min_announce_interval`: the window limits sustained churn, not a burst of registrations.

## Swarm Discovery

`Pingwave` is a lightweight neighbor discovery protocol. 24-byte packets flood the mesh with TTL-bounded propagation.

```rust
pub struct Pingwave {
    pub origin_id: u64,
    pub seq: u64,
    pub ttl: u8,
    pub hop_count: u8,
}
```

`CapabilityAd` announces what a node can do (GPU, tools, memory, model slots, tags). `LocalGraph` maintains a k-hop radius view of the mesh topology.

**Capability announcements on the wire.** Since the transition release a node announces its capability set as **signed entry parts** (`0x0C05`), repaired by `Want`/`NotHeld` on `0x0C06`; `BEHAVIOR.md` describes the entries and `SUBPROTOCOLS.md` the format. What matters to the transport:

- **A part is one datagram of at most 1,232 bytes** (the IPv6 minimum MTU less the IP and UDP headers): at most 1,144 bytes of event after the 68-byte header, the AEAD tag and the event length. Parts therefore never rely on IP fragmentation, unlike the 8 KB packets of the whole-set announcement (`0x0C00`), which still goes out beside the parts while the set fits one packet and is removed by the next breaking release.
- **Every part is signed and verified on its own**, so a relay forwards it cut-through the moment it verifies (split horizon, 16 hops, the partition and tenant filters of `0x0C00`), and any holder can answer a re-request for it.
- **Per-session budgets bound what a peer can cost**: 2,000 part verifications a second (parts over it are dropped before their signature is checked, and repaired later), 256 parts a second served in answer to `Want`s, and a 64 MiB cache of others' parts. A node paces its own parts and its replay to a newly attached peer (16 parts per 2 ms, at most 1,500 a second past the first 1,000) below the receiver's verification budget, and sends a large emission to up to 16 peers at once.
- **A lost first delivery is repaired within seconds.** 50, 250 and 750 ms and 2 s after a session is set up or its set has changed, each side sends one part (a beacon) of its public set and one of its organization-only set. A peer that missed the set asks for it from there, not at the next keep-alive up to 150 s later.
- **A keep-alive is one 121-byte refresh part**, and a change one diff of a part or two, instead of the whole set every 150 s. Measured costs are in `docs/internal/performance/CAPABILITY_ENTRY_PARTS_SOAK.md`.
- `MeshNodeConfig::capability_parts` (on by default) turns emission back to the one-packet `0x0C00` form; receiving parts does not depend on it.

**Announcements take the direct path where there is one.** Every node relays what is new to it, always: that is what carries an announcement to a node that cannot hear its origin. Where a peer has a direct link to the origin, though, a relayed copy is a repeat, and in a full mesh all of them are. So each node tells its peers which nodes it has a direct session with (`0x0C07`), the proximity graph keeps that, and a relay leaves out a peer that has a link to the origin.

- **Two relays send to everybody all the same**, in case the origin's own packet is lost or its link has just broken. They are chosen from the ids among the nodes that hear the origin and have a link to that peer, so nodes that know the same links agree without asking.
- **The word comes from the node itself, in its session.** Pingwaves are not authenticated, and they do not show these links either: a relayed copy arrives after the origin's own and is dropped as a repeat.
- **It decides about copies, never about routes**, so it adds no second truth about routing, and it is not a link-state database: it is told to direct peers and never passed on. If it is out of date, the two relays cover for it.
- **Without it a peer gets every copy**, as before. That goes for older versions, browsers, and nodes with more than 128 direct links.

**Benchmark:** Graph construction for 5,000 nodes in 125 us.

## NAT Traversal

**Optimization, not correctness.** Two peers behind NATs already reach each
other through routed handshakes plus relay forwarding — that fallback never
goes away. Traversal adds a shorter path when a direct punch is feasible,
cutting the per-packet relay tax and the load concentrated on topological
relays. Nothing here is required to talk to NATed peers; it's required to talk
to them *faster*. Full design in
[`NAT_TRAVERSAL_PLAN.md`](../../../../docs/internal/plans/NAT_TRAVERSAL_PLAN.md).

**Classification is peer-probed, not STUN-style.** A node sends a reflex probe
on `SUBPROTOCOL_REFLEX` (`0x0D00`) to a small set of connected peers and
classifies itself `Open`, `Cone`, `Symmetric` or `Unknown` from the observed
reflex addresses. The result rides on capability announcements as a `nat:*` tag
plus a `reflex_addr` field, so peers gain a direct-connect candidate without a
separate discovery round-trip.

**Rendezvous is three messages** on `SUBPROTOCOL_RENDEZVOUS` (`0x0D01`):

| Message | Direction | Carries |
|---|---|---|
| `PunchRequest` | A → coordinator R | Intent to reach B |
| `PunchIntroduce` | R → A and B | The counterpart's reflex address + a synchronized `fire_at` |
| `PunchAck` | observer → peer, routed path | Confirmation the punch landed |

At `fire_at` each side sends a short keep-alive train to prime NAT state. A
pair-type matrix decides per connection whether to punch, skip
(Symmetric × Symmetric), or go direct; `MeshNode::connect_direct` drives it
end-to-end.

**Port mapping is opt-in.** `MeshNodeConfig::with_try_port_mapping(true)`
probes NAT-PMP (RFC 6886, inlined codec with the RFC-mandated kernel
source-address filter), falls back to UPnP-IGD via `igd-next`, installs a
mapping on success and renews every 30 minutes. On install it calls
`set_reflex_override(external)`, promoting the node to `Open` with the mapped
address; after three consecutive renewal failures, or at shutdown, it revokes
and clears. A router that speaks neither protocol leaves the node on the
classifier path, which is fine. Design in
[`PORT_MAPPING_PLAN.md`](../../../../docs/internal/plans/PORT_MAPPING_PLAN.md).

**Stats are decision / action / outcome**, not matrix guesses.
`MeshNode::traversal_stats()` returns three monotonic counters:

| Counter | Bumped when |
|---|---|
| `punches_attempted` | A coordinator mediated a `PunchRequest` + `PunchIntroduce` round-trip — only on real wire activity |
| `punches_succeeded` | An ack arrived **and** the direct handshake landed |
| `relay_fallbacks` | The session landed on the routed path after a `SkipPunch` decision, a failed punch, or a failed direct attempt — only once the fallback handshake itself succeeded |

The counters partition real activity, so traversal effectiveness can be read
off them without inflation from matrix-only decisions or double-counted
failures.

**Feature-gated.** `nat-traversal` turns on the classifier, rendezvous and
`connect_direct`; `port-mapping` adds the router-control surface. Both are off
by default, so a build without them produces a cdylib identical to the
pre-traversal one. The Go, NAPI and PyO3 bindings keep their traversal symbols
as fallback stubs returning `ErrTraversalUnsupported` (or the binding's
equivalent), so callers link unconditionally and discover the gate at runtime.

## Socket Layer

`NetSocket` wraps Tokio UDP with optimized buffer sizes:

| Buffer | Default | Testing |
|--------|---------|---------|
| RX | 64 MB | 256 KB |
| TX | 64 MB | 256 KB |

On Linux, `BatchedPacketReceiver` uses `recvmmsg` to read up to 64 packets per syscall.

## Source Files

| File | Purpose |
|------|---------|
| `protocol.rs` | Wire format, header, EventFrame, NackPayload |
| `crypto.rs` | Noise handshake, ChaCha20-Poly1305, SessionKeys |
| `transport.rs` | UDP socket, PacketReceiver/Sender, buffer config |
| `session.rs` | NetSession, StreamState, SessionManager |
| `pool.rs` | PacketPool, PacketBuilder, ThreadLocalPool |
| `router.rs` | FairScheduler, stream routing, priority bypass |
| `route.rs` | RoutingTable, RoutingHeader, stream stats |
| `proxy.rs` | NetProxy, zero-copy forwarding, hop tracking |
| `batch.rs` | AdaptiveBatcher, latency-aware sizing |
| `reliability.rs` | FireAndForget, ReliableStream, selective NACKs |
| `failure.rs` | FailureDetector, RecoveryManager, CircuitBreaker |
| `swarm.rs` | Pingwave, CapabilityAd, LocalGraph |
| `linux.rs` | recvmmsg batch reads (Linux-only) |
| `config.rs` | NetAdapterConfig |
| `mod.rs` | NetAdapter, routing utilities |
