# ESP32 leaf profile: running a Net node on a microcontroller

## Status

**In progress, 2026-12-14.** Slices E1–E5 are done on branch `LZL0/esp32` (`fff392d02`, `4afccd1b8`, `216482141`, `031c95ad6`). The node builds for `riscv32imac-esp-espidf` (ESP32-C6). It measures **351 KiB of flash** and **about 11 KiB of heap per peer session** for the requested feature set. Nothing has run on hardware yet. E6–E10 (CI guard, stack, a device driver, Xtensa, subnet) are open. The measurements were made **before** this plan was written, so this document records what was found and what was built, and lists what is still to do.

## The gap

The question was: how large is a Net node on an ESP32 with **the bus, UDP transport, nRPC (unary, server- and client-streaming, no bidi), subnet, channels and org**? Nothing in the repository answered it, and nothing built for the target.

- **The core cannot be the base.** `net-mesh` is built on tokio (`net/crates/net/Cargo.toml:266`, `rt-multi-thread`, `net`, …), and the routing, sessions and nRPC are written against it.
- **The browser leaf can.** `net-mesh-leaf` (`net/crates/net/leaf/`) is a sans-IO, single-threaded node: bytes go in through `LeafNode::on_datagram`, bytes come out of `take_outbound`, and events come out of `drain_events`. It already carries everything requested except subnet: sessions, channels, the dispatcher, the nRPC caller and provider (`rpc_stream.rs`, `rpc_serve.rs`), and org admission, proof, grant and replay (`src/org/`). Only `rtc`, `wasm`, `leader_session`, `storage` and `anchor_control_plane` touch the browser, and all five are behind `cfg(target_arch = "wasm32")` (`leaf/src/lib.rs`).
- **The leaf had no subnet support.** Only a doc comment in `leaf/src/announce.rs:7` mentions `SubnetId`. Subnets live in the core.
- **The leaf and `net-mesh-wire` did not compile for ESP-IDF**, for two reasons:
  - `ring`, used for packet encryption and by snow on every non-wasm target, needs a C compiler that targets the chip.
  - ESP32 cores have only 32-bit atomics, and `wire` used `AtomicU64` in five files (`batch`, `crypto`, `pool`, `route_hop`, `session`), the leaf in one (`session.rs`).
- **No sizes were known.** The only earlier figures were for the wasm bundle (`docs/internal/spikes/S0A_WIRE_BOUNDARY.md`, `S5_REPORT.md`).

## The design

**Base the device node on the leaf over `net-mesh-wire`, built for the ESP-IDF std targets** (`riscv32imac-esp-espidf`, `xtensa-esp32*-espidf`). ESP-IDF provides `std::net::UdpSocket` over lwIP and a working `std::time`, so the leaf's std dependencies work unchanged.

Alternative considered: **bare-metal `no_std`** (`esp-hal` with `embassy-net`/smoltcp). Rejected for now. It would also need replacements for `dashmap`, `parking_lot`, `crossbeam-queue` and `std::time` in `wire`, which the native core shares, and the ESP-IDF image is what most ESP32 projects already ship. Revisit only if a target has too little flash for ESP-IDF.

Everything device-specific is opt-in, so native and browser builds are unchanged except where a change helps every target:

| Switch | Where | What it does |
|---|---|---|
| `cfg(target_os = "espidf")` | `wire/Cargo.toml`, `wire/src/aead.rs` | Pure-Rust packet encryption (RustCrypto `chacha20poly1305`), as on wasm. snow is limited to the algorithms the handshake uses. The clock stays `std::time`. |
| `cfg(not(target_has_atomic = "64"))` | `wire/src/atomic64.rs` | `AtomicU64` with `core`'s API over a blocking `std::sync::Mutex<u64>` (a FreeRTOS mutex with priority inheritance on ESP-IDF). Not `portable-atomic`'s spinning fallback: see "64-bit atomics" below. |
| `cfg(any(target_os = "espidf", target_arch = "wasm32"))` | `wire/src/noise_resolver.rs` | `NarrowResolver`, which offers BLAKE2s only, so snow cannot link BLAKE2b. The browser build uses it too (decision 1). |
| `precomputed-tables` (default on) | leaf | curve25519-dalek's basepoint tables. Firmware turns default features off to drop them. |
| `compact-collections` | leaf | `collections::{Map, Set}` become vector-backed instead of hashed. |
| `compact-buffers` | wire, forwarded by the leaf | 1.5 KiB initial packet buffer, one pre-warmed builder per session, four `DashMap` shards. |
| **`embedded`** | leaf | `compact-collections` + `compact-buffers`. The one switch for firmware. |

Firmware depends on the leaf as:

```toml
net-mesh-leaf = { version = "…", default-features = false, features = ["embedded"] }
```

### Decisions for the owner

1. **Use `NarrowResolver` on wasm32 too?** It would take about 20 KiB off the browser bundle. The handshake is the same, and `noise_resolver::tests::narrow_and_default_resolvers_interoperate` runs it against snow's default resolver in both directions. **Recommendation: yes, once the browser test runner has been run against it.** It is ESP-IDF-only today because that runner was not run.
   **Decided 2026-12-14: yes, done.** `noise_builder` now selects it on `target_arch = "wasm32"` as well. The browser runner was run first, as CI runs it (`wasm-bindgen-test-runner` 0.2.130, headless Chrome 158 with a matching chromedriver, `--features mock-control-plane`). Results:
   - `wasm_leaf`: 16 passed (floor 16).
   - `wasm_anchorless`: 2 passed (floor 2). This is a direct browser-to-browser session with a Noise handshake and an nRPC call.
   - `wasm_leader`: 41 passed (floor 41).
   - `wasm_rtc_conservation`: 2 passed (floor 2).
   - Leaf wasm lib: 33 passed (floor 13).
   - `net-mesh-wire`'s wasm tests (Node): 3/3, including `routed_round_trip_runs_on_wasm`.

   Size, release `net_leaf.wasm` before `wasm-bindgen`: −35 132 B raw, −9 733 B gzipped (2 179 842 → 2 144 710 B).
2. **Pre-warm one builder per session in the browser as well (`POOL_SIZE` 1)?** **Recommendation: no.** The browser is not short of memory, and the current value was chosen deliberately (comment at `leaf/src/session.rs:46`).
   **Decided 2026-12-14: no; the browser keeps four.** One pre-warmed builder stays `compact-buffers`-only. A browser tab has the heap to spare. The two per-builder savings that cost nothing landed for every target in E5: the Noise scratch sized to the message, and the heartbeat scratch allocated on first use. Revisit only if a browser heap profile shows the pool mattering.


### 64-bit atomics: a blocking mutex, not a spinlock

**Fixed after review (PR #1610).** E1 first took `AtomicU64` from `portable-atomic`'s `fallback` feature. That guards every 64-bit atomic with a spinning seqlock from a global table indexed by address. Under FreeRTOS a higher-priority task that preempts a lock holder and then touches an atomic hashing to the same lock spins forever, since the holder never runs again: on a single-core ESP32-C3/C6, a watchdog reset. The exposed atomics were the per-session TX nonce counter and the `NEXT_INCARNATION` and `NEXT_POOL_ID` statics.

Options weighed:

- **`portable-atomic`'s `critical-section` feature.** Does not apply: it replaces CAS only on targets with *no* CAS. The ESP32 chips have 32-bit CAS, so their 64-bit atomics stay on the spinning fallback whatever the feature (`portable-atomic` 1.15 `src/imp/mod.rs`: "no core 64-bit atomic & has CAS => use lock-base fallback"). It would also have made the application provide a `critical-section` implementation.
- **`unsafe-assume-single-core`.** Also CAS-less targets only, and unsound on the dual-core ESP32 and ESP32-S3.
- **A `std::sync::Mutex<u64>` per atomic. Chosen.** On ESP-IDF `std`'s mutex is a pthread mutex, which ESP-IDF implements as a FreeRTOS mutex: a contender blocks, and the holder inherits its priority until it unlocks. Nothing spins. The application provides nothing, and `portable-atomic` leaves the dependency graph. Cost: one FreeRTOS mutex per atomic, allocated on first lock (on the leaf's path, the TX nonce counter per session and the two statics, so roughly 100 B per session; not measured on a device), and a lock per operation. None of these atomics is touched from an ISR.

**Proof:** `atomic64::tests` compare the locked type with `core`'s `AtomicU64` operation by operation, and under contention from eight threads (no lost update, no duplicated `fetch_add` value); the whole `net-mesh-wire` suite also passes against it on the host with `RUSTFLAGS="--cfg net_wire_atomic64_locked"`. That preemption cannot deadlock is a property of FreeRTOS mutexes; it cannot be tested on the host and is for E8 to observe.

## The slices

### E1: build for ESP-IDF — done (`fff392d02`)

The crypto and atomics changes described under The design.

**Proof:** `riscv32imac-esp-espidf` builds; native and wasm32 builds unchanged; `net-mesh-wire` unit tests 316/316.

### E2: measure flash — done

**Method.** A throwaway crate (`crate-type = ["staticlib"]`) exports `#[no_mangle]` functions that call every API in the requested set. It is built with:

```
RUSTC_BOOTSTRAP=1 cargo +1.100.1 build --release --target riscv32imac-esp-espidf -Zbuild-std=std,panic_abort
```

with the release profile `opt-level="z"`, `lto="fat"`, `codegen-units=1`, `panic="abort"`. It is linked with:

```
rust-lld -flavor gnu -m elf32lriscv --gc-sections --unresolved-symbols=ignore-all -u <fn> -e <fn>
```

Sizes are `.text + .rodata + .data` from `llvm-size -A`, and attribution comes from `llvm-nm --print-size -C`. This needs no ESP toolchain, only `rust-src`. The ESP-IDF libraries themselves (lwIP, Wi-Fi, FreeRTOS, newlib) are left unresolved and **not counted**; budget roughly 0.6–1 MB more for them. The probe crate is not in the repository (see E10).

| Build | Image | Net's share (minus std+UDP baseline) |
|---|---|---|
| As first built | 682 KiB | 520 KiB |
| + immediate-abort panics (`-Zunstable-options -Cpanic=immediate-abort`) + compact SHA-512 (`--cfg sha2_backend_soft="compact"`) | 430 KiB | 416 KiB |
| + E3 (curve tables off, narrow resolver) | 366 KiB | 352 KiB |
| + E4 (`compact-collections`) | 353 KiB | 338 KiB |
| **`embedded`, final** | **351.3 KiB** | **~337 KiB** |

Where the final image goes, by category: `net_leaf` ~171 KB (49%), crypto ~57 KB, std/core ~36 KB, `net_wire` ~34 KB, read-only data ~27 KB, serialization ~14 KB.

### E3: crypto size — done (`4afccd1b8`)

- **Curve tables behind the default-on `precomputed-tables` feature:** −37.8 KiB. Ed25519 signing is slower without them; how much slower on a device is not measured.
- **`NarrowResolver`:** −22.0 KiB.

**Proof:** the interop test above; `noise_resolver::tests::narrow_resolver_refuses_every_other_hash`; leaf suite 488/488 with and without default features.

Measured and **rejected**:

| Change | Effect |
|---|---|
| `opt-level = "s"` | **+66 KiB** |
| tracing compiled out | −0.2 KiB |
| probe stops calling `LeafEvent::to_json` | −4.0 KiB; a correction to the measurement, not a change to the code |

### E4: collections — done (`216482141`)

`collections.rs` provides `VecMap` and `VecSet`, with the subset of the `HashMap` API the leaf uses (including `entry`). They replace the hash tables in `node`, `frame`, `rpc`, `rpc_serve`, `rpc_stream`, `session` and `retry` that a remote peer cannot grow cheaply: tables capped by the protocol, tables only this leaf writes, and tables with one entry per peer session (each session holds ~11 KiB of heap, so the heap stops them at a few dozen). Tables a remote peer grows at per-message cost stay hashed under every feature set (`collections::PeerMap`/`PeerSet`, or `std`'s types directly): `LeafNode`'s `rx_streams`, `grants_sent`, `acks_sent` and `recv_failed` (keyed by a stream id the peer picks), `channel_subscribers` (a peer's reply channel names an origin it chooses), the server's live-call table (`rpc_serve.rs`), the org replay window (`org/replay.rs`) and signal de-duplication (`signal.rs`). `collections.rs`'s module docs list every table and its class.

**Fixed after review (PR #1610):** the first cut of E4 also switched `rx_streams`, `grants_sent`, `acks_sent`, `recv_failed`, `channel_subscribers` and the server's `calls` to `VecMap`/`VecSet`. A peer sending each packet on a new stream id then made every packet scan every key: O(n²) until the heap ran out, and every legitimate packet paid the scan. `node::tests::peer_growable_tables_stay_hashed` and `rpc_serve::tests::live_call_table_stays_hashed` now pin those tables' types.

−13.8 KiB.

**Proof:** leaf suite 491/491 in both configurations; `collections::tests::*`.

Feature-gating whole subprotocols was **measured and rejected** for this feature set:

| Removed | Saving |
|---|---|
| Enrollment + plain (non-org) unary `call` | 7.1 KiB |
| WebRTC signalling handler | 3.0 KiB |

The rest of `on_datagram`'s ~40 KB is code the requested features need.

### E5: measure and cut heap — done (`031c95ad6`)

**Method.** A host harness built for `i686-pc-windows-msvc` (32-bit pointers, as on the ESP32) installs a tagging `GlobalAlloc`. It drives one "device" `LeafNode` serving peer `LeafNode`s over the real protocol: announcement exchange, Noise handshake, a channel subscription with 200 publishes, and org-protected unary, server-streaming and client-streaming calls with certificates minted by `OrgMembershipCert::issue_at` / `OrgDispatcherGrant::issue_at`. Each allocation is attributed to the node whose code made it. The harness is not in the repository (see E10).

| Device heap (32-bit) | Before | After (`embedded`) |
|---|---|---|
| Per peer session | 93.4 KiB | **11.3 KiB** |
| Per additional subscribed peer | ~100 KiB | **~15.6 KiB** |
| Handshake peak | >128 KiB | **14.6 KiB** |
| 3 org services registered | 9.4 KiB | 9.4 KiB |
| Each open server-streaming call, 8 items queued | ~2 KiB | ~2 KiB |
| Client-streaming upload, 64 × 200 B | 6.8 KiB peak | 6.5 KiB peak |

What was cut:
- **`NoiseHandshake::{write,read}_message`, every target.** Each message allocated a 64 KiB buffer; they are now sized to the message.
- **`PacketBuilder`'s heartbeat scratch, every target.** It pre-allocated 8 KiB for a 16-byte tag; now it grows on first use.
- **Packet buffers and the builder pool, under `compact-buffers`.** Each session held four pre-warmed builders with 8 KiB buffers (~65 KiB). It now holds one, with a 1.5 KiB buffer.
- **Session `DashMap`s, under `compact-buffers`.** By default each map's shard count follows the host's CPU count: 8 KiB per map on a 32-thread host, two maps per session. Pinned to four.

An ESP32-C6 typically has 200–300 KiB of heap free with Wi-Fi on. A device serving org RPC therefore fits **10 or more peers**, where it fit two before.

**Proof:** leaf suite 491/491 under default features and under `embedded`; wire 316/316 with and without `compact-buffers`; clippy `-D warnings` on both crates in every feature combination, including the wasm32 leaf. Flash is unchanged at 351.3 KiB.

### Capability parts (slice 7 of `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`) — heap re-measured 2026-12-14

The capability-parts slice made the leaf a receiver and emitter of signed capability parts, under the `embedded` profile's compile-time budgets: 4 partial multi-part entries per peer, a 16 KiB largest entry, a 3 s multi-part window, and per origin at most 32 entries and 16 KiB of entry bodies; at most 4 origins; 64 part verifications per second per peer. Re-measured with the E5 method — the same tagging `GlobalAlloc` harness on `i686-pc-windows-msvc` (32-bit pointers), release build of the leaf with `--no-default-features --features embedded`, driving a device `LeafNode` against a peer `LeafNode` over the real protocol, plus the leaf's per-entry store fed signed parts built by the shared wire emitter. The harness is still in a scratch directory (E10).

| Device heap (32-bit) | Measured |
|---|---|
| Per peer session (E5: 11.3 KiB) | **11.5 KiB** (11,823 B); handshake peak 14.9 KiB (E5: 14.6 KiB) |
| Own announcement: parts (1 part, 389 B) + the whole-set copy | +6.5 KiB, of which the whole-set reliable send alone is +3.5 KiB and the parts on top +0.6 KiB (the emitter's era and the `0x0C05` stream); the rest is per-stream state and retained queue capacity |
| A later one-tag change (a revision kept to answer `Want`s) | −0.3 KiB (the whole-set copy's buffers shrink; +3 blocks for the revision) |
| One anchor at the per-origin caps (node entry + 31 tools, 8.1 KiB of bodies; a 20 KiB tool skipped by its declared size, no bytes buffered) | +24.4 KiB; peak while ingesting +27.0 KiB |
| Worst-case partials from one peer (4 multi-part entries just under 16 KiB, each missing its last slice: 59 KiB buffered) | **+63.3 KiB** (64,847 B) — the plan's 4 × 16 KiB |
| After the 3 s window | the partials are gone without a trace (+2.9 KiB left: that origin's `node` entry and view) |

**Within the bound.** The session cost is E5's (+0.2 KiB). The worst case the plan names — the E5 numbers plus 4 × 16 KiB per peer — holds: one peer's partials peaked at 63.3 KiB. The device's high-water mark over the run (one session, its own announcement, one anchor at the per-origin caps, the worst-case partials) was **105.8 KiB** (108,319 B), inside the 200–300 KiB an ESP32-C6 has free. The origin cap is what bounds the rest: one origin at both per-origin caps costs about 32 KiB (16 KiB of bodies plus ~0.8 KiB of overhead per entry), so `MAX_ORIGINS` is **4** on `embedded` — about 130 KiB of materialized entries in the very worst case, plus 64 KiB of partials per delivering peer. (8 origins would have allowed ~260 KiB, the whole heap.) A device that needs more origins should narrow its interest (`KindInterest`, e.g. no `tool` entries) — noted for E8's board run.

**Flash/build:** the leaf with the parts path builds for `riscv32imac-esp-espidf` (`RUSTC_BOOTSTRAP=1 cargo +1.100.1 build --release --target riscv32imac-esp-espidf -Zbuild-std=std,panic_abort --no-default-features --features embedded`). Flash was not re-measured.

**Commands.** `cargo +1.100.1 run --release --target i686-pc-windows-msvc` in the harness crate (a `[workspace]`-less binary depending on `net-mesh-leaf` with `default-features = false, features = ["embedded"]` and on `net-mesh-wire` with `webrtc, compact-buffers`).

### E6: CI compile guard — open

Nothing stops the ESP-IDF build from breaking again. Add a job that runs `cargo build -Zbuild-std` (with `RUSTC_BOOTSTRAP=1`) for `riscv32imac-esp-espidf` on the leaf with `--no-default-features --features embedded`.

**Proof:** the job is red on a commit that reintroduces a bare `std::sync::atomic::AtomicU64` in `wire`.

### E7: stack — open

Not measured. ESP-IDF's default main task stack (3.5 KiB) is far too small for Ed25519 signing and the Noise handshake. Measure the high-water mark of the task that drives `LeafNode` on a board, by painting the stack or with `uxTaskGetStackHighWaterMark`, and document the minimum. The expectation is 16 KiB or more.

### E8: device driver and first board run — open

A small UDP loop on ESP-IDF: bind `std::net::UdpSocket`, feed `on_datagram`, send `take_outbound`, call `tick`, and handle `drain_events`. Run it on an ESP32-C6 against a native node, using the same sequence as the harness.

**Proof:** a handshake, a channel publish and an org unary call complete on hardware; the measured free heap matches E5 to within the ESP-IDF heap's per-allocation overhead.

### E9: Xtensa (ESP32, ESP32-S3) — open

The stock toolchain has no Xtensa backend. Install `espup` and repeat E2 for `xtensa-esp32s3-espidf`. Xtensa code is usually about the same size as RISC-V. On a dual-core S3, `dashmap` still applies, and `atomic64`'s mutexes are contended across cores for real.

### E10: commit the measurement harnesses — open

Both the flash probe and the RAM harness lived in a session scratch directory, and the numbers above should be reproducible from the repository. Land them under `net/crates/net/leaf/` (for example `examples/` or a `tools/` crate outside the workspace, as the leaf itself is), with the commands above.

### E11: subnet — open, needs a design

The leaf has no subnet support. Decide which subnet behaviour a leaf needs (likely enforcing tags on its own announcements and visibility, not acting as a gateway) before sizing it.

## Defects found on the way

- **`control_plane_boundary`'s alias resolver goes exponential**: `leaf/tests/control_plane_boundary.rs`, `expand_type`. A path-qualified alias with its own name (for example `type IntoIter = std::vec::IntoIter<…>`) reads to the text parser as a self-rename. Its depth-32 search then branches once per such binding. Two of them hung the test for more than 10 minutes. **Avoided, not fixed:** `VecMap` and `VecSet` implement no `IntoIterator`. Fix it with a visited set on the current path.
- **The 64 KiB Noise scratch buffers** and **the 8 KiB heartbeat scratch per builder**: fixed for every target in E5.
- **`dashmap`'s host-dependent shard count**: it ignores Windows CPU affinity, so a host measurement silently overstates per-session memory. Pinned under `compact-buffers` in E5; the default is unchanged.

## Risks

- **Tier-3 target, std built from source on stable (`RUSTC_BOOTSTRAP=1`).** A toolchain bump can break it. E6 makes that visible; the fallback is pinning to the esp-rs toolchain.
- **Linear-time lookups under `compact-collections`.** Lookups are O(n) only in tables bounded by protocol caps (8 reassemblies, 256 in-flight calls), by what this leaf itself does, or by the session count. Every table a remote peer grows at per-message cost stays hashed (see E4).
- **Slower Ed25519 without the precomputed tables.** Not measured on hardware. If signing becomes a bottleneck (for example frequent announcements), re-enable `precomputed-tables` at a cost of 37.8 KiB of flash.
- **Retained capacity.** Vectors and queues keep their size after a burst: 16 concurrent calls left 12 KiB in use after they finished. This is growth, not a leak (the allocation count returns to its baseline), but heap budgets should use the peak.
- **Host measurements are not device measurements.** i686 layouts match the ESP32 closely, but not exactly. E8 closes this.

## Not in scope

- Bare-metal `no_std`.
- Changes to the native core (`net-mesh`), apart from the `wire` changes it shares, which keep its behaviour.
- The browser bundle: its defaults are unchanged (see the decisions above).
- Bidirectional (duplex) nRPC. It was excluded from the requested set, but its code still ships, because it shares the streaming state machine with the other shapes.
- Hardware crypto acceleration. The ESP32 accelerators (AES, SHA, P-256) don't cover the protocol's ChaCha20-Poly1305, X25519, Ed25519 and BLAKE2s.
