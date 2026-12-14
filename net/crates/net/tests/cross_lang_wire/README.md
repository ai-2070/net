# `cross_lang_wire` fixtures

Golden vectors for the wire surface `net-mesh-wire` owns since Stage 2
of `docs/internal/plans/BROWSER_NATIVE_WEBRTC_TRANSPORT_PLAN.md`.

Every fixture is `{ description, …inputs, hex | bytes_utf8 }`: the
inputs name a value, the `hex` is what the encoder must emit for it,
byte for byte. The Rust consumer is `tests/cross_lang_wire.rs` (it
encodes AND decodes each one it reads — all but `enroll_exchange.json`,
the one it never reads: that fixture is the leaf's, pinned by
`net/crates/net/leaf/tests/fixture_parity.rs` against the leaf's mirror
codecs); the AEAD vector is additionally
replayed on the `chacha20poly1305` backend by the wasm test in
`wire/tests/wasm_wire.rs`, which is the point of that fixture — the
same (key, nonce, aad, plaintext) must seal identically under ring and
under RustCrypto, or the backend seam has silently changed the wire
format.

| Fixture | Pins |
|---|---|
| `net_header.json` | `NetHeader::to_bytes` / `from_bytes` (68-byte header) |
| `routing_header.json` | `RoutingHeader::to_bytes` / `from_bytes` (18-byte envelope) |
| `event_frame.json` | `EventFrame::write_events` / `read_events` framing |
| `nack_payload.json` | `NackPayload::to_bytes` / `from_bytes` |
| `stream_window.json` | `StreamWindow::encode` / `decode` (0x0B00) |
| `aead_vector.json` | ChaCha20-Poly1305 across both AEAD backends |
| `capability_announcement.json` | `CapabilityAnnouncement` JSON, **current** form |
| `capability_announcement_rtc.json` | the Stage-4 RTC form of `CapabilityAnnouncement` (`noise_pubkey` / `rtc_bootstrap` / `rtc_addr` / `rtc_stun_addr`), decode + byte-identical re-encode |
| `capability_announcement_leaf.json` | the leaf's second announcement writer — production decode, `verify()`, byte-identical re-encode |
| `nrpc_frame.json` | the leaf's nRPC REQUEST frame — `EventMeta` + `RpcRequestPayload` decode and byte-identical re-encode |
| `capability_part_single.json` | a capability part (`0x0C05`, `net_wire::cap_part`) with one whole entry record — header, signed bytes, real Ed25519 signature |
| `capability_part_packed.json` | one part packed with a record of every entry kind: the canonical JSON body of `node`, `service`, `tool`, `model`, `tags` and `meta` |
| `capability_part_slices.json` | one entry as three SLICE parts, the reassembled record and its BLAKE2s entry key |
| `capability_part_tombstone.json` | a diff (revision 1) with a tombstone, forwarded (`hop_count` 2, outside the signature) |
| `capability_part_refresh.json` | a REFRESH part (121 bytes) |
| `capability_part_repair.json` | `Want` and `NotHeld` (`0x0C06`) |
| `enroll_exchange.json` | the leaf's invite / join-request / outcome objects — **not read here**; pinned by `net/crates/net/leaf/tests/fixture_parity.rs` against the leaf's mirror codecs |

Go / TypeScript / Python consumers are not part of Stage 2; the shape
matches the other `cross_lang_*` fixture sets so they can be added
without touching these files.

The `capability_part_*.json` vectors are **generated** by
`tests/cross_lang_wire.rs` from the part codec and a fixed Ed25519 key
(signatures are deterministic), which also asserts the committed bytes
still reproduce and verify; packaged copies live in
`wire/src/test_vectors/` (replayed by `net_wire::cap_part`'s unit tests)
and `leaf/src/test_vectors/` (verified natively and inside wasm). They are
written only by the ignored `write_capability_part_vectors` test, run by
hand with `NET_WRITE_CAPABILITY_PART_VECTORS=1`.

Regenerating by hand is deliberate: a fixture that a failing build can
rewrite is not a fixture. If a change to the wire format is intended,
edit the expected bytes in the same commit as the code and say why.
