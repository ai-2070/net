---
title: "v0.49.0 — Into the Fire"
description: "Release notes for Net v0.49.0 — Into the Fire — what shipped, what changed, and what it means for compatibility."
---
# Net v0.49 — "Into the Fire"

*Dokken, 1984. Until now a discovered nRPC service was only a name, and a peer that crashed or changed address often stayed gone. v0.49 lets a service say what it takes and returns, with generated types, optional checks and routing by contract, and it brings lost peers back on its own. Streams of 8,000-byte events run about 30 times faster on loopback at the default window, and an organization's private services can now outgrow one packet. 0.48 and 0.49 nodes work together.*

## What's in it

- **Described nRPC services.** A provider can announce the JSON Schemas, codec and contract version of a service. Callers read them from discovery, in Rust, TypeScript, Python, Go and C.
- **Typed clients from a description.** `net-mesh typegen --service` writes TypeScript interfaces or Pydantic models with a call helper.
- **Optional validation and contract routing.** Either side can check bodies against the schemas, and a caller can ask for providers on one contract only.
- **Reconnection.** A node can keep peers attached and redial them after a crash, an outage or a NAT rebind, and can remember them across its own restart.
- **Faster streams.** A sender waiting on a full window resumes when credit arrives instead of sleeping: 10.4 to 319 MB/s at the default window with 8,000-byte events.
- **nRPC first calls.** A burst of first calls to one peer no longer locks the caller out for 30 seconds.
- **Org-scoped capabilities travel as parts**, so an organization's private set is no longer dropped when it outgrows one envelope, or refused past 64 services.
- **A v0.48 bug fixed:** a peer attaching more than five minutes after a large capability set was announced could not obtain it.
- **A declared minimum Rust version: 1.100.**

---

## Described services

A served nRPC service used to announce its name and nothing else. A peer that found `summarize` learned that it exists, not what it takes or returns. A provider can now **describe** it. Every field is optional:

| Field | What it says | Limit |
|---|---|---|
| Input schema | JSON Schema of the request | 64 KiB |
| Output schema | JSON Schema of the response, or of one item of a stream | 64 KiB |
| Codec | The codec the bodies travel in, such as `json` | 32 characters |
| Contract | A version the provider chooses | 64 characters |

```rust
let handle = mesh.serve_rpc_typed_described(
    "summarize",
    Codec::Json,
    service_descriptor_for::<SummarizeReq, SummarizeResp>().with_contract("2"),
    |req: SummarizeReq| async move { Ok::<_, String>(summarize(req)) },
)?;

// Any peer, from its own capability index, with no call to the provider:
let announced = mesh.service_descriptor(provider_node_id, "summarize");
```

| | Declare | Read |
|---|---|---|
| Rust | `describe_service`, `serve_rpc_*_described` | `service_descriptor`, `service_descriptors`, `node_services` |
| TypeScript | `describeService` | `serviceDescriptor`, `serviceDescriptors`, `nodeServices` |
| Python | `describe_service` | `service_descriptor`, `service_descriptors`, `node_services` |
| Go | `DescribeService` | `ServiceDescriptor`, `ServiceDescriptors`, `NodeServices` |
| C | `net_rpc_describe_service` | `net_rpc_service_descriptor`, `net_rpc_service_descriptors`, `net_rpc_node_services` |

- **A description is the provider's claim.** The mesh checks its shape and size, not its truth. Nothing compares a call with it unless you switch validation on.
- **Rust derives the schemas from your types** with `service_descriptor_for` (the SDK's `tool` feature). The other languages take JSON Schema text.
- **A schema fingerprint** travels with it: 32 hex digits over the codec and both schemas, unaffected by whitespace or key order. Schemas derived in different languages have different fingerprints, so compare the contract across languages.
- **Only public services announce one.** A description of an org-private service stays on the node.
- **Nothing changes for an undescribed service.** Its announcement is byte for byte what it was, and a 0.48 peer still finds and calls a described service by name.
- `net-mesh cap show` and `net-mesh cap nodes` list each service with its contract and fingerprint.

The guide is [Describing a service](/docs/guides/nrpc#describing-a-service).

### Generated types

`net-mesh typegen` reads described services as well as tools:

```sh
net-mesh typegen generate --language ts --service summarize --out ./generated
```

- `--service <NAME>` (repeatable) and `--all-services` select services; `--all-tools` adds every tool beside them. A run that names no service generates tools only, as before.
- Snapshots capture descriptions, and `typegen diff` reports added, removed and changed services. A changed codec, or a service that is no longer described, is breaking.
- The helper it writes is the unary call, because a description does not say whether a service streams.
- Names, codecs and versions announced by a peer can no longer end a comment and add a line to the generated source. This covers tool ids and versions too, which had the same problem before.

### Calling one contract

While providers are being upgraded, one service can be live on two contracts. A caller can be routed only to the one it was written for:

- **Rust:** `CallOptionsTyped::default().with_contract("2")?`, or `with_schema_fingerprint`. `find_service_nodes_matching` does the lookup alone.
- **TypeScript:** `requestHeaders: [contractHeader('2')]`, or `schemaFingerprintHeader`.
- **Python:** `{"request_headers": [contract_header("2")]}`, or `schema_fingerprint_header`.

It is an exact match on what providers announced, and hedged calls honour it too. When providers exist and none matches, the call fails with `NoRoute` and a reason that begins `no provider matches the selector`. Go and C cannot select by contract yet.

### Optional validation

Four checks, each switched on by itself:

| Who checks | What | A mismatch |
|---|---|---|
| Provider | requests | answered with `0x8002`; the handler does not run |
| Provider | its own replies | withheld, and answered with `0x8003` |
| Caller | its own requests | fails before anything is sent |
| Caller | replies | fails instead of returning the reply |

- **Unary and server-streaming calls** are covered. A stream is checked item by item, and the first bad item ends it.
- **A check you ask for is run or refused, never skipped.** Client-streaming and duplex calls reject the option with an error; check each item with the validator yourself.
- **A withheld reply is never quoted.** The error names the schema rule that failed, not the value.
- **Announced schemas are treated as untrusted.** A `$ref` to a URL or a file is never fetched, and patterns run in linear time.
- **JSON only.** Other codecs are refused when the service is registered or the validator is built.
- **One validator, written in Rust,** serves every language. In Rust it is the SDK's `validate` feature, which is not part of `full`. Node, Python and Go carry it in every build.

`schemaViolation` (TypeScript), `schema_violation` (Python), `net.SchemaViolationOf` (Go) and `provider_violation` (Rust) read a violation back from an error.

---

## Reconnection

Apart from the CLI's own join link, nothing redialed a lost peer. A node that restarted had no record of who it had been talking to, and a peer marked failed could come back and still be missing its capabilities.

**Keep a peer attached.** `keep_attached` hands a peer to a supervisor that redials it when:

- its session is missing;
- it has been silent for three heartbeats, or the failure detector doubts it, and it does not answer a probe;
- its process was replaced;
- its authenticated traffic starts arriving from a new address (a NAT rebind).

Failed redials back off from 100 ms to 5 s.

**Remember peers across a restart.** Set a peer store and the node records every peer it dials, keeps each attached, and redials them all when it starts again on the same file. The file holds node ids, public keys and addresses, nothing secret.

| | Keep attached | Peer store |
|---|---|---|
| Rust SDK | `keep_attached`, `keep_attached_via`, `release_attached`, `attached_peers` | `MeshBuilder::peer_store(path)` |
| TypeScript | `keepAttached`, `keepAttachedVia`, `releaseAttached`, `attachedPeers` | `peerStore` |
| Python | `keep_attached`, `keep_attached_via`, `release_attached`, `attached_peers` | `peer_store=` |

Register your handlers before `start`, so the node never advertises itself before it can serve. Peers you neither keep nor record are not redialed, as before. Go and C do not have this yet.

**Also in this release.** Only the second item needs configuring:

- **A recovered peer gets its capabilities back at once.** Before, a peer that had been marked failed could stay undiscoverable for good.
- **A restarted node is recognised.** Its routed handshake can carry a signed boot counter, so the other side replaces the dead session immediately instead of probing it first. This needs a peer store or `sensing_incarnation`.
- **A routed session opens with the responder's identity already proven** to the node that dialed, and the dialer's too when it sends that boot counter. The first call no longer waits for an announcement to establish it.
- **One lost handshake packet costs about 300 ms, not 5 seconds.** The first message of a routed handshake is resent after 250 ms, then at up to 1-second intervals, and the responder repeats its answer. The direct handshake (`connect` / `accept`) is unchanged.
- **Packets stuck in retransmission backoff go out with the next fresh send**, so a short outage no longer delays the first call after it.
- **A neighbour attached by a routed handshake stays reachable through its relay.** Its route used to expire after 90 seconds at defaults.
- **Registering several capabilities in a row is quick.** Up to four changes inside the 10-second announce window now go out at once (`MeshNodeConfig::announce_burst`; 0 restores the old behaviour).

Measured in `tests/reconnect_latency.rs` with a 10 ms one-way delay. Except in the last two rows, the node's timers are 1/50 of their defaults, so read those rows as ratios, not as deployment times:

| Scenario | Before | After |
|---|---|---|
| A restarted node redials its neighbour, to the first call | 1.21 s | 128 ms |
| A node restarts with a peer store, to a session | never | 35 ms |
| A short outage, to the first call | 96 ms | 31 ms |
| An outage past the failure verdict, to the first call | never | 125 ms |
| A kept peer restarts and the survivor redials | never | about 720 ms |
| A kept peer's NAT mapping changes | never | 924 ms |
| One handshake packet lost (default timers) | 5.15 s | about 300 ms |
| One lost each way (default timers) | 10.4 s | 811 ms |

---

## Streams and nRPC

**Senders wake when credit arrives.** A stream whose send window was full slept at least 5 ms, though the receiver's credit usually arrived much sooner. At the default 64 KiB window the sleep, not the link, set the throughput. A grant or acknowledgement now wakes the sender. `send_with_retry`, `send_blocking`, large nRPC replies and nRPC streams all wait this way. The old backoff remains as the fallback and still bounds the total wait.

| Loopback, Linux, medians | Before | After |
|---|---|---|
| Stream, 8,000-byte events, 64 KiB window (default) | 10.4 MB/s | 319 MB/s |
| Stream, 8,000-byte events, 256,000-byte window | 105 MB/s | 514 MB/s |
| Stream, 1,024-byte events, 64 KiB window (default) | 129 MB/s | 165 MB/s |
| Unary calls, 64 independent callers | 126,900/s | 145,300/s |
| Server streaming, 1 KiB chunks | 90,800/s | 97,700/s |

Unary calls from 16 callers or fewer are unchanged. A real link adds delay and loss that loopback does not show.

- **Bursts of first calls succeed.** Many simultaneous first calls to a peer each tried to open the reply channel. The refusals counted against a rate limit, and after 16 the caller was locked out for 30 seconds. One call now opens the channel and the others share the result.
- **A timeout reports the whole call.** `elapsed_ms` left out the time spent setting up the reply channel. The deadline itself was always kept.
- **Inbound frames find their session by index** instead of scanning every peer.

---

## Capability discovery

### Large sets after five minutes

In v0.48 each capability part kept the expiry it was first signed with, 300 seconds. After that, a peer attaching to the origin or a relay was sent parts it had to refuse, and repair returned the same expired copies. Only sets too large for one packet were affected.

- **An origin renews the parts it holds at every keep-alive.**
- **A relay never serves an expired part.** It fetches a fresh copy and passes it on.

Nothing changes on the wire. The browser leaf had the same bug and the same fix. **A 0.48 origin or relay on the path still has the bug until it is upgraded.**

### Org-scoped sets as parts

An organization's private capability set was one sealed envelope. Over 6,144 bytes it was silently dropped, and a receiver refused any set of more than 64 services.

- **The set now travels as signed parts, each sealed for the organization's members.** Relays forward them without learning what is inside, and a member can declare up to 1,024 services.
- **Lost parts are repaired privately.** Only a current member can ask, and only a member can answer. The request does show the peer it is sent to that the sender is a member.
- **Grants to other organizations are unchanged.**
- **During the transition** the old envelope still goes out beside the parts while the set fits it, so 0.48 members keep seeing small sets.
- **Owner-private discovery has no API change.** `capability_part_stats()` gains `org_*` counters.

The wire format is in `net/crates/net/docs/SUBPROTOCOLS.md`.

---

## Smaller changes

- **Minimum Rust version.** Every published crate declares `rust-version = "1.100"`, so an older compiler gets cargo's own message instead of an error deep in the build. CI keeps it equal to the pinned toolchain, 1.100.1.
- **Blind relay statistics** count a TCP tunnel before acknowledging it, so a snapshot can no longer read one short.
- **The website** no longer sends every release note with every page: a docs page drops from about 2.3 MB to 0.3 MB.
- **Dependencies:** `jsonschema` 0.66 is new, without its default features, so it has no HTTP or file access. `tracing` 0.1.45, `tracing-subscriber` 0.3.24, Next.js 16.5.2, and refreshed lockfiles.

---

## Version bump

Everything published moves to **0.49.0**: every manifest and pin, the Python bounds and the lockfiles.

---

## Breaking changes

There is no wire break. The new handshake fields are optional trailers that 0.48 ignores, and a 0.48 node drops org-scoped parts it cannot read.

**Build**

- Cargo refuses a compiler older than 1.100 unless you pass `--ignore-rust-version`. That includes building the leaf with an ESP toolchain that lags stable.

**Behaviour**

- Up to four capability changes inside `min_announce_interval` are sent at once instead of being merged into one.
- `RpcError::Timeout`'s `elapsed_ms` covers the whole call, so first calls report more than they did.
- Credit that wakes a waiting sender does not use up one of `send_with_retry`'s `max_retries`.
- A routed handshake over a path slower than 250 ms sends a few duplicate packets, and a refused one is refused, and logged, several times per attempt.
- `net-mesh cap show` and `cap nodes` output gains a `services` field when a node announces any.

**Rust API**

- New public fields break struct literals: `MeshNodeConfig::peer_store` and `announce_burst`, `CapabilityPartStats`, and `EmitCounters::parts_renewed` in `net-mesh-wire`.
- `ServiceBody` has fields now: write `ServiceBody::default()` instead of `ServiceBody {}`.

The C ABI only grows, by fourteen functions in `net_rpc.h`. `NET_RPC_ABI_VERSION` stays `0x0004`.

---

## How to upgrade

Bump to 0.49.0 and rebuild. Nodes can be upgraded one at a time, in any order, but **upgrading relays first** gets the most out of it:

- A 0.48 relay does not forward org-scoped parts, so a large org set reaches only members connected to its origin through 0.49 nodes.
- A 0.48 relay or origin still hands out expired capability parts.

Then, where it applies:

- **Reconnection:** set a peer store, or call `keep_attached` for the peers that matter. Give the node a fixed identity, and register handlers before `start`. Only a side that knows the other's Noise key can redial, which is normally the side that dialed.
- **Existing reconnect loops:** you may not need them for peers you keep attached.
- **Describing services:** optional. If you route by contract, describe the service on every provider first: a provider without a description is on no contract and will not be picked.
- **Rust validation:** enable the SDK's `validate` feature.
- **Rust struct literals:** build `MeshNodeConfig` with `MeshNodeConfig::new` and its setters.
- **Code that relied on announcements being merged:** set `MeshNodeConfig::with_announce_burst(0)`.

---

## Not in this release

- **Descriptions and validation:** checks on client-streaming and duplex calls, selecting by contract from Go and C, a provider refusing a call meant for another contract, and deriving a schema from a type in TypeScript or Python.
- **Reconnection:** keep-attached and the peer store in Go and C, a typed error for calls cut off by a peer's restart, a retryable answer while a restarted node is still registering handlers, and resends on the direct handshake. The first call after a reconnect still costs one round trip more than a warm one.
- **Capability parts:** the whole-set `0x0C00` announcement is still sent beside the parts while it fits. Removing it is left for a later breaking release.
- **Post-quantum cryptography:** a migration plan is in `docs/internal/plans/PQ_MIGRATION_ROADMAP.md`. None of it is built.
- **Performance work found but not done:** replica catch-up limits, the paid-task journal's rewrites, and work that blocks the receive task. See `docs/internal/misc/PERF_AUDIT_2026_12_17_STREAMS_AND_NRPC.md`.
- **The open items of v0.48** other than org-scoped parts: SUBP-05 and SUBP-09, NHS-02's remainder, automatic rebuild of a quarantined replica, the stream terminal sink in the bindings, and the audit findings listed there.

---

Released 2026-12-18.

## License

See [LICENSE](https://github.com/ai-2070/net/blob/master/net/crates/net/LICENSE-APACHE).
