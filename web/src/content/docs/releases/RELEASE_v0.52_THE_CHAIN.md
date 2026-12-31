---
title: "v0.52.0 — The Chain"
description: "Release notes for Net v0.52.0 — The Chain — what shipped, what changed, and what it means for compatibility."
---
# Net v0.52 — "The Chain"

*Fleetwood Mac, 1977. Until now you needed an invite or a secret key to get on a mesh. v0.52 adds open meshes, which anybody may join with one command, and hubs that anybody may run. Packets now fit the path they take, so large transfers get through networks that lose data. And two whole cars now run on Net, modelled computer by computer on a BMW M5 and a Mercedes E-Class. The bugs they found in Net are fixed for everybody. 0.51 and 0.52 nodes work together, except that a wrapped tool limited to certain callers refuses callers on 0.51: upgrade those first.*

## What's in it

- **Open meshes.** `net-mesh up --mesh <descriptor>#<root key>` joins a mesh and runs a node on it. There is no account, no invite and nothing to confirm. The same is one call in Rust, TypeScript, Python, Go and C.
- **Anybody can run a hub.** Hubs carry traffic for nodes that cannot reach each other. Nobody has to approve one, and a mesh goes on when the hubs it started with are gone.
- **Tools for strangers.** `net-mesh wrap --public` opens a tool to everybody on an open mesh, with limits on calls. Every other tool stays closed to them.
- **A private mesh beside it.** `--private` runs a mesh of your own on the same machine, with its own key and identity.
- **Callers prove who they are.** A wrapped tool now goes by the identity a caller has proven. **This applies to private meshes too. Read "How to upgrade" first.**
- **Two cars on Net.** 10 and 12 computers, about 150 sensors and actuators each, and about 200 services, in an example that you can run. They brake, lose computers, flood and restart, while Net checks every protected call.
- **Packets that fit.** A node finds the largest packet that each path takes. With 0.5% of the pieces lost, a transfer that failed every time now runs at 110 MB/s.
- **Calls limited to a part of the mesh.** A service can require that its caller is attached to a certain subnet.
- **Less traffic and faster protected calls,** and nodes that say goodbye when they stop.

**There is no public mesh of ours to join yet.** This release has what it takes to run one, and to run your own.

---

## Open meshes

Whoever runs an open mesh signs a **descriptor**, which lists its hubs, and publishes it with the root key. The guide is `start/join-a-mesh`.

| | |
|---|---|
| Join and run a node | `net-mesh up --mesh <descriptor>#<root key>` |
| Later | `net-mesh up --mesh <name>` |
| Offer the tools of an MCP server | `net-mesh wrap <name> --mesh <mesh>` |
| Use tools from an MCP client | `net-mesh mcp serve --mesh <mesh>` |
| Run a hub | `net-mesh up --mesh <mesh> --hub <host:port>` |
| Use a hub that somebody gave you | `--via <contact>` |
| Start a mesh | `net-mesh mesh descriptor sign` |

From a program: `join_open` in Rust and Python, `joinOpen` in TypeScript, `JoinOpenMesh` in Go and `net_org_join_open_mesh` in C. Programs and the command share what they joined.

- **You are visible.** Everybody can see what your node announces, the address it connects from, and the organization it belongs to. The command says so. Use a private mesh if that must not be known.
- **Hubs cannot read what they carry.** It is encrypted end to end.
- **Ordinary members carry for nobody,** except between two members of their own organization. `carry(false)` turns that off.
- **Organizations** can work together through hubs that accept everybody. Strangers get no session with their nodes. An organization can use only the hubs it lists, with `--no-hub-org`.

### What holds strangers off

The key of an open mesh is public, so it protects nothing. These rules take its place, on open meshes only:

- A node proves its id in its first message. Nobody takes the id of a member that is away. The clocks of two nodes may differ by five minutes.
- A hub is believed about other nodes only if you chose it, or if the node in question says that it uses that hub.
- No call goes out to a node that has not proven who it is.
- Each address has a share of a node's sessions, announcements, storage and handshakes, and so has each larger IPv6 network. Under a flood of forged addresses, a part of the handshakes and sessions is kept for those who receive at their address.

A flood that fills the link itself is still for your hosting provider to stop. What else remains is in `docs/internal/plans/PUBLIC_MESH_JOIN_PLAN.md`.

### Tools for everybody

`net-mesh wrap <name> --mesh <mesh> --public --no-credentials --force -- <server>`

**The server runs as you,** and a stranger can ask it for anything it can read or do. By default one caller gets 30 calls a minute, everybody together 300, and 16 run at once. The server gets a minimal environment instead of yours. `wrap` refuses a server with a credential in its arguments or its `--env`. It does not find one in a file.

A node can announce 256 tags and 128 KiB on an open mesh, which is enough for about 125 wrapped tools. Past that the announcement is refused.

---

## Two cars on Net

Cars are moving from a hundred small controllers to a few computers that share the work and have to trust each other. The new example `vehicle` builds two of them on Net: a BMW M5 (G90) and a Mercedes-Benz E-Class (W214). Each car is one organization, with a subnet for each domain and a protected service for each thing that a unit can read or do.

| | G90 | W214 |
|---|---|---|
| Computers on Net | 10 | 12 |
| Sensors and actuators behind them | 143 | 150 |
| Services | 188 | 202 |
| Calls that the design allows, all answered | 316 | 352 |
| Other calls, refused | 1,621 | 2,114 |

115 and 134 more calls get through, because units on one computer share its identity. With a node for each partition of a computer there are none.

**It drives, and things go wrong.** Seven scenarios cover braking in a corner, regenerative braking, a cockpit that resets, starting with the key, updating a parked car, the workshop, and a car with only half its software updated. Eleven faults kill nodes, cut cables, make a sensor flood and set a clock wrong. All end as the design says. On cables that lose packets, two answers came late.

| Measured on an M1 Max | |
|---|---|
| A unit with priority takes over the brakes | 1 to 5 ms |
| The unit that holds the brakes dies, and the next one holds them | 81 to 108 ms, of which the design waits up to 100 |
| A broken sensor sends about 38,000 values in 2 seconds | about 400 get onto Net, and no other call fails |
| A protected call from one domain to another, through the gateway | 0.2 ms at the median |
| A computer restarts and finds every service again | 44 to 47 ms at the median |
| One packet in 200 is lost on every cable | calls take longer, and none fails |

The first three rows were measured again on 0.52.0. The others are from Linux on 29 December, before the last changes to this release.

Run it from `net/crates/net` in a checkout, with `--car g90` or `--car w214`:

```bash
cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- --car g90 --scenario all
```

`--fault all` runs the faults. `sdk/examples/vehicle/linux.sh` gives each domain a network of its own, in Docker. A recorded run can be replayed, and decides the same again.

**This is a model, not a car.** It is built from public documents, and what those do not say is assumed and marked so in `g90.json` and `w214.json`. BMW and Mercedes-Benz have no part in it. The times are those of a laptop, and nothing here is evidence for a safety certificate. All measurements are in `docs/internal/performance/VEHICLE_TESTBED_SCENARIOS.md`.

The bugs it found in Net are fixed in this release, and most of the next two sections comes from it. What it showed to be missing is under "Not in this release".

---

## Packets that fit the path

Net filled packets up to 8 KB. On Ethernet that is six pieces, and one lost piece loses all of them. On Linux, enough of these losses made the kernel drop every large packet for up to 30 seconds.

A node now measures what each path takes, also through relays, and cuts anything larger into packets of its own. Only the one that was lost is sent again.

| A large update over gigabit cables on Linux, three runs each | 8 KB packets | Now |
|---|---|---|
| nothing lost | 116–117 MB/s | 112 MB/s |
| 0.5% lost | failed, 3 of 3 | 110–112 MB/s |
| 2% lost | failed, 3 of 3 | 108–110 MB/s |

- **It is on by default.** `find_datagram_size(false)` brings the old behaviour back, `max_datagram_bytes` sets the maximum, and `datagram_size_towards` says what was found. These are in Rust.
- **It costs processor time.** Bulk data with large events takes 3 to 4 times as much on networks with 1,500-byte frames. Calls cost the same.
- **Reliable calls over about 1 MB** could be refused for good, because a stream kept too few packets to send again. They now go through.

---

## Services, subnets and relays

- **`serve_org_from`** accepts calls only from callers attached to a subnet that you name. Others are refused before the body of a large request is taken in. A node stays in a subnet with `stay_in_subnet`, also after it reconnects or renews its credentials. These are in Rust, for unary calls.
- **Everything works through a relay** that works between neighbours: announcements, streams, heartbeats, and calls of any size.
- **A node that stops says so,** and calls to it fail at once.
- **A node can restart on its port at once.** For a millisecond or two after a shutdown, the next node on that port could fail with "already in use". It now waits up to a quarter of a second for the port.
- **A distant peer that crashes is noticed within seconds.** If a round trip to it took more than 250 ms, a node that keeps itself attached used to notice only after about 17 seconds. A busy machine could measure that much for a peer next door.
- **Lost announcements are repaired sooner.** On Linux, one lost packet could hide a service for minutes.
- **Asking for a channel that does not exist yet** no longer counts as a failed login. It could lock a caller out for 30 seconds.
- **Clocks may differ by up to 15 seconds** in protected calls and in discovery. A clock that was 20 ms ahead had every protected call refused.
- **Large protected requests may take their time.** All of one had to arrive within 30 seconds, which for 4 MiB needs about 1.2 Mbit/s. Now its first packet has to come in time, and the rest may take up to five minutes. A request of which nothing arrives for 40 seconds is dropped. This holds in the browser too.
- **`close_stream_gracefully`** in Rust closes a stream once everything on it has arrived.

| Measured on an M1 Max, one run each | Before | After |
|---|---|---|
| Datagrams per call | 3.6 | 2.1 |
| 10 calls at once | 29,300 calls/s | 35,700 calls/s |
| Median protected call in one organization | about 320 µs | about 120 µs |

A node now remembers which organization credentials it has verified. Expiry, revocations and withdrawals are still checked on every call.

---

## Bindings and MCP

- **Join, find, prove, call.** `ensure_session` and `prove_identity_to` are in Rust, Python, TypeScript (`ensureSession`, `proveIdentityTo`), Go (`EnsureSession`, `ProveIdentityTo`) and C (`net_org_ensure_session`, `net_org_prove_identity`). The `openmesh` example runs in all five.
- **`mcp serve` and the gateways** prove who they are by themselves, once for each connection.
- **A node that holds only a public key** panicked when a peer refused its reply channel. It now gets an error.
- **`up`, `wrap` and `mcp serve`** keep no queue of events that nobody reads.

---

## Version bump

Everything published moves to **0.52.0**: every manifest and pin, the Python bounds and the lockfiles.

---

## Breaking changes

**On the wire.** 0.51 and 0.52 nodes connect and call each other. New formats are used only between nodes that both know them. Open meshes need 0.52.

**Behaviour**

- **A wrapped tool that admits only its owner or listed callers** refuses a caller that has not proven its identity on this connection. `net-mesh mcp serve` of 0.51 does not do that. Code that calls such a tool directly must call `prove_identity_to` first, once for each connection.
- A node sends smaller packets, and more of them, on networks with 1,500-byte frames.
- Several acknowledgements may wait up to 2 ms to share a datagram. `with_shared_datagrams(false)` turns that off.

**Rust API**

- `AdmissionDenied` has a new variant, `CallerOutsideSubnets`. Exhaustive matches need an update.
- `AdmissionContext` has two new public fields, `verified` and `request_began`, and `request_began_ns` in the browser leaf. `AdmissionContext::new` is not affected.
- `OwnerScope::allows` in `net-mesh-mcp` takes the proven origin of the caller, or `None`.
- `ReliableStream::DEFAULT_MAX_PENDING` in the wire crate goes from 32 to 1,024, and `set_fragment_group` takes more arguments.
- New public fields in `MeshNodeConfig` break struct literals: `enable_shared_datagrams`, `max_datagram_bytes`, `find_datagram_size`, `public_psk`, `carry`, `hub_addr`, `sessions_per_source` and `max_sessions`.

The C ABI only grows. `NET_ORG_ABI_VERSION` goes from `0x0004` to `0x0005`, so rebuild Go and C programs against the new `libnet`.

---

## How to upgrade

Bump to 0.52.0 and rebuild. The minimum Rust version stays 1.101. Nodes can be upgraded one at a time, in this order if you wrap tools:

- **First whatever calls wrapped tools:** `net-mesh mcp serve`, the gateways, and your own programs, with `prove_identity_to` before the first call.
- **Then the nodes that run `net-mesh wrap`.** The other way round, a 0.52 tool refuses its own owner on 0.51.
- **Networks with little processor time to spare:** measure bulk transfers first. `find_datagram_size(false)` goes back to the old packets.
- **Rust struct literals:** use the constructors, or `..Default::default()`.

---

## Not in this release

- **A public mesh run by the project.** `--mesh public` is only a reserved name.
- **Open meshes:** revoking a hub's organization certificate does not reach other organizations by itself, so certify hubs for a short time. Nothing limits the bandwidth that a hub carries. A block list is read when a node starts. A node does not look for the nearest hub.
- **Load:** a hub has not been measured with thousands of members.
- **Rust only so far:** packet size settings, `serve_org_from`, `stay_in_subnet` and `close_stream_gracefully`.
- **Subnets** limit calls, not packets.
- **Versions of protected services** are not announced. A caller learns that a provider has another one only when it is refused.
- **Cheaper bulk data** on small frames, by sending many packets in one system call.

---

Released 2026-12-31.

## License

See [LICENSE](https://github.com/ai-2070/net/blob/master/net/crates/net/LICENSE-APACHE).
