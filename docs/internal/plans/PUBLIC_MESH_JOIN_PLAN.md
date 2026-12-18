# Joining the public mesh in one command

## Status

**Planned** (2026-12-18). No target release assigned. Branch
`LZL0/easy-mesh-join`. Nothing is built. Six decisions in "The design" are the
owner's and block the slices named beside them.

Everything in "The gap" comes from reading the code and docs on 2026-12-18.
Nothing was run. Code paths are relative to `net/crates/net/`; paths starting
`web/`, `docs/` or `.github/` are from the repository root.

## The goal

A person on a clean machine types one command and is on a mesh that already has
other nodes on it:

```sh
npx @net-mesh/cli up --mesh public
```

No token, no PSK, no peer address, no public key, no prompt. The same holds for
an agent host (`mcp serve --mesh public`) and for one SDK call in each language.
"Joined" means attached to a hub, visible in discovery, and able to make one
successful call. Slice 0 measures how far today's path is from that.

## The gap

**There is no public mesh for native nodes.**

- `DEFAULT_RELAY` is `None`, deliberately, until a relay is deployed
  (`cli/src/commands/enrollment.rs:43`). No default join target exists anywhere
  in the CLI or the SDKs.
- The project-run anchor at `anchor.ai2070.net` admits browsers only
  (`web/src/content/docs/reference/cli.md:198-220`). Its `--open-games` mode is
  the closest precedent: anonymous, rate-limited, no invite.

**The private join is two commands plus a secret, and each joiner needs an
operator.**

- The operator runs `up --enroll` and `invite create`. The device runs
  `join <token>`, types `YES` at a fingerprint prompt
  (`cli/src/commands/enrollment.rs`, `run_join`), and then runs `up`.
- A token is single-use. The service refuses a token that is not byte-identical
  to one recorded in the ledger (`sdk/src/enrollment/service.rs:4-10`), and the
  ledger holds 4096 records by default (`sdk/src/enrollment/store.rs:239`).
  Neither fits "anyone, any number".
- `wrap --joined` and `mcp serve --joined` need `up` stopped, because the join
  store has one owner (`cli/src/commands/joined.rs:13-16`).

**The join that works lives in the CLI, not the SDK.**

- `DeviceJoin` (redeem, verify, install) is in `net-mesh-sdk`
  (`sdk/src/enrollment/device.rs`). Building a mesh from an installed join and
  attaching direct-then-relay is CLI code (`cli/src/commands/joined.rs:77-128`,
  `attach_contact` in `cli/src/commands/enrollment.rs:1784`).
- The Node and Python bindings expose the older delegation invite
  (`InviteToken`, `JoinRequest`: `bindings/node/src/enrollment.rs:1-22`), not
  `netmesh-join_` tokens. A grep of `go/` for `netmesh-join` and `DeviceJoin`
  found nothing.
- The core quickstart still has the reader hand out a PSK, a peer public key,
  an address and a role (`web/src/content/docs/start/quickstart.md:264-361`).
  The wrap guide asks for `--node-addr`, `--node-pubkey` and `--psk-hex`
  (`web/src/content/docs/guides/wrap-mcp-server.md:19-25`).

**Possessing the PSK is treated as being trusted.**

- A native session has no tenant and "meets everyone"
  (`src/adapter/net/rtc/admission.rs`, `tenants_may_meet`).
- ANCHOR-01 in `docs/internal/misc/BUG_AUDIT_2026_11_14.md:2695` is this
  problem on the anchor. It is partly fixed: the anchor's native socket now
  binds loopback by default. The root cause "needs a separate PSK or native
  enrollment, which is a protocol change" (same file, line 4155).
- Several findings in that audit were qualified with "needs the genuine PSK".
  On a public mesh every stranger has it.
- V3 rules out a well-known PSK for `up`
  (`docs/internal/plans/NET_CLI_PLAN_V3.md:195-200`).

**Two things that are not gaps**, checked because they looked like ones:

- Devices attached only to a hub can discover and call each other. That landed
  as S6 on 2026-09-25 (`NET_CLI_PLAN_V3.md:4247-4327`, witnesses in
  `tests/capability_multihop.rs`). The enrollment journey README still says they
  cannot (`cli/tests/fixtures/enrollment/README.md:153`). That line is stale.
- The CLI already ships as `@net-mesh/cli` on npm and `net-mesh-cli` on PyPI
  (`.github/workflows/release-npm-cli.yml`, `release-pypi-cli.yml`). The start
  and install pages do not mention either.

## The design

### An open mesh is joined with a public descriptor, not an invite

Any scheme that hands the PSK to whoever asks makes the PSK public. So the
design says so: an **open mesh** is a trust domain whose join material is a
signed, non-secret **mesh descriptor**.

A descriptor carries:

- the trust-domain name and id;
- the PSK, which in an open mesh identifies the network and authenticates
  nobody;
- one or more hub contacts (address, Noise key, node id) and a relay locator;
- a serial, a not-after time, and a signature by the mesh root key.

The root key stays offline, as every V3 root does. A joiner verifies the
signature against a pinned root fingerprint, keeps the highest serial it has
seen, and refuses a lower one. The **public mesh** is the one open mesh whose
root fingerprint, bootstrap descriptor and refresh URL are compiled into the
binaries. The refresh is fetched over HTTPS and trusted only through the pinned
key, so the web host cannot redirect joiners.

Running your own open mesh is the same feature with your own descriptor, as
running your own anchor is today.

Alternatives considered:

- **Open redemption through the enrollment ledger.** It reuses `DeviceJoin`
  unchanged. Rejected: the ledger is single-use and bounded, and the ceremony
  implies a gate that does not exist, since any redeemer leaves with the PSK.
- **A per-visitor credential endpoint, as the anchor has.** Rejected for the
  same reason, and it makes every native join depend on an HTTPS service.
- **Per-identity admission at the hubs** (native ingress starts provisional and
  is promoted by enrollment, as RTC ingress is today). This is the root-cause
  repair ANCHOR-01 names. It gives bans and per-identity budgets. It does not
  give confidentiality, because strangers can still enroll. It is a protocol
  change, so it is slice 8, design only.

### What membership grants

Connectivity, and discovery of what other members announce. Nothing else.
Providers stay owner-only, as `wrap` is today. Slice 1 proves this against
every surface a PSK-holding session can reach, and that slice gates deployment.

### Command surface (proposed; final names at slice 4)

- `net-mesh mesh descriptor sign | inspect`: offline, with the root key.
- `net-mesh up --mesh-descriptor <file>`: run a hub of that open mesh.
- `net-mesh join <descriptor file or URL>#<root fingerprint>`: join an open
  mesh. `net-mesh join public` joins the compiled-in one, with no prompt.
- `net-mesh up --mesh <name>`: join if not yet joined, then run. Running it
  again just runs. This is the line for a service file.
- `wrap --mesh <name>` and `mcp serve --mesh <name>`: the same for a provider
  or a consumer, each under its own state directory and identity, so they run
  beside `up`.
- `up --join <token>`: the same fold for private tokens.

The word is `--mesh`, not `--public`. `MCP_BRIDGE_PLAN.md:105` reserves
`--public` for exposing a tool to strangers, which is a different act.

### Decisions for the owner

1. **Accept a well-known PSK for named open trust domains.** This is an
   exception to the V3 rule. Recommended: yes, with a guard that a profile with
   a private PSK can never adopt an open mesh's PSK or the reverse. Blocks
   slice 2.
2. **Membership grants connectivity and discovery only.** Recommended: yes.
   Blocks slice 1.
3. **Descriptor now, per-identity admission later.** Recommended: yes. The
   exposure audit is needed either way, and the descriptor path ships the
   one-command join sooner. Blocks slice 5.
4. **A separate identity per mesh by default**, so a device's private identity
   never appears on the public mesh. Recommended: yes. Blocks slice 3.
5. **Hosting.** Hub and relay hostnames, regions, who holds the root key, and a
   cost ceiling for relay bandwidth. No recommendation; blocks slice 5.
6. **Something to call.** A project-run demo capability on the hubs, so the
   first command ends in a successful call. Recommended: yes. Exposing members'
   own tools to strangers stays out of scope. Blocks slice 5.

## The slices

Each slice leaves the tree working. Slices 2 to 4 are built against a local
open mesh and need no public deployment.

**Slice 0: baseline and stale facts.** Time today's private join on two real
machines from a clean install to the first successful call, and count commands,
pasted values and prompts. Fix the stale line in the enrollment README.
*Proof:* the numbers and the exact commands, recorded here.

**Slice 1: the stranger matrix.** A test node that holds the PSK and a hub's
key, and nothing else, tries every surface of a default `up`, `wrap` and
`mcp serve` node: channels, nRPC services, capability announcement and query,
transfers, daemons and placement, MeshDB, admin and ICE, aggregator RPC, subnet
gateways, and use of a member as transit. Re-read each 2026-11-14 audit finding
whose guard was "needs the PSK". Each surface is refused, closed by default for
a node in an open domain, or recorded as a decision.
*Proof:* a new `tests/public_stranger.rs`, pinned in `ci.yml`, with one inverse
mutation per surface that turns it red.

**Slice 2: the descriptor.** A descriptor type in `net-mesh-sdk`: sign, verify,
encode, serial rollback refusal, expiry. The offline CLI verbs.
*Proof:* unit tests for a forged signature, a lower serial, an expired
descriptor and a wrong pinned root.

**Slice 3: join and attach in the SDK.** Move "build a mesh from an installed
join and attach direct-then-relay" out of the CLI into `net-mesh-sdk`, and add
the open-mesh join beside it. The CLI calls the SDK.
*Proof:* `cli/tests/enrollment_workflow.rs` stays green unchanged, and a new SDK
test joins a local open mesh.

**Slice 4: the one command.** `join <descriptor>`, `up --mesh`, `up --join`,
`wrap --mesh` and `mcp serve --mesh`.
*Proof:* a new CLI test with one hub and two clean state directories. Each
device runs one command; one calls a capability on the other through the hub; a
second run of the same command joins nothing new. A provider and a consumer run
beside `up` on one machine.

**Slice 5: the public mesh exists.** Deploy hubs and a relay, set
`DEFAULT_RELAY`, compile in the public descriptor, add the demo capability.
Measure the hubs under a flood of strangers and bound what they hold.
*Proof:* a `natsim-enroll` row where a device behind NAT joins the open mesh
through the relay, a recorded load measurement with its command, and a runbook
that includes the kill switch (a higher-serial descriptor with a new PSK).

**Slice 6: one call in each SDK.** A join-public call on the Rust `Mesh`, then
forwarders in TypeScript, Python and Go, sharing the CLI's state layout.
*Proof:* each SDK's own test joins a local open mesh, and a skills example that
CI executes.

**Slice 7: docs and acceptance.** A start page that opens with the one command,
the CLI on the install pages, the wrap guide's prerequisite rewritten, the CLI
reference, and the release note.
*Proof:* `bun run check`, and slice 0's measurement repeated on a clean machine
against the deployed mesh.

**Slice 8: per-identity admission at hubs.** Design only, as a `_DESIGN.md`.

## Risks

- **A stranger reaches something a member assumed was private.** Slice 1 gates
  deployment. Fallback: ship slices 2 to 4 for self-run open meshes and hold
  slice 5.
- **Hub or relay abuse, or bandwidth cost.** `MeshNodeConfig` has per-peer and
  auth-failure limits (`src/adapter/net/mesh.rs:3669-4128`); whether they hold
  against strangers is unmeasured until slice 5. Fallback: the kill switch, and
  slice 8.
- **The root key is compromised.** New joiners could be pointed at a hostile
  mesh. The key is offline and pinned; rotating the pin takes a release.
- **A compiled-in descriptor goes stale in old binaries.** The refresh URL and a
  long not-after cover moved hubs. A PSK change strands binaries that cannot
  refresh.
- **Bindings wrap the core node, not `net_sdk::Mesh`** (AGENTS.md). Slice 6 may
  need more than a forwarder. Fallback: ship Rust and the CLI first.
- **Nothing to call.** A mesh of owner-only providers looks empty to a
  newcomer. Decision 6 covers the first call only.
- **Privacy.** Hubs and peers see a member's address, and announcements are
  public. Decision 4 limits linkage; the docs must say the rest plainly.
- **State directories are permission-gated differently on Windows.** New state
  paths need the `windows-security-tests` job to cover them.

## Not in scope

- Exposing a member's tools to strangers (`--public` in `MCP_BRIDGE_PLAN.md`),
  and paid access.
- Implementing per-identity admission. Slice 8 is its design.
- A PSK-free wire mode.
- Short codes, QR or landing pages for private invites.
- Moving the bindings onto `net_sdk::Mesh`.
- Browser and mobile joins. The anchor covers browsers.
- LAN discovery.
