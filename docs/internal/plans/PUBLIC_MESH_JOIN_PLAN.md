# Joining the public mesh in one command

## Status

**In progress** (planned 2026-12-18). No target release assigned. Branch
`LZL0/public-net`, PR #1845. Slices 1 to 4, 6 and 8 to 12 are built; what each leaves
open is said there. Slice 7 is written, except what needs a deployed mesh. Slices 0
and 5 are not started. Of the ten decisions in "The design",
the owner settled 7 to 10 on 2026-12-28 and then said to start, which is taken as
accepting the recommendations of 1 to 4 and 6. Decision 5, hosting, is open and
blocks deployment.

Everything in "The gap" comes from reading the code and docs on 2026-12-18.
"The spike" was run on 2026-12-28, at the core `MeshNode` level over loopback.
On the same day two private meshes were run side by side on one machine
("A private mesh in parallel"). Nothing else was run. Code paths are relative to
`net/crates/net/`; paths starting `web/`, `docs/` or `.github/` are from the
repository root.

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

Joining is the first half. The mesh should then be a place, not an access
network: anyone can put something up (slice 9), private organizations live on
the same network as everyone else (slice 10), and no single operator owns the
hubs (slice 11). Whoever wants none of that to be visible runs a private mesh
beside it (slice 12).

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

## The spike: an organization on a public hub

The question: can an organization's node, with its default `Members` policy,
sit on a hub that accepts strangers? The hub belongs to an organization of its
own and accepts anyone; the node lists that organization as a partner. The
tests are `tests/public_hub.rs`, seven of them, green in three
consecutive runs.

**It works, with no protocol change.**

- A colleague on the same hub, or on a second hub linked to the first, finds an
  owner-scoped service and calls it over a relayed session.
- A stranger and a member of a rival organization are refused a session,
  through the hub and directly. They never see the service's name.
- The hub itself has a session and can still call nothing. Neither can another
  member of the hub's organization.
- Without the partner entry the node refuses the hub. With
  `--accept-non-members` instead, the stranger gets a session and is stopped
  only by call admission.

**What it also showed.**

- **An organization's nodes are visible as its own.** Every stranger can read
  the owner organization from the public announcement. Sealed discovery cannot
  be had without it: one switch controls both
  (`sdk/src/org/provision.rs`, `install_authority`).
- **A node that has not announced cannot reach past its own hub.** The far hub
  has no route back, so the handshake answer is lost and the caller sees
  `handshake timeout`. This hits a newcomer who only consumes, and it hides the
  reason when a stranger is refused.
- **A partner entry trusts the hub operator's root key.** Whoever that key
  certifies gets a session with the node.
- **A hub run by someone else is refused** until its organization is listed too,
  or the project certifies it. Both ways work, together or alone: a node that
  lists only the operator refuses the project's hubs.

Not covered: the CLI path, real NATs, the blind relay, and load.

## What a stranger can do

Slice 1, 2026-12-29. A stranger has the public key and an identity it just made.
"Run" means a test does it; "read" means it comes from reading the code only.

**Fixed.** Both rested on a node id or an origin, which are what a peer says about
itself. The session authenticates neither.

| What a stranger could do | Fix | Witness |
|---|---|---|
| Run an owner-only `wrap` tool and read the answer, with the *public* key of a caller that `--allow` names. Run against `net-mesh wrap`, with an unmodified library. | A handler gets `RpcContext::proven_caller`, set only by a signed proof on the session that carries the call. `wrap` goes by that. The gateway gives the proof by itself. | `cli/tests/open_mesh.rs`, `tests/public_stranger.rs` |
| Connect to a consumer under a provider's node id, and receive the arguments of calls to a tool that the user approved. Run at the core level. | `MeshNodeConfig::public_psk`, set on every open mesh: calls go only over a session that authenticates the provider. Without one nothing is sent. | `tests/public_stranger.rs` |

**Fixed since**, by parts 1 and 2 of
[`OPEN_MESH_ADMISSION_DESIGN.md`](OPEN_MESH_ADMISSION_DESIGN.md), on open meshes only.

| What a stranger could do | Fix | Witness |
|---|---|---|
| Take the node id of a member that is not connected, which cut the member off there. | A handshake that does not prove its node id is refused. | `nobody_gets_in_under_the_id_of_another`, `a_copied_handshake_does_not_keep_its_owner_out` |
| Draw routes to itself. | A node believes only the hubs it chose, and its colleagues. | `a_node_hears_of_others_only_from_a_hub_it_chose` |
| Send traffic through an ordinary member. | Only hubs carry, and a member between two members of its own organization. | `a_member_carries_only_from_one_colleague_to_another` |
| Have a node send UDP packets to an address of the stranger's choice. | Introductions count only from a chosen hub or a colleague, and only for the address that the other node signed. | `on_an_open_mesh_only_a_chosen_hub_introduces_to_a_signed_address` |

**Fixed since**, by parts 3 and 4 of the design, on open meshes only.

| What a stranger could do | Fix | Witness |
|---|---|---|
| Fill memory with sessions under any number of identities. | 64 sessions for each IPv4 address or IPv6 /64, and a total of 16,384 on a hub and 1,024 elsewhere. A full node refuses newcomers and closes nobody's session. | `one_address_does_not_use_up_a_node`, `a_thousand_identities_at_one_address_leave_room_for_others` |
| Fill memory with announcements, which outlive a session. | 128 live publishers for each address, 16,384 in all. One publisher may have 256 entries of 128 KiB together; all of them 256 MiB. One new version a second. | unit tests in `publishers.rs` |
| Use up the handshake budget with forged addresses, so that nobody can join. | Half of the budget is kept for those who prove with a cookie that they receive at their address. | `a_newcomer_gets_in_during_a_flood_of_forged_addresses` |
| Fill the queue of inbound events. | `up`, `wrap` and `mcp serve` keep none. | `a_node_that_reads_no_events_keeps_none` |

**Fixed after a second review**, 2026-12-30.

| What went wrong | Fix | Witness |
|---|---|---|
| A call went to a peer that `accept` had taken at its word. | No call goes out, of any kind, over a session on an open mesh whose peer has not proven its node id. | `a_call_does_not_go_to_a_peer_that_only_says_who_it_is` |
| `--mesh <name> --state-dir <dir>` used whatever mesh the directory was on. | The name, the root and the source have to match. | `a_state_directory_is_not_used_for_another_mesh` |
| The name of a private mesh with a new directory started a node of the profile, with its identity and relay. | Refused, unless the directory is marked as private. | `a_private_mesh_does_not_start_in_an_unmarked_directory` |
| `wrap --public` took a server with a secret in `NAME=value` or in a header. | Both are looked for, in every argument. A secret in a file is still not seen. | `a_public_server_shows_no_credential` |
| A failed fetch chose any mesh of the same root. | Only the one that was joined from that address. A bad answer counts as a failed fetch. | `a_failed_fetch_does_not_choose_another_mesh` |
| A member could not start again with an expired descriptor. | It can; newcomers are refused. | `a_member_starts_again_after_its_descriptor_expired` |
| With several hubs, a dead direct address left the relay no time. | The direct attempt gets half of a hub's share, and later rounds give each hub 10 s. | `a_short_wait_still_reaches_a_hub_through_its_relay` |
| Node and Python could not join through a relay. | `nat-traversal` reaches the SDK. | does not compile otherwise |
| The gateway proved its identity again on every call. | Once for each session. A proof that failed is offered again after 30 s. | `an_identity_is_proven_again_to_a_provider_that_forgot` |

**Fixed after a third review**, 2026-12-30.

| What went wrong | Fix | Witness |
|---|---|---|
| `wrap --public` took a secret in the value of an `--env`, and a token alone in an address. | Values are looked at like arguments, and every address in them. Over HTTP anything before the `@` counts. | `a_public_server_shows_no_credential` |
| A hub with an IPv6 address listened on IPv4, and a member did not call it from IPv6. | Both bind by the address of the hub. | `an_ipv6_hub_is_reached_without_a_bind_option` |
| A provider that heard nothing for a while forgot who a caller is, and the caller did not say it again. | `prove_identity_to` always proves. The gateway does it again when it is refused as unknown, at most every 30 s. | `an_identity_can_be_proven_again_on_the_same_session` |
| A member asked for a new descriptor at the address it first joined from. | At the last one that it was given. | `a_member_remembers_where_its_descriptor_moved_to` |
| A long-lived announcement outweighed a newer one that named another hub. | They are ordered by when they were made. | `what_a_node_said_last_about_its_hubs_counts_until_it_expires` |
| An announcement for decades kept its place among the publishers. | A day at most. | `nobody_is_a_publisher_for_longer_than_a_day` |
| One sender used up the handshakes that a hub passes on to a member. | 8 a second from one address to one node, of 64. The answer to one that was passed on does not count. | unit tests in `carried.rs` |
| A flood of forged addresses kept out newcomers behind a hub. | What comes through hubs has a budget of its own. | `a_flood_leaves_room_for_newcomers_behind_a_hub` |
| One IPv6 customer has many /64s. | A /56 has 4 times the share of a /64, and a /48 8 times. Also for publishers, their bytes and passed-on handshakes. | `an_ipv6_customer_with_many_networks_does_not_fill_a_node` |
| Sixteen addresses filled the store of capabilities. | 2 MiB for each address, of 256. | `the_publishers_of_one_source_share_its_bytes` |
| The first 64 hubs that a member heard of kept out all later ones. | One that was never reached gives way after ten minutes. | `many_new_hubs_come_after_the_one_that_works_and_survive_a_restart` |
| A copied handshake opened a session at a node that was restarted. | The proof of a node id is dated, and good for five minutes. | `a_copy_of_an_old_handshake_opens_nothing_after_a_restart` |
| `attach` went on believing every hub that it remembered. | Only the one it is attached to, and those that were chosen. | read |
| `up --private --join` took the key of an open mesh. | Refused before the invite is redeemed. | `a_private_mesh_takes_no_public_key_and_no_shared_identity` |
| A call that timed out made room for another while the server still worked on it. | It counts until the server answers, or for another 60 s. | `a_call_that_was_given_up_is_held_until_the_server_answers` |

**Fixed after a fourth review**, 2026-12-30.

| What went wrong | Fix | Witness |
|---|---|---|
| Slow handshakes from forged addresses took every session of a node, for 15 minutes each. | Once half are taken, a newcomer has to answer a cookie. | `forged_addresses_do_not_take_every_place` |
| A copy of an organization's announcement from a peer that is not believed made the hub's own copy a duplicate. | Belief comes before the record of duplicates. | `a_copy_from_somebody_not_believed_keeps_nobody_elses_out` |
| A forged handshake used up the allowance for an answer that was passed on. | Only the node that was asked can use it. | `an_answer_gets_through_when_nothing_else_does` |
| A publisher with more than others keep on an open mesh was partly invisible, and was not told. | The announcement is refused with the reason: 256 tags, 128 KiB. | `what_an_open_mesh_does_not_keep_is_not_announced` |
| A node without a network forgot its hubs. | A round in which nobody answers counts against none of them. | `a_node_that_is_offline_forgets_no_hub` |
| A hub with no room for an address was not tried through its relay. | It is. Other refusals are final as before. | `a_hub_with_no_room_for_an_address_is_reached_through_its_relay` |
| One broken descriptor on disk stopped the commands for other meshes. | That one is passed over, with a warning. | `a_broken_descriptor_does_not_stop_other_meshes` |

What remains:

- A flood that fills the link itself. That is for the hosting provider.
- Somebody with many addresses can fill a hub up to its totals. Nobody who is
  connected loses the connection.
- Somebody who forges the address of a member's hub can delay *new* sessions that
  come to that member through the hub. Existing ones and direct ones go on.
- Whoever holds an IPv6 /48 can answer cookies from very many addresses, and with
  that use up the half of the handshake budget that is kept for newcomers.
- A copy of a handshake that is less than five minutes old opens a dead session in
  its owner's name at a node that was just restarted. It ends when the owner
  connects. The clocks of two nodes on an open mesh may differ by five minutes.
- A server that works on a call for more than 60 s after it was given up is asked
  for more than 16 at once.
- A hub that listens on IPv6 does not call hubs at IPv4 addresses, or the reverse.
  A name with both kinds of address gets past that; so does a third hub that both
  can reach.
- A program that uses the SDK and reads events keeps up to 64 MiB of them, from
  anybody. `inbound_queue_bytes(0)` closes the queue.

Services that decide on `session_peer` have the same weakness once somebody turns
them on: the operator lists of the aggregator registry and blob transfer, and the
task owner of A2A. They are off in all three commands. They should move to
`proven_caller` before they are used on an open mesh.

**Closed.** Channels that nobody opened and the reply channels of others (run).
Blob transfer, MeshDB, replication, migration and daemons, sensing, subnet
admission, aggregator and admin RPC: no handler, or no authority to accept
anything, in all three commands (read).

**By design.** Announcing under one's own identity, reading what others announce,
and relaying through a hub.

A caller that uses neither the gateway nor `mcp serve` must now prove itself before
it calls an owner-only tool: `prove_identity_to` in Rust and Python,
`proveIdentityTo` in Node, `ProveIdentityTo` in Go. This also applies to
private meshes.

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
- the organization id that certifies the hubs, so that an organization's node
  can list it as a partner;
- a serial, a not-after time, and a signature by the mesh root key.

The root key stays offline, as every V3 root does. A joiner verifies the
signature against a pinned root key, keeps the highest serial it has
seen, and refuses a lower one. The **public mesh** is the one open mesh whose
root key, bootstrap descriptor and refresh URL are compiled into the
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
Providers stay owner-only by default, as `wrap` is today; slice 9 adds an
explicit way to open one. Slice 1 proves this against
every surface a PSK-holding session can reach, and that slice gates deployment.

### Two ways to trust a hub

An organization's node accepts a hub by the hub's organization. Both ways stay
open, and neither needs the other:

- **Certified by the project.** The descriptor names the project's hub
  organization, and joining lists it. One entry covers every hub the project
  certifies.
- **Listed directly.** The operator runs the hub under its own organization, and
  the node's operator adds that with `--partner-org`, which repeats. The
  project has no say in it.

The project's entry is a default that can be dropped, so an organization can use
only the hubs it chose. A node with no organization can use any hub.

### A private mesh in parallel

On the public mesh an organization's nodes are visibly its own. An organization
that cannot accept that runs a **private mesh** beside it: its own PSK, its own
identities, its own hubs. It is **off by default**: `up --mesh <name> --private`. Joining the public mesh never
creates or joins one, and nothing crosses between the two.

Two `up` processes with separate `--state-dir` already ran side by side. Slice 12
added what was missing:

- **No relay unless the command line names one.** Neither the profile's nor
  `DEFAULT_RELAY` is used. A relay would learn the addresses of the mesh.
- **No shared identity.** `--identity` is refused and the profile's is ignored.
- **No public key.** A PSK that an open mesh known here has published is refused,
  for this and for every other node that is given one.
- **A short way to ask for it**, and `node status --all`, which shows every mesh.

The state directory is marked, so the mesh stays private when it is started by
`--state-dir` alone.

It hides the organization from the public mesh. It does not hide the machine:
both meshes use its address.

### Command surface

- `net-mesh mesh descriptor sign | inspect`: offline, with the root key. Built.
- `net-mesh mesh hub-contact`: what a hub is called in a descriptor. It has to
  exist before the first descriptor does. Built.
- A hub is a node that the descriptor lists: `up --mesh` with a fixed `--bind`.
  It needs no command of its own. Built.
- `net-mesh join <descriptor file or URL>#<root key>`: join an open mesh. The
  root is the whole key (64 hex characters): `fingerprint()` is 64 bits, too
  short to pin. `net-mesh join public` joins the compiled-in one, with no prompt.
- `net-mesh up --mesh <name, or descriptor#root key>`: join if not yet joined,
  then run. Running it again just runs. This is the line for a service file.
  Built, except that no `public` mesh is compiled in; the name is reserved.
- `wrap --mesh <name>` and `mcp serve --mesh <name>`: the same for a provider
  or a consumer, each under its own state directory and identity, so they run
  beside `up`.
- `up --join <token>`: the same fold for private tokens.
- `up --mesh <name> --private`: start a private mesh of your own beside the
  others, with no relay unless `--relay` names one.

The word is `--mesh`, not `--public`. `MCP_BRIDGE_PLAN.md:105` reserves
`--public` for exposing a tool to strangers, which is a different act: slice 9.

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
   first command ends in a successful call. Recommended: yes. Blocks slice 5.
7. **May a member open a tool to strangers?** *Decided: yes*, as an explicit
   `--public`. This plan first ruled it out; a mesh with nothing to call gives
   nobody a reason to return. Slice 9.
8. **Who certifies a community hub?** *Decided: both paths stay*, the project's
   certificate and a direct entry for the operator. That is for organizations,
   which refuse hubs they do not know. *Decided 2026-12-30:* anyone may run a hub,
   as on an open internet, and nobody has to certify one. Slice 11.
9. **Is it acceptable that an organization's nodes are publicly its own?**
   *Decided: yes, documented plainly.* The owner certificate stays tied to
   sealed discovery. Full label privacy is what a private mesh is for. Slice 10.
10. **Private meshes in parallel.** *Decided: supported as an option, off by
    default.* Slice 12.
11. **May members carry traffic for others?** *Decided 2026-12-30: not for now, and
    the setting exists.* Between members of the same organization they do.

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
*Built:* every hole that was found is fixed, each with a test ("What a stranger can
do"). *Not done:* the surfaces listed there as closed are mostly closed by reading,
and still need tests of their own. The memory that 10,000 identities take on a hub
has not been measured; the limits are counts and sizes that follow from the code.

**Slice 2: the descriptor.** A descriptor type in `net-mesh-sdk`: sign, verify,
encode, serial rollback refusal, expiry. The offline CLI verbs.
*Proof:* unit tests for a forged signature, a lower serial, an expired
descriptor and a wrong pinned root.
*Built:* `sdk/src/enrollment/descriptor.rs` and `cli/src/commands/mesh.rs`, with
`sdk/tests/enrollment_descriptor.rs` and `cli/tests/open_mesh.rs`.

**Slice 3: join and attach in the SDK.** Move "build a mesh from an installed
join and attach direct-then-relay" out of the CLI into `net-mesh-sdk`, and add
the open-mesh join beside it. The CLI calls the SDK.
*Proof:* `cli/tests/enrollment_workflow.rs` stays green unchanged, and a new SDK
test joins a local open mesh.
*Built:* `sdk/src/enrollment/attach.rs` (moved) and `open_mesh.rs`, with
`sdk/tests/enrollment_open_mesh.rs`. Attaching announces the node first, because
the spike showed that a node which never announced cannot be answered from beyond
its own hub. An expired descriptor is refused when joining; a node that already
joined keeps running on the hubs it knows.

**Slice 4: the one command.** `join <descriptor>`, `up --mesh`, `up --join`,
`wrap --mesh` and `mcp serve --mesh`.
*Proof:* a new CLI test with one hub and two clean state directories. Each
device runs one command; one calls a capability on the other through the hub; a
second run of the same command joins nothing new. A provider and a consumer run
beside `up` on one machine.
*Built:* `cli/src/commands/open_mesh.rs`, with four tests in
`cli/tests/open_mesh.rs`. The provider runs beside `up`; the consumer is on
another device. State lives in `nodes/<profile>@<name>.<root prefix>`, with
`wrap` and `mcp serve` under `roles/` in it. The descriptor is fetched again only
when a command names its address, so a running node learns of a new PSK or hub
list at its next start. The CLI now links an HTTPS client (`reqwest`, already in
the lockfile for `net-payments`).

**Slice 5: the public mesh exists.** Deploy hubs and a relay, set
`DEFAULT_RELAY` without applying it to a `--private` mesh, compile in the public
descriptor, add the demo capability.
Measure the hubs under a flood of strangers and bound what they hold.
*Proof:* a `natsim-enroll` row where a device behind NAT joins the open mesh
through the relay, a recorded load measurement with its command, and a runbook
that includes the kill switch (a higher-serial descriptor with a new PSK).

**Slice 6: one call in each SDK.** A join-public call on the Rust `Mesh`, then
forwarders in TypeScript, Python and Go, sharing the CLI's state layout.
*Proof:* each SDK's own test joins a local open mesh, and a skills example that
CI executes.
*Built:* `Mesh::join_open` in `sdk/src/enrollment/local.rs`, which the CLI now uses
as well, so a program and the command line share what they joined. `joinOpen`,
`join_open`, `JoinOpenMesh` and `net_org_join_open_mesh` (C ABI 0x0005) forward to
it. A program finds the others through its hub but has a session with none of them,
so each language also got `ensure_session`. The tests and the `openmesh.*` example
start their hub with `sdk/examples/open_mesh_hub.rs`. No name is compiled in, so
there is no join-public call until slice 5.

**Slice 7: docs and acceptance.** A start page that opens with the one command,
the CLI on the install pages, the wrap guide's prerequisite rewritten, the CLI
reference, and the release note.
*Proof:* `bun run check`, and slice 0's measurement repeated on a clean machine
against the deployed mesh.
*Written:* `start/join-a-mesh.md`, whose commands were run as printed on one machine,
and the other pages. The release note is a draft below, because the next release has
no version or codename. *Not done:* the measurement, which needs a clean machine and
a deployed mesh.

**Slice 8: per-identity admission at hubs.** Design only, as a `_DESIGN.md`.
Slices 9 and 11 make it more urgent, and slice 1 found that deployment needs it.
It has to cover every open row of "What a stranger can do".
*Written:* [`OPEN_MESH_ADMISSION_DESIGN.md`](OPEN_MESH_ADMISSION_DESIGN.md). It
finds that the proof of a node id already exists in the handshake as the restart
proof, and that all of it should be in the first release that has open meshes. It
has three decisions for the owner.

**Slice 9: put something up.** `wrap --mesh <name> --public`: any member may
call the tool. Refused for a server that holds credentials or whose credential
status is unknown. Per-caller and total call limits are on by default. Needs
slices 1 and 4. Paid access comes later, on `net-payments`.
*Proof:* a CLI test where a stranger calls a public tool, is refused the
owner-only tool beside it, and is throttled at the limit; the credentialed
server is refused at start.
*Built.* The limits belong to the publication, so its tools share them: 30 calls a
minute from one caller, 300 in all, 16 at once (2 of one caller), 60 s each. The
total is what holds, since identities cost nothing. "Unknown" is what detection says
of almost every server, so the owner has to add `--no-credentials --force`; that does
not outweigh a credential in plain sight. The server gets a minimal environment, not
the shell's. Switching off the limiter or the credential check turns the tests in
`cli/tests/open_mesh.rs` red.
*Left open:* asking a public provider to describe its tools is not limited. The
language bindings can publish to any caller (`allowAnyCaller`) but without these
limits.

**Slice 10: organizations on the public mesh.** Joining an open mesh from an
adopted node lists the descriptor's hub organization as a partner, keeps the
`--partner-org` entries it was given, and never turns on `--accept-non-members`.
It says at every start that the node's organization is public, and names the
private mesh as the alternative. `--no-hub-org` drops the descriptor's entry. Needs
slice 4.
*Proof:* `tests/public_hub.rs` stays green, and a CLI test with
one hub, two members and a stranger.
*Built*, with that test in `cli/tests/open_mesh.rs`; opening the policy turns it red.
Each `wrap` and `mcp serve` has an identity of its own, so each has to be adopted.
`wrap --public` is refused on an adopted node that accepts only members, since no
stranger could reach the tool.

**Slice 11: anyone can run a hub.** Nobody approves one. The descriptor is first
contact only.

- *Running one:* `up --mesh <mesh> --hub <host:port>`. The node
  carries for everybody and says in its signed announcement that it is a hub and
  where. It attaches to the descriptor's hubs like any member, and to the other
  hubs it hears of, so that no hub is needed for two others to reach each other.
- *Whom to believe:* a member names the hubs it is attached to in its own signed
  announcement. A node takes a way to N from a hub it did not choose only when N
  itself names that hub. A hub that lies can drop what it was given to carry. It
  cannot draw anybody's traffic to itself.
- *Using one:* a node tries the hubs its user named (`--via <contact>`), then the
  descriptor's, then those it remembers: the ones it was attached to before, the
  longest known first, so that somebody who announces a thousand hubs gets behind
  the honest ones. It remembers 64 on disk, so the mesh outlives the project's
  hubs, and forgets one that did not answer three times.
- *Between hubs:* a hub keeps a session with up to eight others and believes them
  only about nodes that name them. Eight times what an address may have fits
  through each.
- *Organizations:* a node of an organization is refused by, and refuses, hubs whose
  organization it does not list. It goes on to the next one.

*Built.* Core: `hubs.rs`, `carriage.rs`, `publishers.rs`. SDK: `hub_book.rs` and
`HubLink`. CLI: `up --hub`, and `--via` on `up`, `join`, `wrap` and `mcp serve`.

| What was to be proven | Witness |
|---|---|
| Hubs of two operators connect their members, and one that lies between them gets nothing | `hubs_of_two_operators_carry_for_the_nodes_that_name_them` |
| Two hubs that no descriptor lists find each other, and serve a newcomer when the listed one is gone | `unlisted_hubs_find_each_other_and_do_without_the_listed_one` |
| The same through the CLI, with a tool called from behind the other hub, and a restart without the listed one | `anybody_runs_a_hub_and_the_mesh_outlives_the_listed_one` |
| Somebody who announces many hubs comes after one that worked | `many_new_hubs_come_after_the_one_that_works_and_survive_a_restart` |

The second one found that a hub dropped the pingwaves of peers that attached by a
routed handshake, as the SDK and CLI do. Routes between the members of two hubs then
lasted 90 s, and announcements came every 150 s. Fixed on open meshes. A private mesh
with several hubs has the same gap, and is unchanged.

*Not built:*

- Revoking a certified hub does not reach other organizations' nodes by itself.
  Revocations of another organization travel with its members' calls, and a hub makes
  none. Its operator can push one, to nodes that name that organization in
  `--require-fresh-revocations`. Until then the certificate's expiry is what ends it,
  so certify hubs for a short time. `--no-hub-org` drops them all at once.
- More than eight hubs beside its own that a hub connects to. A mesh with more needs
  the hubs its members chose to be connected some other way, such as through one that
  many attach to.
- Choosing the nearest hub.

**Slice 12: a private mesh in parallel.** `up --mesh <name> --private`. Opt-in,
never started by a public join. No relay unless named. An identity already used
in another mesh on the machine is refused. `node status` lists every mesh.
Needs slice 4 only, and lands before slice 5 sets `DEFAULT_RELAY`.
*Proof:* a CLI test with one machine on both meshes: the two identities differ,
a stranger on the public one learns neither the organization nor the private
node, a call from one mesh to the other fails, a plain `up --mesh public` creates
no private state, and with a default relay set the private node never contacts
it.
*Built:* two tests in `cli/tests/open_mesh.rs`. The relay there is the profile's,
because no default is set yet; a unit test covers the default. The organization
is not in the test: the stranger never hears of the private node at all.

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
  newcomer. Decision 6 covers the first call only; slice 9 is the answer.
- **A public tool is abused.** Its owner's machine does the work for strangers,
  and a new identity costs nothing, so per-caller limits alone do not hold.
  Fallback: the total limit, and slice 8.
- **A community hub is hostile.** It sees who talks to whom and can drop
  traffic. It cannot read it, and the spike shows it cannot call. Dropping its
  partner entry applies to new sessions only; an open one lasts until its
  certificate ends or the node restarts.
- **The kill switch cuts everyone off.** A new PSK drops every member and every
  organization at once, on one key holder's decision. Prefer revoking a single
  hub's certificate where that is enough; only nodes that list the hub
  organization check it.
- **Privacy.** Hubs and peers see a member's address, and announcements are
  public, with the organization's id in them. Decision 4 limits linkage; the
  docs must say the rest plainly.
- **A private mesh leaks into the public one**, through a shared identity or a
  relay. Slice 12 closes both for `--private`. A second mesh made by hand with
  `--state-dir` alone still takes the profile's identity and relay.
- **State directories are permission-gated differently on Windows.** New state
  paths need the `windows-security-tests` job to cover them.

## Not in scope

- Paid access to public tools.
- Running a stranger's daemon, or accepting its migration, on a member's node.
- A bridge between a private mesh and the public one.
- Hiding an organization's id on the public mesh.
- Implementing per-identity admission. Slice 8 is its design. Slice 5 waits for
  the implementation.
- A PSK-free wire mode.
- Short codes, QR or landing pages for private invites.
- Moving the bindings onto `net_sdk::Mesh`.
- Browser and mobile joins. The anchor covers browsers.
- LAN discovery.

## Draft for the release note

For whoever writes the next one (`net/crates/net/docs/releases/RELEASE_STEPS.md`).

> - **Open meshes.** `net-mesh up --mesh <descriptor>#<root key>` joins a mesh that
>   anybody may join, and runs a node on it. No invite and no account. The same is one
>   call in Rust, TypeScript, Python, Go and C. There is no Net-wide public mesh yet:
>   start your own, or use the descriptor of somebody who runs one.
> - **Tools for strangers.** `wrap --mesh <name> --public` opens a tool to everybody on
>   an open mesh, with a limit on calls. Without it a tool stays yours alone.
> - **Organizations on an open mesh.** Members work together through hubs that accept
>   anybody, and strangers get no connection to them. Everybody can see which
>   organization a node belongs to.
> - **Private meshes beside it.** `up --mesh <name> --private` runs one with its own key
>   and identity. It is off unless you ask for it.
>
> **How to upgrade.** A wrapped tool that admits only its owner or listed callers now
> goes by the identity a caller has proven, on private meshes too. `mcp serve` and the
> capability gateways prove it for you. Code that calls such a tool directly must call
> `prove_identity_to(<provider>)` first, once per connection, or it is refused.
>
> **Known limits.** Nothing yet stops a stranger from using up an open mesh hub's memory
> or attention. Do not depend on a hub that is reachable from the internet.
