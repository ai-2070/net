# Admission on an open mesh (design note)

## Status

**Accepted by the owner and built 2026-12-30**, but for a byte rate and a block list
for hubs (part 3).
Where the code differs from the first proposal, the text below says what the code
does. Slice 8 of
[`PUBLIC_MESH_JOIN_PLAN.md`](PUBLIC_MESH_JOIN_PLAN.md). It has to close every row
marked open in that plan's "What a stranger can do", and slice 5 (deployment)
waits for it. The code was read at `c36915382`; paths are relative to
`net/crates/net/`.

**Build it before the first release that has open meshes.** No released node can
join one (v0.51 cannot), so the rules below can be required from the first day.
After such a release each of them breaks the nodes already out there.

## The problem

On an open mesh the PSK is public. Three things that a private mesh gets from the
PSK are then missing:

- **Who is speaking.** A routed msg1 carries a node id that nobody checks
  (`handshake_payload.rs`, `RoutedMsg1::node_id`: "claimed").
- **Whom to believe about others.** Any peer may forward announcements, routes and
  introductions, and any node carries traffic for any other.
- **How many there are.** Limits are per node id or for the whole node. A node id
  is free, so the first kind limits nobody, and one stranger can use up the second.

Everything below applies when `MeshNodeConfig::public_psk` is set, and only then.
Private meshes keep today's behaviour and wire format.

## The design

### 1. A handshake proves its node id

The proof exists. A `RestartProof` in a routed msg1 carries the initiator's entity
and its signature over the responder's Noise key, the node id and a boot counter.
The responder already checks that the entity derives the node id. Today it is
optional, is sent only by a node with a boot counter, and only helps to replace an
older session.

On an open mesh:

- **A responder refuses a routed msg1 without a valid restart proof.** It answers
  with a msg2 that says so (`FLAG_REFUSED`, a new `Refusal`) and installs nothing.
  A node accepts direct handshakes only before it starts, and `accept` names the
  peer, so the routed path is the only one a stranger has.
- **Every node has a boot incarnation.** One that keeps no counter uses the clock.
  A clock that runs backwards costs a probe after a restart, and nothing else.
- **An accepted proof counts as an identity proof for that session.** The responder
  records it where `prove_identity_to` does, so a handler has `proven_caller` on
  the first call and the extra round trips are gone.

Why the signature need not cover the session: the msg1 payload is encrypted to the
responder's static key, so only the two ends can read it, and the signature names
that responder. A proof cannot be moved to another handshake by anybody else. It
would be cleaner to sign the initiator's ephemeral key, as msg2 does
(`Msg2Identity`), but `snow` makes that key while it writes msg1, after the payload
is fixed.

What is left is a replay of a whole msg1 by somebody on the path. It opens a
session that nobody holds the keys to. It must not count as proof that the member
is there, and must not lock the member out:

- until a packet on the session authenticates, the session gives way to any other
  proven handshake for that id, without a probe. Nothing acts on the proof before
  then, since a call has to authenticate first;
- the responder remembers the last 8 handshakes each id was let in with, by the
  initiator's ephemeral key, and drops one that comes again.

### 2. Only hubs carry for others

A node on an open mesh carries for others only if it is told to
(`MeshNodeConfig::carry`), and that makes it a hub. **Anybody may run one.** So a
node does not ask who certified a hub. It believes the hubs that it **chose**
(`trust_carrier`): today those in the descriptor, and with slice 11 those it finds.
Believing a hub concerns only the way to a node. Announcements are signed by the
node they are about, and sessions are encrypted from end to end, so a hub that lies
can hide nodes and lose packets, and nothing worse.

**A member also carries between members of its own organization** (the owner,
2026-12-30). Both ends have to be members: by the certificate that the session was
accepted on, or by the one in the node's signed announcement. So an organization's
nodes reach each other through a colleague when no hub does it, and a stranger gets
nothing carried in either direction. `carry: Some(false)` turns it off.

| Message | From a chosen hub or a colleague | From anybody else |
|---|---|---|
| Capability announcement of the sender | accept | accept |
| Forwarded announcement | accept | drop |
| Pingwave | only for a node whose announcement is here; from a colleague only about a colleague | drop |
| Route withdrawal | for routes through it | drop |
| Hole-punch introduction | accept if the address matches the signed announcement | drop |

| Node | Carries |
|---|---|
| A hub | for everybody it has a session with |
| Any other member | from one member of its organization to another |

- **A node that joined by a routed handshake sends no pingwave that counts.** It is
  in no index by address, so its pingwaves were dropped before this too. The routes
  to it come from its announcements, which arrive on an authenticated session, and a
  test runs past a route's lifetime to show that they are renewed.
- **The introduction allowance for unknown addresses goes away.** A node used to send
  a trickle of packets to an address it had no announcement for
  (`unsolicited_introduce_permitted`).
- **A packet is carried only from an address where a session ends.** The relay path
  used to forward on a routing-table hit alone, from any source.

### 3. Limits count source addresses

An identity costs nothing, so limits count what a stranger cannot make up: the
address that completed a handshake. A source is an IPv4 address or an IPv6 /64. For
a handshake that arrives through a carrier the source is that carrier's session.

| What | Per source | In total | When full |
|---|---|---|---|
| Handshakes a second | 5 | 128, and as many again with a cookie, see 4 | send a cookie |
| Handshakes carried a second | 64 for each node they are for | | drop |
| Sessions | 64 | 16,384 on a hub, 1,024 elsewhere | refuse newcomers; never close a session |
| Publishers, until what they said expires | 128 | 16,384 | refuse newcomers |
| Entries of one publisher | 256, of 128 KiB together | 256 MiB | refuse the entry |
| Announcements of one publisher | 32 at once, then one a second | | drop |
| Inbound events | none are queued by `up`, `wrap` and `mcp serve` | 64 MiB, as before | drop |

`MeshBuilder::sessions_per_source` and `max_sessions` change the second kind of
number; an office or a mobile carrier that shares one address may need more than
64. What comes through a hub that a node chose counts toward its totals only,
because all of the hub's members share its address.

**Not built:** a byte rate for what a hub carries, and a block list that is read
again while it runs. Both are for whoever operates a hub under real load, and
neither protects anybody's memory.

### 4. Handshakes under a flood

The responder does Noise work for at most 256 handshakes a second from everybody
together. Source addresses in UDP can be forged, so one machine can use that up and
nobody else can join. No limit per source helps.

When the total budget is half used, a node answers a msg1 from an address it has
no session with by sending a **cookie** and doing no Noise work: a MAC of the source
address and port under a secret that changes every two minutes. The initiator sends
its msg1 again with the cookie in front. Only somebody who receives at the address
gets one, and from then on the limit per source holds. The answer is smaller than
the question, so it cannot be used to amplify. WireGuard does the same.

This needs a new packet type, and `connect` has to handle it. It is the only new
message in this design. Every node on an open mesh sends and understands them. The
challenge names the handshake it answers by its ephemeral key, so somebody who did
not see that cannot forge one. A cookie has a budget of its own: whoever forges an
address uses up the budget without one.

## What each part closes

| Open row | Closed by | What remains |
|---|---|---|
| Take a member's node id | 1 | Deriving a second key with the same 64-bit id. The responder compares the whole entity with the one it has on file. |
| Fill memory with identities, sessions and entries | 2, 3 | Somebody with many addresses can fill a hub up to its cap. Members with a session keep it. |
| Use up the handshake budget | 4 | A flood that fills the link itself. That is for the hosting provider. |
| False routes by pingwave | 2 | None known. |
| Traffic through an ordinary member | 2 | None known. |
| UDP packets to a third party | 2 | A hub that lies. It is limited to the address in the signed announcement. |
| Fill the queue of inbound events | 3 | None for programs that do not read events. |

The operator lists of the aggregator registry and blob transfer, and the task owner
in A2A, decide on `session_peer`. Part 1 makes that value trustworthy on an open
mesh, but they should still move to `proven_caller`, which cannot be read by mistake
on a mesh without part 1.

## Not chosen

- **Admission by enrollment**, as browsers have: a session starts provisional and an
  enrollment call promotes it. The plan named this as the repair. On an open mesh
  the answer is always yes, so the only thing enrollment would add is the proof of
  identity, which part 1 has in the first message. An operator who wants to say no
  to some people wants a private mesh.
- **Proof of work.** It costs a phone more than it costs an attacker, and the limits
  per source are still needed.
- **A separate PSK for each member**, handed out by a hub. It makes a hub the
  gatekeeper of the mesh and needs an online key.
- **Signed pingwaves.** A signature on each would be one more check per packet for a
  route that the announcement already provides.

ANCHOR-01 (a browser anchor's public PSK also opens native sessions) is the same
problem in another place. Parts 1 and 3 would apply there as they are. Keeping games
apart is a separate question that this note does not answer.

## Order of work

Each step has the plan's stranger test as proof: it is red before the step, and a
mutation that removes the check turns it red again.

- **A. Proof of the node id.** A stranger who claims an absent member's id is
  refused at a hub and at a node; the member then connects; a replayed msg1 neither
  counts as a proof nor keeps the member out; `proven_caller` is set on a first call.
- **B. Carriers.** A forwarded announcement, a route, an introduction and a packet
  in transit from a member that is not a hub have no effect; the seven `public_hub`
  tests still pass, including the call through a second hub.
- **C. Limits.** One source with 10,000 identities leaves a second source able to
  join, announce and call, on a hub whose memory stays under a stated bound.
- **D. Cookies.** With forged sources sending 10,000 msg1 a second, a new member
  still joins within the normal timeout.

A and B are built (`src/adapter/net/carriage.rs`, `tests/public_stranger.rs`,
`tests/public_hub.rs`). They need no new messages and close four of the seven rows.
C closes two more, and D the last.

## Decisions for the owner

Decided 2026-12-30.

1. **Require the proof from the first release?** *Yes.* It is free now and a break
   later.
2. **May ordinary members carry traffic?** *Not for now, with the ability for
   later:* `MeshNodeConfig::carry`. Between members of one organization, yes.
3. **Deploy before D?** *No.* The branch is merged when all four parts are done.
4. **Who runs hubs?** *Anyone, as on an open internet.* Slice 11.
