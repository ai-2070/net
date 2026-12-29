# Admission on an open mesh (design note)

## Status

**Proposed 2026-12-29. Nothing here is built or tried.** Slice 8 of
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
- **Every node has a boot counter.** `MeshNodeConfig` refuses `public_psk` without
  `peer_store` or `sensing_incarnation`. The CLI and `Mesh::join_open` keep the
  counter beside the identity, whose lock already prevents two users.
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

- the responder records the proof only when the first packet on the session
  authenticates, not when msg1 arrives;
- until then the session gives way to any other proven handshake for that id,
  without a probe.

### 2. Only hubs carry for others

A **carrier** is a node that others may believe about third parties. For a node on
an open mesh it is one of:

- a hub named in the descriptor, by entity;
- a node whose session was accepted on a certificate of the descriptor's hub
  organization, or of an organization listed with `--partner-org`. This is how a
  community hub (slice 11) becomes one, and dropping the organization with
  `--no-hub-org` ends it.

| Message | From a carrier | From anybody else |
|---|---|---|
| Capability announcement of the sender | accept | accept |
| Forwarded announcement | accept | drop |
| Pingwave | ignore for routes | ignore for routes |
| Route withdrawal | for routes through it | drop |
| Hole-punch introduction | accept if the address matches the signed announcement | drop |
| Packet for a third node | n/a | drop, unless this node is a carrier |

- **A node that is not a carrier forwards nothing**: no packets, announcements or
  pingwaves. `wrap`, `mcp serve` and programs stop being relays.
- **Routes come from announcements, not from pingwaves.** A pingwave is not
  authenticated even against its sender's address, so limiting who may send one is
  not enough. A forwarded announcement arrives on an authenticated session and
  already installs a route. The spike showed that a node which has not announced
  cannot be reached across hubs; joining announces, so this costs nothing new.
- **The introduction allowance for unknown addresses goes away.** Today a node with
  no announcement on file for the counterpart still sends a trickle of packets to
  the address it was given (`unsolicited_introduce_permitted`).
- **A carrier forwards only for sessions it holds.** Today the relay path forwards
  on a routing-table hit alone, from any source address.

### 3. Limits count source addresses

An identity costs nothing, so limits count what a stranger cannot make up: the
address that completed a handshake. A source is an IPv4 address or an IPv6 /64. For
a handshake that arrives through a carrier the source is that carrier's session.

| What | Per source | In total | When full |
|---|---|---|---|
| Handshakes a second | 5, as today | 256, see 4 | drop |
| Sessions | 64 | 16,384 on a hub, 1,024 elsewhere | refuse the source that has most; never close a session in use |
| Announced entries | 256 per publisher | 65,536 | drop the publisher's own oldest |
| Traffic carried by a hub | a byte rate per session | a byte rate for the hub | drop packets |
| Inbound events | none are queued unless the program reads them | 64 MiB, as today | drop |

These numbers are first guesses. Slice C measures them before they are fixed. 64
sessions per source has to be enough for an office or a mobile carrier that shares
one address; an operator can raise it.

A hub also has a block list of entities and sources, read again while it runs. It
ends open sessions. It stops somebody careless or stuck, and it does not stop
somebody who makes a new identity from another address.

### 4. Handshakes under a flood

The responder does Noise work for at most 256 handshakes a second from everybody
together. Source addresses in UDP can be forged, so one machine can use that up and
nobody else can join. No limit per source helps.

When the total budget is half used, a carrier answers a msg1 from an address it has
no session with by sending a **cookie** and doing no Noise work: a MAC of the source
address and port under a secret that changes every two minutes. The initiator sends
its msg1 again with the cookie in front. Only somebody who receives at the address
gets one, and from then on the limit per source holds. The answer is smaller than
the question, so it cannot be used to amplify. WireGuard does the same.

This needs a new packet type, and `connect` has to handle it. It is the only new
message in this design. Only carriers send cookies; every node on an open mesh has
to understand them.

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

A and B need no new messages and close four of the seven rows. C closes two more,
and D the last. D is needed before hubs are announced to the public, and not for a trial among
people who know each other.

## Decisions for the owner

1. **Require the proof from the first release?** Recommended: yes. It is free now
   and a break later.
2. **May ordinary members carry traffic?** Recommended: no. The cost is that two
   members can meet only directly or through a hub, so the mesh depends on its hubs.
   That makes slice 11 more important.
3. **Deploy before D?** Recommended: only as an announced trial.
