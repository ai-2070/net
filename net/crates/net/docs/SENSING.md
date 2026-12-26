# Capability Sensing (Interest Coalescing)

Capability sensing answers one existential question a mesh could not
ask before: **"is *someone* who can do C ready for me right now?"** —
without the asker naming a provider. It sits on top of the behavior
plane's capability announcements (which say *who can* do C) and the
proximity plane (which says *how far* they are), and adds the missing
dimension: *are they ready, and will they stay ready long enough to
be worth committing to.*

The readiness signal is **advisory**. It informs a scheduler's
candidate ranking; the authoritative decision — claim, admission,
gang formation — stays with the scheduler (see
`MESH_SCHEDULER_GANG_CLAIM_PLAN.md`). A provider signs what it
evaluates about itself; each consumer judges path viability against
its own latency budget locally. Nothing here is a global truth
oracle.

Design and rationale live in `plans/SENSING_INTEREST_COALESCING_PLAN.md`
(v4.3). This document is the operator/consumer view: the model, the
config surface, and the observability surface.

## The model in one picture

There is no capability-name routing in v1 — a provider-free interest
has no `next_hop` of its own. Interests reach providers in two routed
legs:

```
provider-free interest (AnyAuthorized / Group / Tags):
    consumer ── route to the scope-local sensing LEADER R ──▶ R
    R resolves candidates, then:
    R ── route toward each selected provider P ──▶ P
    P signs readiness attestations; they fan back R ──▶ consumer

provider-targeted sensing (Node(X) / Nodes):
    consumer ── route straight to the named provider ──▶ P
    (no leader, no resolver — the explicit-surveillance path)
```

The **leader** is elected by reusing the RedEX election
(`redex::replication_election::elect`) over a shared
closeness-centrality key — the same code path as replication, never a
second election subsystem. At the leader, identical interests
coalesce into one row, resolve candidates once, open one set of
provider-targeted branches, and fan identical signed proofs to every
registered consumer. The leader is rendezvous, deduplicator, bounded
resolver, and fan-out point — nothing more.

Leader failure is cheap because interests are per-downstream soft
state: the same election yields the next-ranked healthy node,
consumers re-register their still-live interests there, and the old
leader's branches expire. Partitions are **deliberately tolerated** —
each reachable island may elect its own leader; duplicate provider
streams are bounded, expiring, and *measured* (see merge-miss below).
Do not "fix" this with consensus; blocking sensing on global leader
agreement is the failure mode.

## Coalescing surfaces

- **Local, pre-selection.** Every consumer on one node asking the
  same `(interest, capability, latency, selector, mode)` shares one
  interest before anything leaves the node.
- **Scope-wide, pre-selection.** Equivalent interests from different
  nodes meet at the elected leader and coalesce *before* provider
  selection — divergent local provider rankings no longer fragment
  demand. N consumers become one upstream registration and one signed
  provider stream, fanned back N ways. Signing — the expensive part —
  is paid once, not per watcher.
- **Residual divergence.** Distinct islands during partitions, and
  the window while an election result propagates, can leave two
  leaders each sensing the same provider. Bounded, expiring, and
  surfaced as the merge-miss metric.

## Config surface

The plane ships **dark**: `enable_sensing_coalescing` defaults to
`false`, and a node with it off does zero sensing work — inbound
frames drop like an unknown subprotocol, local registration is
refused, and the (empty) table is skipped by the heartbeat sweep.

| Knob | Default | Meaning |
|------|---------|---------|
| `enable_sensing_coalescing` | `false` | master switch; off = fully inert |
| `sensing_interest_ttl` | 30 s | soft-state lifetime; rows refresh at ttl/2, drop after 2 misses. Also the ceiling on what an inbound registration may request — a peer cannot pin rows past this |
| `max_interests_per_peer` | 512 | per-peer cap (this node's own leased watches have 4096) on `(interest, provider)` rows; over-cap registrations are refused, refreshes never are |
| `attestation_cadence_floor` | 50 ms | sample intervals below this get a structured cadence refusal, not a stream |
| `continuity_factor` (`k`) | 3 | `continuity_window = k × max(promised_cadence, own D)` (plan §4.5) |
| `sensing_owner_root` | `None` (self) | the owner scope this node serves (plan §4.10). Set every fleet member to the owner's commitment so they accept each other's registrations; setting it explicitly also opts into fleet-membership admission for multi-hop coalescing |
| `sensing_incarnation` | `None` (dark) | the §4.6 epoch this node signs under. `None` is **fail-closed**: the node registers table rows but never signs/emits — a non-persisted epoch could replay `(incarnation, seq)` after a restart and be poisoned as equivocation. Derive it with `next_incarnation` over real persistence *before* constructing the node |

Being an origin (signing readiness for yourself) needs BOTH
`enable_sensing_coalescing = true` AND a persisted `sensing_incarnation`.
Being a relay/leader/consumer needs only the master switch.

## Provider lifecycle

A provider serves readiness for a capability by installing one
`ReadinessEvaluator`. The trait is deliberately the whole contract: one
cheap, non-blocking, synchronous `evaluate` call. It runs on the
emission path (at the aggregated cadence plus on state edges) but
always OUTSIDE every sensing lock, so an evaluator may safely call back
into `MeshNode`. Expensive state acquisition stays **outside** the
evaluator — publish into an atomic or an `ArcSwap` snapshot the
evaluator merely reads.

### Supported surface vs. internal plumbing

The **supported** provider surface is the Rust SDK's
`net_sdk::sensing`: `mesh.sensing()?.provide(..)` and the
`ReadinessRegistration` it returns. That is what applications should
use, and it is the only part of this lifecycle covered by the usual
compatibility expectations. (Its consumer counterpart is
`mesh.sensing()?.watch(..)` — same module, same expectations; see
"Rust SDK" below.)

Everything below it is **internal plumbing**. The registry itself
(`behavior/sensing/evaluator.rs`) is crate-private; what remains `pub`
is only what a separate crate — the SDK, or the workspace's own test
suites — cannot otherwise reach. Every one of those items is
`#[doc(hidden)]` and says in words that it is not supported API.

There are two such inventories, and a `--lib` guard test walks both,
requiring the marker attribute and the exact wording on each entry.

**Production bridges** — `pub` in every build, so any dependent can
reach them. Each carries `#[doc(hidden)]` and the sentence *"Unstable,
workspace-internal SDK bridge; not supported core API."*

| Production bridge | Meaning |
|---|---|
| `MeshNode::register_readiness_evaluator` | vacancy-required install; issues an `EvaluatorRegistrationId`, or refuses with `EvaluatorInstallRefusal::Occupied` |
| `MeshNode::replace_readiness_evaluator` | explicit supersession; issues a fresh id, so the superseded id is non-current the instant it returns |
| `MeshNode::unregister_readiness_evaluator` | removes only if the supplied id is still the installed one; `true` at most once per registration |
| `MeshNode::notify_sensing_state_changed_owned` | the ownership-aware state edge: pokes only while the supplied id is still installed |
| `MeshNode::sensing_enabled` / `sensing_identity_is_durable` | the two prerequisite bits `Mesh::sensing` refuses by name |
| `EvaluatorRegistrationId` / `EvaluatorInstallRefusal` | the opaque id the SDK handle holds, and the refusal it maps |

**Fixtures-only bridges** — gated on `cfg(test)` or the `fixtures`
feature, but still `pub` whenever a *dependency* enables that feature,
which means they appear in all-features builds and in rustdoc. So they
are hidden too, and carry a distinct sentence: *"Unstable fixtures-only
test bridge; not supported core API."* The guard additionally requires
the cfg gate to still be present, so one cannot quietly become
unconditionally public.

| Fixtures-only bridge | Purpose |
|---|---|
| `MeshNode::sensing_evaluator_count` | how many capabilities have an evaluator installed — lets a witness assert a refusal was total |
| `MeshNode::sensing_evaluator_identities_exhausted` | whether the registration-identity space has reached its terminal state |
| `MeshNode::set_sensing_evaluator_next_id_for_test` | force the allocator's resting value, to reach the boundary without 2^64 registrations; deliberately bypasses monotonicity |
| `MeshNode::sensing_max_registration_id_for_test` | the largest issuable id, so a witness names the boundary without duplicating the constant |
| `MeshNode::set_sensing_commit_pause_hook_for_test` | park the emitter at the END of the publication section, to prove the section is retained across signing and publication |
| `MeshNode::set_sensing_ownership_contention_hook_for_test` | acknowledge that an ownership transition found the commit mutex HELD, so contention is proved rather than inferred from a timeout |

Neither inventory is supported API. The only supported provider surface
remains `net_sdk::sensing`.

One method in this area is **not** a bridge:
`MeshNode::notify_sensing_state_changed` is the pre-existing
capability-scoped state edge for low-level callers that own their node
outright, and it keeps its original `-> ()` signature and semantics.
`MeshNode::sensing_origin_active` likewise predates this slice and is
read by the crate's own integration suites as a plain observability
query.

Five rules follow, and they are what the ids exist for:

- **No silent theft.** A second integration cannot take a served
  capability by accident; it is refused and the incumbent keeps
  evaluating. Supersession has to be spelled out.
- **A superseded holder is inert on every edge.** Once replaced or
  closed, an old holder's removal changes nothing, its state-edge
  notification moves nothing, and a readiness result it was already
  computing can no longer be published.
- **Close/drop are idempotent.** The removal is reported once, so an
  explicit close followed by a drop is safe.
- **Identity exhaustion is terminal, not wrapping.** Ids are issued at
  most once each; the allocator saturates at a reserved sentinel rather
  than reusing a value a long-closed handle still holds. Past that
  point every install — vacancy-required and replacing alike — is
  refused with `EvaluatorInstallRefusal::IdentityExhausted`, incumbents
  keep serving, and removal keeps working.
- **No user code runs under the ownership mutex — including
  destructors.** `Drop` on an evaluator is user code just like
  `evaluate`, and it may legitimately re-enter provide/replace/close.
  The mutex is not reentrant, so a displaced or removed slot is moved
  out as a value, the section is released, and only then is the slot
  dropped. The map mutation itself stays fully serialized.

### The publication fence

`evaluate` is arbitrary user code and may take arbitrarily long, so a
close or a replacement can land while a result is still being computed.
Publishing that result afterwards would let a retired integration's
verdict become the latest observation.

The registry therefore owns a commit mutex that is the linearization
point for ownership transfer. Install, replace, and remove hold it for
their whole operation; the emitter holds it across the currentness test
**and** the publication. So:

```text
snapshot (id, evaluator)      ← no lock
run evaluate                  ← no lock; may block, may re-enter MeshNode
begin_commit(cap, id)         ┐ one critical section:
  sign                        │ the currentness decision and
  insert into latest          │ the publication cannot be split
  feed the consumer cell      ┘
release, then fan out to peers ← no lock held for network I/O
```

If the capability's installed registration is no longer the one the
evaluation ran under, the section does not open and the beat is dropped
— the emitter re-arms and the successor's own beat publishes the
truthful answer. The test is total in both directions: an "unevaluable"
beat produced with no evaluator installed is likewise dropped if an
evaluator has appeared since, because publishing "cannot answer" about a
capability that now can is a false negative.

**Lock order.** `commit_mu` is strictly outermost among the sensing
locks. It may be held while taking
`sensing_local_projection_mu` → `sensing_interest_table` →
`sensing_observations` (the frozen order), or `sensing_emitter`; nothing
acquires it while holding any of those. No user evaluator, no user
`Drop`, no `.await`, and no network I/O runs inside it — the displaced
and removed slots that carry the final `Arc<dyn ReadinessEvaluator>` are
released after the section, and the emitter's own clone is released
before it enters the section.

**Scope, stated honestly.** The fence covers the LOCAL commit points —
the wire cache and the consumer cell. Peer fan-out happens after the
section releases, because holding a registry lock across network I/O
would let a slow send block every registration on the node. A frame
already handed to the socket is not recalled, which is the same
soft-state honesty §4.3 of the SDK integration plan applies to the
lease's wire leg: the plan explicitly declines to linearize installation
ownership across the wire.

A capability with no evaluator is not silence: interests targeting this
node for it stream `ProviderUnknown { TemporarilyUnevaluable }`, which
projects `Unknown`. "Targeted but cannot answer" beats both a false
`Ready` and a global `NotReady`.

The route estimate to a provider this node has a session with is a measured
round trip: the node times the authenticated session probe (`0x0A03`) when the
session opens and at each heartbeat, at most once a second, and smooths the
samples. `MeshNode::direct_round_trip` reads it. Only a node with sensing on
probes. Until the first reply, and toward a peer too old to answer, the estimate
is a flat 50 ms.

Two kinds of change are delivered at once instead of at the consumer's sample
interval: a different status, and a start estimate that moved by 50 ms or more
(`ESTIMATE_EDGE`) from what that consumer was last told. The cadence floor still
bounds the rate.

A new announcement or a restart travels at once too. Its first update voids what
a consumer holds from that provider, so the consumer takes it without waiting for
its interval, and the provider sends every live stream's update together.

### Lost updates

Registrations and updates are single unacknowledged datagrams. A consumer
notices two losses that would leave it without readiness, and registers again:

- **The first answer.** Either the first registration or the first update was
  lost. The wait is the measured round trip plus the cadence floor, which a
  provider may let pass before it answers. It is never below 100 ms, the least
  gap between two registrations for one stream. A provider that took longer to
  answer before gets that long.
- **An update of a new announcement.** The updates fill several datagrams. The
  first to arrive voids what the consumer holds from that provider, so it holds
  nothing for the streams in one that was lost. They count as lost once no other
  has arrived for one measured round trip (at least the cadence floor).

It asks for each stream still missing, waits twice as long after each time, and
stops after a second. Then the ordinary resend below takes over, or the next
scheduled update has arrived. When nothing is lost nothing is asked for. Without
a measured round trip the wait is half the requested interval.

The provider answers such a registration with an extra update, at the cadence
floor at most and only to the peers that asked. It does so for three updates
after the peer first registered, after the stream began and after a new
announcement, and only when the registration comes sooner than a renewal would.
A peer that joins a stream which already runs for others gets such an update too,
instead of waiting for the next scheduled one. An older provider takes the repeat
as an ordinary refresh, and the stream is back with its next scheduled update.

This covers retained demand, coalesced watches and every lease of
`MeshNode::acquire_sensing_interest_lease`. The latter two have no ordinary
resend: their first registration is repeated until half its lifetime has passed,
less and less often. A lease is renewed by its caller. One that was released or
has lapsed is not repeated. `register_sensing_interest` holds no lease: what it
registers is only sent again when the caller does so.

**Through a relay or an organization leader** it is still the consumer that
notices a loss, wherever it happened, and asks the next hop:

- A hop that hears the provider answers from what it has. It sends its latest
  update once more, as it had sent it: a live one stays live, a cached one stays
  cached. The provider is not asked.
- A hop that does not hear it passes the request on. The next one goes on no
  sooner than the provider can have answered the last, so many consumers that
  miss one update cost one request.
- An update that others were sent with is missed one round trip to the next hop
  after the last of them arrived.
- The first answer comes from the provider, so its wait covers the whole path:
  the round trip of the consumer's own session with the provider, or the time an
  earlier first answer took over the same path. For a leader it is at most twice
  the round trip to the leader plus the one to the farthest provider the consumer
  sees. When none of these is known the wait is half the requested interval, and
  the first subscription over such a path is only repaired after that.
- A leader that opens a branch by itself, because a provider left or a better one
  came, sees to the first answer itself. No consumer knows of that branch.

An interest that wants several providers (`Coalesced::Top(k)`) counts as answered
with the first of them. An older relay or leader takes a repeat as a refresh.

The state edge is a **wake, never a value**. A woken beat carries
whatever the evaluator reads at beat time, so publish the new state
*before* announcing the edge — an edge announced first simply re-signs
the old answer. That obligation is the caller's; nothing in the node can
enforce it.

### Rust SDK

`net_sdk::sensing` is two lifecycles: the PROVIDER side, and the
own-organization EXACT-PROVIDER consumer observation.
`mesh.sensing()?.provide(capability, evaluator)` returns a
`ReadinessRegistration` that owns its registration and releases it on
`close()` or drop. `changed()` routes through the ownership-aware seam,
so a superseded-but-still-open handle cannot move its successor's
schedule.

Every prerequisite is a typed refusal rather than a silently dark node:
`SensingError::Disabled` (plane off), `DurableIdentityRequired` (a
generated ephemeral keypair cannot sign orderable readiness across a
restart), `IncarnationRequired` (the fail-closed origin gate),
`AlreadyProviding`, and `RegistrationIdentityExhausted`. Absence of the
sensing plane at BUILD time is a compile error at the call site, not a
runtime no-op: the module rides `feature = "net"`.

**In the SDK.** `mesh.sensing()?.watch(SensingQuery::new(cap))` returns
a `SensingWatch` over this node's own organization, exact-provider
only: `snapshot()` yields a `SensingSnapshot` of `SensedProvider` rows
(`readiness()`, `viability()`, `estimated_start()`, `route_estimate()`)
plus the class-permuted `ranked()` order, `changed()` is a
missed-wake-safe park, and `close()`/drop release the interest. The
query states BOTH bounds and nothing else: `start_within` is the
predicate the PROVIDER evaluates and rides the signed interest, while
`within` is this consumer's own end-to-end budget. Its refusals are
`EmptyCapability`, `CapabilityTooLong` (a name past the SDK's own 1024-byte
bound, set well inside the 4 KiB frame cap so every accepted name fits a
registration frame), `UnsatisfiableStartBound`, `UnsatisfiableBudget`,
`NoOrganizationAuthority`, `ObserverNotQualified`, `WatchesAtCapacity`,
`ObservationIdentityUnavailable` and `WatchClosed` — a watch never
degrades into a silently empty snapshot. Every read requalifies live
membership and current owner-private visibility, off every pacing
floor.

**Coalesced watches.** `SensingQuery::new(cap).coalesced(Coalesced::Best)`
(or `Coalesced::Top(k)`, `1 <= k <= 32`) observes the same capability
through the organization's sensing leader instead of sensing every
visible provider directly:
- the node ELECTS the leader for the capability from its own view: the
  owner-private announcers minus the capability's providers, bounded to 32,
  ranked by the shared proximity closeness. The caller never names it;
- one registration goes to the leader, which senses `Best` / `Top(k)`
  providers once for every consumer asking the same question. The node
  keeps it registered, re-elects, and fails over;
- it does NOT widen what the node sees. Rows are clamped on every read to
  the providers this node itself sees as authorized, and ranked by this
  node's own route economics. `SensingSnapshot::is_coalesced()` is `true`;
- with no member able to lead, `watch` and `snapshot` refuse with
  `NoSensingLeader` (not terminal), and an out-of-range `Top(k)` with
  `UnsatisfiableCoalescing`. A coalesced watch never falls back to an exact
  one.

It needs the SDK's `cortex` feature (the leader substrate rides core
`redex`); without it a coalesced query is refused with `NoSensingLeader`.

**Not in the SDK.** No interest, audience or wire vocabulary is
re-exported (no `InterestSpec`, audience commitment, provider selector,
result mode, lease ticket, coalesced ticket or leader id), and no tag,
group, `Granted` or cross-organization query can be expressed —
`SensingQuery` cannot name them and `watch` refuses what it cannot mean.
The coalesced watch is the SDK's own `Coalesced` opt-in, never a selector.

The core boundary has moved, and it is LIT. A local-origin
OWN-ORGANIZATION exact-provider lease plans and emits
`SensingInterestFrame::OrgProviderRegistration` from installed
authority, registers its local row under the organization-derived proven
root, and reaches an organization-authoritative peer through that peer's
ordinary registration intake.
`SensingRegistrationError::OrgAudienceUnsupported` survives with a
NARROWED meaning — the audience is an organization commitment but this
node has no live membership to speak with right now, or the captured
authority view went stale before the mutation. A FOREIGN organization's
commitment is still undetectable from the sending side (a commitment is
a one-way derivation), so it takes the legacy path unchanged. The
internal design is
`ORG_EXACT_SENSING_ACQUISITION_PROJECTION_DESIGN.md` under the
repository's `docs/internal/plans/`.

Retained demand and refresh live in the core and carry the SDK's
consumer watch and the organization call path. An
internal clone-shared family, BOUND to the node it was minted on,
retains exact-provider demand over the AUTHORIZED provider population of
one owner-scoped capability — the audience derived from installed
organization authority and the population derived under that same
captured view, neither ever caller-supplied; a view that moves before
the derivation is re-proved makes the retention re-derive rather than
publish facts its stamp never qualified. Each convergence is one
transaction, so two concurrent reconciliations of a capability
serialize instead of both establishing it.

One node-owned worker renews every retained installation at `ttl/2` on
an absolute deadline — one task for the whole node, never a timer per
lease. A refresh mints no holder and is identity-checked, so a retired
or re-established installation is never resurrected; a stale re-arm
cannot displace its own successor's schedule, and a holder joining a
live installation cannot postpone its renewal. An authority the node
cannot author this audience under makes a refresh refuse rather than
downgrade.

A registration is a single unacknowledged datagram, so a lost one is sent
again without waiting for that renewal. The first ones are repeated as the path
allows (see "Lost updates"). If no live update has arrived 1 s
after a registration, the worker repeats it every second, three times, then
waits 2 s, 4 s and so on
up to `ttl/2`. Once updates arrive, only the ordinary renewal is left. A new
session with a provider starts this over: the provider may have restarted
and forgotten every registration, and what it sent before does not count
as an answer. This
covers retained demand; a caller that keeps its own leases renews them
itself.

A retention takes THREE facts from one acquisition transaction: the
ticket, the installation that holder joined, and whether the wire row
was (re-)registered. None of them is re-derived afterwards by a second
read of the key. A ticket paired with a separately sampled installation
can name two different incarnations — invalidate the row, let another
holder re-establish it in the gap, and the pair describes a holder that
never existed while every later validation of it agrees with itself —
and freshness inferred from a before/after pair of reads fails the same
way, making a coalescing acquisition look establishing.

The first deadline is therefore grounded in the registry's own decided
action, not in when the arm happened. `Register`/`Reregister` put the
row on the wire here and now, so a full period is right. `Unchanged`
coalesced onto a row whose age this node does not know (the public
acquisition API arms nothing at all): unless something is already
renewing it, adopting it renews it AT ONCE and the cadence starts from
that renewal. Arming at join time would otherwise put the first renewal
after the row's own expiry whenever the row was already older than a
period.

**Schedule contract.** The refresh period is `max(ttl/2, 1 ms)`. The
floor is not a tuning choice: `sensing_interest_ttl` accepts any
positive `Duration`, and an unfloored `ttl/2` on a nanosecond horizon
makes the armed deadline elapse before the arm returns, so the worker's
due-set is continuously due and its loop never parks — on a
single-threaded executor that starves every other task on the runtime.
The floor engages below 2 ms, but engaging is not giving up: at a 1.5 ms
horizon the floored period is still 1 ms, so the nominal renewal still
precedes expiry. Renewal stops preceding expiry only at a horizon of
1 ms or less, where the period equals or exceeds the horizon — that is
the boundary the floor is honest about instead of pretending otherwise.
This is the computed schedule, not a promise that an executor meets any
deadline; the worker also yields cooperatively after every effect, so
due work can never monopolize an executor.

Retirement is per-holder and honest about shared state: a lease key is
node-global, so retiring one owner RELEASES its holder and then settles
the refresh record only if that release actually retired the
installation — a surviving holder keeps its row and its renewal.

A release the transaction refuses leaves a holder that is still live and
still this node's, so the ticket is retained on the node and retried on
the worker's cadence instead of being dropped. That retention is an
ownership LEDGER, not a budget, and two facts are what actually bound
it by the registry's own live-holder capacity:

* an entry is only ADMITTED while its ticket is a live holder, and that
  is checked under the SAME lock the append happens in;
* an entry only stops being live by invalidation, and the invalidating
  transition discharges it under that same lock.

So an in-flight admission cannot slip past a discharge: either the
discharge reached the lock first and the admission finds its ticket dead
(nothing to own — not a loss), or the admission holds the lock and the
discharge sees the appended entry. Without that, an invalidation between
a fullness sample and the append left a stale entry the discharge had
already looked for, and pending state could scale with caller
concurrency rather than with registry capacity. Admission still never
rejects a live holder: a retry that fails puts its ticket back
whenever that ticket is still live — never for capacity — and going
over the derived ceiling is counted loudly rather than paid for by
abandoning a live holder, while a ticket whose installation is already
invalidated is discharged instead of re-appended. A capacity rejection
would have to be justified against the state it was decided on, and a
check-then-lock pair cannot do that.

Ownership is also VALIDATED, not assumed. Production invalidates whole
installations (a refused tightening whose surviving-holder restoration
current authority will not author), which kills every holder of that
key. A convergence therefore re-checks each carried ticket against
ACTUAL HOLDER MEMBERSHIP and the installation that holder belongs to,
from ONE registry read, and re-acquires when they do not match what was
committed. One read matters: asking the two questions separately is two
observations at two instants, and an independent invalidation between
them makes them disagree about a ticket that was valid when it was
committed. A carry that was valid when observed and invalidated
immediately afterwards is legitimate movement — the next convergence
rejects the dead ticket and re-acquires.

**Terminal lifecycle.** Node shutdown closes and joins the refresh
schedule and drops any retained refused releases with it. It does NOT
release family-held tickets: those belong to the family's owners, and
shutdown is terminal — the lease registry is not a supported surface on
a stopped node and goes away with it. A holder observable in the
registry after shutdown is that retained state, not a live-node leak.

**Request-relative projection.** Retained demand can be turned into ONE
readiness projection over the capability's authorized population, at one
instant the CALLER supplies. Freshness is evaluated against that single
instant — including its exact boundary, where the row stops vouching —
non-mutatingly, so expired evidence reads `Unknown` with no worker tick
and no state change. The capture is one bounded critical section that
returns exactly one row per population member, in population order, and
reads only that demand's own branch keys: a missing, removed,
unretained or expired row is `Unknown`, and an unrelated interest can
never answer for this one. Proximity, budget classification and
ordering all run with every sensing lock released, and the claim is a
coherent capture of THIS node's cells at that instant — not
cross-plane or distributed linearizability.

Classification is request-relative through the caller's own latency
budget: `Unknown` stays potential, an over-budget `Ready` stays
potential rather than being pruned, and only a fresh explicit
`NotReady` is non-viable — for its own exact interest, never for
discovery, membership or admission. With no deadline nothing is demoted
for budget. The order the projection implies is a stable class
permutation of the caller's COMPLETE authorized candidate list: sensed
viable candidates first in sensed rank order, then everything with no
verdict in the caller's own order, then the not-ready ones last — still
present. The population cap bounds what is SENSED, never what is
offered, so same-organization candidates beyond it, and every
cross-organization one not sensed under a SENSE grant (see "Granted
(cross-organization) sensing" below), survive as unsensed fallback. The result is
advisory plain data: it holds no lease, mints no grant, reserves
nothing, and cannot admit an invocation.

**The call path consumes it.** The Rust SDK's `OrgClient` binds one
acquisition family per bind: the mint is fallible, so a binding that
cannot sense is INERT rather than broken, and every clone shares the
same acquisition — an intermediate clone's release retires nothing,
the last one retires everything. Planning applies the projection
between candidate derivation and selection: it permutes an
already-authorized list, cannot add, remove or authorize a candidate,
mints nothing, and runs strictly before the final currentness
comparison that still gates the proof.

**Reconciliation is driven by the call's own candidate list, and the
record must certify the demand actually installed.** The authority
stamp covers security-authority publication — not discovery rows, not
pins, not holder liveness — so demand keyed on it alone would freeze
ordinary churn. Each call therefore compares its own pinned
same-organization candidates (plus this node, when it is its own
authorized provider) against what that capability's demand was last
CERTIFIED as. A record is reusable only while it still describes what
is installed, so the decision re-checks the demand's identity, that
the population core published still covers the expectation, that every
retained holder is still the installation it was committed with, and
the authority stamp. Unchanged and fully certified: nothing is
re-acquired. Anything else: one convergence, which keeps every
still-authorized holder's existing ticket.

The expectation itself is bounded by PROVENANCE, not by owner
organization: the sensed population is derived from owner-private
discovery alone, so a provider discovered only under a held DISCOVER
grant is outside it — including when that grant was issued by this
organization to itself, which is valid and leaves the provider fully
authorized to invoke. Asking for a provider core cannot publish makes
agreement unreachable, and an unreachable expectation reconverges an
unchanged population on every call past the floor.

A certified demand is reusable only while it AGREED with the
expectation it was asked for. Agreement is the CANONICAL population for
that expectation: core sorts, deduplicates and keeps the lowest
`MAX_SENSED_POPULATION` node ids, so the population that agrees is
exactly the expectation's leading prefix — the whole set below the
bound, its lowest members above it. Size plus containment is not that
rule: a full-sized population missing a member of the canonical prefix
is a cap-sized subset, and treating it as the cap froze that member out
permanently, even after it was rediscovered under an unchanged
expectation. Nothing else counts either, and in particular repetition
does not: a population narrower than the expectation (a discovery row
that expired between the caller's capture and core's query) or wider
than it (one that appeared in that window) stays retryable on the floor
until the two sides agree, because an identical mismatch seen twice is
still a mismatch.

Failed attempts pace themselves separately, and neither pacing may
cancel the other: a refused convergence — `FamilyAtCapacity`, say —
paces the next attempt whether or not a demand is installed, while a
changed expectation bypasses both floors immediately. Ownership that dies
after a successful convergence is caught by the liveness question,
which is the same one core's own convergence asks before carrying a
ticket. Two bounds keep the state finite: a capability with an empty
expectation certifies nothing and retires any demand it had, so an
unknown or undiscovered service strands no capacity, and the record set
itself is capped with least-recently-attempted eviction. The decision,
the convergence and the record are one bounded synchronous section per
binding, so two clones cannot both converge one change.

Every degradation — inert binding, refused acquisition, empty
population, `Unknown`, expired or over-budget evidence, an all-pruned
order — lands on the same outcome: the deterministic unsensed order,
with no new error. Only one input is request-relative: the latency
budget, derived from that call's own deadline.

What is still genuinely absent: no continuous ranking (a snapshot is
asked for, never pushed as an order), no provider-free/leader sensing,
and no sensed ordering on the subnet-exported plane. Cross-organization
sensing exists under an explicit SENSE grant (below). The sensed
`call_service`, the compute and gang adapters and the language bindings
are covered in the next section. Acquisition is still not a
projection: the SDK's `watch` reads the same per-request projection the
call path does, and publishes no ranking artifact of its own.

The plan's §4.5 node-authority refusal guards *owner-scoped* sensing,
and the provider surface exposes none: registering an evaluator names
only a local capability id, carries no audience, and confers no
authority. Whether a consumer's interest may reach this provider is
decided on the registration path by `validate_subscriber_scope` and —
for organization audiences — `verify_org_sensing_registration`, both of
which run before any table row exists. The evaluator is consulted only
after an admitted row produces a beat. The authority refusal for
exact-provider acquisition lives on that acquisition path, in the core,
not in the provider registry.

### Consumers of a snapshot, the value provider, and the bindings

(`docs/internal/plans/SENSING_OLB_COMPLETION_PLAN.md` C4, C5, S2, S3b, B1 and B3.)

**Consumers of a snapshot.** Three verbs besides `OrgClient::call` take a
caller's `SensingSnapshot`, and all three apply its classes as an ORDER:
viable providers first in rank order, then providers with no verdict, then
not-ready ones. Nothing is ever removed.

- `Mesh::match_islands_sensed` / `claim_island_sensed`: the gang scheduler.
- `Mesh::call_service_sensed` (also typed and streaming forms): nRPC service
  routing. The candidates are authorized exactly as `call_service` authorizes
  them. A snapshot of anything other than `nrpc:<service>` is no evidence.
  The chosen target is invoked once and never retried.
- `DaemonRuntime::place_sensed` / `place_migration_sensed`: compute
  placement. Placement vetoes stay final.

`OrgClient::call` reads its own retained demand instead of a snapshot, with the
same classes and one refinement: viable providers within 50 ms of the best cost
are near-ties, and the one with the fewest calls open from this node goes first.
Equal counts keep the rank.

**The value-backed provider.** A synchronous evaluator runs on the
attestation path, and that is a poor fit for a language binding. So
`mesh.sensing()?.provide_value(cap, ReadinessValue::Ready { .. })` returns a
`ValueReadiness` whose `set(value)` publishes a value first and then wakes
the observation paths. The evaluator only reads that value. A `Ready` value
whose estimate exceeds the request's signed `start_within` bound answers
`NotReady` (`START_BOUND_EXCEEDED`), with the estimate. `FileIncarnation` is a crash-safe,
file-backed `IncarnationPersistence`: temp file, sync, rename.

**Waits.** `SensingWatch::closer()` returns a `SensingWatchCloser` that can
close from another task. A `changed()` pending at that moment returns
`SensingError::WatchClosed` promptly: never `Ok`, and never at the floor.
`changed()` is cancel-safe. Dropping it consumes no edge and leaves no
waiter, and it neither moves the floor nor closes the watch.

**Errors.** `SensingError::kind()`, `is_terminal()` and `to_wire()`
(`sensing:<kind>: <message>`) are Rust's classification. They are
exhaustive in the defining crate, which is the only place a
`#[non_exhaustive]` enum can be matched exhaustively.
`classify_sensing_wire` answers from that same table, and every binding
asserts against the generated fixture
`tests/cross_lang_sensing/error_vectors.json`.

**Bindings.**
- Node: mesh options `enableSensing` / `sensingIncarnationPath`;
  `mesh.sensingProvide(cap, { state, estimatedStartMs, reason })`;
  `mesh.sensingWatch(cap, { withinMs, startWithinMs })`, whose `snapshot()`
  and `changed()` return promises; `MeshRpc.callServiceSensed`;
  `sensingErrorClass(message)`.
- Python: `NetMesh(enable_sensing=..., sensing_incarnation_path=...)`;
  `net.sensing_provide`, `net.sensing_watch` and `net.sensing_error_class`;
  `MeshRpc.call_service_sensed`. `SensingWatch.changed(timeout_ms)` blocks
  with the GIL released, returns `False` on timeout without losing an edge,
  and raises `SensingError` when another thread closes the watch.
- Pure SDKs: `@net-mesh/sdk/sensing` and `net_sdk.sensing`, which forward
  and add a `snapshots(watch)` iterator.

### Granted (cross-organization) sensing

A provider organization B can let another organization A's `org.call`
be ordered by B's providers' live readiness. B issues A a capability
grant carrying the **SENSE** right:

```text
net-mesh org grant-capability ... --invoke --discover --sense --audience-out <PATH>
```

SENSE requires both INVOKE and DISCOVER, at issue, at decode and at
every verifier. The sensed population is the grant's own discovery
plane, and readiness for a capability A cannot invoke would be load
disclosure with no routing use. An older build decodes a SENSE grant as
unknown rights and refuses it.

Nothing else changes for the caller. An `OrgClient` bound with a SENSE
grant senses that grant's providers automatically:
- The node registers the credentials when the client binds. It accepts
  them only for a grant issued to its own owner organization, with its
  own dispatcher grant.
- Exact-provider registrations go directly to each of B's providers.
  They are never relayed.
- The call follows the merged sensed order, exactly as it does for
  same-organization providers.

A grant without SENSE, or one the node cannot sense under, leaves those
providers in the deterministic order. Missing readiness never refuses a
call.

**At the provider**, each registration must pass every one of these
checks before anything is recorded:
- it arrives at its own target, from the member it names;
- the grant was issued by this node's owner org, to the member's
  (different) org;
- the grant carries SENSE for this capability and covers this node;
- the dispatcher grant is that member's own, for that org and this
  capability;
- the certificate, dispatcher and grant windows are all current;
- the member is not below its org's floor (if those floors were
  imported here);
- neither grant has been revoked by its issuer;
- the audience is the grant's own.

Granted-specific refusals (target, issuer, grantee, SENSE, capability,
scope, dispatcher, grant windows and grant revocation) count in
`org_granted_refused`. Certificate, sender, authority, floor and audience
failures count in the same organization counters a same-org registration
uses (`org_cert_invalid`, `org_sender_member_mismatch`,
`org_authority_unavailable`, `org_below_floor`, `org_audience_mismatch`). A
grant revoked between the check and the row creates no row and counts in
`org_stale_stamp`. A granted root equal to the node's configured legacy
fleet root is refused outright.

**Audience isolation.** Each grant has its own audience, derived from
its id, issuer, grantee and capability and bound into the interest
digest. Granted observations therefore never coalesce with the
same-organization audience or with another grant's, and are never
shared with them.

**What revocation reaches.** Every refresh re-runs the provider's
checks. These take effect at the next refresh:
- B revoking the grant (cuts off every A member at once);
- either grant's window ending;
- a removed A member, but only on providers that import A's floor
  bundles, the same boundary cross-org nRPC admission has.

A row already accepted lives until its soft-state TTL.

### Provider-free organization sensing (the org leader)

An organization member can register a **provider-free** interest — "any
authorized member serving this capability" — with the scope's sensing
leader instead of naming providers itself. Applications use the SDK's
coalesced watch (above). In core, the node owns the whole lifecycle:

```rust
// Elect, register, and keep registered (refresh, failover) until released.
let ticket = consumer.acquire_org_coalesced_interest(cap, work_latency, ResultMode::Any)?;
let rows = consumer.org_coalesced_rows(&ticket); // clamped to current visibility
consumer.release_org_coalesced_interest(&ticket);
```

**The leader is elected, per capability.** `MeshNode::org_sensing_leader_for`
ranks the owner-private announcers this node sees, minus the capability's
providers (a leader never senses itself), bounded to 32 by rendezvous hash,
by the existing RedEX closeness election over the shared proximity view. The
RANKING is shared: it depends only on the announcers and the proximity view.
Eligibility is each node's own: a member this node cannot reach (by the
candidate projection's pin rule) is skipped. So consumers with the same
announcers, proximity view AND reachability send to the same winner; ones that
see different reachability can choose different healthy winners, which costs
coalescing and never correctness (each leader serves what it receives). The
winner itself never registers with itself: it sends its own registration to
the next-ranked member, and still serves everyone else's. Every coalescing node holds the org leader role from `start()`,
so whichever node is elected can serve. LEGACY provider-free intake stays
behind the explicit `assume_sensing_leader`.

The lower-level one-shot seam is
`register_org_capability_interest(&spec, leader_node_id, d, ttl)`.

`spec.audience` must be the canonical sensing commitment of the consumer's
own organization. The frame (`OrgCapabilityRegistration`) carries the
consumer's own live membership certificate, captured fresh on every call;
re-call it at `ttl/2`. No authority, a foreign audience, or an unprovable
membership is refused as `OrgAudienceUnsupported`, and nothing is sent.

**At the leader.** The organization gate admits the frame (membership,
floor, audience, and `consumer == ` the routed origin). The leader then
resolves the interest against its **own owner-private discovery**, never the
plaintext capability fold:
- only floor-current, unexpired owner-scope records of its owner org count;
- the leader itself is never a candidate;
- an explicit `Node` / `Nodes` selector is intersected with that set, so a
  named provider outside it opens no branch;
- `Tags` and `Group` resolve empty (no organization tag proof exists).

The leader's registration and its mesh `Leader` rows commit all-or-none,
under the organization commitment. Each resolved branch is re-authored to
its provider as an `OrgProviderRegistration` under the **leader's own**
membership. The provider admits the interest's provider-free selector when
the leader could have resolved it to that provider: `AnyAuthorized`, or a
`Nodes` set containing it.

**At the consumer.** Proofs come back through the leader. The consumer
accepts one only when its signer is a current owner-private provider of the
capability in the consumer's **own** store. A proof from a provider the
consumer cannot itself see is refused (`scope_refusals`).

**Standing reconciliation.** One node-owned task reconciles every org
interest, and every change wakes it directly:
- a provider's discovery, update, expiry or floor raise (the owner-private
  change stream);
- any authority movement: install, removal, rotation, a store swap, a
  poisoned or recovered store;
- a peer-session change.

Route and proximity changes are noticed within 250 ms. A cheap check
re-joins each capability's cached candidates with live routes and
reconciles only capabilities whose reachability or ranking moved. A 5 s tick
remains only as a backstop against a missed wake.

Lost authority, a poisoned store, or a revoked provider withdraws the
affected branches. Org interests never fall back to the legacy universe, and
legacy fold reconciliation never touches them.

Limits (v1):
- at most 512 live org interests per node;
- no same-node provider;
- no `Tags` / `Group`;
- the elected leader excludes the capability's own providers, so an org
  whose only members all provide it has no leader (`NoSensingLeader`).

Coalesced demand at the consumer: `MeshNode::org_coalesced_metrics()` returns
`OrgCoalescedMetrics` (held interests, registrations, failovers, passes that
found no leader).

Metrics: `MeshNode::org_leader_metrics()` returns `OrgLeaderMetrics`, and
`OrgLeaderMetrics::prometheus_text()` renders it. It covers:
- projection builds, cache hits and discards, by reason;
- reconcile passes, batches and requeues;
- dirty capabilities;
- scoped-lock, plan and apply hold times;
- over-cap refusals;
- preflight refusals;
- withdrawn fills.

## Observability

Read a snapshot through `MeshNode::sensing_counters()` (an
`Arc<SensingCounters>`; use `SensingCounters::get(&counter)` for one
value). All counters are relaxed, monotonic, and **diagnostics only** —
never load-bearing for any decision.

### Refusals by kind

| Counter | Fires when |
|---------|-----------|
| `invalid_constraints` | any constraint parse/validate rejection |
| `protocol_invalid` | the security-relevant subset. Complete list of production increments: an unknown sensing subprotocol / stream id; a frame from a peer already inside its auth-failure throttle; a strict interest-frame or attestation decode failure; a constraint-digest or interest-digest mismatch; a wire scope claim the session does not back; a LEGACY registration declaring an organization-derived audience while this node holds organization authority; malformed organization-registration interval / soft-state-TTL bounds; an organization frame that is not an org registration variant, whose leader-leg routed origin does not match `from_node`, or whose provider-leg selector no organization leader could resolve to the frame's own `target` (anything but `Node(target)`, `AnyAuthorized`, or a `Nodes` set containing it); a rendezvous / leader wire-intake authority mismatch; an attestation signature-verification failure; an out-of-bounds promised cadence on an interval-unsupported refusal; and attestation equivocation |
| `cadence_refusals` | a requested interval below the cadence floor was refused |
| `scope_refusals` | a §4.10 scope-validation refusal (any kind) |
| `broad_selector_refusals` | an `Each`-mode selector matched more providers than `each_mode_max_providers` (the §4.7 amplification guard) |

### Coalescing + delivery lifecycle

| Counter | Meaning |
|---------|---------|
| `interests_registered` | consumer registrations admitted at this node's leader role (the coalescing-ratio denominator) |
| `interests_coalesced` | the subset that JOINED an existing interest row — demand that merged at the leader. `interests_coalesced / interests_registered` is the local coalescing efficacy |
| `candidate_fanout_total` | sum of resolved active-branch counts across fresh resolutions (the fan-out the leader opened) |
| `attestations_emitted` | signed origin beats this node's emitter produced — one per branch per tick, **not** multiplied by watchers |
| `attestation_batches` | signatures made for them. Beats going to the same downstreams, under one audience, at the same time share one signature and one packet, up to 16 at a time |
| `attestations_forwarded` | signed attestations relayed verbatim to downstreams, counted per forward (fan-out volume) |
| `attestations_gated` | attestations dropped at the §4.6 observer gate (stale/rewound sequence, duplicate) |
| `attestations_superseded` | attestations dropped because their `(incarnation, generation)` epoch was globally superseded (a delayed obsolete beat) |

### Coalescing efficacy — the merge-miss rate

The headline. `divergent_resolution_merge_miss / provider_free_registrations`
is the **residual-divergence rate** measured at a provider:

- `provider_free_registrations` — provider-free registrations this
  node admitted as the target provider (the denominator).
  `Node`/`Nodes` direct registrations are excluded: multiple direct
  surveillants of one provider are *intended*, not a coalescing
  failure.
- `divergent_resolution_merge_miss` — the subset admitted while the
  branch already carried another distinct upstream. Two independent
  leaders resolved the same interest to this provider — the
  split-brain / election-propagation residual §4.1 tolerates.

A materially non-zero rate justifies a future convergence refinement
(leader anti-entropy / a per-digest spread); a rate near zero shows
the split-brain tolerance is empirically cheap. This is the number
that feeds the plan's §4.1 future gate.

### Leader load

`MeshNode::sensing_leader_load()` returns a `SensingLeaderLoad`
(`interests`, `branches`, `downstream_rows`), or `None` when the role
is not installed. The leader concentrates a scope's demand — bounded
by scope size, per-downstream caps, and coalescing — so watch these
three to spot a hot leader before it is a problem. A per-digest
leader spread is a possible later refinement, not v1.

### Benchmarks — capability propagation latency (CPB)

The counters above answer *how much* diverges; the **CPB benchmark suite**
answers *how fast* a capability change reaches a remote scheduling decision —
from publication through remote visibility, never quoting serialization or
in-process overhead as end-to-end latency. Poll-free throughout (each sample
stops on an exact-state read after a `capability_fold().subscribe_changes()`
wake, not the wake alone). Under `net/crates/net/benches/`:

- `capability_propagation` — publication → remote exact-state visibility
  (warm update / add / remove / cold; direct + routed; small + GPU manifests),
  plus RT-3 registry-driven convergence (`--features "net tool"`, debounce-only
  vs default-policy — the latter is rate-limit-dominated, ~100× the debounce),
  and fan-out (A→16) batch completion.
- `capability_scheduler_reaction` (`--features "net redex"`) — publication →
  scheduler-input wake, and → a real `match_islands` decision change.
- `capability_burst` (`--features "net tool"`) — coalescing efficiency: an RT-3
  registry burst collapses to one publication; an RT-1 explicit-announce burst
  to one leading + one trailing publication (observed as ~2 remote updates
  applied at the consumer).

See `plans/CAPABILITY_PROPAGATION_BENCHMARK_PLAN.md` §7 for the reference
baselines and the data-derived regression thresholds.

## Related

- `plans/SENSING_INTEREST_COALESCING_PLAN.md` — full design + rationale.
- `plans/CAPABILITY_PROPAGATION_BENCHMARK_PLAN.md` — the CPB latency suite (above).
- `CONTINUITY.md` — the §4.5 continuity state machine the readiness
  projection rides.
- `BEHAVIOR.md` — capability announcements (the *who can* input the
  leader's candidate resolution reads).
- `MESH_SCHEDULER_GANG_CLAIM_PLAN.md` — the authoritative consumer of
  the advisory readiness signal.
- SDK `discover.md` (Go / Python / TypeScript / Rust) — the tool
  discovery + watch-loop surface this complements.
