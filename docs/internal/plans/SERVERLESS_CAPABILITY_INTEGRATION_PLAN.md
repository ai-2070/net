# Serverless Capability Integration Plan

> **For Hermes:** After proposal approval and the relevant gates below, use
> subagent-driven-development for bounded implementation slices. This draft
> authorizes no production changes, dependency installation or publication.

**Goal:** Let serverless deployments advertise capabilities to Net and let
serverless functions invoke organization-scoped capabilities provided by native
Net nodes or other serverless deployments, without embedding the mesh runtime.

**Architecture:** A lightweight `@net-mesh/serverless` package communicates over
authenticated HTTPS with a Net-connected adapter. The adapter composes existing
organization discovery, request-bound admission and provider selection; the
serverless platform manages execution instances behind each deployment.

**Tech stack:** TypeScript, HTTPS, the Rust `net-mesh-sdk` organization facade,
and one initially supported function-platform integration. Platform choice and
HTTP/authentication dependencies are gated below, not silently selected here.

## Status

**In implementation since 2027-01-01, on the owner's instruction. Stages 1 to 5 are
implemented and tested locally; Stage 6 lacks everything hosted. Stage 0 is closed:
[Serverless Contract v1](SERVERLESS_CONTRACT_V1.md) freezes the encodings, bounds and
new API. G1 was approved on 2026-12-30 (§3); G2, G3 and G4 are closed by that contract,
which marks the choices the owner has not reviewed separately. G5 is open: no cloud
account is used without separate approval.**

**Baseline: `master` at `a49b58e3a70e1d42f1412c3ac009857f9a160f9a`
(re-checked 2026-12-17).** The plan was first refreshed on 2026-12-16 to
`524f99349` (read in the clean `serverless` worktree,
`C:/Users/chief/orca/workspaces/net/serverless`), 3,464 commits after the
original draft's baseline (`49118b9d4`, read in
`C:/Users/chief/Desktop/github/net`); every citation was re-read then. From
`524f99349` to `a49b58e3a` (PRs #1618–#1629) no file this plan cites changed,
and the locked HTTP crates are the same versions (axum 0.8.9, hyper 1.13.1,
rustls 0.23.49, reqwest 0.13.5), so every line reference still holds. The
2026-12-17 check read `origin/master` directly. Source was read only: no
Cargo build, package or cloud test was run for either revision.

Changes from `524f99349` to `a49b58e3a` that bear on this plan:

- **Owner-scoped capability sets now travel as sealed parts** (PR #1619,
  slice 11 of `docs/internal/plans/CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`).
  An owner record may now declare 1,024 capabilities; the old real limit was
  64, and a larger set was refused silently by every member
  (`src/adapter/net/behavior/org_scoped_store.rs:123`, `:137`). Owner-private
  discovery and OLB routing have no API change. Granted (cross-org) audiences
  stay on one legacy envelope per grant. Under the G1 proposal each
  deployment node publishes through this plane; §3 and Stage 2 record what it
  means for per-node cost and withdrawal.
- **Parts stay obtainable after their TTL, in the public plane only** (PR
  #1622). The org plane has not adopted the renewal yet: the slice 11 design
  records owner decision 1A as "pending the shared mechanism". Until it does,
  an org era's parts are refused as expired from one TTL after the era starts
  until the next re-flood, about every fourth keep-alive
  (`src/adapter/net/capability_parts_org.rs:68`, `:535–553`). See Stage 2.
- **A unary timeout now reports the whole call** (`de2736e5b`):
  `RpcError::Timeout { elapsed_ms }` is measured from call entry, including
  the first call's reply-subscription round trip. The adapter's deadline
  accounting (§6) can rely on it.

Changes from the original baseline to `524f99349` that bear on this plan:

- **The WebRTC plan has merged.** Its §Follow-on: serverless capability
  providers and callers, the source of the product contract below, is present
  at this head (`docs/internal/plans/BROWSER_NATIVE_WEBRTC_TRANSPORT_PLAN.md:3177`).
  The original caveat that the two were different histories no longer applies.
  Still do not transplant historical HOLDs as current defects.
- **Org-protected streaming now exists in the SDK**: `call_streaming`,
  `call_client_stream`, `call_duplex` (`sdk/src/org/call.rs:733–914`) and
  `serve_org_streaming` / `serve_org_streaming_bytes`
  (`sdk/src/org/serve.rs:265–315`). The streaming deferral below is updated:
  streaming now waits only for a named consumer; the core support it was
  waiting on has landed.
- **Selection gained an advisory sensed order.** `OrgClient` still selects
  deterministically by lowest provider `EntityId`, but sensing can reorder
  candidates, and a call deadline becomes a selection input
  (`sdk/src/org/call.rs:13`, `:526–544`). See §5.
- **The leaf crate carries a byte-identical, wasm32-clean port of org proof
  minting and admission** (`leaf/src/org/mod.rs:1–12`). It is relevant only to
  the deferred non-custodial variant (§3, Phase 2).
- **`OrgClient::bind_node` is now `#[doc(hidden)]`**; the public entry point is
  `Mesh::org(credentials)` (`sdk/src/org/client.rs:1209`, `:1328`).

The 2026-12-30 revision did **not** repeat the full baseline check. Citations
marked `3ada1a163` were read at that `master` commit. All others are still from
`a49b58e3a`, and `sdk/src/org/` has changed since, so re-read them before Stage 0
exits. One change since then already matters here:

- **Only current members can connect to an organization's node** (`5994f8694`).
  Raising a member's revocation floor now ends its sessions, not only its
  protected calls. This is what the breaker in §7 relies on. Two organizations
  that work together must list each other as partners, so a cross-org deployment
  needs that entry on both sides.

This is a **separate capability-integration plan**, not another WebRTC stage.
It does not reopen the browser/game-store milestone, packaged anchor, Docker,
WebSocket relay, or cross-language WebRTC-parity work. The older serverless
browser-control-plane A/B/C proposal solves a different problem.

## Owner decisions (2026-12-30)

1. **Two credential types.** Deployments sign their requests. Scripts and simple
   HTTP callers use short-lived bearer tokens. (§3)
2. **One forward per organization.** It hosts one identity per registered
   deployment, plus an optional shared identity for simple callers only. The G1
   proposal is unchanged for deployments. (§3)
3. **Quota and token rules are proved, not only coded.** Usage counts against the
   token *and every ancestor*. That is a theorem next to
   `delegation_never_escalates`. The bearer token gets its own type and its own
   proof before release notes claim anything about it. (§8)
4. **Offer scopes restrict endpoint hosts.** No arbitrary URL forwarding. (§2, §8)
5. **Registrations are leases.** Deployment automation renews them. Heartbeats are
   optional, for providers that are always on. (§2)
6. **One breaker per organization.** Killing the forward kills every identity it
   hosts. No orphan identities. (§7)

Approved the same day, after review of the first draft of §7 and §8:

7. **G1 is approved** as proposed: a real identity for every deployment, the shared
   identity for simple HTTP callers only.
8. **The kill switch** is a roster signed by the organization root plus a revocation
   bundle signed in advance and stored away from the forward. The bundle is the
   active kill; short certificates are the passive one. (§7)
9. **Capability targets are exact names or prefixes only.** Provable and boring
   beats expressive and unprovable. (§8)
10. **The forward creates child tokens.** Holders do not make them offline. (§8)
11. **The longest certificate a forward accepts is set per organization**, 30 days by
    default. (§7)
12. **The renewal warning is loud and early**: from day 20 of 30, as the first item
    an operator sees, not a log line on day 29. (§7)

"Forward" and "adapter" name the same process in this plan.

## Product contract

The caller asks:

> Invoke capability X from any eligible provider advertised by organization Y.

The same operation works from a full Net node and from a serverless function.
The caller does not name a provider NodeId, function URL or execution instance.
Selection eventually binds one concrete provider to the request internally;
that must not become a required caller-facing exact-target API.

A function can be a provider, a caller, or both. A downstream call normally uses
the function's own authority, not the authority of whoever invoked it.

```text
Deployment registration -> authenticated HTTPS -> Net-connected adapter
                                                -> scoped capability discovery

Native Net caller -> authorized selection -> adapter -> serverless deployment

Serverless caller -> authenticated HTTPS -> adapter -> authorized selection
                                                  -> native Net provider
                                                  -> serverless provider adapter
```

## Goals

- Advertise deployed services that remain callable when execution scales to zero,
  for as long as their registration lease is renewed.
- Support registration, update and withdrawal under authenticated org authority.
- Invoke organization-scoped capabilities in both directions with the same
  provider-agnostic caller contract.
- Preserve concrete caller attribution, provider-local admission and distinct
  discovery/invocation authority across the HTTPS boundary.
- Offer latency-aware selection among eligible deployments/providers without
  requiring a serverless-side selector or per-instance load reporting.
- Ship a small, externally installable npm package with a tested platform path,
  not an in-repository wrapper requiring native bindings.

## Non-goals

- Replacing browser anchors, SDP/ICE signaling, STUN/TURN or WebRTC transports.
- Persistent WebSockets or keeping function instances alive for mesh membership.
- Porting `MeshNode` into a function or adding a load balancer to the npm package.
- Advertising each ephemeral platform instance or duplicating platform scaling.
- Mandatory capacity sensing, a global latency map or autonomous multi-cloud
  placement. An eligible deployment remains usable with unknown measurements.
- Public gateway credentials that confer blanket organization dispatch power.
  Bearer tokens are scoped, short-lived and limited to the shared identity (§3).
- More than one forward per organization, or one forward for several
  organizations, in v1.
- Durable workflows, transactions across functions, exactly-once external effects,
  speculative duplicate invocation, or automatic retries after ambiguous execution.
- Streaming RPC until a named consumer justifies it (see the deferred section
  below); arbitrary callback URLs, all serverless platforms at once, a new
  organization authority scheme, or automatic original-caller impersonation.

## Context — what can be reused, and what cannot be assumed

Paths in this table are relative to `net/crates/net/`; citations were read at
`524f99349` and hold unchanged at `a49b58e3a`, except the discovery-plane row,
which was read at `a49b58e3a`.

| Existing surface | Verified source | Implication |
|---|---|---|
| Org-scoped caller facade | `sdk/src/org/call.rs:481–513`, `OrgClient::call(service, request)` / `call_bytes` | Existing caller verb resolves internally; it has no explicit provider-organization argument at this facade entry point. A new `organization + capability` selector must actually constrain the candidate pool, not merely appear in HTTP JSON. |
| Private discovery, selection and exact request proof | `sdk/src/org/call.rs:1–17` (pipeline), `:1482–1500` (`select_candidate`) | Reuse the authorized discovery/admission pipeline. Same-org and granted audiences differ; a routing preference must not widen either. The facade documents no second attempt. Protected RPC is **direct-session-only**: selection takes the first authorized candidate that has a live direct session. |
| Identity-bound org client | `sdk/src/org/client.rs:1209–1240` (`bind_node`, now `#[doc(hidden)]`), `:1328` (`Mesh::org`) | Binding requires a configured persistent identity, an installed node authority whose owner org matches, and a membership naming that node's entity. It cannot simply accept an HTTP caller's certificate and operate as that caller. |
| One dispatcher grant per credential set | `sdk/src/org/credentials.rs:44–49`; `DispatcherScope::{Exact, Any}` at `src/adapter/net/behavior/org_grant.rs:210–216` | An `OrgClient` acts under exactly one dispatcher grant, scoped to one capability or to all. Bears on how narrowly a deployment's outbound authority can be scoped (§3). |
| Admission binds the proof to the channel peer | `src/adapter/net/behavior/org_admission.rs:31` (step 5), `:141–142` (`MemberBindingMismatch`), `:388–391` (`authenticated_caller`) | A proof carried over a session whose peer is not the proof's signer is refused as relayed. This is the fact §3 is built around. |
| The call binding names the exact callee and call id | `src/adapter/net/behavior/org_call.rs:14–23` | A caller cannot sign before the provider is selected. Rules out "function signs once, adapter picks the provider". |
| Protected provider registration | `sdk/src/org/serve.rs:193–255` (`serve_org`, `serve_org_bytes`) | `serve_org`/`serve_org_bytes` combine protected serving with private discovery; provider policy is applied after proof admission. Under the G1 proposal the adapter uses `serve_org_bytes` unchanged. |
| Verified caller projection | `sdk/src/org/serve.rs:94–124` (`OrgCaller`) | `OrgCaller` carries caller entity, acting org, provider org, provider and capability, all projected from admitted facts; it does not carry the raw proof. Transporting it over HTTPS requires a separately authenticated, request-bound delivery. |
| Node provisioning and issuance | `sdk/src/org/provision.rs:1–19`; `cli/src/commands/org.rs:54–128` | `net node adopt` writes a node's authority files; `net org issue-cert`, `grant-dispatcher`, `grant-capability`, `remove`, `revoke-grant` and `issue-floors` already cover issuing and revoking everything a deployment identity needs. |
| Multiple org nodes in one process | `sdk/src/org/tests_live.rs:58` (`bring_up_all`), `:251` (`provisioned_mesh`) | The live org tests already run several provisioned meshes with distinct identities in one process. The capacity of one adapter process is unmeasured. |
| Per-node discovery state | `src/adapter/net/capability_parts.rs:93` (`RELAY_PART_CACHE_BYTES`, 64 MiB), `:1118–1126`; `src/adapter/net/capability_parts_org.rs:60` (`ORG_PART_CACHE_BYTES`, 16 MiB), `:68` (`ORG_REFLOOD_EVERY_REFRESHES`, 4) | Every mesh node keeps its own capability-parts plane. Each node therefore brings up to 64 MiB of public part cache and 16 MiB of org part cache, its own verify and serve budgets, and its own org era, re-flooded every fourth keep-alive. Under the G1 proposal that cost is per hosted deployment (§3). |
| Existing TS SDK package | `sdk-ts/package.json:57`, `:60` | It still depends on native `@net-mesh/core`; importing it wholesale does not meet the lightweight serverless boundary. |
| Delegation chains | `sdk/src/delegation.rs:1–30` | `DelegationChain` is a `TokenChain` for *attribution* on channels. Org admission does not read it, so it cannot carry org invocation authority without a core change. |
| Channel permission tokens and their proof | `src/adapter/net/identity/token.rs:29–62`, `:600–720`; `proofs/token/src/token.rs:288–296` (read at `3ada1a163`) | `delegation_never_escalates` is proved for `PermissionToken`: publish, subscribe, admin and delegate rights on one channel. That token is bound to a subject key, and only that key can delegate it. It has no call/offer/query verbs, targets, hosts or quota, and is not a bearer token. The proof says nothing about the new token (§8). |
| Relaying is on by default | `sdk/src/mesh.rs:721–731` (`carry`, read at `3ada1a163`) | On a private mesh every node relays for everybody unless told otherwise. The forward's nodes must set `carry(false)`. |
| One handler per service and node | `src/adapter/net/mesh_rpc.rs:6872` (`AlreadyServing`, read at `3ada1a163`) | Two deployments of one capability cannot share an identity. The shared identity therefore never serves. |
| Member revocation | `cli/src/commands/org.rs` (`issue-floors`, `remove`); `src/adapter/net/behavior/org.rs:78` (`ORG_CERT_TTL_SECS_RECOMMENDED`, 365 days); read at `3ada1a163` | One signed floor bundle can list many members. Without it a membership certificate stays valid for a year by default, whether or not its node is running (§7). |
| Credential-forwarding doctrine | `docs/internal/plans/MCP_CREDENTIAL_FORWARDING_PLAN.md` (Preference order) | "Provider-held credentials > Net delegation/identity > forwarded credentials." The G1 proposal sits at the first rung. |
| HTTP stack already in the graph | `sdk/Cargo.toml:79–157` (axum 0.8, hyper 1, hyper-rustls), gated by `rtc-bootstrap` (`:242–256`); `payments/Cargo.toml:81` (reqwest 0.13, `http-facilitator`) | Reuse these crate versions in the adapter so the lockfile gains no second copy. Do **not** enable `rtc-bootstrap` to get axum: it pulls in the WebRTC stack. |
| Adapter precedent | `adapters/mcp/`, its dependency-boundary test; repository `AGENTS.md` | Prefer public SDK composition. If a necessary seam is absent, add a reviewed narrow SDK seam rather than reaching into private core modules. |

No serverless package or adapter exists at this head. The only
serverless-named source is the leaf's `ControlPlane` boundary
(`leaf/src/control_plane.rs:8–28`), which belongs to the separate deferred
browser-anchor replacement, not to this plan.

## Design decisions

### 1. Separate npm package and separately deployed adapter

`@net-mesh/serverless` is the proposed package name, not a published-artifact
claim. It owns registration/invocation clients, validated request/result types,
credential integration and provider-handler wrappers.

It requires no native addon, DOM, browser WebRTC, background mesh task or
persistent connection. Share portable types/code internally where appropriate;
do not copy the full organization protocol into a second language without a
reviewed compatibility boundary and vectors.

The Net-connected adapter is operator-deployed, **one per organization**. Every
identity it hosts is a member of that organization. Its nodes are leaves: they
set `carry(false)` and never relay for others. Whoever the organization admits
may run its forward, and clients pin which forward they talk to. One forward is
also a single point of failure for the organization's serverless traffic; the
docs must say so.

Installing the npm package does not start a server. Platform-specific wrappers may use subpath exports, but the
initial platform and exports must be frozen at Stage 0.

### 2. Register deployments, not running invocations

Registration binds an authorized organization/capability to a deployment target,
its schema/version and allowed invocation configuration. The platform chooses
which execution environment handles a request; Net chooses between deployments.

Registration is an explicit control-plane operation, ordinarily performed by
provisioning or deployment automation using the same client package. Do not
require every invocation to re-register or a scaled-to-zero function to renew
a heartbeat. Registration storage, expiry, withdrawal, endpoint rotation and
restart behavior must have a bounded policy owned by the adapter/operator.

**Registrations are leases** (decision 5):

- Every registration has an expiry. When it passes without renewal, the forward
  withdraws the capability. The deployment's identity stays; only the
  registration ends.
- Deployment automation renews the lease. A renewal must run on a schedule
  shorter than the lease, not only at each deploy, or a service that is stable
  for months disappears. The npm package ships a renew operation for this.
- Heartbeats are an optional way to renew, for providers that are always on. A
  function that scales to zero never needs one.
- A renewal names the registration generation it extends. A late renewal cannot
  revive a withdrawn or replaced one.
- G3 sets the default and maximum lease length.

Registering, renewing and withdrawing need the `offer` verb (§8), for one
deployment identity that the organization has already provisioned. An `offer`
scope cannot create an identity, and nothing registers under the shared identity.

Update and withdrawal are versioned and authenticated; a delayed update cannot
revive a withdrawn generation. A deployment remaining registered is not proof
that an individual invocation will succeed. Provider refusal, throttling and
unavailability remain possible.

Invocation requests refer to registered capabilities, never arbitrary URLs.
Target endpoints, redirect policy and delivery credentials come from validated
registration/operator configuration. Scope permitted destinations and block
unintended metadata/private-network access; support private targets only through
explicit configuration, not caller-chosen URL forwarding.

**An `offer` scope lists the endpoint hosts it may register** (decision 4). An
empty list allows none. The operator's own destination policy applies as well,
so a host must pass both. The forward checks the host at registration, at every
update, and again at delivery: it checks the address the name resolves to and
does not follow redirects.

### 3. Authority and provider representation — the G1 gate and its proposal

**G1 — choose and prove the authority model before implementing the bridge.**
The current SDK binds org credentials to an actual node identity. There is no
established universal "act as this HTTP caller" seam in the inspected source.

Stage 0 must compare a bounded delegated-adapter model with an independently
represented workload identity model, and return one proposal specifying:

- Who owns each mesh provider identity and signing key, and who may register it.
- How a function authenticates its workload identity without taking an org root.
- What the downstream provider cryptographically verifies and what remains an
  adapter-attested fact. Audit logs must not mislabel adapter attestation as the
  function's own mesh signature.
- How two deployments of the same capability remain selectable without
  fabricating NodeIds, overwriting one handler, or silently hiding a second
  load balancer inside a supposedly exact provider invocation.
- How same-org membership/dispatcher authority and cross-org discovery/invocation
  grants constrain the call. Membership alone never permits execution.
- How revocation, key rotation, freshness and request replay are enforced across
  the HTTP and mesh legs, including an adapter restart.

The decision must preserve the product contract. If the existing authority
objects cannot express it, propose the smallest explicit extension and stop for
approval; never fill the gap by sharing a powerful adapter credential with all
functions. Do not mint or require one full mesh node per ephemeral invocation.

Provider handlers must authenticate adapter-delivered calls and their bound
request context before application effects. HTTPS encryption alone does not
prove that an arbitrary client is the adapter. The endpoint must not provide a
public bypass around Net admission. Runtime delivery authentication and the
provider's own business policy remain separate checks.

#### G1 proposal (2026-12-16) — approved 2026-12-30

**What the current source forces.** Three facts at the refreshed baseline
decide the shape:

1. **A proof cannot be carried by a node other than its signer.** Admission
   step 5 is "TOFU member binding (proof caller == channel peer)"
   (`src/adapter/net/behavior/org_admission.rs:31`). A mismatch is
   `AdmissionDenied::MemberBindingMismatch`, documented as "a relayed or
   transplanted proof" (`:141–142`). The engine reads the peer from the
   session (`AdmissionContext::authenticated_caller`, `:388–391`), not from the
   proof.
2. **The proof names the exact callee and call id.** The `net-org-call-v1`
   transcript covers acting org, caller, provider org, exact callee, call id,
   capability, expiry and the request digest
   (`src/adapter/net/behavior/org_call.rs:14–23`). Nothing can be signed
   before the provider is selected.
3. **Protected RPC is direct-session-only.** Selection takes the first
   authorized candidate with a live direct session
   (`sdk/src/org/call.rs:1482–1500`). Whatever node holds the authority must
   also hold the session.

So today's admission engine refuses, by design, an HTTPS adapter that
forwards function-signed proofs, and a function scaled to zero cannot be a
channel peer. Whatever signs a call must be a live mesh node.

**Proposal: custodial per-deployment identities hosted by the adapter.**
Each registered deployment is a real org member with its own persistent
entity identity. The adapter holds that identity's key and runs one mesh
node per hosted deployment. The function never holds a mesh key, and no
identity is minted per invocation.

| G1 question | Answer under this proposal |
|---|---|
| Who owns each mesh provider identity and signing key; who may register it | The adapter operator holds each deployment's entity key at rest in the adapter's state directory: one authority directory per deployment, the same files `net node adopt` writes (`sdk/src/org/provision.rs:1–19`). Registration is the existing issuance ceremony run by an org-authority holder: `net node adopt`, then `net org issue-cert` and `net org grant-dispatcher` for that identity, plus the provider org's `grant-capability` for cross-org use (`cli/src/commands/org.rs:54–128`). No HTTP request can create an identity. Once an identity exists, a credential with the `offer` verb for it may register, renew and withdraw capabilities under it (§2). |
| How a function authenticates its workload identity without an org root | Through a per-deployment workload credential that is not an org credential and cannot mint one. v1 proposal: an ed25519 workload key generated for the deployment, its private half in the platform secret store, its public half registered at the adapter against exactly one deployment identity. Each request to the adapter is signed over the body digest, deployment id, deadline, nonce and timestamp. It authorizes one thing: "use deployment D's org credentials, within D's grants and within the credential's own scope" (§8). Platform-native identity (IAM, OIDC) is a G2 follow-on. |
| What the provider verifies cryptographically, and what is adapter-attested | The provider's admission engine verifies D's membership, dispatcher grant, any cross-org grant and the call binding, all unchanged; the binding is signed with D's key, which the adapter holds. That the request came from deployment D's code is **adapter-attested** through the workload-credential check, not a function signature. Audit records and docs must say "deployment D, custodied by adapter G", never "signed by the function". |
| Two deployments of one capability selectable without fabricated NodeIds | Each deployment is its own entity and its own node, so two deployments are two real candidates and existing selection chooses between them. No per-instance identity, no overwritten handler, no hidden balancer. |
| Same-org and cross-org constraints | Unchanged. D's dispatcher grant (`DispatcherScope::Exact` or `Any`) bounds what D may invoke; cross-org calls additionally need the provider org's capability grant with INVOKE. Membership alone never executes. |
| Revocation, rotation, freshness, replay, adapter restart | Revoke D through the existing paths (`net org remove`, `issue-floors`, `revoke-grant`). The adapter also disables D's workload key locally, which takes effect at once. Rotating D's mesh key is a re-registration as a new entity; a key-migration path is out of v1. Proof freshness and the replay guard are the existing provider-side admission machinery. The adapter's own replay window for workload-signed requests must survive restart or be bounded by the timestamp window (G3). |

**Provider direction (native → function).** D's node serves the capability
with `serve_org_bytes` (`sdk/src/org/serve.rs:244–255`), so discovery,
admission and the provider policy hook run unchanged at the adapter. The
handler receives the admitted `OrgCaller` (`serve.rs:94–105`) and the request
bytes. It delivers them to the deployment over HTTPS in an envelope signed by
an adapter delivery key, binding deployment id, call correlation, request
digest and deadline. The npm handler wrapper verifies that envelope before
any application code runs. On Lambda the function is also invocable only
through IAM-restricted invocation, so bypassing Net admission takes two
independent failures.

**Caller direction (function → mesh).** The function sends
`{organization, capability, request, deadline}` signed with its workload key.
The adapter verifies it, then calls through D's `OrgClient` (`Mesh::org`,
`sdk/src/org/client.rs:1328`). Selection, proof minting and the no-retry rule
are the facade's own.

**Function → function** composes the two. When one adapter hosts both
deployments, D_A's node needs a direct session to D_B's node, like any other
pair.

**What this costs.**

- **Custody is concentrated.** The adapter holds every hosted deployment's
  key. A compromised adapter can act as any of them, bounded by their grants
  and revocable through the org. Narrow grants (`Exact` scope per deployment)
  are the main limit, and one forward per organization keeps the damage inside
  that organization. §7 says how all of them are revoked together.
- **One node per deployment.** Every hosted deployment is a separate mesh node
  with its own sessions. Running several org nodes in one process is what the
  live org tests already do (`sdk/src/org/tests_live.rs:58`), but no one has
  measured beyond a handful. Each node also keeps its own copy of discovery
  state: up to 64 MiB of public part cache and 16 MiB of org part cache
  (Context table), plus its own org era re-flood. Every relay's scoped
  announcement gate counts each deployment as a separate provider, at about
  N + 4 identities per 600 s, where N is its parts per era (slice 11
  decision 2B, `CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`). An
  adapter's ceiling is therefore N deployments times this state, not only N
  sockets. Stage 2 must state a supported ceiling from a measurement.
- **One dispatcher grant per credential set.** `OrgCredentials` holds a single
  `OrgDispatcherGrant` (`sdk/src/org/credentials.rs:44–49`). A deployment that
  calls several capabilities needs either `Any` scope or one credential set,
  and one `OrgClient`, per capability. G3 decides.

The proposal needs no core, admission, wire or leaf change for v1. It
therefore triggers no OA-style admission review and changes no CI witness
floor.

#### Simple callers: the shared identity and bearer tokens (decided 2026-12-30)

A script or a plain HTTP client has no deployment and no identity of its own.
For these callers only, the forward may host one **shared identity**. It is
optional and off by default.

| | Deployment | Simple caller |
|---|---|---|
| Credential | Workload key; every request is signed | Short-lived bearer token |
| Mesh identity | Its own | The forward's shared identity |
| Verbs | `call`, `query`, `offer`, `delegate` | `call`, `query`, `delegate` |
| Reach | Its grants, cross-org included | The forward's own organization only |
| What a provider sees | Deployment D | The shared identity, not which client |
| If intercepted | One request, which cannot be replayed | The token's full scope until it expires |

- **The shared identity never serves.** Two registrations of one capability would
  collide on it, and it would need a hidden load balancer.
- **Its own dispatcher grant is the upper bound for all bearer tokens.** A token
  can only narrow it. `Exact` or `Any` is a G3 choice; prefer `Exact`.
- **Its callers share the providers' limits**, for example 256 active calls per
  caller by default (`CallLimits`, `org_stream_registry.rs:419`, read at
  `3ada1a163`). The forward's token quotas are what keep one client from using up
  the share of the others.
- **Only the forward can tell simple callers apart.** Its ledger records each
  action under a hash of the token, plus the hash of the token at the root of its
  chain. The token itself is never stored or logged. Audit records say "shared
  identity of forward G, token hash H", never a client's name as if it were proved.
- **A fake forward can harvest bearer tokens.** The answers are short lifetimes, a
  token that names the one forward it is for, clients that pin that forward, and
  signed requests for anything long-lived. Naming the forward does not stop a
  thief from using the token there, so the first two only limit the damage.

**Rejected for v1.**

| Alternative | Why not |
|---|---|
| Deployments call under one shared adapter identity | Every function shares the adapter's authority and providers cannot tell callers apart: the powerful shared adapter credential this section forbids. The shared identity for simple callers above is the one exception, with the limits stated there. |
| The function runs the wasm leaf as its own node, through the adapter | Passes admission unchanged, but needs a new leaf transport other than WebRTC, pays two Noise handshakes per cold start, and covers only the caller direction. A provider scaled to zero still needs a live node. |
| The function signs its own proofs and the adapter carries them (non-custodial) | Fails admission step 5 today. It needs a new carried-proof admission rule (an org-issued gateway grant, with the gateway bound into the transcript), mirrored in the leaf port, with cross-language vectors and an OA-style review. It also costs two function↔adapter round trips per call, because the proof names the exact callee and call id. Kept as Phase 2. |

**Phase 2 (deferred, separately gated): non-custodial callers.** If an owner
needs the adapter unable to forge a deployment's calls, the leaf's
byte-identical wasm port of proof signing and admission
(`leaf/src/org/mod.rs:1–12`) lets a function mint its own `OrgCallProof`
without a mesh runtime. The missing piece is the carried-proof admission rule
above. The same port would let a provider handler re-verify the original
caller's proof end to end; that also needs the raw proof passed through,
because `OrgCaller` carries projected facts only. This proposal authorizes
neither.

### 4. One org-scoped invocation path in both directions

Full nodes and the adapter reuse authorized candidate resolution. The target
organization is an enforced selection constraint, not a log label. Discovery
visibility and invocation permission remain distinct. Selection, proof creation,
provider admission and execution must refer to the same selected target and
request; policy changes during resolution must fail or safely re-resolve before
submission, not retarget an already-submitted call.

The adapter needs an explicit identity/credential binding for each caller under
G1. Under the G1 proposal that binding is one verified workload key mapped to
exactly one hosted deployment identity; a workload key can never select
another deployment's credentials. A bearer token maps to the shared identity
and can never select a deployment's. Function A invoking B uses A's approved
scope. Delegating the original requester's authority through A is outside v1
unless separately approved.

### 5. Latency is an optional ranking input, not a second authority plane

| Direction | Selection owner | Measurement scope |
|---|---|---|
| Native -> serverless | Full Net node, with adapter observations where needed | Actual adapter/deployment invocation path, not only RTT to the adapter |
| Serverless -> native | Adapter acting under approved caller authority | Adapter-to-provider path; function-to-adapter delay also consumes the deadline |
| Serverless -> serverless | Adapter/full-node resolution | Destination deployment path, including any further adapter leg |

Filter authority, organization, capability/version and placement constraints
before ranking. Distinguish network RTT from observed response time including
cold start, queuing and execution. Label samples with target, capability,
measuring location, time and scope; do not compare unrelated operation classes
as if their execution times were equivalent.

For one fixed ingress adapter the caller-to-adapter leg is common across
candidates; it affects remaining deadline, not their relative ranking. Nearby
ingress selection is a separate deployment concern. Unknown/stale observations
use a documented stable fallback and are not interpreted as zero or refusal.

Stage 0 must establish whether the existing public SDK supports the required
filtered ranking. Do not claim that `OrgClient::call` already exposes an HTTP
latency preference or target-org constraint because it performs internal
selection. Add only a reviewed shared planning seam if needed; no parallel
unverified candidate registry or selector. A first release may use the explicit
unknown-observation fallback while optional latency ranking is separately gated
and accurately advertised.

**What the facade does at the refreshed baseline.** It filters by authority
first, then orders candidates deterministically by lowest provider `EntityId`
(`sdk/src/org/call.rs:13`). When sensing is active it applies an advisory
sensed order, and a call deadline becomes a `ConsumerLatencyBudget` selection
input (`:526–544`); that deadline path, `call_bytes_deadline`, is
`#[doc(hidden)]` binding plumbing, not an application API.

**Changed since (read at `c7b40eb61`).** Without readiness evidence, selection now
compares the caller's own open calls to each connected provider and keeps the lowest
`EntityId` only when they are level (`sdk/src/org/call.rs:1653`, `select_spread`). So
with two healthy deployments and no sensing, calls made one at a time all go to one
of them, and calls made together spread. That is the v1 fallback, and G4 is closed
with it: start estimates are not fed into sensing.

### 6. Bounded unary protocol and honest outcomes

Stage 0 freezes a versioned HTTP contract for registration, update, withdrawal,
org-scoped invocation and provider delivery. Proposed operation roles are not
existing route names. Specify required/optional fields, unknown-field handling,
identifier encodings, body/schema versions, request correlation, authentication
binding, and limits before publishing SDK types.

Every invocation and provider-delivery request carries an explicit **call-shape
field**. In v1 `unary` is the only accepted value. A missing or any other value is a
typed refusal before dispatch, never treated as unary. A deployment's request
signature and the adapter's delivery envelope both cover the field; a bearer-token
request has no signature to cover it. This lets a later streaming slice add a shape
without breaking the contract; it reserves no streaming shape and authorizes no
streaming work.

All input/output, registration population, in-flight calls, queued bytes,
credential caches and telemetry retention have explicit bounds. Enforce limits
before expensive allocation or execution and reclaim on every terminal path.
Bind asynchronous completion to the exact request and registration generation;
late work cannot complete or resurrect a replacement.

Distinguish: local validation/refusal before dispatch; provider admission denial;
known platform rejection; successful application result; and unknown execution
outcome after dispatch. An HTTP timeout alone does not establish non-execution.
Carry one end-to-end deadline and remaining budget across legs. Cancellation is
best-effort interruption, not rollback. Disable transparent SDK/HTTP/platform
retries for ambiguous non-idempotent invocation; any duplicate-suppression
contract must name its retention/restart boundaries. Do not label a transport
request ID an exactly-once mechanism.

### 7. One breaker per organization, and no orphan identities

Decision 6: if the forward is killed, every identity it hosts dies with it.
Stopping the process is not enough. A hosted identity is an ordinary member with
a certificate that is valid for a year by default. A backup or a stolen copy of
the state directory could bring it back on another machine. So there are two
different operations:

- **Stop or restart.** Sessions end and nothing can be called through the
  forward. Nothing is revoked, and the same identities come back.
- **Kill.** The organization revokes every hosted identity, the shared one
  included. It is final: new service needs newly issued certificates.

Mechanism (decision 8), with no change to the core:

1. **A roster signed by the organization root** lists every identity the forward
   may host. The forward refuses to start an identity that is not on it. The
   organization keeps its own copy, because a compromised forward cannot be
   trusted to say what it hosts.
2. **Adding an identity, or raising the generation of its certificate, also
   produces a new kill bundle**: one signed floor bundle
   (`net org issue-floors`) that raises the floor of every identity on the roster.
   It is signed in advance and kept away from the forward, so a kill does not have
   to wait for the offline root key.
3. **A kill** stops the forward and applies that bundle to the organization's
   nodes. Each node that applies it ends its sessions with those identities and
   refuses new ones.
4. **Hosted identities get short certificates**, so that a node the bundle never
   reached stops accepting them too. This does not happen by itself: `net org
   issue-cert` defaults to 365 days and allows two years. Only grants are short
   today, 7 days by default and 30 at most (`cli/src/commands/org.rs:52`,
   `src/adapter/net/behavior/org_grant.rs:72`, read at `3ada1a163`). That bounds
   what a revived identity can call, but not its membership or what it can serve.
   The forward therefore refuses to host an identity whose certificate is valid for
   longer than a maximum that each organization sets (decision 11). The default is 30
   days, so that one signing session renews certificates and grants together. The
   value belongs in the signed roster, so that changing it takes the organization
   root and not only access to the forward. A higher value widens the time in which a
   stolen copy is useful, and the docs must say so.

The cost of short certificates is that the organization root has to sign renewals
at least that often. If a renewal is missed, the deployment's sessions end when its
certificate does.

**The renewal warning** (decision 12) is part of the contract, not a log message:

- It starts when two thirds of the lifetime have passed: day 20 of 30, and in
  proportion where the organization set another maximum. Grants get the same
  warning, since a 7-day grant runs out long before the certificate.
- It is the first item in the forward's status output and is in its health report, so
  that monitoring can alert on it. Every lease renewal also returns it, which puts it
  in front of the deployment automation.
- It names the deployment, what expires and when, and the command that renews it.
- It stays until the renewed certificate or grant is installed. Nobody can dismiss it.

**What "instantly" means.** At the forward, revoking a token or stopping the
process takes effect at once. On other nodes a kill takes effect when each has
applied the bundle, and `net org remove` never assumes that a node which was not
asked has done so. The kill command must report the nodes that have not confirmed.
Partner organizations learn of floors by the existing relay path
(`net/crates/net/docs/ORGANIZATIONS.md`, "Cross-org revocations: relay and
freshness"). Stage 2 must
name both bounds.

Smaller breakers remain: revoke one token with everything derived from it,
disable one workload key, or revoke one deployment identity.

### 8. Scopes, quotas and what has to be proved

Both credential types use one scope grammar. G3 freezes the encoding.

- **Verbs:** `call`, `query`, `offer`, `delegate`. `call` needs the INVOKE right
  and `query` the DISCOVER right of the identity that is used. Neither implies the
  other.
- **Targets:** organization, subnet, and capability. A capability target is an exact
  name or a prefix, nothing richer (decision 9): with patterns, "narrower than" is
  hard to decide and hard to prove.
- **Endpoint hosts**, for `offer` only: exact host names (§2).
- **Limits:** expiry, rate and concurrency.

**A child is never wider than its parent** in verbs, targets, hosts, expiry or
limits. The verifier checks this itself on every link and does not trust whoever
made the child.

**Usage counts against the token and every ancestor.** A child whose limit is no
larger than its parent's is not enough: ten children could each spend the parent's
whole quota. A request is admitted only if every token up to the root has room.
Then all of them are charged, or none is. When a call ends, each gets its slot back
exactly once.

**New type.** The bearer token is not a `PermissionToken` and does not extend it.

**The forward creates every child token** (decision 10). A holder with the
`delegate` verb presents its token and the narrower scope it wants. The forward
checks it, records the child and its parent in the ledger, and returns the child. A
token the forward did not record is refused. So every ancestor is known before a
child is first used, which is what charging all of them relies on, and revoking a
token reaches everything derived from it. The price is that nobody can delegate
while the forward is down.

**Theorems**, in `net/crates/net/proofs/bearer`, a package of its own next to `proofs/token`:

| Theorem (proposed name) | Says |
|---|---|
| `bearer_attenuation_never_escalates` | However often a token is narrowed, no descendant allows a verb, target or host that an ancestor does not, none has a higher limit, and none outlives an ancestor |
| `bearer_verifier_trusts_no_holder` | Whatever is presented, if the verifier accepts it, then it goes back to an issuer the forward trusts, every link is no wider than the one before, every link was live, and none was revoked |
| `usage_counts_against_every_ancestor` | For any requests over any tree of tokens, in any order, what is admitted for a token and all its descendants together never exceeds that token's rate and concurrency limits. A refused request charges nobody |
| `bearer_refuses_only_for_a_reason` | A refusal always has one of the stated causes, so the others do not hold merely because everything is refused |

Conditions for that proof to mean something:

- The package compiles the **real source files**, as it does for `token.rs`, so the
  token type and the quota ledger live in files of their own with few dependencies.
  Add those files to the path filter of `.github/workflows/proofs-core.yml`, or a
  change to them does not run the proof.
- `mutants.sh` gains broken versions that must be refused, at least: only the leaf
  is charged, the root is skipped, a refused request stays charged, a slot is given
  back twice, a child has an extra host, and a child outlives its parent.
- The proof's README says what is **not** covered: theft of tokens, that a hash
  identifies a token, the clock, and usage across a restart. The theorem holds for
  one run of the forward. Rate counters do not survive a restart, which refills them
  (G3, closed by the contract), and the docs say so.

**Until these proofs pass in CI, no release note, README or guide may say that the
bearer token is proved, or that its scopes or quotas cannot be exceeded.** The
existing theorems are about `PermissionToken` and may not be cited for it.

## Deferred: streaming RPC — named consumer required

The initial integration is unary. Server-streaming, client-streaming and
bidirectional RPC remain deferred until a named application requires a specific
stream shape, invocation direction and supported platform. Examples such as
model tokens or progress events illustrate possible uses; they do not themselves
authorize implementation. No speculative streaming exports or persistent
WebSocket infrastructure are prerequisites for this plan.

When a consumer is identified, scope a separate bounded slice:

| Shape | Transport to evaluate first | Platform condition to prove |
|---|---|---|
| Server-streaming: one request, many responses | Framed streaming HTTPS response; SSE where appropriate | Runtime and invocation ingress deliver incrementally rather than buffer the whole result |
| Client-streaming: many request items, one response | Streaming HTTP request where supported; otherwise evaluate WebSocket | Provider receives input incrementally with bounded flow control |
| Bidirectional: independent input and output | WebSocket or supported full-duplex HTTP protocol | An explicit owner preserves call state and authority throughout the stream |

Streaming is not synonymous with WebSockets. A managed WebSocket service that
dispatches each message to a separate function invocation does not automatically
provide one live RPC owner. Likewise, an adapter cannot turn a buffered function
response into live incremental delivery. Verify consuming a stream from a
function separately from serving one through that platform's invocation path.

The slice must preserve admission and exact call ownership across the adapter,
define data/completion/terminal-error framing, propagate bounded backpressure,
deadlines and cancellation, and reclaim resources on disconnect or function
termination. Connection closure is not automatically successful completion;
cancellation is not rollback. Resume/replay needs its own explicit cursor and
retention contract and must not be implied by reconnecting a socket.

Acceptance requires the named consumer's real platform path, including slow
consumers, interruption, late-frame fencing and terminal error propagation.
**Substrate status (refreshed 2026-12-16):** when this plan was first drafted,
org-protected streaming did not exist in the core. At the refreshed baseline
the SDK exposes org-protected streaming verbs (`call_streaming`,
`call_client_stream`, `call_duplex` in `sdk/src/org/call.rs:733–914`;
`serve_org_streaming` / `serve_org_streaming_bytes` in
`sdk/src/org/serve.rs:265–315`), with their own streaming call-binding domain
(`net-org-stream-call-v1`, `src/adapter/net/behavior/org_call.rs:62`). The
[Organization-Scoped Streaming RPC Plan](ORG_SCOPED_STREAMING_PLAN.md) owns
that substrate. Its status block still records Stage 4 as not authorized, so
re-read it before scoping any streaming slice here. Streaming proofs also
carry a session binding (`AdmissionDenied::SessionBindingMismatch`,
`src/adapter/net/behavior/org_admission.rs:118–122`), which the
G1 custodial model satisfies because the adapter's node holds the session.
An org-scoped streaming adapter still needs its own platform bridge evidence.
Do not bypass the substrate with public streaming, handwritten org headers or
a WebSocket wrapper. Neither substrate streaming nor adapter streaming is a
prerequisite for this plan's unary release, and no streaming work is
authorized by recording this deferral.

## Proposed implementation surfaces

New paths below are proposals, not discovered files. Stage 0 may revise
factoring while retaining the dependency boundaries and acceptance outcomes.

| Surface | Proposed path / existing integration |
|---|---|
| Portable npm package | New `net/crates/net/sdk-serverless/` with `src/`, `test/`, `examples/` and manifest. No lockfile: it has no dependencies, and those it is built with are not pinned, as in the other npm packages here |
| Rust HTTPS adapter | New `net/crates/net/adapters/serverless/`, depending on public `net-mesh-sdk` only, with a dependency-boundary test modelled on `adapters/mcp/tests/dependency_boundary.rs`. Hosts one mesh node per registered deployment identity (G1 proposal). HTTP crates at the versions already locked (axum 0.8, hyper 1, rustls 0.23), taken directly rather than through the SDK's `rtc-bootstrap` feature |
| Narrow org SDK seams | Four, listed in §8 of the contract: `toward`, `reach`, `serve_org_calls` and the roster. The G1 proposal expected none for v1. Phase 2 (non-custodial callers, end-to-end re-verification) would need core admission changes and a raw-proof pass-through; separately gated |
| Bearer token and quota ledger | New files of their own in `net/crates/net/adapters/serverless/src/`, compiled by the proof package as well |
| Proofs | `net/crates/net/proofs/bearer/`, with its theorems and mutants; path filter in `.github/workflows/proofs-core.yml` |
| Contract fixtures | New `net/crates/net/adapters/serverless/tests/fixtures/`, consumed by Rust and TS tests |
| Integration/packaging CI | Existing `.github/workflows/ci.yml` plus a scoped hosted acceptance job if credentialed execution needs separation |
| Release documentation | Existing `net/crates/net/docs/releases/RELEASE_STEPS.md` and release-note/mirror conventions; new package publication job only after release approval |

Do not add a dependency to the default native/browser package merely to support
this adapter. The proposed crate is not authorization for a new anchor product,
container distribution or default-CLI HTTP server.

## Stages and exit criteria

### Stage 0 — Pin the integration contract and authority proof

Read/diff the implementation base, trace SDK selection through admission, and
inventory reusable HTTP/auth dependencies. Choose one platform (AWS Lambda is
the initial candidate, not a silently accepted multi-platform promise), one
provider representation and one caller-authentication mechanism. Freeze the
HTTP/schema bounds, target-org filter, registration persistence and latency
fallback policy. Return G1 for owner/reviewer approval.

**Exit:** source-cited contract; legal actor/provider/grant relationships; exact
new API list; fixture definitions and negative schedules. No production listener
or public npm exports before this gate. No dependence on unmerged WebRTC work.

**Progress (2026-12-16 revision).** Done: baseline re-read and diffed
(Status); SDK selection traced through admission (§3 G1 proposal, §5);
reusable HTTP and credential dependencies inventoried (Context table); G1
approved (2026-12-30). Remaining before Stage 0 can exit:
G2 (first platform, runtime, invocation mode, endpoint and workload
authentication); G3 (HTTP schema and bounds, registration persistence, the
target-org selection seam, dispatcher-scope policy, the workload replay
window); the fixture and negative schedules. Two G2 constraints already
follow from §6: on Lambda only synchronous invocation fits, because
asynchronous invocation retries on its own; and request and response bounds
must sit inside the platform's synchronous payload limit.

**Added 2026-12-30.** Stage 0 also freezes the scope grammar, the bearer token
type (§8), the lease lengths (§2), and the formats of the roster (with the
certificate maximum) and of the kill bundle (§7).

**Added 2027-01-01.** Stage 0 also freezes the call-shape field (§6): its name and
encoding, `unary` as its only value, and the typed refusal. The negative schedules
cover a missing shape, an unknown shape, and a shape altered after signing.

### Stage 1 — Portable contract and npm client

Create validators, codecs, typed outcomes and dependency-boundary tests. Write
malformed, oversized, wrong-version, wrong-binding and ambiguous-outcome tests
first; then implement the minimal client against a local controlled endpoint.
Examples are real strict-TypeScript consumers of the proposed exports.

Implement the bearer token type and the quota ledger in this stage too, with
their proofs (§8). They need no mesh and no HTTP server, and later stages rely on
them.

**Exit:** the §8 theorems and their mutants pass in CI; typecheck/build/test green,
bounds discriminate inverses, abort/timeout
semantics explicit, no native or browser-runtime dependency. These tests are
contract/client evidence, not proof of mesh authority or cloud interoperability.

### Stage 2 — Registration and scoped publication

Implement authenticated versioned registration, persistence/expiry/withdrawal
and protected provider projection using the approved representation. Register
two providers with the same capability and different deployment targets. Verify
private visibility, authority rejection and stale-update refusal through the
real adapter and mesh, not direct registry insertion alone.

**Exit:** deployment registrations survive supported restart/idle behavior;
withdrawal removes eligibility within the named bound; unprivileged workload
cannot register another org or redirect an existing provider. Unsupported
representation fails explicitly rather than collapsing targets silently. Under
the G1 proposal, also: a supported number of deployment nodes per adapter
process, stated from a measurement, not assumed.

Also required for this exit (decisions 4–6): a lease that is not renewed is
withdrawn, and a late renewal does not revive it; a host outside the `offer` scope
is refused at registration, at update and at delivery; the forward refuses an
identity that is not on the roster or whose certificate is valid for too long; and
after a kill, every identity on the roster
is refused by the organization's nodes **even when it is started again from a copy
of the forward's state**. The renewal warning appears in all three places at two
thirds of a lifetime, with a default and with a changed maximum, and goes away only
once the renewal is installed.

**Withdrawal and revocation bounds to build on (read at `a49b58e3a`).** The
named bounds should be composed from what the org plane already does, not a
new mechanism:

- **Revocation** (floor raised for a deployment identity): members hide its
  owner record at once through query-time currentness and forget its org
  stream at the next housekeeping (witnesses
  `capability_parts_org_tests.rs:348` and `tests/capability_org_parts.rs:638`).
- **Withdrawal by un-serving** (the deployment node stays up but serves no
  owner-scoped service): its org emitter withdraws, and members' records
  expire with the parts, within one announcement TTL. That TTL is twice the
  effective re-announce interval (`capability_reannounce_ttl`,
  `src/adapter/net/mesh.rs:5199`); PR #1622 gives 300 s for the defaults.
  Until then a caller can still select the deployment, and the provider
  refuses before execution.
- **Withdrawal by stopping the node**: protected RPC is direct-session-only,
  so once a caller's session to the deployment node is gone the node is not
  selected. The bound is session-loss detection.

**Late attachers.** The org plane has not yet adopted PR #1622's part
renewal (see Status). A caller that first attaches to a deployment node more
than one TTL into that node's org era cannot use the era's parts until the
next re-flood. During the transition, a set that still fits the legacy owner
envelope also goes out in that form, and a member applies it from a provider
whose parts it has not verified live
(`src/adapter/net/capability_parts_org.rs:724–726`). That should cover typical
small deployment sets, but Stage 2 must witness a late attacher rather than
assume it. Once the legacy owner envelope is retired, this depends on the org
plane adopting renewal.

### Stage 3 — Native caller to serverless provider

Connect protected provider admission to authenticated platform delivery and the
handler wrapper. Run a real native caller through organization/capability
resolution into a platform-shaped local endpoint, then the chosen deployed
platform. Prove the caller never chooses a URL and the platform handler checks
the delivery context before effects.

**Exit:** result and typed refusals observed at the caller, exact request/caller
binding, no public endpoint bypass, cancellation and ambiguous-timeout behavior
verified. A test double alone cannot close hosted execution.

### Stage 4 — Serverless caller to native and serverless providers

Add outbound org-scoped invocation using G1's approved authority model. Exercise
serverless -> native and serverless -> serverless through the public npm client,
with same-org and authorized cross-org cases and independent negative controls.

**Exit:** two organizations and distinct identities prove the candidate pool is
actually constrained; membership-only, missing INVOKE, wrong-org and replayed
requests fail before handler effects. Calling A never implicitly delegates the
original caller's authority to A's outbound call. No caller-side provider ID or
load-balancer loop required.

Simple callers are part of this stage: a bearer token reaches a same-org provider
through the shared identity; a cross-org call, an `offer`, and any use of a
deployment's identity are refused; and two children that together exceed their
parent's quota are stopped at the parent's limit.

### Stage 5 — Optional latency ranking and failure semantics

Wire scoped passive observations into the approved selection seam. Unknown
observations remain usable under the frozen fallback. Test two eligible targets
with controlled response delays, an unauthorized fast target, stale metrics and
an unavailable deployment. Do not invoke several effectful targets to benchmark
a single user request.

**Exit:** both directions choose only eligible targets, ranking is based on the
named measured path, and failures preserve one-attempt/ambiguous-outcome rules.
If deferred, publish fallback-only behavior rather than claim latency selection.

### Stage 6 — Hosted acceptance and package release readiness

Install the actual `npm pack` artifact in an external project without repository
path aliases or native packages. Run registration, all invocation directions,
withdrawal and denied calls against the chosen cloud platform and live Net nodes.
Verify scale-to-zero/idle-callability within that platform's real controls; do
not infer it from a mock process. Record cold/warm response observations without
promising zero cold-start latency or unlimited platform concurrency.

**Exit:** exact-head main and hosted gates green, inverse receipts reproducible,
credentials redacted, target resources cleaned up, installation/docs/release
versions agree, and every claim about bearer tokens or quotas names a §8 theorem
that passes at the released commit. Publication requires explicit approval; the plan does not
commit, tag, push, provision paid resources or publish on its own.

## Acceptance matrix

| Property | Positive observation | Discriminating negative/control |
|---|---|---|
| Org registration | Authorized deployment appears in its allowed discovery plane | Another org's registration refused; no plaintext private descriptor leak |
| Internal selection | Caller names org/capability; eligible provider executes | Faster wrong-org provider never executes |
| Caller authority | Authorized function reaches native handler with correct admitted facts | Membership without dispatch authority fails; adapter identity cannot widen scope |
| Cross-org | Matching discovery/invocation grants permit the approved relation | DISCOVER-only does not invoke; INVOKE-only does not reveal private discovery |
| Provider delivery | Registered endpoint accepts valid bound request | Direct unauthenticated HTTP call and altered body/context fail |
| Platform independence | Native and serverless destinations share invocation semantics | Unknown target kind fails explicitly, never arbitrary URL forwarding |
| Credential separation | A signed request acts as its deployment; a bearer token acts as the shared identity | A bearer token cannot select a deployment identity, register a capability, or call another organization |
| Endpoint hosts | A host listed in the `offer` scope registers | An unlisted host, a redirect, and a listed name that resolves to a private address are refused |
| Leases | A renewed registration stays callable while the function is scaled to zero | An expired one is withdrawn; a late renewal does not revive it |
| Quota | A token within its limits is served | Many children together cannot exceed the limit of any ancestor; a refused request charges nobody |
| Breaker | A restart brings the same identities back | After a kill, no hosted identity is accepted, not even from a copy of the state directory |
| Renewal warning | From two thirds of a certificate's or grant's lifetime it is the first item in status, and is in the health report and the lease renewal reply | A deployment never loses its sessions to expiry without that warning having been up; the warning cannot be dismissed |
| Lifecycle | Update/withdraw/restart has defined bounded effects | Late completion/update cannot revive withdrawn registration |
| Retry safety | One execution, successful result; known refusal remains typed | Lost response returns unknown outcome without executing a different target |
| Latency | Valid comparable fresh observations influence eligible ranking | Unknown/stale not zero; gateway ping alone cannot impersonate service timing |
| Resource bounds | Healthy calls continue under admitted load | Oversized/body floods refused before allocation/effects; state reclaimed |
| Packaging | External packed-artifact consumer runs on selected platform | No implicit native addon/DOM/background-node dependency |

## Verification discipline

Use the source checkout's `AGENTS.md` and current CI feature lists, not copied
historical WebRTC lists. All Rust commands run from `net/crates/net/`.

Existing baseline commands, selected as appropriate to touched surfaces:

```sh
cargo check --workspace --all-targets
cargo clippy -p net-mesh-sdk --features full --lib -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc -p net-mesh-sdk --features full --no-deps
```

Proposed package command contract after Stage 1 creates it:

```sh
npm ci --prefix sdk-serverless
npm run check --prefix sdk-serverless
npm test --prefix sdk-serverless
npm run build --prefix sdk-serverless
npm pack ./sdk-serverless
```

Stage 0/each slice must pin actual Rust test binaries, exact witness names and
feature sets before execution. Use nextest `--no-tests=fail --retries 0` for
focused/adversarial runs; inventory tests programmatically and fail on omitted
required witnesses. A native build is not hosted function evidence. Successful
HTTP enqueue is not provider execution. Preserve a bounded mutation/RED/restored
GREEN receipt for each authority/lifecycle claim without claiming an inverse
campaign that was not run. Reuse bounded build caches rather than a target tree
per probe; docs-only planning requires no Cargo build.

## Open decisions and dispatch gates

**As of 2027-01-01** G1 to G4 are closed, the last three by
[Serverless Contract v1](SERVERLESS_CONTRACT_V1.md) §1. Only G5 is open. The table
records what each gate asked.

| Gate | Required decision | Blocks |
|---|---|---|
| G1 | Caller authority, provider identity/representation, signed or delegated HTTP-to-mesh binding. **Approved 2026-12-30 (§3): custodial per-deployment identities hosted by the adapter, with a shared identity for simple callers only** | Any production bridge or security claim |
| G2 | First platform, supported runtime, endpoint auth and invocation mode. AWS Lambda remains the candidate; synchronous invocation only (§6); workload key vs platform-native identity | Platform wrapper and hosted acceptance; not a portable contract draft |
| G3 | Exact HTTP schema/bounds, registration persistence, target-org selection seam; dispatcher scope per deployment (`Exact` per capability vs `Any`); workload-request replay window across adapter restart; supported deployments per adapter; scope encoding, bearer token format and maximum lifetime, quota counters across restart (§8); lease lengths (§2); roster and kill-bundle format, including the per-organization certificate maximum (§7) | Public exports, registry and request execution |
| G4 | Latency observation/ranking seam and unknown fallback | Latency-selection claim; not basic fallback-only invocation |
| G5 | Hosted account/resource/cost approval and secret provisioning | Cloud deployment/hosted tests, never satisfied by publishing credentials in a report |

These decisions concern implementing the agreed product contract, not reopening
whether functions may advertise and call capabilities. Keep the initial release
bounded; do not convert every optional follow-on into a prerequisite.

## Related plans and source references

- [Browser-Native WebRTC Plan](BROWSER_NATIVE_WEBRTC_TRANSPORT_PLAN.md) — distinct
  browser/game milestone, now merged; the serverless capability follow-on this
  plan implements is its §Follow-on at line 3177. The browser-anchor
  replacement (its §Follow-on: serverless control plane, and the leaf's
  `ControlPlane` trait) remains deferred and is not this integration.
- [MCP Credential Forwarding Plan](MCP_CREDENTIAL_FORWARDING_PLAN.md) — the
  credential-locality doctrine the G1 proposal follows.
- `net/crates/net/src/adapter/net/behavior/{org_admission,org_call}.rs` — the
  admission order and call-binding transcript that decide G1.
- `net/crates/net/leaf/src/org/` — the wasm-clean org proof port, relevant only
  to the deferred non-custodial Phase 2.
- [Capability Sensing SDK Integration Plan](CAPABILITY_SENSING_SDK_INTEGRATION_PLAN.md)
  — reuse applicable selection/projection semantics; live sensing is not required.
- [Organization Capability Load Balancing Plan](ORG_CAPABILITY_LOAD_BALANCING_PLAN.md)
  — candidate authority and selection contracts, not a serverless-side scheduler.
- `net/crates/net/sdk/src/org/{client,call,serve}.rs` — inspected caller binding,
  provider registration and invocation seams at the baseline.
- `net/crates/net/docs/ORGANIZATIONS.md` — organization contract.
- `net/crates/net/proofs/token/README.md` — what is proved about permission
  tokens today, and what is not.
- `AGENTS.md` — build, CI, binding and release discipline.

## Review log

- Initial draft: extracted the agreed serverless provider/caller scope from the
  WebRTC conversation into an independent plan. Inspected the destination
  checkout and named SDK seams. Explicitly gated the credential-to-node mismatch
  and target-organization selection gap instead of claiming HTTPS forwarding
  automatically preserves org authority. Documentation only; no implementation,
  hosted evidence or acceptance is claimed.
- 2026-12-16 revision: refreshed the baseline to `524f99349` (3,464 commits
  later) and re-cited every source reference at that head. Recorded what
  changed (WebRTC plan merged, org streaming verbs in the SDK, advisory sensed
  selection order, the leaf's wasm org port, `bind_node` hidden behind
  `Mesh::org`). Traced admission and found the deciding constraints: step 5
  binds the proof's signer to the channel peer, the binding names the exact
  callee and call id, and protected RPC is direct-session-only. Proposed G1 as
  custodial per-deployment identities hosted by the adapter, which needs no
  core change for v1, with three rejected alternatives and a gated
  non-custodial Phase 2. Updated §4, §5, the streaming deferral, the
  implementation surfaces, Stage 0 progress and the gate table to match.
  Source read only; no build, test or hosted evidence is claimed. Unmeasured:
  how many deployment nodes one adapter process can host.
- 2026-12-17 re-check at `a49b58e3a` after PRs #1618–#1629 merged. No cited
  file changed and the locked HTTP crate versions are the same, so every line
  reference holds. Recorded the changes that bear on the plan: owner-scoped
  sets on sealed parts (#1619, owner records up to 1,024 declarations), part
  renewal in the public plane only (#1622; org adoption pending), and unary
  timeouts reported from call entry (`de2736e5b`). Added the per-node
  discovery state to the cost of one node per deployment, and gave Stage 2
  the existing withdrawal and revocation bounds plus a late-attacher witness
  to run. Source read only; no build, test or hosted evidence is claimed.
- 2026-12-30 owner decisions: two credential types; one forward per organization
  with a shared identity for simple callers only; quota and bearer-token rules as
  theorems before any claim; `offer` scopes that list endpoint hosts; leases renewed
  by deployment automation; one breaker per organization. Added §7 and §8, and
  updated §1–§4, the surfaces, stages, acceptance matrix and gates. Proposed here
  and not yet decided: the signed roster and prepared kill bundle, prefix-only
  capability targets, and child tokens made at the forward. Only the citations
  marked `3ada1a163` were read at that commit; the others were not re-checked.
  Documentation only; no build, test or proof was run.
- 2026-12-30 owner approvals: G1; the roster and prepared kill bundle; exact or
  prefix capability targets; child tokens created by the forward. This settles what
  the entry above lists as not yet decided. Added a maximum certificate lifetime for
  hosted identities, because the 365-day default would leave expiry of little use as
  the passive kill. The 30 days are a proposal for G3. Documentation only; no build,
  test or proof was run.
- 2026-12-30 owner riders: the certificate maximum is set per organization, 30 days
  by default, which settles the number the entry above left to G3; and the renewal
  warning starts at day 20 of 30 and comes first in status. Proposed here: the
  maximum is stored in the signed roster, the warning scales to two thirds of any
  lifetime, and it covers grants too. Documentation only.
- 2027-01-01: considered adding WebSockets and decided against it for v1. They stay a
  non-goal and, for a named streaming consumer, an option to evaluate. Added an
  explicit call-shape field to the HTTP contract (§6, Stage 0), with `unary` as its
  only v1 value, so that streaming can be added later without breaking the contract.
  Documentation only.
- 2027-01-01 Stage 0 closed, on the owner's instruction to start. Wrote
  [Serverless Contract v1](SERVERLESS_CONTRACT_V1.md): encodings, bounds, outcomes,
  signing transcripts, token and roster formats, the SDK additions and the negative
  schedules. Read the SDK again at `c7b40eb61`. Two findings changed the plan: unsensed
  selection spreads by open calls now (§5), and nothing in `OrgClient` can hold a call to
  a named organization, so one narrow addition is needed. One departure from §8: no
  subnet targets in v1, because the facade cannot enforce one. Documentation only.
- 2027-01-01 Stage 1: the contract's codecs, the request gate, the credential ledger and
  the quota meters (`adapters/serverless`), the npm client and handler
  (`sdk-serverless`), and one fixture that both reproduce. The four theorems are proved
  and 51 broken versions are refused, on a local machine and since then in CI (run
  53104660992, jobs `Core proofs (bearer, …)`, at `0475a84e3`). They are in `proofs/bearer` and not in `proofs/token`, which is about
  another token and another crate. The meters follow the order of the calls that the
  ledger makes under its lock; the ledger itself is tested and not proved. Nothing
  listens on a port yet.
- 2027-01-01 Stage 2: the signed roster (`net_sdk::org::roster`), the commands
  `org sign-forward-roster` and `org kill-forward`, and the forward itself
  (`net-forward`): state directory, one node per identity, leased registrations, both
  listeners. Tested over HTTP against native nodes: restart, late renewal, refused
  hosts, two providers of one capability, a partner with and without a grant, and the
  kill, also of a copy of the state. Ceiling: 32 deployments. The measurement first
  failed from 24 up: nodes that all dialed each other at once lost handshake replies,
  and a peer with half a session refuses a new one until that times out. The forward now
  connects them one by one. Two choices made here: the forward takes no TLS itself, and
  the operator has a port of their own. Handlers answer `0xF501` until Stage 3.
- 2027-01-01 Stage 3, locally: a native node calls a function through the forward over
  real HTTPS. Tested against a scripted endpoint that misbehaves (every uncertain end is
  reported as unknown and nothing is sent twice) and against the packed npm package in a
  project of its own. One more SDK addition, `Mesh::serve_org_calls`, because a handler
  did not learn the deadline or a cancellation. IAM on the function URL is left out of v1:
  it cannot be shown to work without an account. **Hosted execution is not shown**, so
  this stage's exit stays open on that point, with G5.
- 2027-01-01 Stage 4, locally: functions call native nodes, other functions and a
  partner's provider, with a workload key or a bearer token, also through the packed npm
  package. `OrgClient::toward` keeps a call to the organization it names and
  `OrgClient::reach` answers a query without contacting anyone. Tested as refused:
  membership without a dispatcher grant, DISCOVER without INVOKE, no grant, another
  organization, a repeated request, and children that together ask for more than their
  parent has.
- 2027-01-01 Stage 5: latency ranking is **deferred**, as G4 was closed. v1 ships the
  fallback and says so: of two providers, picked at random if there are more, a call goes
  to the one with which this caller has fewer calls open, and if all are level to the
  lowest identity. Tested in both directions with two functions, one of
  them slow: calls made meanwhile go to the other, and no failure of the first is
  followed by a second attempt anywhere.
- 2027-01-01 Stage 6, the part that needs no account: `tests/npm.rs` packs the npm
  package, installs the tarball without a registry in a project outside the repository,
  and runs registration and every invocation direction with it against live nodes; CI
  runs it too. The organization docs and the CLI reference have the additions. **Not
  done, and open with G5:** anything on a real cloud platform. That is hosted
  invocation, scale-to-zero, cold and warm observations, and the clean-up of resources.
  Nothing is published, and no release workflow includes the new crate or package.
