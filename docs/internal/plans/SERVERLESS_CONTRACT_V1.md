# Serverless Contract v1

The frozen Stage 0 output of the
[Serverless Capability Integration Plan](SERVERLESS_CAPABILITY_INTEGRATION_PLAN.md).
It fixes what goes over HTTPS between a function, the forward and a deployed
endpoint, and every bound that the code has to enforce. Where this file and the plan
disagree on an encoding or a number, this file wins.

Source citations are relative to `net/crates/net/` and were read at `c7b40eb61`.

**Status: frozen 2027-01-01 on the owner's instruction to start.** The choices under
G2, G3 and G4 are the plan's own candidates and defaults where it named one, and mine
where it did not. Those marked **(chosen)** were not separately reviewed by the owner.

## 1. Choices that close the gates

| Gate | Choice |
|---|---|
| G2 platform | AWS Lambda, Node 22 or later, synchronous invocation through a function URL. The handler core takes a web `Request`, so only the event adapter is Lambda-specific. **(chosen: the plan's candidate)** |
| G2 workload authentication | Ed25519 workload key per deployment. Platform-native identity is a follow-on. |
| G2 endpoint authentication | Delivery envelope signed by the forward (§5). IAM on the function URL would be a second, independent lock. **Not in v1**: the forward would have to sign with AWS credentials, and without an account (G5) nothing shows that it does so correctly. |
| G3 target organization | New `OrgClient::toward(org)`. It removes every provider of another organization from the pool before grants are matched (§8). |
| G3 dispatcher scope | One `OrgClient` per dispatcher grant the deployment holds; the one whose scope covers the capability is used, `Exact` before `Any`. A deployment may hold several `Exact` grants. |
| G3 replay across a restart | No persisted nonces. After a start the forward refuses requests signed before it could have forgotten them (§3). |
| G3 token format | Opaque secret, looked up in a ledger that holds only its hash (§6). |
| G3 quota counters | Fixed one-minute windows, in memory. **A restart refills them**, and the docs must say so. |
| G3 deployments per forward | Configured cap, default 16, at most 32: what `examples/capacity.rs` measured in Stage 2. |
| G4 latency | v1 ships the fallback: whatever `OrgClient` does without readiness evidence (§8). Cold-start estimates are not fed into sensing. |
| G5 hosted account | **Still open.** Nothing here provisions or calls a cloud account. |

## 2. Transport and encoding

- HTTPS, `POST`, `content-type: application/json`, UTF-8. TLS may end at a proxy the
  operator runs in front; the forward then listens on loopback.
- Every JSON object is strict: an unknown field, a duplicate field or a missing
  required field is `malformed`. New fields need a new contract number.
- `contract` is the integer `1`. Anything else is `unsupported_contract`.
- Keys and the ids of organizations, identities and credentials are 64 lower-case hex
  digits. A nonce and a `call_id` are 32. Payloads are standard padded base64 in
  `payload_b64`; the bytes are opaque to the forward.
- Times are integer Unix milliseconds unless the name ends in `_seconds`. Integers
  stay below 2^53.
- A capability is a service name as `OrgClient::call` takes it, without the `nrpc:`
  prefix: 1 to 128 characters of `a-z 0-9 . _ -`, starting and ending with a letter or
  a digit.
- A deployment label is 1 to 63 characters of `a-z 0-9 -`, starting and ending with a
  letter or a digit.

### Bounds

| Bound | Value | Why |
|---|---|---|
| Payload, decoded, each way | 1 MiB default, 4 MiB most | `MAX_RPC_BODY_LEN` is 4 MiB (`src/adapter/net/cortex/rpc.rs:457`); in base64 with its envelope that is under Lambda's 6 MB synchronous limit |
| HTTP body | payload bound x 4/3 + 16 KiB | Checked before the body is buffered |
| Headers | 16 KiB | |
| Deadline | 30 s default, 1 ms to 300 s | |
| Calls in flight | 256 per forward, 64 per deployment | |
| Targets per scope | 32 | |
| Hosts per scope | 16 | |
| Registrations per deployment | 64, ended ones included | An ended one keeps its generation |
| Live tokens per forward | 10,000 | Expired and revoked ones make room; a live one is never evicted |
| Live tokens made from one root | 2,500 | One deployment or token that may delegate does not take the room of all others |
| Token chain length | 8 | |
| Token lifetime | 24 h most | `expires_at` is required, so there is no default |
| Lease | 24 h default, 60 s to 7 days | |

## 3. Requests to the forward

A deployment signs. A simple caller sends `authorization: Bearer <token>`. A request
with both, or with neither, is `unauthenticated`.

| Header | On | Value |
|---|---|---|
| `x-net-forward` | both | The forward's public key. The client pins it; another value is `wrong_forward` |
| `x-net-nonce` | both | 16 random bytes, 32 hex digits |
| `x-net-deployment` | signed | Deployment label |
| `x-net-timestamp` | signed | When it was signed |
| `x-net-signature` | signed | Ed25519, 128 hex digits |

**Signing transcript.** The ASCII domain, then each field as a 4-byte little-endian
length and its bytes. Integers are 8 bytes, little-endian.

```text
net-serverless-request-v1
  forward key (32) | deployment label | method | path | timestamp | nonce (16) | SHA-256(body) (32)
```

**Freshness.** A signed request is accepted from 30 s before to 5 s after the
forward's clock. Its nonce is remembered, per deployment, for as long as the request
would be accepted. Nothing stamped at or before a forgotten nonce is accepted either, so
setting the clock back does not reopen the past while the forward runs. At 16,384
remembered nonces the next request is refused as `busy`, never accepted unchecked.

**After a restart** the nonces are gone. The newest request the previous process can
have accepted was stamped no later than 5 s after it stopped. So until the forward's
clock has passed `start + 5 s`, and for every request stamped at or before that, it
answers `restarting`. Nothing was dispatched, so the client may sign again and resend.

This counts on a clock that does not go back over the restart. If it does, a request that
the previous process accepted after the time that the clock now shows is accepted once
more when that time comes again. Only somebody who read it inside TLS can send it. No
time is kept on disk against that: one wrong clock in the far future would then lock
every deployment out until an operator notices.

**Replies** carry `x-net-signature` under the forward's key, which is how a client
knows that it talked to the forward it pinned:

```text
net-serverless-reply-v1
  forward key (32) | request nonce (16) | HTTP status (8) | SHA-256(body) (32)
```

A reply without a valid signature proves nothing. After an invocation its outcome is
`unknown`. **This does not protect a bearer token**, which was sent before the reply.

### Operations

| Path | Verb | Request fields, next to `contract` |
|---|---|---|
| `/v1/invoke` | `call` | `call_shape`, `organization`, `capability`, `deadline_ms`, `payload_b64` |
| `/v1/query` | `query` | `organization`, `capability` |
| `/v1/registrations/put` | `offer` | `capability`, `endpoint`, `access`, `replaces_generation`, `lease_seconds` |
| `/v1/registrations/renew` | `offer` | `capability`, `generation`, `lease_seconds` |
| `/v1/registrations/withdraw` | `offer` | `capability`, `generation` |
| `/v1/tokens/delegate` | `delegate` | `scope` |

`call_shape` is required and `"unary"` is its only value. A missing or any other value
is `unsupported_call_shape`, before dispatch.

`deadline_ms` is the whole remaining budget when the client sent the request. The
forward starts its clock when it has read the headers.

`access` is `same_org`, `granted` or `same_org_or_granted`, the three values of
`OrgAccess` (`sdk/src/org/serve.rs:71`).

**Generations.** `replaces_generation` is `0` for a first registration and otherwise
the generation being replaced. The reply names the new one, which is one higher than
any that the capability ever had under this deployment. A put, renew or withdraw that
names another generation than the current one is `stale_generation`. An expired or
withdrawn registration has no current generation, so a late renewal is refused, and a
new put names the ended generation that the refusal reports as `current_generation`.

A put that replaces a registration and leaves `access` as it was ends no running call.
One that is not delivered yet goes to the new endpoint under the new generation. With
another `access` the running calls end as `unknown`, as they do after a withdrawal.
`net-serverless.deployment` (§7) cannot be registered: it is `malformed`.

## 4. Replies and outcomes

`/v1/invoke` answers one of five outcomes. The HTTP status is a hint for proxies and
logs; a client reads `outcome`.

| `outcome` | HTTP | Means | Ran? |
|---|---|---|---|
| `ok` | 200 | `payload_b64` is the provider's answer | Yes |
| `refused` | 4xx, 503 | Not dispatched to the provider's code. `code` says why | No |
| `denied` | 403 | The provider's admission refused: `denied`, `not_supported` or `unavailable` | No |
| `app_error` | 200 | The provider's code returned an error: `code` (number) and `message` | Yes |
| `unknown` | 504 | It may or may not have run: `timeout`, `connection_lost` or `bad_reply` | Cannot say |

Nothing in the forward or the npm client sends an invocation twice, whatever the
outcome. An `unknown` outcome is never turned into `refused`.

**Refusal codes.** `malformed`, `unsupported_contract`, `unsupported_call_shape`,
`too_large`, `unauthenticated`, `wrong_forward`, `stale_request`, `replayed`,
`restarting`, `scope`, `quota`, `busy`, `no_provider`, `provider_not_connected`,
`credentials` (the deployment's certificate or grant does not allow it or has run
out), `platform_rejected`, `deadline_too_short`, `stale_generation`,
`host_not_allowed`, `too_many`, `not_found`.

A nonce or timestamp that is missing or cannot be read is `malformed`. A missing
`x-net-forward` is `wrong_forward`. A header above that occurs twice is `malformed`.

`unauthenticated` is the same answer for an unknown deployment, a bad signature, and
an unknown, expired or revoked token.

**Across the mesh.** A provider that is itself a serverless deployment reports the two
outcomes that a native provider does not have as application statuses, which a handler
cannot return:

| Status | Becomes |
|---|---|
| `0xF501` | `refused`, `platform_rejected` |
| `0xF502` | `unknown` |
| `0xF503` | `refused`, `no_provider`: the registration ended meanwhile |

`0xF500` to `0xF50F` are reserved. A function that returns one gets
`NRPC_TYPED_HANDLER_ERROR` instead. A native handler could return them too: they are
what the provider says, as any application status is.

**What the forward makes of a call's end.** Only what is known to have stopped short of
the provider's code is `refused` or `denied`:

| The mesh says | Outcome |
|---|---|
| Nobody found, or no such service there any more | `refused`, `no_provider` |
| Found, and no grant to call it; no dispatcher grant for the capability | `refused`, `credentials` |
| No session with the provider | `refused`, `provider_not_connected` |
| The provider has no room | `refused`, `busy` |
| Admission refused | `denied` |
| Admission let it in, and its authority ended while it ran | `unknown` |
| An application status (`0x8000` and up, but those above) | `app_error` |
| A panic, a service that stopped meanwhile, a lost or oversized answer, a lost connection | `unknown` |

If several dispatcher grants cover the capability, the one for exactly it is used
first. Another is tried only if the SDK refused before it sent anything. A deployment
does not find its own registrations.

## 5. Delivery to an endpoint

The forward posts to the registered endpoint:

```json
{
  "contract": 1,
  "call_shape": "unary",
  "deployment": "orders",
  "capability": "orders.read",
  "generation": 3,
  "call_id": "<32 hex digits>",
  "deadline_at": 1798761600000,
  "caller": {
    "entity": "<hex>", "acting_org": "<hex>", "provider_org": "<hex>", "provider": "<hex>"
  },
  "payload_b64": "..."
}
```

with `x-net-forward`, `x-net-timestamp`, `x-net-nonce` and `x-net-signature` over

```text
net-serverless-delivery-v1
  forward key (32) | deployment label | timestamp | nonce (16) | SHA-256(body) (32)
```

`deadline_at` is 10 s after the deadline that the caller named, and at most 300 s from
now. If it named none, it is 30 s from now. A deadline is a time of the calling node's clock, which the mesh allows to be 10 s
behind. Taken as it is, a short call from such a node would be refused or cut short
here, after its admission. A caller that stops waiting earlier ends the request (below).

The wrapper checks, before any application code: the pinned forward key, the
signature, the timestamp (30 s and 5 s, as above), the deployment label, the contract,
`call_shape`, that it has a handler for the capability, and that the deadline has not
passed.

**Replay at the endpoint.** Instances share no memory, so the wrapper cannot promise
to run an envelope once. Each instance remembers the nonces it has seen. Somebody who
can read the delivery inside TLS could repeat it to another instance for up to 30 s.
The docs must say so; a handler with effects uses `call_id` to recognize a repeat.

The wrapper answers HTTP 200 with `x-net-serverless: 1` and

```json
{ "contract": 1, "call_id": "...", "outcome": "ok", "payload_b64": "..." }
```

or `"outcome": "app_error"` with `code` and `message`, or `"outcome": "refused"`
with `code`.

**What the forward makes of a reply**

| Reply | Outcome |
|---|---|
| The wrapper's, for this `call_id` | As it says. In a `refused`, the `call_id` may also be the empty string, because the wrapper may not have been able to read the delivery. The npm handler always leaves it empty there |
| 403, 404, 413 or 429 without the wrapper's header | `platform_rejected`: the platform answered before the function ran |
| The connection could not be opened | `platform_rejected` |
| Anything else, or none in time | `unknown` |

**Endpoints.** `https`, port 443, no user, no fragment, and a host name, not an
address. The host has to be in the deployment's `offer` scope and allowed by the
operator. Redirects are not followed and proxies from the environment are not used.
The name is resolved by the forward; if **any** address is not a public one the
delivery is refused, and the connection goes to an address that was checked. The
operator may list hosts that may be private, and only there another port: in the
operator's entry, never in the URL. For such a host the operator can name the one
certificate to trust instead of the public ones.

Host, scope, lease and generation are checked again for every delivery. At most 256
deliveries run at once, and 64 for one deployment; one more is `0xF501`.

**When the caller cancels or its deadline passes**, the forward closes the request. The
function may run on.

## 6. Scopes and bearer tokens

```json
{
  "verbs": ["call", "query"],
  "targets": [{ "organization": "<hex>", "capability": { "prefix": "orders." } }],
  "hosts": [],
  "expires_at": 1798761600000,
  "calls_per_minute": 60,
  "max_active": 4
}
```

- A capability target is `{"exact": name}` or `{"prefix": text}`. A prefix is a
  non-empty string that the name starts with. An exact name is narrower than itself
  and than any prefix of it; a prefix is narrower than any prefix of it.
- **No subnet targets in v1.** The plan lists them. The caller facade neither chooses
  nor learns the provider's subnet (`sdk/src/org/call.rs`, `call_exported`), so such a
  target could be written down but not enforced. A `subnet` field is unknown and so
  refused.
- `hosts` has to be empty without `offer`. Empty with `offer` allows no endpoint.
- A scope covers a request if one of its targets does. A child is no wider than its
  parent if each of its targets is covered by one of the parent's.

**Token.** `nsb1.<forward key, base64url>.<32 random bytes, base64url>`. The forward
stores and logs only SHA-256 of the whole string. It names one forward, and that one
refuses a token that names another.

**Ledger.** Every credential is a node in one tree: a deployment's workload
credential, or a token the operator issued, is a root; a delegated token names its
parent. Delegating from either gives a bearer token, and a bearer token always acts as
the shared identity, whatever its root. It therefore has to stay within the verbs
`call`, `query` and `delegate`, and within the forward's own organization.

A token that a deployment made also needs one of *that deployment's* dispatcher grants
to cover the capability, next to the shared identity's own; otherwise it is refused as
`credentials`. The organization signed what the deployment may call, and it does not
get around that by asking in another name.

Each request walks from the presented credential to its root. Every node has to be
live, not revoked and no wider than the one above it, and the root has to have been
made by this forward's operator. Then every node on the path is charged, or none is.

What a deployment asks about its registrations (`put`, `renew`, `withdraw`) is checked
in the same way and charged to a count of its own, 256 in a minute. Callers that use up
its limits, with tokens made from its credential, therefore cannot let a lease run out.

The ledger is on disk, the counters are not.

## 7. What the forward keeps, and the breaker

```text
state/
  forward.json             what the operator decides
  forward.key              delivery key seed
  mesh.psk                 the mesh key
  registrations.json       every registration and ended generation
  tokens.json              hash, parent, scope, revoked
  roster.json              signed by the organization root
  seen.json                the highest roster serial so far
  operator.json            address and secret of the operator's port, new at each start
  deployments/<label>/     identity.key, authority/, dispatcher-*.json,
                           grant-*.json, audience-*.key, deployment.json
  shared/                  the same, if there is a shared identity
```

**Two ports.** Clients come to `listen`, which has to be a loopback address because TLS
ends before it. The operator's commands come to a second loopback port with a random
secret from `operator.json`. They are not on the first one, so that no mistake in a
proxy exposes them.

**How soon a registration ends.** The handler is gone before a withdrawal is answered,
and within about a second of an expiry; a call that was on its way is `0xF503`. Members
drop the provider with its next announcement: at once, or within the 10 s that
announcements are coalesced. That needs an announcement that still names something, so
every deployment's node also serves `net-serverless.deployment`, which does nothing. A
partner's record has no such replacement and lasts until its 300 s run out.

**Installing a renewal** takes a restart. The warning goes away with it.

On Unix, secrets are owner-only and one that others can read is refused. On Windows
they take the permissions of their directory: the operator has to restrict it, and the
forward warns at every start. Files are replaced through a temporary one and a rename,
and are on disk before the operation is answered.

**Roster.** Signed by the organization root over

```text
net-org-forward-roster-v1
  organization (32) | forward key (32) | serial (8) | longest certificate, seconds (8)
  | count (8) | per identity, by entity: entity (32) | generation (8) | role (1) | label
```

Role `0` is a deployment, `1` the shared identity. The forward refuses to start an
identity that is not on it, whose certificate has another generation, or whose
certificate is valid for longer than the roster allows. It refuses a roster with a
lower serial than it has seen.

**Kill bundle.** An ordinary `OrgRevocationBundle` that sets the floor of every
identity on the roster to one above its generation. The command that signs a roster
writes the bundle next to it, so neither exists without the other.

Identities that are taken off the roster are in an older copy of the state directory all
the same. The bundle has them too if the previous one is given to the command
(`--previous-kill`), which carries every floor of it forward.

**How long a kill takes.** A node of the organization that has applied the bundle refuses
at once. So does a provider of a **partner** that has: it checks our certificates against
the floors that it has of ours. Any other node accepts an identity until the bundle
reaches it or the identity's certificate ends. The forward hosts none that is valid for
longer than the roster allows, which bounds this for what was stolen from it, and for no
longer certificate that the organization issued to the same identity.

**Renewal warnings** are as the plan's §7 says: from two thirds of the lifetime, first
in the status, in the health report, and in the reply to every lease renewal
(`warnings`).

## 8. What is added to the SDK

| Addition | Why it cannot be done outside |
|---|---|
| `OrgClient::toward(org)` | The pool is private to the facade. With credentials for a partner, `call` also considers our own providers, so the named organization would only be a label |
| `OrgClient::reach(service)` | `query` needs the number of providers found, callable and connected without calling one. `prepare` contacts them |
| `Mesh::serve_org_calls` and `OrgCall` | A byte handler learns neither the caller's deadline, which the delivery has to name, nor that the caller has cancelled, which ends the request (added in Stage 3) |
| `org::ForwardRoster` | An object signed by the organization root, which the CLI signs and the forward checks |

Nothing in admission or in the leaf changes, and no message gets a new form. One thing
in the core does: when the authority of a unary call ends while it runs, the provider
answers with the status of a refusal. It now adds the header that says that the handler
ran (`nrpc-handler-ran`), which existed already for replies that cannot be delivered.
Without it nobody can tell `denied` from `unknown`. **A provider of an older version does
not send it**, and a call that was ended there in this way is still told as `denied`.

**Selection changed since the plan's baseline.** Without readiness evidence,
`OrgClient` no longer always takes the lowest `EntityId`. It compares its own open
calls to two providers picked at random, and keeps the lowest id only when all are level
(`sdk/src/org/call.rs:1653`). Calls made one at a time still all go to one deployment;
calls made together spread. The plan's §5 is corrected.

## 9. Fixtures and negative schedules

`net/crates/net/adapters/serverless/tests/fixtures/contract_v1.json` holds keys,
requests, transcripts, signatures and replies. Rust and TypeScript both reproduce every
byte of the good messages. Each refuses the bad ones of the kinds that it receives: the
forward requests, scopes and endpoint replies, the npm package deliveries and forward
replies. The negative list:

- **Shape:** missing, unknown, and changed after signing.
- **Encoding:** unknown, duplicate and missing fields; wrong contract; upper-case hex;
  bad base64; a body one byte too long.
- **Signature:** another key, method, path, deployment, forward, body, timestamp or
  nonce.
- **Time:** 31 s old, 6 s ahead, before the restart line, the same nonce twice.
- **Delivery:** another deployment's envelope, a changed caller, a capability without a
  handler, a passed deadline.
- **Reply:** signed for another request, unsigned, for another `call_id`.
- **Scope:** each of verb, organization, capability and host outside; a child wider in
  each part; many children against one parent's limit.
