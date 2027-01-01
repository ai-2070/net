# Serverless functions calling public Net capabilities

**Status: draft, 2027-01-01.** Not started. Follows the
[Serverless Capability Integration Plan](SERVERLESS_CAPABILITY_INTEGRATION_PLAN.md) and
[Serverless Contract v1](SERVERLESS_CONTRACT_V1.md).

Base: master at `32e861403` (#1860 merged). Paths are relative to `net/crates/net/`.

**Goal:** a function can call a capability served with plain `serve_rpc`, if the provider belongs to your organization or a listed partner.

**Not included:** offering public capabilities from functions, providers without an organization, streaming, and any change to who may connect.

## Rules
- The caller names the organization. The forward calls only a node whose current session was accepted on that organization's certificate (`MeshNode::peer_membership`).
- No certificate, or another organization's: the node is skipped. A name announced on the mesh is never enough.
- Public and protected calls never fall back to each other.
- A call is sent once, to one provider. Quotas, deadlines, size limits and `unknown` work as they do today.
- Existing tokens and deployments gain nothing from an upgrade.

## Steps
1. **SDK** (`sdk/src/org/`): add a public call and a `reach` that take an organization. They find providers by name, keep those with the right certificate, and check it again just before sending.
2. **Scope** (`scope_rules.rs`, `scope.rs`): add the verb `call_public` (bit 16). The narrowing rules already work on any bit, so only the constant is new. Re-run the Verus proofs and `mutants.sh`.
3. **Contract**: add `/v1/public/invoke` and `/v1/public/query`, with the same fields as the protected ones. Contract 1 forbids new fields, and requests are already signed over their path, so one kind can't be replayed as the other.
4. **Forward** (`forward.rs`, `invoke.rs`): route both paths, require `call_public` (the query needs `query` too), reuse the outcome mapping, and log the call as public.
5. **npm** (`sdk-serverless`): add `invokePublic` and `queryPublic`, the new verb, and the shared fixture cases.
6. **Docs**: contract, plan log and both READMEs. Say that the provider sees the forward's node as the caller.

## Tests
- Calls succeed to your own organization and to a partner; the partner call uses a deployment's key, as tokens stay within your organization.
- A node of another organization announces the same name: it never receives the payload.
- A protected and a public service share a name: each call reaches only its own kind.
- A scope without `call_public` is refused, and a child token can't add it.
- An expelled provider is not called. A provider lost mid-call gives `unknown`.
- The packed npm test makes one public call.

## Please decide
1. **New paths or contract 2?** I suggest new paths: current clients keep working, and an older forward refuses the call without running anything.
2. **Dispatcher grants:** public calls need none, so only the scope limits them, also for tokens a deployment makes. I suggest accepting that, because `call_public` has to be granted explicitly.
3. **Downgrade:** an older forward can't read a `tokens.json` that contains `call_public`. I suggest documenting it: revoke those tokens first.

## Delivery
One PR from master, with a commit per step. Before starting, check master's CI: #1860 was merged with 62 of its checks still pending.
