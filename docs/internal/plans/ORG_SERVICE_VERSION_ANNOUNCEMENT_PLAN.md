# Announcing the version of a protected service

## Status

**Not planned** (decided 2026-12-29). Drafted 2026-12-28, revision 1. Nothing here is
built. The code references are to `57761b720` on `LZL0/car-subsytems`, and to the
v0.51.0 release where it says so.

## The gap

A public service can say which contract it is on, and a caller can ask for providers
on one contract
([`NRPC_SERVICE_RETURN_TYPES_PLAN.md`](NRPC_SERVICE_RETURN_TYPES_PLAN.md)). A
protected service cannot. `describe_service` accepts a description of one, keeps it,
and never sends it.

So a caller of a protected service learns the provider's version by calling and being
refused. The vehicle testbed measured what that costs in a car that is half updated,
where a node takes calls from its own software level and the one before:

| Calls between nodes | G90 | W214 |
|---|---|---|
| One level apart: needed a second try | 61 of 220 | 118 of 263 |
| Two levels apart: no answer | 121 of 220 | 157 of 263 |

The second row would stay as it is: those nodes have no contract in common. But the
caller would know it before it calls, and could say so or choose another provider.

## Why it was left out

A member takes a private `service` entry only if its body is exactly `{}`
(`capability_parts_org.rs`, in 0.51.0 and today). A body that says more makes the
service disappear for every member on a current release. The earlier plan concluded
that this needs a version step.

**It does not.** The body cannot change, but another *kind* of entry can be added:

- An unknown kind still decodes, and a receiver without interest in it skips it
  without an error (rule 7, `wire/src/cap_part/record.rs`).
- In 0.51.0 a member's private receiver is interested in `service` entries only
  (`KindInterest::only(&[EntryKind::SERVICE])`).

So a 0.51 member sees the same services as before, and does not see the versions. This
is read from the source. Phase 1 has to prove it with a real 0.51.0 process.

## The design

### The entry

A new kind, `service_info` (6), in the private stream only. Its `id` is the service
name. Its body is the `ServiceBody` that a public `service` entry already has: the
contract and the schema fingerprint, both optional.

- **The `service` entry stays `{}`**, and stays what makes a service known. An info
  entry without its service is ignored.
- **A service that declares nothing has no info entry**, so nothing grows for those
  who do not use this.
- **Schemas are not sent.** They can be 64 KiB, and the need is to choose a provider.
  The fingerprint says whether two schemas are the same.
- **It is as private as the name.** It is sealed with the same audience key, so only
  members of the organization can read it. Relays see one more sealed part at most.

### What a receiver does

- The two entries can arrive in different parts. Until the info is there the version
  is **unknown**, which is a third answer beside "contract X" and "declares none".
- A provider on 0.51 never sends one, so its version stays unknown.
- An info entry that is malformed counts as unknown, and does not hide the service.

### What a caller sees

Following the rule that a new surface starts in `net-mesh-sdk`:

- `OrgClient::describe(service)` returns each provider that the caller may use with
  its version: a contract, none declared, or unknown.
- A call can ask for one contract, or for a list of contracts in order of preference.
- **Unknown is tried last, and not refused.** Otherwise a caller on this release could
  not reach a 0.51 provider any more. A caller can opt into refusing it.
- If providers exist and none is on a wanted contract, the call fails before anything
  is sent, with the reason that the public selector already uses
  (`SELECTOR_MISMATCH_REASON`).

A version is the provider's claim, as it is for public services. It chooses a provider
and grants nothing: admission does not look at it.

### Not covered: grants between organizations

A service granted to another organization is announced in an envelope that carries one
tag, bound to its grant. That is another format with other rules. It is left for later,
and those services read as unknown.

## Alternatives considered

- **Put the contract in the body of the `service` entry.** Rejected: it hides the
  service from every 0.51 member.
- **Send both, a new body to new members and `{}` to old ones.** Rejected: a relay
  cannot tell them apart, and one stream cannot say two things about one entry.
- **Put the version in the service's name** (`brake.decelerate.v2`). Works today and
  needs no change. But every grant, policy and topology then names versions, and a
  rollout has to issue new grants.
- **Ask the provider with a call.** One round trip for each pair and each restart. It
  is what the refusal does today, only more politely.

## Phases

1. **The entry, both ends.** The kind, the emitter, the receiver and the record that a
   member keeps. Shared fixtures for the new kind in the same commit.
   - **Proof:** `release_mix` with real 0.51.0 processes: with versions declared, every
     protected call that worked before works at every step of the upgrade, in both
     directions. Changing one contract sends one revision, not a new era.
   - **Proof:** a member holds a service whose info part was lost, reports it as
     unknown, and has it after the repair.
   - **Stop here for review.** This is the wire change.
2. **The Rust SDK.** `describe`, the contract selector, and unknown providers last.
   - **Proof:** a caller with two providers on different contracts calls the right one
     first. With none that matches, nothing is sent.
3. **The testbed.** Each protected service in the car declares its level.
   - **Proof:** one level apart, no call needs a second try (61 and 118 today). Two
     levels apart, all 121 and 157 are refused by the caller itself.
   - The time until every service is found after a start does not get worse than the
     spread between runs.
4. **The bindings**, in the order that the public description used.

## Risks

- **The record of a node with many services grows.** At most by one small entry for
  each service that declares something. A member takes 1,024 services from one
  provider, and a full node's receiver 16,384 entries from one stream, so the limit is
  not near. The smallest profile takes 32, which phase 1 has to look at.
- **Both entries change at an update, and arrive apart.** For a moment a caller can
  pair the new service with the old version. It then gets the refusal that it gets
  today, so callers have to keep handling one.
- **The browser leaf has its own receiver**, which has to skip the kind as well. It is
  to be checked in phase 1 together with 0.51.

## Decisions to make

1. **Is "unknown is tried last" right as the default?** I recommend it, because the
   alternative breaks calls to 0.51 providers.
2. **Is the fingerprint wanted as well as the contract?** I recommend sending both. It
   costs 32 characters where a schema is declared, and matches public services.
