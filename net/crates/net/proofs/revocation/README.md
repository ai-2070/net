# Proofs about how Net keeps revocations

[Verus](https://github.com/verus-lang/verus) proves the statements below about three files, for
every input and not only for those a test tries:

- [`subnet/floor_rules.rs`](../../src/adapter/net/subnet/floor_rules.rs): what a subtree floor or a
  subject floor does to the floor held for its key.
- [`subnet/floor_queue.rs`](../../src/adapter/net/subnet/floor_queue.rs): which accepted floors still
  have to go to disk, and in what order.
- [`behavior/org_revocation_rules.rs`](../../src/adapter/net/behavior/org_revocation_rules.rs): what
  merging and pruning do to an org node's grant denylist and to its membership floors.

They hold decisions only. The registries, the locks, the files and the signature checks are in the
modules that call them. `cargo nocap check` runs the proofs and lists what they take for granted.

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

### Subnet floors ([`src/floors.rs`](src/floors.rs))

- **The rules.** Called for the facts of one key in any sequence, `first` and `advance` leave exactly
  the floor that the model says (`subtree_floor`, `subject_floor`), and `refuses` refuses exactly what
  the model refuses. The other theorems are about a registry that runs the model for each key.
- **Floors only rise.** Whatever facts come in, in whatever order and however often, no floor leaves,
  and no generation, revision watermark or auth epoch goes down.
- **Refused stays refused.** What a floor refuses once it refuses after any further facts, for the same
  topology epoch.
- **Replay.** The accepted facts, applied again in the order of acceptance, give the same floors,
  watermarks and auth epochs, and each is accepted again.
- **Subject floors add up.** After any facts, the floor of a subject has for each right the highest
  generation that any of them asked for, and the highest revision of any. So neither order nor repeats
  matter for which requests are refused, whatever the revisions, and a removal applies from its arrival
  on, whatever arrived before it.
- **Order of subtree floors.** Floors and watermarks depend only on the order of the facts that share a
  key. For one subtree the order matters: generation 5 at revision 1, then 3 at revision 2, leaves 5; the
  other way round leaves 3. If no higher revision asks for less, no order matters, and neither do
  repeats.
- **Repeats.** A fact that was taken in before changes nothing when it comes again, whatever came
  between, and is not logged again.

### The log ([`src/log.rs`](src/log.rs))

- Log and queue together are the facts the store was opened with and then those accepted, in the order of
  acceptance, however accepting and writing interleave and whichever writes fail, unless the store says
  that a fact was lost. When it says that all is logged, the log is that sequence.

### Revoked grants ([`src/grants.rs`](src/grants.rs))

- **The maps.** `merge_grant_entry` and `retire_expired_grants`, called in any sequence, leave exactly
  the entries and expiry marks the model says. The other theorems are about the model.
- **Revoked stays revoked.** An entry goes only if one prune saw it expired and a later one read a clock
  more than seven days past that. Clocks may jump either way.
- **Refused while it could verify.** Whenever a revoked grant is within its window at the node's clock,
  with up to five minutes of tolerance, it is in the denylist. This needs three things: the merge did not
  find it expired; its `not_after` was at most 30 days and 5 minutes ahead of the clock at the merge; and
  no prune so far read a clock more than seven days ahead of the one now.
- **Merging removes nothing**, and never makes an entry end earlier.
- **Nothing is kept for ever.** After the last merge of a grant, a prune whose clock is past the longest
  an entry can be kept, and no earlier than any prune before it, and then one more than seven days
  later leave no entry of it.

### Membership floors of an org

- Merging leaves the highest floor asserted, so no order and no repeat matters (`org_floor`).

## What is not

- The code around the rules: that `SubnetFloorRegistry` and `OrgRevocationState` call them for the
  right key and under the lock they say, that `max_floor` and `subject_refuses` look at every scope
  above the target, and the two `BTreeMap` loops over a bundle. Tests cover these.
- `OrgRevocationStore`: files, the live view it publishes, and `grant_revocations_retained_by`.
- `SubnetFloorStore::append`, which logs a fact without the registry, and that the bytes read back are
  the bytes written and decode to the fact.
- That a fact or bundle is what its issuer signed. The proofs start from verified ones.
- How many entries there are. The limits per org are checked where bundles come in.
- The ports in `leaf/src/org`.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver and its contracts for the standard library.
- That `[T]::to_vec` clones each element, in order.
- That `Queue::prior`, which looks for a fact among the pending ones, does not panic. Nothing is claimed
  of its answer.

The theorems about the denylist hold for any key type whose `Ord` is a total order in which only equal
keys are equal. `denylist_of_numbers` shows that there is one. The real key, `RevokedGrantKey`, derives
its `Ord`, and that this is such an order is not proved.

The durations are repeated as numbers in `org_revocation_rules.rs`. `net-mesh` does not compile if one of
them differs from the constant it repeats.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs, a few seconds once Verus's library is built
    ./mutants.sh                   # 45 broken versions, each of which has to be refused

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and
`net-mesh` does not depend on Verus. What to do when a change breaks a proof is in the README of the
[proofs about the wire crate](../../wire/proof/README.md).
