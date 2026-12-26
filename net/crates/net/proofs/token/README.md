# Proofs about permission tokens

[Verus](https://github.com/verus-lang/verus) proves the statements below about
[`identity/token.rs`](../../src/adapter/net/identity/token.rs), for every input and not only for those
a test tries. `cargo nocap check` runs it and lists what the proofs take for granted. It is made like
[the one for the wire crate](../../wire/proof/README.md).

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

### Chains

- **The verifier trusts no holder** (`verifier_trusts_no_holder`). Whatever chain is presented, of any
  length and made by anyone in any way, if `verify_authorizes` accepts it for an action on a channel:
  its first token is from one of the roots and its last one for the presenter; every token, the first
  included, allows that action on that channel and is signed by its issuer; that issuer is the subject
  of the token before, which has the right to delegate; the depth goes down at every link and so bounds
  the length; no window reaches outside an earlier one; at one time that the clock gave all of them
  were live; and none was revoked.
- **Never more than the root** (`never_more_than_the_root`). Any number of questions over one chain:
  nothing that its first token does not allow gets a yes.
- **No refusal without a reason** (`refuses_only_for_a_reason`), so that the first two are not true
  just because everything is refused.
- **Delegation does not escalate** (`delegation_never_escalates`). Delegate a token, then the result,
  and so on, any number of times: each token allows no action on any channel that an earlier one does
  not, has a depth one less than the one before, and expires when the first one does.

Where each thing is checked: `delegate_with_generation` narrows, but the verifier does not rely on that.
`verify_links` itself checks the root, the presenter, and per link the signature, the window, the
revocation, the scope with the channel, and the four conditions on two neighbours. A last token
that claims more than the first is not refused as such: what it claims beyond the first is.

### One token

- **Time** (`check_time_bounds_at`). For any clock value and tolerance, the exact window, without overflow.
- **Scopes** (`scope_arithmetic`, `unknown_bits_grant_nothing`). What `contains`, `intersect` and
  `union` mean, and that a bit without a name does not make a token allow any named action.
- **The signature covers every field** (`signature_covers_every_field`).

### The cache

- **A yes needs a good token** (`cache_grants_nothing_new`). Whatever the cache holds, `check` and
  `get_for_action` say yes only for a token that is signed by its issuer, live, not revoked, for this
  subject, and that allows the action on the channel.

## What is not

- **Forgery and theft of keys.** `signed` means that ed25519's strict verification accepts. That only the
  holder of the key can make such a signature is not stated anywhere here.
- That the issuer of a token in the cache may grant anything: `TokenCache::check` does not look at
  that, and only a chain with roots does.
- That a chain given to `verify_authorizes_presigned` was verified before: its contract says everything
  except that the signatures are good. `check_presented`, which remembers chains by their hash, is not covered.
- How large the tolerance for clocks is: it is an argument of the theorems.
- When the clock was read, or that it moves forward. The theorems speak of a time that the clock gave
  during the program. If it goes back between the two reads in `delegate`, the child can start before
  its parent; the verifier then refuses the chain.
- That a revocation is seen at once, and that a floor never goes down.
- That what `delegate` signs verifies, that nonces differ, and `try_issue`.
- Decoding from the wire, `candidates_for_action`, what the cache evicts, and that a token which is in
  it is found.

## What it takes for granted

`cargo nocap check` prints the list, with file and line. It has:

- Verus, its solver, and its contracts for the standard library.
- Contracts in [`src/token.rs`](src/token.rs): that verification is a function of key, message and
  signature; that a `Signature` is the bytes it was made of; that `clone` copies; that `to_le_bytes`
  gives little-endian bytes; that a keypair's id does not change. The others only say that a function does not panic.
- `current_timestamp`, `floor` and `is_subject_revoked`: what they return is named, and nothing said
  about it, not even that two calls agree.
- `CachedToken`: that the kept answer about its signature is the right one. `verified` may only be
  called for a token whose signature verifies, and that is checked. `insert_cached` and `fresh_nonce`
  are taken not to panic.

There is no axiom. `every_assumption` calls every function above twice, and `mutants.sh` asks that
`false` does not follow.

## Run it

Unpack the Verus release that [`proofs.yml`](../../../../../.github/workflows/proofs.yml) names,
install the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    cargo nocap check --locked     # the proofs
    ./mutants.sh                   # 38 broken versions, each of which has to be refused

## When you change the code

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and `net-mesh`
does not depend on Verus. This directory is a package of its own that compiles the real `token.rs`,
`entity.rs` and the wire crate's `channel/name.rs`. Functions without a contract are not looked at.
`src/token.rs` is included into the module it is about, because it is about private fields.
`wire/proof/README.md` says what to do when the check fails.

Before you add an assumption, call it in `every_assumption`, and try to prove `false` there.
