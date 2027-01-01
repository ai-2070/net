# Proofs about what a bearer credential allows

[Verus](https://github.com/verus-lang/verus) proves the statements below about two files of the serverless
forward, for every input and not only for those a test tries:

- [`scope_rules.rs`](../../adapters/serverless/src/scope_rules.rs): what a credential allows, what a narrower
  one is, and when a chain of them is good.
- [`quota_rules.rs`](../../adapters/serverless/src/quota_rules.rs): whom a request is charged to.

They hold decisions only. The ledger that finds the chain, the lock, the clock and the hashes are in
`ledger.rs`, which calls them. `cargo nocap check` runs the proofs and lists what they take for granted.

## What is proved

The comment that starts with `THEOREM` on each function says exactly what. In short:

- **Attenuation** ([`src/scope.rs`](src/scope.rs), `bearer_attenuation_never_escalates`). Narrow a credential,
  then the result, and so on, as often as you like. Nothing that comes out allows a verb on a capability, or a
  host, that an earlier one does not. None has a higher limit, and none outlives an earlier one.
- **The verifier trusts no holder** (`bearer_verifier_trusts_no_holder`). Whoever made the chain, and however: if
  `check_chain` accepts it, the trusted issuer made its root, each other credential names the one before it, which
  may delegate, each allows no more than any before it, and each is live and not revoked.
- **It refuses only for a reason** (`bearer_refuses_only_for_a_reason`). A chain without a fault is accepted, and a
  refusal names a fault that is there. So the others do not hold merely because everything is refused.
- **Usage** ([`src/quota.rs`](src/quota.rs), `usage_counts_against_every_ancestor`). For any tree of credentials and
  any requests, in any order and with any clock: the requests admitted in one minute for a credential and all its
  descendants together are never more than its limit, and neither are those that run at once. A refused request
  charges nobody.

## What is not

- **Theft.** Whoever holds a bearer token can use it. These theorems bound what it allows, not who uses it.
- That a hash identifies a token, or that a token cannot be guessed.
- `ledger.rs`: that it presents the chain that the ledger holds, charges the meter of the credential that was
  checked, holds its lock over both, and ends a request exactly once. Its tests try this.
- The clock, and that the minutes it counts are minutes.
- Usage over a restart. The counters are in memory and start again at nothing.
- That a scope in JSON means what its author meant. `scope.rs` reads it.

The usage theorem is about the history that its own loop writes down next to each call of the code. It covers
every sequence of calls, one after the other, which is what the lock makes of them.

## Run it

Unpack the Verus release that [`proofs-core.yml`](../../../../../.github/workflows/proofs-core.yml) names, install
the Rust version it names, and `cargo-nocap` as it does. Then, from this directory:

    export NOCAP_VERUS_DIR=/path/to/verus
    export RUSTUP_TOOLCHAIN=1.100.1   # the one it names: this repository pins another for everything else
    cargo nocap check --locked     # the proofs, a few seconds once Verus's library is built
    ./mutants.sh                   # 51 broken versions, each of which has to be refused

The contracts are `#[cfg_attr(verus_only, ..)]` in the source. No other build sees them, and the forward does not
depend on Verus. `mutants.sh` edits the source by pattern, so run it after `cargo fmt`, too: a pattern that no
longer matches is reported and fails.
