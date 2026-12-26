#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proofs/token/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
net=$(cd "$(dirname "$0")/../.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}

# name | file (`token`: the code, `proof`: the theorems) | sed expression
mutations() {
  cat <<'LIST'
root-unchecked|token|s/if !roots.iter().any(/if false \&\& !roots.iter().any(/
leaf-unbound|token|s/if last.subject.as_bytes() != presenter.as_bytes() {/if false {/
link-may-allow-less|token|s/if !t.authorizes(action, channel_hash) {/if false {/
link-spliced-in|token|s/if child.issuer.as_bytes() != parent.subject.as_bytes() {/if false {/
parent-may-not-delegate|token|s/if !parent.scope.contains(TokenScope::DELEGATE) {/if false {/
depth-may-stay|token|s/child.delegation_depth >= parent.delegation_depth/child.delegation_depth > parent.delegation_depth/
child-outlives-parent|token|s/ || child.not_after > parent.not_after {/ {/
child-starts-before-parent|token|s/if child.not_before < parent.not_before || /if /
first-pair-skipped|token|s/for i in 1..self.tokens.len() {/for i in 2..self.tokens.len() {/
revoked-link-accepted|token|s/if revocation.is_revoked(t) {/if false {/
stored-chain-unsigned|token|s/^                    t.verify()?;/                    {}/
same-start-refused|token|s/child.not_before < parent.not_before/child.not_before <= parent.not_before/
expires-a-second-late|token|s/if now >= self.not_after.saturating_add/if now > self.not_after.saturating_add/
early-bound-underflows|token|s/self.not_before.saturating_sub(skew_secs)/(self.not_before - skew_secs)/
late-bound-overflows|token|s/self.not_after.saturating_add(skew_secs)/(self.not_after + skew_secs)/
any-width|token|s/if self.not_after.saturating_sub(self.not_before) > MAX_TOKEN_TTL_SECS {/if false {/
delegate-widens|token|s/self.scope.intersect(restricted_scope)/self.scope.union(restricted_scope)/
delegate-keeps-depth|token|s/delegation_depth: self.delegation_depth - 1,/delegation_depth: self.delegation_depth,/
delegate-below-zero|token|s/if self.delegation_depth == 0 {/if false {/
delegate-without-right|token|s/if !self.scope.contains(TokenScope::DELEGATE) {/if false {/
delegate-by-anyone|token|s/if signer.entity_id().as_bytes() != self.subject.as_bytes() {/if false {/
any-bit-is-enough|token|s/(self.bits & other.bits) == other.bits/(self.bits \& other.bits) != 0/
empty-action-allowed|token|s/if other.bits == 0 {/if false {/
channel-zero-is-all|token|s/^        self.channel_hash == channel$/        self.channel_hash == channel || self.channel_hash == 0/
unnamed-bit-counts|token|s/Self = Self { bits: 0b1_0000 }/Self = Self { bits: 0b11_0000 }/
depth-not-signed|token|s/buf\[off\] = self.delegation_depth;/buf[off] = 0;/
cache-ignores-revocation|token|s/^            && !self.revocation.is_revoked(t)$//
cache-ignores-subject|token|s/^            && t.subject.as_bytes() == subject.as_bytes()$//
cache-ignores-signature|token|s/self.signature_verifies() && self.token/self.token/
cache-ignores-scope|token|s/^            && t.authorizes(action, channel_hash)$//
stored-as-verified|token|/pub fn insert(/,/^    }/s/token.verify()?;/{}/
revoked-subject-ignored|token|s/^            || self.is_subject_revoked(&token.subject)$//
floor-off-by-one|token|s/token.issuer_generation < self.floor/token.issuer_generation <= self.floor/
theorem-shorter-chain|proof|s/ts.len() <= ts\[0\].delegation_depth + 1/ts.len() <= ts[0].delegation_depth/
theorem-last-may-delegate|proof|s/forall|i: int| 0 <= i < ts.len() - 1 ==> has(/forall|i: int| 0 <= i < ts.len() ==> has(/
theorem-any-window|proof|s/&& line@.i - 1..not_before <= line@.i..not_before$//
theorem-all-bits|proof|s/ == u.scope.mask() & 0b1_1111, a/ == u.scope.mask() \& 0b0_1111, a/
assumptions-contradict|proof|s/^        true,$/        false,/
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 n=0 bad=0 name file edit code; shift
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % JOBS)) -eq "$job" ] || continue
    rm -rf "$dir/src" "$dir/wire" "$dir/proofs"
    mkdir -p "$dir/src/adapter/net/identity" "$dir/wire/src/channel" "$dir/proofs/token"
    cp "$net"/src/adapter/net/identity/{token,entity}.rs "$dir/src/adapter/net/identity/"
    cp "$net/wire/src/channel/name.rs" "$dir/wire/src/channel/"
    cp -r "$net"/proofs/token/{src,Cargo.toml,Cargo.lock} "$dir/proofs/token/"
    case $file in
      token) file=$dir/src/adapter/net/identity/token.rs ;;
      proof) file=$dir/proofs/token/src/token.rs ;;
    esac
    cp "$file" "$dir/before"
    sed -i "$edit" "$file"
    if cmp -s "$file" "$dir/before"; then echo "NOT APPLIED  $name"; bad=1; continue; fi
    code=0
    (cd "$dir/proofs/token" && CARGO_TARGET_DIR=$dir/target cargo nocap check --locked) > "$dir/$name.log" 2>&1 || code=$?
    # It has to be read, and refused.
    if [ $code -eq 1 ] && grep -q '^not proved' "$dir/$name.log" && ! grep -qE '^(proved|not read)' "$dir/$name.log"; then
      echo "caught       $name"
    else
      echo "MISSED       $name (exit $code)"; grep -A6 '^error' "$dir/$name.log" | cut -c1-300 | head -20; bad=1
    fi
  done < <(mutations)
  return $bad
}

pids=() bad=0
for ((job = 0; job < JOBS; job++)); do run "$job" "$@" & pids+=($!); done
for pid in "${pids[@]}"; do wait "$pid" || bad=1; done
exit $bad
