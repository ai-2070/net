#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proofs/bearer/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
crate=$(cd "$(dirname "$0")/../.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}

# name | file (`*_rules`: the code, the others: the theorems) | sed expression
mutations() {
  cat <<'LIST'
any-verb-is-enough|scope_rules|s/verbs \& verb == verb$/verbs \& verb != 0/
no-verb-allowed|scope_rules|s/    verb != 0 \&\& verbs/    verbs/
other-organization|scope_rules|/fn covers/,/^    }/s/if !same(&self.organization, organization) {/if false {/
exact-is-prefix|scope_rules|s/            same(name, &self.text)/            starts_with(name, \&self.text)/
prefix-backwards|scope_rules|/fn covers/,/^    }/s/starts_with(name, &self.text)/starts_with(\&self.text, name)/
child-other-organization|scope_rules|/fn within(&self, parent: &Target)/,/^    }/s/if !same(&self.organization, &parent.organization) {/if false {/
child-prefix-of-exact|scope_rules|s/self.exact \&\& same(&self.text/same(\&self.text/
child-extra-verb|scope_rules|s/if self.verbs \& !parent.verbs != 0$/if false/
child-outlives-parent|scope_rules|s/|| self.expires_at > parent.expires_at/|| false/
child-more-calls|scope_rules|s/|| self.calls_per_minute > parent.calls_per_minute/|| false/
child-more-at-once|scope_rules|s/|| self.max_active > parent.max_active/|| false/
child-extra-target|scope_rules|s/if !within_one(&self.targets\[i\], &parent.targets) {/if false {/
child-extra-host|scope_rules|s/if !parent.allows_host(&self.hosts\[i\]) {/if false {/
first-target-only|scope_rules|/pub fn allows(/,/^    }/s/while i < self.targets.len() {/while i < 1 \&\& i < self.targets.len() {/
root-of-anybody|scope_rules|s/ || !same(&chain\[0\].issuer, issuer)//
root-with-parent|scope_rules|s/chain\[0\].parent.is_some() || //
chain-of-any-length|scope_rules|s/ || chain.len() > MAX_CHAIN//
revoked-link|scope_rules|s/if chain\[i\].revoked {/if false {/
revoked-root-only|scope_rules|s/if chain\[i\].revoked {/if chain[0].revoked {/
expired-link|scope_rules|s/if now >= chain\[i\].scope.expires_at {/if false {/
good-a-moment-longer|scope_rules|s/if now >= chain\[i\].scope.expires_at {/if now > chain[i].scope.expires_at {/
link-unchecked|scope_rules|s/        if i > 0 {/        if false {/
first-link-unchecked|scope_rules|s/        if i > 0 {/        if i > 1 {/
link-spliced-in|scope_rules|s/Some(named) if same(named, &parent.id) => {}/Some(_) => {}/
parent-may-not-delegate|scope_rules|/fn check_link/,/^}/s/if !has_verb(parent.scope.verbs, DELEGATE) {/if false {/
narrow-without-right|scope_rules|/^pub fn narrow/,/^}/s/if !has_verb(parent.scope.verbs, DELEGATE) {/if false {/
narrow-widens|scope_rules|/^pub fn narrow/,/^}/s/if !scope.within(&parent.scope) {/if false {/
only-leaf-charged|quota_rules|/fn admit/,/^    }/s/^            meter.calls += 1;$/            if at == slot { meter.calls += 1; }/
only-leaf-counted-active|quota_rules|s/^            meter.active += 1;$/            if at == slot { meter.active += 1; }/
root-not-charged|quota_rules|s/^            meter.calls += 1;$/            if meter.parent.is_some() { meter.calls += 1; }/
root-not-checked|quota_rules|s/if calls >= meter.calls_per_minute {/if meter.parent.is_some() \&\& calls >= meter.calls_per_minute {/
parent-not-checked|quota_rules|/fn admit/,/Full::Calls/s/if meter.active >= meter.max_active {/if at == slot \&\& meter.active >= meter.max_active {/
one-call-too-many|quota_rules|s/if calls >= meter.calls_per_minute {/if calls > meter.calls_per_minute {/
one-too-many-at-once|quota_rules|s/if meter.active >= meter.max_active {/if meter.active > meter.max_active {/
refused-stays-charged|quota_rules|s/^                return Err(Full::Calls);/                self.meters[at].active += 1; return Err(Full::Calls);/
wrong-limit-named|quota_rules|s/^                return Err(Full::Active);/                return Err(Full::Calls);/
old-minute-counts-on|quota_rules|s/^                meter.calls = 0;/                {}/
minute-not-renewed|quota_rules|s/^                meter.minute = now;/                {}/
minute-goes-back|quota_rules|s/        if minute > self.minute {/        if minute != self.minute {/
given-back-twice|quota_rules|/fn release/,/^    }/s/meter.active -= 1;/meter.active = if meter.active > 1 { meter.active - 2 } else { 0 };/
given-back-by-leaf-only|quota_rules|/fn release/,/^    }/s/meter.active -= 1;/if at == slot { meter.active -= 1; }/
release-returns-calls|quota_rules|/fn release/,/^    }/s/meter.active -= 1;/meter.active -= 1; meter.calls = 0;/
parent-removed|quota_rules|s/^                    if p == slot {/                    if false {/
running-removed|quota_rules|s/ || self.meters\[slot\].active != 0 {/ {/
used-slot-taken|quota_rules|s/^            if !self.meters\[slot\].in_use {/            if true {/
parent-not-there|quota_rules|s/!self.meters\[p\].in_use/false/
theorem-wider|scope|/^fn bearer_attenuation_never_escalates/,/^{/s/made@\[j\]).scope.no_more_than((#\[trigger\] made@\[i\]).scope)/made@[i]).scope.no_more_than((#[trigger] made@[j]).scope)/
theorem-last-may-delegate|scope|/^fn bearer_verifier_trusts_no_holder/,/^{/s/has(chain@\[k - 1\].scope.verbs, DELEGATE)/has(chain@[k].scope.verbs, DELEGATE)/;/^fn bearer_verifier_trusts_no_holder/,/^{/s/carries(chain@\[k - 1\]/carries(chain@[k]/
theorem-shorter-chain|scope|/^fn bearer_verifier_trusts_no_holder/,/^{/s/chain@.len() <= MAX_CHAIN/chain@.len() < MAX_CHAIN/
theorem-never-full|quota|/^fn usage_counts_against_every_ancestor/,/^{/s/<= r.0.meters@\[k\].calls_per_minute/< r.0.meters@[k].calls_per_minute/
theorem-never-busy|quota|/^fn usage_counts_against_every_ancestor/,/^{/s/<= r.0.meters@\[k\].max_active/< r.0.meters@[k].max_active/
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 n=0 bad=0 name file edit code; shift
  local rules=$dir/adapters/serverless/src proof=$dir/proofs/bearer
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % JOBS)) -eq "$job" ] || continue
    rm -rf "$dir/adapters" "$dir/proofs"; mkdir -p "$rules" "$proof"
    cp "$crate"/adapters/serverless/src/{scope,quota}_rules.rs "$rules/"
    cp -r "$crate"/proofs/bearer/{src,Cargo.toml,Cargo.lock} "$proof/"
    case $file in
      *_rules) file=$rules/$file.rs ;;
      *) file=$proof/src/$file.rs ;;
    esac
    cp "$file" "$dir/before"
    sed -i "$edit" "$file"
    if cmp -s "$file" "$dir/before"; then echo "NOT APPLIED  $name"; bad=1; continue; fi
    code=0
    (cd "$proof" && CARGO_TARGET_DIR=$dir/target cargo nocap check --locked) > "$dir/$name.log" 2>&1 || code=$?
    # It has to be read, and refused.
    if [ $code -eq 1 ] && grep -q '^not proved' "$dir/$name.log" && ! grep -qE '^(proved|not read)' "$dir/$name.log"; then
      echo "caught       $name"
    else
      echo "MISSED       $name (exit $code)"; grep -A6 '^error' "$dir/$name.log" | head -20 || true; bad=1
    fi
  done < <(mutations)
  return $bad
}

# A name with a typo would test nothing, and that would look like success.
for name in "$@"; do
  mutations | cut -d'|' -f1 | grep -xF -- "$name" >/dev/null || { echo "no such mutant: $name" >&2; exit 2; }
done

pids=() bad=0
for ((job = 0; job < JOBS; job++)); do run "$job" "$@" & pids+=($!); done
for pid in "${pids[@]}"; do wait "$pid" || bad=1; done
exit $bad
