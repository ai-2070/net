#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proofs/reservation/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
crate=$(cd "$(dirname "$0")/../.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}
fold=src/adapter/net/behavior/fold workflow=src/adapter/net/cortex/workflow

# name | file | sed expression
mutations() {
  cat <<'LIST'
claim-for-another|reservation|s/Some(h) => h == publisher,/Some(h) => h != 0,/
free-claim-for-another|reservation|s/if to.holder() == Some(publisher) {/if to.holder().is_some() {/
free-over-free|reservation|s/(Free | Released { .. }, Free | Released { .. }) => false/(Free | Released { .. }, Free | Released { .. }) => true/
release-of-another-acquisition|reservation|s/) => held == acquisition,/) => held == acquisition || true,/
back-from-active|reservation|s/(Active { .. }, Reserved { .. }) => false/(Active { .. }, Reserved { .. }) => true/
job-cannot-start|reservation|s/(Reserved { .. }, _) => true,/(Reserved { .. }, to) => !matches!(to, Active { .. }),/
same-generation-again|reservation|s/if incoming.generation <= entry.generation {/if incoming.generation < entry.generation {/
no-generation-check|reservation|s/if incoming.generation <= entry.generation {/if false {/
takeover-before-deadline|reservation|s/&& now() >= \*deadline {/{/
takeover-after-deadline-only|reservation|s/now() >= \*deadline/now() > *deadline/
takeover-in-another-name|reservation|s/if \*new_holder == publisher && now/if now/
tie-break-by-id|reservation|s/&& now() >= \*deadline {/\&\& (publisher < entry.node_id || now() >= *deadline) {/
tie-break-by-deadline|reservation|s/&& now() >= \*deadline {/\&\& (matches!(incoming.payload.state, ReservationState::Reserved { until_unix_us, .. } if until_unix_us < *deadline) || now() >= *deadline) {/
active-taken-over|reservation|/Active{H} cannot be changed by anyone but H/,/^        }/s/MergeAction::Reject/MergeAction::Replace/
wrong-resource|reservation|s/^        payload.resource_id$/        payload.resource_id \& 0xffff/
retention-half|reservation|s/.div_ceil(1_000_000)/.div_ceil(2_000_000)/
retention-without-spare|reservation|s/^        + 1;/        + 0;/
retention-overflows|reservation|s/.saturating_sub(now_unix_us)/ - now_unix_us/
retention-without-limit|reservation|s/^        Some(MAX_TTL_SECS)$/        Some(u32::MAX)/
heard-same-generation|reservation|s/incoming.generation > entry.generation/incoming.generation >= entry.generation/
heard-for-another|reservation|s/ \&\& names_only(to, publisher)//
heard-earlier-acquisition|reservation|s/=> acquisition < held,/=> acquisition < held \&\& false,/
heard-later-acquisition-refused|reservation|s/=> acquisition < held,/=> acquisition != held,/
heard-release-refused|reservation|s/ReservationState::Free | ReservationState::Released { .. } => true,/ReservationState::Free | ReservationState::Released { .. } => false,/
heard-release-before-deadline|reservation|s/=> now() >= \*until_unix_us,/=> now() > 0 || *until_unix_us > 0,/
heard-release-of-a-running-job|reservation|s/ReservationState::Active { .. } | ReservationState::Activated { .. } => false,/ReservationState::Active { .. } | ReservationState::Activated { .. } => true,/
lease-for-nobody|lease|s/holder: self.node_id,/holder: 0,/
lease-says-acquired|lease|s/ApplyOutcome::Rejected => TaskLeaseOutcome::Contended/ApplyOutcome::Rejected => TaskLeaseOutcome::Acquired/
lease-same-generation|lease|s/self.generation += 1;/{}/
release-says-freed|lease|s/ApplyOutcome::Inserted | ApplyOutcome::Replaced$/ApplyOutcome::Inserted | ApplyOutcome::Replaced | ApplyOutcome::Rejected/
theorem-table-lets-others-start|rules|s/(Reserved { until_unix_us, .. }, Reserved { .. }) => at/(Reserved { until_unix_us, .. }, _) => at/
theorem-takeover-at-deadline|theorems|s/before(r, e, events, i) matches Some(c) ==> c.fresh(at as int) }/true }/
theorem-tie-break-too-early|theorems|s/^        at + quiet <= later, a.fresh/        at <= later, a.fresh/
theorem-tie-break-late|theorems|s/a.fresh(later as int), b.fresh(later as int),/a.fresh(later as int),/
theorem-tie-break-by-id|theorems|s/ ensures fold_rule(r).keeps_holders(r, 0) {}/ ensures forall|a: Claim, b: Claim, at: u64, later: u64| reserves(r, a) \&\& reserves(r, b) ==> fold_rule(r).holder_after(a, at, b, later) == fold_rule(r).holder_after(b, at, a, later) {}/
theorem-both-same-holder|theorems|s/requires a != b, holds/requires holds/
theorem-holder-may-release|theorems|s/if claim.publisher == holder { claim.holder() is Some }/if claim.publisher == holder { true }/
theorem-entry-may-go|theorems|s/^        Event::Gone => false,/        Event::Gone => true,/
theorem-any-last-word|theorems|s/c.generation < top.generation \&\& !earlier_acquisition(c.about.state, top.about.state)/c.generation < top.generation/
theorem-older-last-word|theorems|s/c.generation < top.generation \&\& !earlier/!earlier/
theorem-last-word-of-its-own|theorems|s/claim.publisher == top.publisher ==> !own,/true,/
theorem-release-before-claim|theorems|s/^        claim.generation < release.generation, /        /
theorem-disputed|theorems|s/^    &&& undisputed(r, e, events, top.publisher)$//
theorem-twice-after-another|theorems|s/ matches Some(c) && c.publisher == again.publisher)/ is Some)/
theorem-clock-too-far-ahead|theorems|s/&& owner_clock\[i\] + ahead < until)/\&\& owner_clock[i] < until)/
theorem-shorter-renewal|theorems|s/u >= until && claim ==/claim ==/
theorem-renewal-same-generation|theorems|s/requires held.0 < next.0/requires held.0 <= next.0/
theorem-takeover-early|theorems|s/(if at >= held.1 {/(if at + 1 >= held.1 {/
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 n=0 bad=0 name file edit code; shift
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % JOBS)) -eq "$job" ] || continue
    rm -rf "$dir/src" "$dir/proofs"; mkdir -p "$dir/proofs/reservation" "$dir/$fold" "$dir/$workflow"
    cp "$crate/$fold"/{reservation,state,wheel,wire}.rs "$dir/$fold/"
    cp "$crate/$workflow"/{lease,types}.rs "$dir/$workflow/"
    cp -r "$crate"/proofs/reservation/{src,Cargo.toml,Cargo.lock} "$dir/proofs/reservation/"
    case $file in
      reservation) file=$dir/$fold/$file.rs ;;
      lease) file=$dir/$workflow/$file.rs ;;
      *) file=$dir/proofs/reservation/src/$file.rs ;;
    esac
    cp "$file" "$dir/before"
    sed -i "$edit" "$file"
    if cmp -s "$file" "$dir/before"; then echo "NOT APPLIED  $name"; bad=1; continue; fi
    code=0
    (cd "$dir/proofs/reservation" && CARGO_TARGET_DIR=$dir/target cargo nocap check --locked) > "$dir/$name.log" 2>&1 || code=$?
    # It has to be read, and refused.
    if [ $code -eq 1 ] && grep -q '^not proved' "$dir/$name.log" && ! grep -qE '^(proved|not read)' "$dir/$name.log"; then
      echo "caught       $name"
    else
      echo "MISSED       $name (exit $code)"; grep -A6 '^error' "$dir/$name.log" | head -20; bad=1
    fi
  done < <(mutations)
  return $bad
}

pids=() bad=0
for ((job = 0; job < JOBS; job++)); do run "$job" "$@" & pids+=($!); done
for pid in "${pids[@]}"; do wait "$pid" || bad=1; done
exit $bad
