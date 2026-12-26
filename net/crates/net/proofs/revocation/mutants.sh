#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proofs/revocation/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
crate=$(cd "$(dirname "$0")/../.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}

# name | file | sed expression
mutations() {
  cat <<'LIST'
older-subtree-fact-lowers-watermark|floor_rules|/fn advance(&mut self, minimum_generation/,/^    }$/s/if revision > self.revision {/if true {/
equal-revision-applies|floor_rules|s/if revision > self.revision {/if revision >= self.revision {/
watermark-stays|floor_rules|s/self.revision = revision;/{}/
floor-goes-down|floor_rules|s/let changed = minimum_generation > self/let changed = minimum_generation != self/
first-floor-unreported|floor_rules|s/changed: minimum_generation > 0,/changed: false,/
unnamed-right-raised|floor_rules|s/if named\[i\] && minimum_generation > generations\[i\] {/if minimum_generation > generations[i] {/
right-goes-down|floor_rules|s/if named\[i\] && minimum_generation > generations\[i\] {/if named[i] {/
overtaken-floor-dropped|floor_rules|s/let changed = minimum_generation > self/let changed = revision > self.revision \&\& minimum_generation > self/
overtaken-removal-dropped|floor_rules|s/let changed = raise(&mut self.generations/let changed = revision > self.revision \&\& raise(\&mut self.generations/
overtaken-removal-not-logged|floor_rules|s/let mut accepted = changed;/let mut accepted = false;/
older-fact-lowers-watermark|floor_rules|/let mut accepted = changed;/,/^    }$/s/if revision > self.revision {/if changed || revision > self.revision {/
last-right-forgotten|floor_rules|s/while i < 3 {/while i < 2 {/
delegated-leaf-passes|floor_rules|s/if requested\[i\] && floor > 0 && (one_hop ||/if requested[i] \&\& floor > 0 \&\& (/
leaf-at-floor-refused|floor_rules|s/leaf_generation < floor)/leaf_generation <= floor)/
org-floor-goes-down|rules|s/if asserted > \*held {/if asserted != *held {/
dropped-at-once|rules|s/if now_secs > first.saturating_add(GRACE_SECS) {/if true {/
dropped-unmarked|rules|s/seen.insert(\*key, now_secs);/dropped.push(*key);/
mark-not-reported|rules|/seen.insert(\*key, now_secs);/,/}/s/changed += 1;/{}/
marked-in-the-past|rules|s/seen.insert(\*key, now_secs);/seen.insert(*key, 0);/
skew-ignored|rules|s/now_secs > not_after.saturating_add(SKEW_SECS)/now_secs > not_after/
earlier-end-wins|rules|s/if \*held >= not_after {/if *held <= not_after {/
no-clamp|rules|s/let not_after = not_after.min(horizon);/{}/
clamped-to-now|rules|s/not_after.min(horizon)/not_after.min(now_secs)/
old-mark-stays|rules|/\*held = not_after;/,/}/s/seen.remove(&key);/{}/
mark-outlives-entry|rules|s/^        seen.remove(key);/        {}/
never-dropped|rules|s/^        revoked.remove(key);/        {}/
window-closes-late|rules|s/now_secs >= not_after.saturating_add(skew_secs)/now_secs > not_after.saturating_add(skew_secs)/
grace-too-short|rules|s/saturating_add(GRACE_SECS)/saturating_add(SKEW_SECS)/
refused-fact-queued|floor_queue|s/if acceptance.accepted {/if true {/
lost-not-said|floor_queue|s/self.lost = true;/{}/
durable-though-lost|floor_queue|s/self.pending.is_empty() && !self.lost/self.pending.is_empty()/
durable-though-pending|floor_queue|s/self.pending.is_empty() && !self.lost/!self.lost/
all-pending-cleared|floor_queue|s/self.pending = self.pending.split_off(written);/self.pending = Vec::new();/
landed-not-counted|floor_queue|s/self.logged = logged;/{}/
log-over-its-cap|floor_queue|s/self.logged + self.pending.len() < MAX_LOGGED_FLOORS/self.logged + self.pending.len() <= MAX_LOGGED_FLOORS/
theorem-any-order|floors|/fn any_order_revokes_the_same/,/ensures/s/ <==> b.contains(f)/ ==> b.contains(f)/
theorem-same-epochs|floors|/fn any_order_revokes_the_same/,/refused_by/s/run(a).floors == Registry::empty().run(b).floors/run(a) == Registry::empty().run(b)/
theorem-subtree-floor-met-refuses|floors|/fn a_subtree_floor_that_arrived_refuses/,/ensures/s/ c.generation < facts\[x\].generation,//
theorem-floor-met-refuses|floors|/fn a_subject_floor_that_arrived_refuses/,/ensures/s/ q.one_hop || q.leaf.generation < facts\[x\].generation,//
theorem-log-without-order|floors|s/{ log.push(f) } else { log }/{ seq![f] + log } else { log }/
theorem-one-reading|grants|s/0 <= a < b < calls.len() && i < b ==> ((/0 <= a < b < calls.len() \&\& i < a ==> ((/
theorem-any-clock|grants|s/ ==> y <= t + GRACE_SECS),/ ==> y <= t + GRACE_SECS + 3),/
theorem-merged-expired|grants|/fn refused_while_it_could_verify/,/ensures/s/!expired(not_after, now), //
theorem-forgotten-sooner|grants|s/now > x + GRACE_SECS,/now >= x + GRACE_SECS,/
theorem-prunes-remove-nothing|grants|s/ ==> (#.trigger. more\[i\]) is Merge$/ ==> (#[trigger] more[i]) == more[i]/
theorem-log-though-lost|log|s/ensures !r.1.lost ==> /ensures /
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 net=$WORK/$1/src/adapter/net n=0 bad=0 name file edit code; shift
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % JOBS)) -eq "$job" ] || continue
    rm -rf "$dir/src" "$dir/proofs"; mkdir -p "$dir/proofs/revocation" "$net/subnet" "$net/behavior"
    cp "$crate"/src/adapter/net/subnet/floor_{rules,queue}.rs "$net/subnet/"
    cp "$crate/src/adapter/net/behavior/org_revocation_rules.rs" "$net/behavior/"
    cp -r "$crate"/proofs/revocation/{src,Cargo.toml,Cargo.lock} "$dir/proofs/revocation/"
    case $file in
      floor_*) file=$net/subnet/$file.rs ;;
      rules) file=$net/behavior/org_revocation_rules.rs ;;
      *) file=$dir/proofs/revocation/src/$file.rs ;;
    esac
    cp "$file" "$dir/before"
    sed -i "$edit" "$file"
    if cmp -s "$file" "$dir/before"; then echo "NOT APPLIED  $name"; bad=1; continue; fi
    code=0
    (cd "$dir/proofs/revocation" && CARGO_TARGET_DIR=$dir/target cargo nocap check --locked) > "$dir/$name.log" 2>&1 || code=$?
    # It has to be read, and refused.
    if [ $code -eq 1 ] && grep -q '^not proved' "$dir/$name.log" && ! grep -qE '^(proved|not read)' "$dir/$name.log"; then
      echo "caught       $name"
    else
      echo "MISSED       $name (exit $code)"; grep -A6 '^error' "$dir/$name.log" | head -20 || true; bad=1
    fi
  done < <(mutations)
  return $bad
}

pids=() bad=0
for ((job = 0; job < JOBS; job++)); do run "$job" "$@" & pids+=($!); done
for pid in "${pids[@]}"; do wait "$pid" || bad=1; done
exit $bad
