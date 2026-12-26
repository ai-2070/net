#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proofs/replay-guard/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
net=$(cd "$here/../.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}

# name | file | sed expression
mutations() {
  cat <<'LIST'
leaf-collision-admitted|leaf|s/if old.expires_at > now {/if old.expires_at > now \&\& old.binding_digest == binding_digest {/
leaf-replay-called-collision|leaf|s/return if old.binding_digest == binding_digest {/return if old.binding_digest != binding_digest {/
leaf-expired-still-refused|leaf|s/if old.expires_at > now {/if old.expires_at >= now {/
leaf-sweep-takes-live|leaf|s/entry: &mut ReplayEntry| entry.expires_at > now,/entry: \&mut ReplayEntry| entry.expires_at > now \&\& entry.external,/
leaf-sweep-misses-one|leaf|s/if entry.expires_at <= now {/if entry.expires_at < now {/
leaf-caller-over-ceiling|leaf|s/if caller_live >= config.max_entries_per_caller {/if caller_live > config.max_entries_per_caller {/
leaf-org-ceiling-skipped|leaf|s/if org_live >= config.max_entries_per_external_org {/if false {/
leaf-pool-over-ceiling|leaf|s/if self.external_total >= external_pool {/if self.external_total > external_pool {/
leaf-guard-over-ceiling|leaf|s/if self.total >= config.max_entries {/if self.total > config.max_entries {/
leaf-reserve-forgotten|leaf|s/\.saturating_sub(config.owner_reserved_entries)/.saturating_sub(0)/
leaf-overwrite-skips-quota|leaf|s/if old.acting_org == \*principal.acting_org && old.external == external {/if true {/
leaf-org-count-kept|leaf|s/^ *\*count -= 1;/{}/
leaf-refused-before-sweep|leaf|/if self.external_total >= external_pool {/,/}/s/^ *self.reclaim_all(now);/{}/
leaf-refill-without-end|leaf|s/^        bucket.last_refill = now;//
leaf-refill-over-burst|leaf|s/^ *\.min(cfg.max_failed_per_peer)//
leaf-failure-is-free|leaf|s/bucket.tokens.saturating_sub(1)/bucket.tokens.saturating_sub(0)/
leaf-limiter-grows|leaf|s/self.by_peer.remove(&oldest);/{}/
leaf-limiter-drops-the-latest|leaf|s/bucket.last_seen < seen,/bucket.last_seen > seen,/
retained-for-own-skew|window|/fn retain_until_ms/,$s/MAX_TOKEN_CLOCK_SKEW_SECS.saturating_mul/0u64.saturating_mul/
retained-to-the-tick|window|s/\.saturating_add(remaining_ms)\.saturating_add(1)/.saturating_add(remaining_ms)/
retained-rounded-down|window|s/(retain_until_wall_ns - now_unix_ns).div_ceil(1_000_000)/(retain_until_wall_ns - now_unix_ns) \/ 1_000_000/
any-skew-accepted|window|s/if skew_secs > MAX_TOKEN_CLOCK_SKEW_SECS {/if false {/
core-collision-admitted|core|s/if !is_over(old.expires_at, now) {/if !is_over(old.expires_at, now) \&\& old.binding_digest == binding_digest {/
core-reclaims-live|core|s/=> is_over(\*expires_at, now),/=> true,/
core-old-record-takes-new-entry|core|s/Some(entry) if entry.expires_at == expires_at => {}/Some(_) => {}/
core-record-not-kept|core|/^        self.by_expiry$/,/;$/d
core-guard-over-ceiling|core|s/|st: &ReplayState| st.total >= config.max_entries,/|st: \&ReplayState| st.total > config.max_entries,/
core-pool-over-ceiling|core|s/|st: &ReplayState| st.external_total >= external_pool,/|st: \&ReplayState| st.external_total > external_pool,/
core-share-without-guard-full|core|s/used as u128 \* 100 >= of as u128/used as u128 * 101 >= of as u128/
core-refused-with-room|core|s/^        short(self) && !self.has_expired(now)/        short(self)/
core-removed-still-counted|core|/fn remove_entry/,/^    }/s/^            self.release(&entry);/            {}/
core-refill-without-end|core|s/^        bucket.last_refill = now;//
core-failure-is-free|core|s/bucket.tokens.saturating_sub(1)/bucket.tokens.saturating_sub(0)/
core-limiter-drops-the-latest|core|s/!is_over(seen, bucket.last_seen),/!is_over(bucket.last_seen, seen),/
theorem-at-the-expiry|spec|s/#\[trigger\] times\[m\] < calls\[i\]->rec.until/#[trigger] times[m] <= calls[i]->rec.until/
theorem-expired-may-stay-refused|spec|s/said is Admitted ==> !live(before, key, now)/said is Admitted ==> !before.contains_key(key)/
theorem-clock-may-go-back|arrivals|/forall|m: int, n: int| i <= m <= n <= j/d
theorem-caller-ceiling-lower|arrivals|s/guard.held_by(caller) <= config.max_entries_per_caller, guard/guard.held_by(caller) < config.max_entries_per_caller, guard/
theorem-reserve-larger|arrivals|s/guard.many(internal()) >= config.owner_reserved_entries/guard.many(internal()) > config.owner_reserved_entries/
theorem-fewer-closed-windows|core_calls|s/old(guard).due_records(now) > 256/old(guard).due_records(now) > 300/
theorem-clock-runs-ahead|window_proof|s/wall - wall0 + 1_000_000, mono/wall - wall0 + 3_000_000, mono/
theorem-peer-may-be-dropped|limiter|/^pub proof fn failures_are_bounded/,/ensures/s/ kept(tables, p),//
theorem-any-number-of-peers|limiter|/^pub proof fn few_peers_are_kept/,/ensures/s/, failing.len() <= l.peers,/,/
theorem-smaller-burst|calls|s/<= cfg.max_failed_per_peer \* ticks_per_sec() + cfg.refill_per_sec \* (t1 - t0),$/<= (cfg.max_failed_per_peer - 1) * ticks_per_sec() + cfg.refill_per_sec * (t1 - t0),/
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 n=0 bad=0 name file edit code; shift
  local behavior=src/adapter/net/behavior identity=src/adapter/net/identity proof=proofs/replay-guard
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % JOBS)) -eq "$job" ] || continue
    rm -rf "$dir/leaf" "$dir/src" "$dir/proofs"; mkdir -p "$dir/leaf/src" "$dir/$behavior" "$dir/$identity" "$dir/$proof"
    cp -r "$net/leaf/src/org" "$dir/leaf/src/"
    cp "$net/$behavior"/{org,org_admission_replay}.rs "$dir/$behavior/"; cp "$net/$identity/entity.rs" "$dir/$identity/"
    cp -r "$here"/{src,Cargo.toml,Cargo.lock} "$dir/$proof/"
    case $file in
      leaf) file=$dir/leaf/src/org/replay.rs ;;
      window) file=$dir/leaf/src/org/window.rs ;;
      core) file=$dir/$behavior/org_admission_replay.rs ;;
      window_proof) file=$dir/$proof/src/window.rs ;;
      *) file=$dir/$proof/src/$file.rs ;;
    esac
    cp "$file" "$dir/before"
    sed -i "$edit" "$file"
    if cmp -s "$file" "$dir/before"; then echo "NOT APPLIED  $name"; bad=1; continue; fi
    code=0
    (cd "$dir/$proof" && CARGO_TARGET_DIR=$dir/target cargo nocap check --locked) > "$dir/$name.log" 2>&1 || code=$?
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
