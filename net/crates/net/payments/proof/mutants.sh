#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proof/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
crate=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}

# name | file | sed expression
mutations() {
  cat <<'LIST'
cap-not-checked|ledger|s/if new_total.value() > cap.value() {/if false {/
cap-off-by-one|ledger|s/if new_total.value() > cap.value() {/if new_total.value() > cap.value().saturating_add(1) {/
cap-on-the-amount-alone|ledger|s/if new_total.value() > cap.value() {/if attempt.amount.value() > cap.value() {/
counter-not-raised|ledger|/let text = new_total/,/^    let reservation/s/counters.insert(key, text);/{}/
counter-of-another-asset|ledger|s/counter_key(day, attempt.network, attempt.asset)/counter_key(day, attempt.network, attempt.asset_id)/
sweep-one-day-early|ledger|s/^const COUNTER_RETAIN_DAYS: u64 = 2;/const COUNTER_RETAIN_DAYS: u64 = 1;/
sweep-keeps-reservations|ledger|/^pub(super) fn reserve/,/^}/s/within_retention(r.day, day)/true/
sweep-not-reported|ledger|s/let dirty = counters.len() != counters_before || /let dirty = /
corrupt-counter-is-zero|ledger|s/Err(e) => return (Verdict::CounterCorrupt(e), dirty),/Err(_) => AtomicAmount::from_u128(0),/
amount-not-recorded|ledger|s/amount: attempt.amount,/amount: spent,/
release-gives-back-all|ledger|s/current.checked_sub(&reservation.amount)/current.checked_sub(\&current)/
release-gives-back-nothing|ledger|/let text = reduced/,/^}/s/counters.insert(key, text);/{}/
release-of-the-wrong-day|ledger|s/counter_key(reservation.day, /counter_key(today, /
release-ignores-holders|ledger|s/if reservation.holders > 0 {/if false {/
release-keeps-the-holder|ledger|s/reservation.holders.saturating_sub(1)/reservation.holders/
release-not-reported|ledger|/^        return true;/s/true/dirty/
retry-spends-again|ledger|s/if let Some(existing) = reservations.get_mut(attempt.quote_id) {/if let Some(existing) = reservations.get_mut(attempt.asset_id) {/
retry-not-counted|ledger|s/existing.holders.saturating_add(1)/existing.holders/
new-reservation-without-holder|ledger|s/^        holders: 1,/        holders: 0,/
real-network-on-approval|ledger|s/if !is_mock \&\& !limits.allowed_networks/if !is_mock \&\& !attempt.approved \&\& !limits.allowed_networks/
real-network-on-empty-list|ledger|s/if !is_mock \&\& !limits/if !is_mock \&\& !limits.allowed_networks.is_empty() \&\& !limits/
real-network-on-unsafe-flag|ledger|s/if !is_mock \&\& !limits/if !is_mock \&\& !attempt.mock_auto_allowed \&\& !limits/
per-call-cap-ignored|ledger|s/if attempt.amount.value() > cap.value() {/if false {/
leading-zero-accepted|units|s/if s.len() > 1 \&\& s.as_bytes()\[0\] == b'0' {/if false {/
empty-is-zero|units|s/return Err(err("empty"));/return Ok(Self(0));/
non-digits-parsed|units|s/if !all_ascii_digits(s) {/if false {/
too-large-is-the-maximum|units|s/None => Err(err("exceeds u128")),/None => Ok(Self(u128::MAX)),/
sum-saturates|units|/checked_add(other.0)/,/}/s/None => Err(AmountError::Overflow),/None => Ok(Self(u128::MAX)),/
difference-reversed|units|s/self.0.checked_sub(other.0)/other.0.checked_sub(self.0)/
theorem-any-clock|limits|/^pub.* proof fn daily_limit/,/^    ensures/s/==> \(counts(k, (#.trigger. calls.i.).today())\),$/==> \1 || true,/
theorem-any-limits|limits|/^pub.* proof fn daily_limit/,/^    ensures/s/ \&\& cap@ <= m),$/),/
theorem-approved-within-limit|limits|/^pub.* proof fn daily_limit/,/^{/s/spent(b, calls, k, false) <= m/spent(b, calls, k, true) <= m/
theorem-balance-any-time|limits|/^pub.* proof fn books_balance/,/^    ensures/s/==> \(counts(k, (#.trigger. calls.i.).today())\),$/==> \1 || true,/
theorem-second-release-gives|limits|s/r.holders <= 1 ==> !a.reservations.contains_key(q)/r.holders <= 2 ==> !a.reservations.contains_key(q)/
theorem-any-number-of-holders|limits|s/^    requires !b.reservations.contains_key(q), calls.len() < u32::MAX,/    requires !b.reservations.contains_key(q),/
theorem-holders-any-time|limits|s/==> \(in_time((#.trigger. calls.i.).today() as int, (#.trigger. calls.j.).today() as int)\),$/==> \1 || true,/
theorem-any-network-name|book|s/ == key_text(d2 as nat, n2, a2), !n1.contains('|'), / == key_text(d2 as nat, n2, a2), /
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 n=0 bad=0 name file edit code; shift
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % JOBS)) -eq "$job" ] || continue
    rm -rf "$dir/src" "$dir/proof"; mkdir -p "$dir/proof"
    cp -r "$crate/src" "$dir/"; cp -r "$crate"/proof/{src,Cargo.toml,Cargo.lock} "$dir/proof/"
    case $file in
      units) file=$dir/src/core/units.rs ;;
      ledger) file=$dir/src/policy/ledger.rs ;;
      *) file=$dir/proof/src/$file.rs ;;
    esac
    cp "$file" "$dir/before"
    case $edit in '|'*) edit="s$edit" ;; esac
    sed -i "$edit" "$file"
    if cmp -s "$file" "$dir/before"; then echo "NOT APPLIED  $name"; bad=1; continue; fi
    code=0
    (cd "$dir/proof" && CARGO_TARGET_DIR=$dir/target cargo nocap check --locked) > "$dir/$name.log" 2>&1 || code=$?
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
