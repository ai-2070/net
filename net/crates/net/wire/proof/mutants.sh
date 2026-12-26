#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proof/mutants.sh [NAME...]
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
wire=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}

# name | file | sed expression
mutations() {
  cat <<'LIST'
stale-records-apply|receiver|s/if state.is_stale(&key, version) {/if false {/
stale-off-by-one|receiver||(e.era, e.revision) >= version,|(e.era, e.revision) > version,|
removal-not-remembered|receiver|/|| knows(&self.removed_unheld, key, version)/d
remembered-without-bound|receiver|s/if state.refused.contains_key(&key) || state.may_remember(&self.profile) {/if true {/
bytes-not-counted|receiver|s/self.held_bytes -= old.body.len();/{}/
no-byte-cap|receiver|s/if over_count || over_bytes {/if over_count {/
wrong-version|receiver|s/^                    revision,$/                    revision: 0,/
no-fence|receiver|s/if !lapsed {/if false {/
lapse-ignores-entries|receiver|s/&& entries.all(/\&\& true || entries.all(/
older-era-ignored|receiver|s/if header.era < era => {/if header.era + 1 < era => {/
older-era-keeps-entries|receiver|s/^        if lower {/        if false {/
sweep-takes-current-era|receiver|s/| x.1.era < era,$/| x.1.era <= era,/
sweep-not-recorded|receiver|s/state.swept = true;/state.swept = false;/
part-counted-twice|receiver|s/(1 << (i % 64)) == 0 {/(1 << (i % 64)) != 1 {/
evicted-partials-stay|receiver|/fn evict_stream/,/fn start_era/s/^            self.remove_partial(id);/            {}/
slices-of-any-count|receiver|s/if p.slice_count != framing.slice_count/if false/
tick-drops-stream-in-use|receiver|s/&& !self.partials.keys().any(/\&\& self.partials.keys().any(/
forgotten-partials-stay|receiver|/fn forget_origin/,$s/^            self.remove_partial(id);/            {}/
part-number-unchecked|header|s/ || header.part_number >= header.part_count//
slice-index-unchecked|header|s/if self.slice_index >= self.slice_count/if false/
missing-word-inverted|receiver|s/(word == u64::MAX, 64)/(word == 0, 64)/
missing-run-too-long|receiver|s/first as u16, (part - 1) as u16)/first as u16, part as u16)/
want-over-part-limit|receiver|s/ || parts == MAX_WANT_PARTS {/ {/
want-over-range-limit|receiver|s/if ranges.len() == MAX_WANT_RANGES/if ranges.len() > MAX_WANT_RANGES/
want-loses-parts|receiver|s/first = last + 1;/first = range.last;/
last-revision-not-asked|receiver|s/in 0..=state.highest_revision/in 0..state.highest_revision/
first-window-too-long|receiver|s/MAX_WANT_PARTS as u16 - 1)/MAX_WANT_PARTS as u16)/
want-any-total|repair|s/if total > MAX_WANT_PARTS/if false/
want-trailing-bytes|repair|s/if rest.len() > n . 4 {/if false {/
want-scope-swapped|repair|s/\[target\[8\], target\[9\]\]/[target[9], target[8]]/
pack-loses-the-last-part|record|/^pub fn pack_records/,/^}/s/^    if !current.is_empty() {/    if false {/
pack-slice-index-0|record|/^pub fn pack_records/,/^}/s/^ *slice_index,$/slice_index: 0,/
renew-wrong-field|header|s/\[EXPIRY_OFFSET..EXPIRY_OFFSET + 4\]/[EXPIRY_OFFSET - 4..EXPIRY_OFFSET]/
emit-era-follows-clock|emit|s/self.era_clock.saturating_add(1).max(now_unix_ms)/now_unix_ms.max(1)/
emit-era-reused|emit|s/self.era_clock.saturating_add(1).max/self.era_clock.max/
emit-withdraw-resets-clock|emit|/pub fn withdraw/,/^    }/s/self.state = None;/self.state = None; self.era_clock = 0;/
emit-revision-reused|emit|s/let revision = state.revision + 1;/let revision = state.revision;/
emit-no-compaction|emit|s/state.revision >= COMPACT_AFTER_REVISIONS$/false/
emit-removals-forgotten|emit|s/if upserts.is_empty() && tombstones.is_empty() {/if upserts.is_empty() {/
emit-tombstones-not-sent|emit|/^    for key in tombstones/,/^    }/s/records.push(EntryRecord::tombstone(key.0, &key.1));/{}/
emit-same-body-only-by-key|emit|s/let same = held.as_slice() == e.body.as_slice();/let same = true;/
emit-catch-up-skips-one|emit|/pub fn catch_up/,/^    }/s/mark.revision as usize + 1/mark.revision as usize + 2/
emit-catch-up-ignores-era|emit|s/Some(mark) if mark.era == state.era => mark.revision as usize/Some(mark) => mark.revision as usize/
emit-lookup-any-era|emit|s/ || want.target.era != state.era {/ {/
emit-lookup-any-number|emit|s/if range.contains(number as u16) {/if true {/
emit-renew-forgets-a-part|emit|/fn renew_parts/,/^}/s/let mut number = 0;/let mut number = 1;/
emit-refresh-of-revision-0|emit|/fn make_refresh/,/^    }/s/revision: state.revision,/revision: 0,/
emit-theorem-too-strong|emission|s/a.0 == b.0 \&\& a.1 <= b.1/a.0 == b.0 \&\& a.1 < b.1/
theorem-without-lapse|fencing|s/==> !(#.trigger. calls.i.).reopens(states.i., s)$/==> (#[trigger] calls[i]) == calls[i]/
theorem-too-strong|fencing|s/version_of(k).0 >= b.streams/version_of(k).0 > b.streams/
header-field-misplaced|header|s/part_count: u16_at(bytes, 51)/part_count: u16_at(bytes, 49)/
framing-written-out-of-order|header|s/&self.slice_index.to_le_bytes/\&self.slice_count.to_le_bytes/
refresh-of-any-part|header|s/if header.part_number != 0 {/if false {/
record-length-unchecked|record|s/let Some(len_bytes) = rest.get(id_len..id_len + 4) else/let Some(len_bytes) = Some(\&rest[id_len..id_len + 4]) else/
record-length-wrong|record|s/3 + body_start + body_len/body_start + body_len/
tombstone-body-dropped|record|s/(true, false) => return Err(PartError::TombstoneWithBody)/(true, false) => None/
trailing-bytes-accepted|record|s/if used != bytes.len() {/if false {/
records-never-end|record|s/payload = &payload\[used..\];/payload = \&payload[0..];/
empty-body-encoded|record|s/if self.body.is_some() && body.is_empty() {/if false {/
theorem-longer-parts|codec|s/PART_SIGNATURE_SIZE <= MAX_PART_BYTES/PART_SIGNATURE_SIZE <= MAX_PART_BYTES + 1/
hop-jump-of-128-clears|route_hop|s/if advance > W {/if advance >= W {/
hop-old-highest-unmarked|route_hop|s/ | (1u128 << (advance - 1))$//
hop-window-too-narrow|route_hop|s/if behind > W {/if behind >= W {/
hop-mark-not-kept|route_hop|s/self.seen |= bit;/{}/
hop-tag-unchecked|route_hop|s/if !bool::from(subtle/if false \&\& !bool::from(subtle/
hop-length-unchecked|route_hop|s/if buf.len() < ROUTE_HOP_OVERHEAD + ROUTING_HEADER_SIZE {/if buf.len() < ROUTING_HEADER_SIZE {/
packet-mark-not-kept|crypto|s/self.bitmap.word. |= mask;/{}/
packet-shift-off-by-one|crypto|s/(received - self.rx_counter).saturating_add(1);/received - self.rx_counter;/
packet-carry-lost|crypto|s/if i > word_shift {/if i > word_shift + 1 {/
packet-window-too-wide|crypto|s/if age >= Self::WINDOW_SIZE {/if age > Self::WINDOW_SIZE {/
packet-ceiling-admitted|crypto|/fn commit/,/fn warn_bitmap_reset/s/if received == u64::MAX {/if false {/
theorem-hop-width|replay|s/calls@.i., 128)/calls@[i], 127)/
theorem-ignores-spent|replay_packet|s/^            && !step_admitted(steps, said, i, (u64::MAX - 1) as u64),$/            ,/
removal-dropped-at-cap|receiver|s/state.removed_unheld.insert(key, removal);/{}/
forgotten-without-saying|receiver|s/state.refused_overflow = Some(era);/{}/
sweep-clears-its-own-note|receiver|s/| at < era,$/| at <= era,/
complete-though-forgotten|receiver|/&& self.refused_overflow.is_none()/d
removals-expire-at-once|receiver|/state.removed_unheld.retain(/,/);/s/u64::from(t.expiry) > secs/false/
queue-keeps-partial|receiver|s/^            forget_partial(queue, id);/            {}/
stays-removed-after-expiry|removal|s/ &&& outlasts(states, calls@, s, k, v)$//
stays-removed-when-forgotten|removal|s/&&& final(rx).streams@.s..complete || .*is None$/\&\&\& true/
rx-gap-acknowledged|received|s/if start == self.next_expected {/if true {/
rx-gap-waived|received|s/if start <= self.next_expected {/if start <= self.next_expected + 1 {/
rx-repeat-accepted|received|s/if seq < left_end {/if false {/
rx-ranges-not-merged|received|s/if seq == left_end {/if false {/
rx-ranges-without-bound|received|s/if self.ranges.len() >= MAX_RANGES {/if false {/
rx-ranges-oldest-first|received|s/self.ranges.len() - 1 - out.len()/out.len()/
rx-next-one-refused|received|s/if seq == self.next_expected {/if false {/
nack-names-received|received|s/^        (!sack) & mask$/        mask/
nack-names-what-is-to-come|received|s/let mask = if beyond {/let mask = if true {/
nack-gap-not-named|received|s/^                beyond = true;$/                beyond = false;/
missing-off-by-one|nack|s/^                .saturating_add(1)$/                .saturating_add(0)/
missing-without-the-first|nack|s|return Some(self.next_expected);|return Some(self.bits);|
missing-named-twice|nack|s/self.bits &= self.bits - 1;/self.bits \&= self.bits;/
tx-ack-takes-the-next|window|s/if front.seq() >= ack_seq {/if front.seq() > ack_seq {/
tx-straggler-not-acknowledged|window|s/if self.pending\[idx\].seq() < ack_seq {/if self.pending[idx].seq() <= ack_seq {/
tx-range-one-too-long|window|s/if seq >= start \&\& seq < end {/if seq >= start \&\& seq <= end {/
tx-gives-up-silently|window|s/_ => Some(seq),/_ => None,/
tx-reservation-not-counted|window|s/self.reserved += positions;/{}/
tx-reserved-over-the-limit|window|s/if self.in_flight() + positions > self.max_pending {/if self.pending.len() + positions > self.max_pending {/
tx-releases-all|window|s/self.reserved.saturating_sub(positions)/0/
tx-evicts-with-room|window|s/if self.in_flight() >= self.max_pending {/if true {/
theorem-nothing-waived|reliable_received|s/Event::Waived(b) => n < b || known/Event::Waived(b) => known/
theorem-fewer-ranges|reliable_received|s/<= r.held <= 32$/<= r.held <= 31/
theorem-names-more|reliable_nack|s/next < n <= next + 64 \&\&/next < n <= next + 63 \&\&/
theorem-never-evicts|reliable_window|s/calls\[j\] is Resume || log\[j\].evicted == Some(n)/calls[j] is Resume/
theorem-never-gives-up|reliable_window|s/==> r.0.tracks(n) || no_less(r.0.given_up(), Some(n))$/==> r.0.tracks(n)/
theorem-limit-never-passed|reliable_window|s/r.0.taken() <= r.0.limit() + 1,/r.0.taken() <= r.0.limit(),/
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
    cp -r "$wire/src" "$dir/"; cp -r "$wire"/proof/{src,Cargo.toml,Cargo.lock} "$dir/proof/"
    case $file in
      fencing | removal | codec | replay | replay_packet | reliable_*) file=$dir/proof/src/$file.rs ;;
      received | nack | window) file=$dir/src/reliability/$file.rs ;;
      route_hop | crypto) file=$dir/src/$file.rs ;;
      emission) file=$dir/proof/src/emit.rs ;;
      *) file=$dir/src/cap_part/$file.rs ;;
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
