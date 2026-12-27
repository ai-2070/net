#!/usr/bin/env bash
# Break the code or a theorem in one known way at a time: `cargo nocap check` has to refuse each.
#   proof/mutants.sh [NAME...]
# With SHARDS=4 SHARD=0 (to 3) it does a quarter of them, for four machines.
# Run from anywhere, with cargo-nocap installed and NOCAP_VERUS_DIR set. Works on copies.
set -euo pipefail
wire=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-$(mktemp -d)}
JOBS=${JOBS:-3}
SHARDS=${SHARDS:-1} SHARD=${SHARD:-0}
[ "$SHARD" -ge 0 ] && [ "$SHARD" -lt "$SHARDS" ] || { echo "SHARD is $SHARD of $SHARDS" >&2; exit 2; }

# name | file | sed expression
mutations() {
  cat <<'LIST'
stale-records-apply|receiver|s/if state.is_stale(&key, version) {/if false {/
stale-off-by-one|receiver|s/(e.era, e.revision) >= version \&\&/(e.era, e.revision) > version \&\&/
removal-not-remembered|receiver|/|| knows(&self.removed_unheld, key, version, until)/d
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
emit-expiry-goes-back|emit|s/let signed_until = expiry.max(state.latest_expiry);/let signed_until = expiry;/
emit-refresh-goes-back|emit|s/let expiry = expiry.max(state.latest_expiry);/{}/
emit-refresh-lost-to-a-revision|emit|s/state.tombstoned = tombstoned_after;/state.tombstoned = tombstoned_after; state.refresh = None;/
emit-refresh-not-given|emit|s/^            refresh != sent_refresh$/            false/
emit-beacon-of-an-old-revision|emit|/pub fn beacon/,/^    }/s/if state.refresh_revision == state.revision {/if true {/
theorem-expiry-rises|emission|s/==> expiry_of(out\[j\]) >= expiry_of(out\[i\])/==> expiry_of(out[j]) > expiry_of(out[i])/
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
packet-shift-off-by-one|crypto|s/let shift = received - self.rx_counter + 1;/let shift = received - self.rx_counter;/
packet-carry-lost|crypto|s/if i > word_shift {/if i > word_shift + 1 {/
packet-window-too-wide|crypto|s/if age >= Self::WINDOW_SIZE {/if age > Self::WINDOW_SIZE {/
packet-any-counter-admitted|crypto|s/if received >= COUNTER_LIMIT {/if false {/
packet-last-but-one-ends-it|crypto|s/if received >= COUNTER_LIMIT {/if received == u64::MAX || self.rx_counter == u64::MAX {/
packet-limit-admitted|crypto|s/if received >= COUNTER_LIMIT {/if received > COUNTER_LIMIT {/
theorem-hop-width|replay|s/calls@.i., 128)/calls@[i], 127)/
theorem-ignores-limit|replay_packet|/^    &&& counters\[i\] < COUNTER_LIMIT$/d
removal-dropped-at-cap|receiver|s/self.removed_unheld.insert(key, known);/{}/
forgotten-without-saying|receiver|s/state.refused_overflow = Some(era);/{}/
memory-full-without-saying|receiver|s/self.refused_overflow = Some(version.0);/{}/
memory-without-bound|receiver|s/if !self.may_remember(profile) {/if false {/
memory-shortened|receiver|s/known.expiry = expiry.max(held.expiry);/{}/
replaced-removal-forgotten|receiver|s/if known_until > expiry {/if false {/
late-removal-forgotten|receiver|s/if record.body.is_none() \&\& !state.is_known(&key, version, expiry) {/if false {/
removal-shorter-than-what-it-removes|receiver|s/let lasting = expiry.max(known_until);/let lasting = expiry;/
sweep-clears-its-own-note|receiver|s/| at < era,$/| at <= era,/
complete-though-forgotten|receiver|s/ \&\& self.refused_overflow.is_none() \&\& whole$/ \&\& whole/
complete-though-expired|receiver|s/x.is_full() \&\& !x.lapsed,/x.is_full(),/
expired-entry-not-noted|receiver|s/^ *lapsed.push(entry.revision);/{}/
expired-removal-not-noted|receiver|s/let mut lapsed = expired_revisions(&state.tombstones, era, secs);/let mut lapsed: Vec<u32> = Vec::new();/
expired-revision-kept|receiver|s/^ *bitmap.lapsed = true;/bitmap.lapsed = false;/
theorem-told-by-a-later-one|removal|s/calls@\[from\] is Tick && u >= v.1/calls@[from] is Tick \&\& u > v.1/
removals-expire-at-once|receiver|/state.removed_unheld.retain(/,/);/s/u64::from(t.expiry) > secs/false/
queue-keeps-partial|receiver|s/^            forget_partial(queue, id);/            {}/
stays-removed-after-expiry|removal|s/ &&& outlasts(states, calls@, s, k, v, old(rx).*$//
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
rx-past-the-last-number|received|s/if seq >= SEQUENCE_END {/if false {/
rx-boundary-past-the-end|received|s/ || boundary > SEQUENCE_END {/ {/
rx-start-past-the-end|received|s/if next_expected > SEQUENCE_END {/if false {/
missing-off-by-one|nack|s/checked_add(bit as u64 + 1)/checked_add(bit as u64)/
missing-the-last-again|nack|s/^        self.next_expected.checked_add(bit as u64 + 1)$/        Some(self.next_expected.saturating_add(bit as u64 + 1))/
missing-without-the-first|nack|s|return Some(self.next_expected);|return Some(self.bits);|
missing-named-twice|nack|s/self.bits &= self.bits - 1;/self.bits \&= self.bits;/
tx-ack-takes-the-next|window|s/if front.seq() >= ack_seq {/if front.seq() > ack_seq {/
tx-registered-out-of-order|window|s/if len > 0 && self.pending.len - 1..seq() > packet.seq() {/if false {/
tx-found-one-late|window|s/if self.pending.middle..seq() < seq {/if self.pending[middle].seq() <= seq {/
tx-unsent-acknowledged|window|s/^    ack_seq <= next_seq$/    true/
tx-unsent-range-acknowledged|window|s/if ranges.at..1 > next_seq {/if false {/
tx-range-one-too-long|window|s/if seq >= start \&\& seq < end {/if seq >= start \&\& seq <= end {/
tx-gives-up-silently|window|s/_ => Some(seq),/_ => None,/
tx-reservation-not-counted|window|s/self.reserved += positions;/{}/
tx-reserved-over-the-limit|window|s/if self.in_flight() + positions > self.max_pending {/if self.pending.len() + positions > self.max_pending {/
tx-releases-all|window|s/self.reserved.saturating_sub(positions)/0/
tx-evicts-with-room|window|s/if self.in_flight() >= self.max_pending {/if true {/
tx-sacked-run-too-long|window|s/self.pending.to..seq() < end {/self.pending[to].seq() <= end {/
tx-run-moves-too-few|window|s/^            while at > 0 {/            while at > 1 {/
tx-run-leaves-one|window|s/while popped < gone {/while popped + 1 < gone {/
tx-run-takes-one-more|window|s/self.pending.truncate(len - gone);/self.pending.truncate(len - gone - 1);/
tx-found-past-the-last|window|s/if high > 0 && self.pending.high - 1..seq() < seq {/if high > 0 \&\& self.pending[high - 1].seq() <= seq {/
tx-reset-takes-the-next|window|s/if front.seq() >= below {/if front.seq() > below {/
tx-reset-forgets-a-later-failure|window|s/Some(seq) if seq >= below => Some(seq),/Some(seq) if false => Some(seq),/
theorem-reset-takes-all|reliable_window|s/matches Call::Resume(below) \&\& n < below) || log/matches Call::Resume(below) \&\& n + 1 < below) || log/
theorem-nothing-waived|reliable_received|s/Event::Waived(b) => n < b <= top() || known/Event::Waived(b) => known/
theorem-fewer-ranges|reliable_received|s/<= r.held <= 32$/<= r.held <= 31/
theorem-names-more|reliable_nack|s/next < n <= next + 64 \&\&/next < n <= next + 63 \&\&/
theorem-unsent-by-one-more|reliable_window|s/Call::Ack(_, next) => next <= n,/Call::Ack(_, next) => next <= n + 1,/
theorem-never-evicts|reliable_window|s/ || log\[j\].evicted == Some(n) }/ }/
theorem-never-gives-up|reliable_window|s/==> r.0.tracks(n) || no_less(r.0.given_up(), Some(n))$/==> r.0.tracks(n)/
theorem-limit-never-passed|reliable_window|s/r.0.taken() <= r.0.limit() + 1,/r.0.taken() <= r.0.limit(),/
net-header-short|protocol|s/if data.len() < HEADER_SIZE {/if data.len() < HEADER_SIZE - 1 {/
net-header-bit-lost|protocol|s/let hop_ttl = cursor.get_u8();/let hop_ttl = cursor.get_u8() \& 0x7f;/
net-header-magic-unchecked|protocol|s/^        if magic != MAGIC {/        if false {/
net-header-written-out-of-order|protocol|/pub fn to_bytes(&self) -> .u8; HEADER_SIZE./,/^        buf$/s/cursor.put_u16_le(self.fragment_id);/cursor.put_u16_le(self.fragment_offset);/
net-validate-tag-forgotten|protocol|s/(self.payload_len as usize) <= MAX_PAYLOAD_SIZE$/(self.payload_len as usize) <= MAX_PAYLOAD_SIZE + TAG_SIZE/
net-validate-any-version|protocol|s/^            && self.version == VERSION$//
net-aad-covers-hop-count|protocol|s|// aad.6. = 0: hop_count excluded from AAD|aad[6] = self.hop_count;|
net-aad-misses-subnet|protocol|s/aad\[44..48\].copy_from_slice(&self.subnet_id.to_le_bytes());/{}/
events-length-unchecked|protocol|s/if data.remaining() < len {/if false {/
events-one-too-many|protocol|s/^        for _ in 0..count {/        for _ in 0..=count {/
events-length-of-frame|protocol|s/|e: &Bytes| Self::LEN_SIZE + e.len(),/|e: \&Bytes| e.len(),/
nack-longer-accepted|protocol|s/if data.len() != Self::SIZE {/if data.len() < Self::SIZE {/
theorem-aad-covers-all|formats_protocol|s/<==> same_but_nonce_and_hops(\*x, \*y)$/<==> *x == *y/
route-short-header|route_codec|s/if buf.len() < ROUTING_HEADER_SIZE {/if buf.len() < 16 {/
route-short-buffer|route_codec|s/if buf.remaining() < ROUTING_HEADER_SIZE {/if buf.remaining() < 16 {/
route-magic-unchecked|route_codec|s/if magic != ROUTING_MAGIC {/if false {/
route-high-nibble-kept|route_codec|s/^        Self(v & 0x0F)/        Self(v)/
route-expired-forwarded|route_codec|s/^        if self.ttl == 0 {/        if false {/
route-ttl-kept|route_codec|s/^        self.ttl -= 1;/        {}/
route-hops-wrap|route_codec|s/^        if self.hop_count == u8::MAX {/        if false {/;s/self.hop_count = self.hop_count.saturating_add(1);/self.hop_count += 1;/
route-written-out-of-order|route_codec|s/dst\[6..10\].copy_from_slice(&self.src_id.to_le_bytes())/dst[6..10].copy_from_slice(\&(self.dest_id as u32).to_le_bytes())/
theorem-one-relay-more|formats_route|s/if relays <= h.ttl { relays as int } else { h.ttl as int }/if relays <= h.ttl + 1 { relays as int } else { h.ttl + 1 }/
grant-any-length|stream_window|s/n if n > need => Err(StreamWindowCodecError::Oversize/n if false \&\& n > need => Err(StreamWindowCodecError::Oversize/
reset-pair-swapped|stream_window|s/encode_pair(self.stream_id, self.resume_at)/encode_pair(self.resume_at, self.stream_id)/
grant-overlapping-fields|stream_window|s/(&mut buf\[8..16\]).put_u64_le(self.total_consumed)/(\&mut buf[4..16]).put_u64_le(self.total_consumed)/
ranges-too-many|stream_window|s/if n > MAX_ACK_RANGES {/if n > MAX_ACK_RANGES + 1 {/
ranges-adjacent|stream_window|s/if end >= ps {/if end > ps {/
ranges-empty|stream_window|s/if start >= end {/if start > end {/
ranges-name-the-head|stream_window|s/if start <= ack_seq {/if start < ack_seq {/
ranges-odd-length|stream_window|s/if !body.is_multiple_of(STREAM_ACK_RANGE_SIZE) {/if false {/
fragment-offset-past-end|rpc_fragment|s/|| offset >= total$//
fragment-offset-between-slices|rpc_fragment|s/|| offset % MAX_FRAGMENT_SLICE != 0$//
fragment-any-slice-length|rpc_fragment|s/|| frame.len() - START != (total - offset).min(MAX_FRAGMENT_SLICE)$//
fragment-any-total|rpc_fragment|s/if total > MAX_RPC_FRAME_PAYLOAD {/if false {/
fragment-nested|rpc_fragment|s/if header.dispatch == DISPATCH_RPC_FRAGMENT$/if false/
split-over-packet|rpc_fragment|s/in payload.chunks(MAX_FRAGMENT_SLICE) {/in payload.chunks(MAX_FRAGMENT_SLICE + 1) {/
split-wrong-offset|rpc_fragment|s/offset: (frames.len() \* MAX_FRAGMENT_SLICE) as u32,/offset: frames.len() as u32,/
split-original-code-lost|rpc_fragment|s/^            dispatch: prefix\[0\],/            dispatch: prefix[1],/
assembly-gap|rpc_fragment|s/|| header.offset as usize != self.received().len()$//
assembly-other-item|rpc_fragment|s/|| header.item != self.item$//
assembly-past-total|rpc_fragment|s/|| slice.len() > self.total - self.received().len()$//
assembly-complete-early|rpc_fragment|s/self.received().len() == self.total$/self.received().len() + 1 >= self.total/
assembly-asks-for-too-much|rpc_fragment|s/self.frame.len().max(slice.len()).min(left);/self.frame.len().max(slice.len());/
theorem-one-byte-less|formats_fragment|s/n <= RPC_FRAME_PREFIX + header_of(frames\[j\]).total/n < RPC_FRAME_PREFIX + header_of(frames[j]).total/
LIST
}

# run JOB: every JOBS-th mutant, one after another, sharing one build of Verus's library
run() {
  local job=$1 dir=$WORK/$1 n=0 bad=0 name file edit code; shift
  while IFS= read -r line; do
    name=${line%%|*}; line=${line#*|}; file=${line%%|*}; edit=${line#*|}
    [ $# -eq 0 ] || [[ " $* " == *" $name "* ]] || continue
    n=$((n + 1)); [ $((n % (JOBS * SHARDS))) -eq $((SHARD * JOBS + job)) ] || continue
    rm -rf "$dir/src" "$dir/proof"; mkdir -p "$dir/proof"
    cp -r "$wire/src" "$dir/"; cp -r "$wire"/proof/{src,Cargo.toml,Cargo.lock} "$dir/proof/"
    case $file in
      fencing | removal | codec | replay | replay_packet | reliable_* | formats_*) file=$dir/proof/src/$file.rs ;;
      received | nack | window) file=$dir/src/reliability/$file.rs ;;
      route_hop | crypto | protocol | route_codec | stream_window | rpc_fragment) file=$dir/src/$file.rs ;;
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
