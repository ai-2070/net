//! The bytes of an nRPC fragment, what `split` makes, and what an `Assembly` holds after any fragments
//! at all. A child of the module of `rpc_fragment.rs`; nothing in Net calls it.
use super::*;
use crate::formats::*;
use crate::models::bytes_view;
use crate::protocol::formats::views;
use vstd::bytes::*;
verus! {
broadcast use {le_lens, vstd::seq::group_seq_axioms};

/// The bytes of a fragment: its own dispatch code, the rest of the frame's prefix, the header, the slice.
pub open spec fn fragment_bytes(prefix: Seq<u8>, h: FragmentHeader, slice: Seq<u8>) -> Seq<u8> {
    seq![DISPATCH_RPC_FRAGMENT] + prefix.subrange(1, 32) + seq![h.dispatch] + spec_u32_to_le_bytes(h.item)
        + spec_u32_to_le_bytes(h.total) + spec_u32_to_le_bytes(h.offset) + slice
}
/// What a header has to say, with a slice of `n` bytes. The frame fits the limit and does not fit one
/// packet, it is not a fragment itself, and this is one of the slices that `split` cuts it into.
pub open spec fn placed(h: FragmentHeader, n: int) -> bool {
    &&& h.total <= MAX_RPC_FRAME_PAYLOAD
    &&& h.total + RPC_FRAME_PREFIX > MAX_EVENT_SIZE
    &&& h.dispatch != DISPATCH_RPC_FRAGMENT
    &&& h.offset < h.total
    &&& h.offset as int % MAX_FRAGMENT_SLICE as int == 0
    &&& n == (if h.total - h.offset < MAX_FRAGMENT_SLICE { h.total - h.offset } else { MAX_FRAGMENT_SLICE as int })
}
/// Bytes 32 to 45, read as a header, and what is after them.
pub open spec fn header_of(b: Seq<u8>) -> FragmentHeader {
    FragmentHeader {
        dispatch: b[32],
        item: spec_u32_from_le_bytes(b.subrange(33, 37)),
        total: spec_u32_from_le_bytes(b.subrange(37, 41)),
        offset: spec_u32_from_le_bytes(b.subrange(41, 45)),
    }
}
pub open spec fn slice_of(b: Seq<u8>) -> Seq<u8> { b.skip(45) }
pub open spec fn is_fragment(b: Seq<u8>) -> bool {
    b.len() > 45 && b[0] == DISPATCH_RPC_FRAGMENT && placed(header_of(b), b.len() - 45)
}
pub proof fn fragment_reads(prefix: Seq<u8>, h: FragmentHeader, slice: Seq<u8>)
    requires prefix.len() >= 32
    ensures ({
        let b = fragment_bytes(prefix, h, slice);
        &&& b.len() == 45 + slice.len() && b[0] == DISPATCH_RPC_FRAGMENT && b.subrange(1, 32) == prefix.subrange(1, 32)
        &&& header_of(b) == h && slice_of(b) == slice
    })
{
    lemma_auto_spec_u32_to_from_le_bytes();
    let b = fragment_bytes(prefix, h, slice);
    assert(b.subrange(1, 32) =~= prefix.subrange(1, 32));
    assert(b.subrange(33, 37) =~= spec_u32_to_le_bytes(h.item));
    assert(b.subrange(37, 41) =~= spec_u32_to_le_bytes(h.total));
    assert(b.subrange(41, 45) =~= spec_u32_to_le_bytes(h.offset));
    assert(slice_of(b) =~= slice);
}
/// And the other way: bytes with these fields are the bytes of them.
pub proof fn fragment_written(b: Seq<u8>)
    requires b.len() >= 45, b[0] == DISPATCH_RPC_FRAGMENT
    ensures b == fragment_bytes(b, header_of(b), slice_of(b))
{
    lemma_auto_spec_u32_to_from_le_bytes();
    assert(b =~= fragment_bytes(b, header_of(b), slice_of(b)));
}
/// `word` reads these.
pub proof fn words(b: Seq<u8>)
    requires b.len() >= 45
    ensures forall|at: int| 0 <= at < 3 ==> spec_u32_from_le_bytes(#[trigger] four(b, 33 + 4 * at)) == (
        if at == 0 { header_of(b).item } else if at == 1 { header_of(b).total } else { header_of(b).offset })
{
    assert(four(b, 33) =~= b.subrange(33, 37)); assert(four(b, 37) =~= b.subrange(37, 41)); assert(four(b, 41) =~= b.subrange(41, 45));
}
pub open spec fn four(b: Seq<u8>, at: int) -> Seq<u8> { seq![b[at], b[at + 1], b[at + 2], b[at + 3]] }

/// `split` refuses a frame that does not fit a packet if it is over the limit or is a fragment.
pub open spec fn can_split(frame: Seq<u8>) -> bool {
    frame.len() > MAX_EVENT_SIZE ==> frame.len() - RPC_FRAME_PREFIX <= MAX_RPC_FRAME_PAYLOAD && frame[0] != DISPATCH_RPC_FRAGMENT
}
/// The pieces of `payload`, and how many there are.
pub open spec fn pieces(payload: int) -> int { (payload + MAX_FRAGMENT_SLICE - 1) / MAX_FRAGMENT_SLICE as int }
pub open spec fn piece_end(payload: int, i: int) -> int {
    if (i + 1) * MAX_FRAGMENT_SLICE <= payload { (i + 1) * MAX_FRAGMENT_SLICE } else { payload }
}
/// Piece `i` of a frame that `split` cuts.
pub open spec fn piece(frame: Seq<u8>, item: u32, i: int) -> Seq<u8> {
    let payload = frame.skip(32);
    fragment_bytes(frame, FragmentHeader { dispatch: frame[0], item, total: payload.len() as u32, offset: (i * MAX_FRAGMENT_SLICE) as u32 },
        payload.subrange(i * MAX_FRAGMENT_SLICE, piece_end(payload.len() as int, i)))
}
/// The arithmetic of the pieces.
pub proof fn piece_bounds(payload: int, i: int)
    requires 0 <= i < pieces(payload), 0 <= payload <= MAX_RPC_FRAME_PAYLOAD
    ensures MAX_FRAGMENT_SLICE == 8059, 0 <= i * 8059 < payload, i * 8059 + 8059 == (i + 1) * 8059,
        i * 8059 < piece_end(payload, i) <= payload, (i * 8059) % 8059 == 0, piece_end(payload, i) - i * 8059 <= 8059,
        (i + 1 < pieces(payload)) <==> (i + 1) * 8059 < payload, (i + 1 == pieces(payload)) ==> piece_end(payload, i) == payload,
        i + 1 < pieces(payload) ==> piece_end(payload, i) == (i + 1) * 8059,
{
    sizes();
    assert(0 <= i * 8059 && i * 8059 < payload && i * 8059 + 8059 == (i + 1) * 8059 && ((i + 1 < pieces(payload)) <==> (i + 1) * 8059 < payload)) by (nonlinear_arith)
        requires 0 <= i < pieces(payload), pieces(payload) == (payload + 8058) / 8059, 0 <= payload;
    assert((i * 8059) % 8059 == 0) by (nonlinear_arith);
}
/// `decode` reads a piece as what it was made of.
pub proof fn piece_reads(frame: Seq<u8>, item: u32, i: int)
    requires can_split(frame), frame.len() > MAX_EVENT_SIZE, 0 <= i < pieces(frame.len() - 32)
    ensures ({
        let b = piece(frame, item, i);
        let p = frame.len() - 32;
        &&& is_fragment(b) && b.len() <= MAX_EVENT_SIZE && b.subrange(1, 32) == frame.subrange(1, 32)
        &&& header_of(b) == (FragmentHeader { dispatch: frame[0], item, total: p as u32, offset: (i * MAX_FRAGMENT_SLICE) as u32 })
        &&& slice_of(b) == frame.subrange(32 + i * MAX_FRAGMENT_SLICE, 32 + piece_end(p, i))
    })
{
    sizes();
    let p = frame.len() - 32;
    piece_bounds(p, i);
    let payload = frame.skip(32);
    let h = FragmentHeader { dispatch: frame[0], item, total: p as u32, offset: (i * MAX_FRAGMENT_SLICE) as u32 };
    let slice = payload.subrange(i * MAX_FRAGMENT_SLICE, piece_end(p, i));
    fragment_reads(frame, h, slice);
    assert(slice =~= frame.subrange(32 + i * MAX_FRAGMENT_SLICE, 32 + piece_end(p, i)));
}
pub proof fn sizes() ensures MAX_FRAGMENT_SLICE == 8059, MAX_EVENT_SIZE == 8104, MAX_RPC_FRAME_PAYLOAD == 4_456_448, RPC_FRAME_PREFIX == 32, FRAGMENT_HEADER_SIZE == 13
{ assert(MAX_FRAGMENT_SLICE == 8059 && MAX_EVENT_SIZE == 8104 && MAX_RPC_FRAME_PAYLOAD == 4_456_448 && RPC_FRAME_PREFIX == 32 && FRAGMENT_HEADER_SIZE == 13) by (compute); }

impl Assembly {
    pub open(super) spec fn bytes(self) -> Seq<u8> { self.frame@ }
    pub open(super) spec fn announced(self) -> int { self.total as int }
    /// Continues with this header and slice.
    pub open(super) spec fn takes(self, h: FragmentHeader, slice: Seq<u8>) -> bool {
        &&& h.dispatch == self.dispatch && h.item == self.item && h.total == self.total
        &&& h.offset == self.frame@.len() - 32
        &&& h.offset + slice.len() <= h.total
    }
    /// It holds a whole prefix, and no more after it than was announced, which is within the limit.
    pub open(super) spec fn wf(self) -> bool {
        &&& 32 <= self.frame@.len() <= 32 + self.total
        &&& self.total <= MAX_RPC_FRAME_PAYLOAD
    }
    /// The fields that every fragment has to repeat.
    pub open(super) spec fn is_of(self, h: FragmentHeader) -> bool { self.dispatch == h.dispatch && self.item == h.item && self.total == h.total }
}

/// THEOREM. `split` accepts every frame that fits a packet, and every other whose payload is at most
/// `MAX_RPC_FRAME_PAYLOAD` and which is not itself a fragment. For any item number, each frame it
/// gives fits a packet. A frame that fits is given as it is. Of any other, `decode` accepts every
/// piece, `Assembly::open` takes the first and `push` each of the others in order, the assembly is
/// complete after the last and not before, and `into_frame` is the frame that was split.
fn split_round_trip(frame: Bytes, item: u32) -> (r: Option<Bytes>)
    ensures
        r is Some <==> can_split(bytes_view(&frame)),
        r matches Some(got) ==> bytes_view(&got) == bytes_view(&frame),
{
    let ghost whole = bytes_view(&frame);
    let ghost payload = whole.skip(32);
    let ghost p = payload.len() as int;
    let big = needs_split(&frame);
    let sent = match split(frame, item) { Ok(sent) => sent, Err(_) => return None };
    proof { sizes(); }
    if !big { return Some(sent[0].clone()); }
    proof {
        assert(whole.len() > MAX_EVENT_SIZE);
        piece_bounds(p, 0);
        piece_reads(whole, item, 0);
    }
    let Ok((header, slice)) = FragmentHeader::decode(&sent[0]) else { assert(false); return None; };
    let Ok(mut assembly) = Assembly::open(&sent[0], &header, &slice) else { assert(false); return None; };
    assert(assembly.bytes() =~= whole.take(32 + piece_end(p, 0)));
    let mut i = 1;
    while i < sent.len()
        invariant
            1 <= i <= sent@.len(), sent@.len() == pieces(p), whole.len() > MAX_EVENT_SIZE, can_split(whole), payload == whole.skip(32), p == payload.len(),
            forall|j: int| #![trigger sent@[j]] 0 <= j < sent@.len() ==> bytes_view(&sent@[j]) == piece(whole, item, j),
            assembly.wf(), assembly.is_of(header_of(piece(whole, item, 0))), header_of(piece(whole, item, 0)).total == p, assembly.announced() == p,
            assembly.bytes() == whole.take(32 + piece_end(p, i - 1)),
        decreases sent@.len() - i
    {
        proof { sizes(); piece_bounds(p, i - 1); piece_bounds(p, i as int); piece_reads(whole, item, i as int); piece_reads(whole, item, 0); }
        let complete = assembly.is_complete();
        assert(!complete);
        let Ok((header, slice)) = FragmentHeader::decode(&sent[i]) else { assert(false); return None; };
        if assembly.push(&header, &slice).is_err() { assert(false); return None; }
        assert(assembly.bytes() =~= whole.take(32 + piece_end(p, i as int)));
        i += 1;
    }
    proof { piece_bounds(p, i - 1); assert(whole.take(32 + p) =~= whole); }
    let complete = assembly.is_complete();
    assert(complete);
    Some(assembly.into_frame())
}

/// The slices of the frames numbered in `at`, one after another.
pub open spec fn joined(frames: Seq<Seq<u8>>, at: Seq<int>) -> Seq<u8> decreases at.len() {
    if at.len() == 0 { Seq::empty() } else { joined(frames, at.drop_last()) + slice_of(frames[at.last()]) }
}
/// `b` is put together from the frames numbered in `at`: each arrived after the one before it, each is
/// a fragment with the dispatch code, item and total of the first, and starts where the ones before it
/// end. The prefix is that of the first, with the dispatch code of the original frame.
pub open spec fn made_of(b: Seq<u8>, frames: Seq<Seq<u8>>, at: Seq<int>) -> bool {
    &&& at.len() > 0
    &&& forall|i: int| 0 <= i < at.len() ==> 0 <= #[trigger] at[i] < frames.len()
    &&& forall|i: int, j: int| 0 <= i < j < at.len() ==> #[trigger] at[i] < #[trigger] at[j]
    &&& forall|i: int| #![trigger at[i]] 0 <= i < at.len() ==> is_fragment(frames[at[i]])
        && header_of(frames[at[i]]) == (FragmentHeader { offset: joined(frames, at.take(i)).len() as u32, ..header_of(frames[at[0]]) })
    &&& b == seq![header_of(frames[at[0]]).dispatch] + frames[at[0]].subrange(1, 32) + joined(frames, at)
}
pub proof fn made_push(b: Seq<u8>, frames: Seq<Seq<u8>>, at: Seq<int>, k: int)
    requires made_of(b, frames, at), at.last() < k < frames.len(), is_fragment(frames[k]),
        header_of(frames[k]) == (FragmentHeader { offset: joined(frames, at).len() as u32, ..header_of(frames[at[0]]) }),
    ensures made_of(b + slice_of(frames[k]), frames, at.push(k))
{
    let to = at.push(k);
    assert(to.drop_last() =~= at);
    assert forall|i: int| #![trigger to[i]] 0 <= i < to.len() implies is_fragment(frames[to[i]])
        && header_of(frames[to[i]]) == (FragmentHeader { offset: joined(frames, to.take(i)).len() as u32, ..header_of(frames[to[0]]) }) by {
        if i < at.len() { assert(to.take(i) =~= at.take(i)); assert(to[i] == at[i]); assert(to[0] == at[0]); }
        else { assert(to.take(i) =~= at); assert(to[0] == at[0]); }
    }
    assert(b + slice_of(frames[k]) =~= seq![header_of(frames[to[0]]).dispatch] + frames[to[0]].subrange(1, 32) + joined(frames, to));
}
/// One of the first frames is a fragment that announced at least `n` bytes with the prefix.
pub open spec fn announced(frames: Seq<Seq<u8>>, upto: int, n: int) -> bool {
    exists|j: int| 0 <= j < upto && #[trigger] is_fragment(frames[j]) && n <= RPC_FRAME_PREFIX + header_of(frames[j]).total
}

/// THEOREM. Give a receiver any frames, from any peer, in any order. It decodes each; opens an
/// assembly with one that decodes if it has none; pushes it if it has one; and forgets the assembly
/// before any of the frames that it likes. Nothing panics or overflows. After each frame the assembly
/// holds no more bytes than the prefix and the total that one of the fragments so far announced, which
/// is at most `MAX_RPC_FRAME_PAYLOAD`. `is_complete` is true only if, for some of the frames, which
/// arrived in that order, all with the same dispatch code, item and total, the slices follow one
/// another from offset 0 without a gap or an overlap and are as long together as that total; and the
/// frame is then the prefix and those slices.
fn any_fragments(frames: &[Bytes], forget: &[bool]) -> (r: (Vec<Bytes>, Vec<usize>, Ghost<Seq<Seq<int>>>))
    requires frames@.len() == forget@.len()
    ensures
        r.0@.len() == r.2@.len(), r.1@.len() == frames@.len(),
        forall|k: int| #![trigger r.0@[k]] 0 <= k < r.0@.len() ==> made_of(bytes_view(&r.0@[k]), views(frames@), r.2@[k])
            && joined(views(frames@), r.2@[k]).len() == header_of(views(frames@)[r.2@[k][0]]).total,
        forall|i: int| 0 <= i < frames@.len() ==> #[trigger] r.1@[i] == 0 || announced(views(frames@), i + 1, r.1@[i] as int),
        forall|i: int| 0 <= i < frames@.len() ==> #[trigger] r.1@[i] <= RPC_FRAME_PREFIX + MAX_RPC_FRAME_PAYLOAD,
{
    let ghost all = views(frames@);
    let ghost mut from = Seq::<Seq<int>>::empty();
    let ghost mut at = Seq::<int>::empty();
    let mut whole: Vec<Bytes> = Vec::new();
    let mut held: Vec<usize> = Vec::new();
    let mut now: Option<Assembly> = None;
    proof { sizes(); }
    let mut i = 0;
    while i < frames.len()
        invariant
            i <= frames@.len(), frames@.len() == forget@.len(), all == views(frames@), RPC_FRAME_PREFIX == 32,
            whole@.len() == from.len(), held@.len() == i,
            forall|k: int| #![trigger whole@[k]] 0 <= k < whole@.len() ==> made_of(bytes_view(&whole@[k]), all, from[k]) && joined(all, from[k]).len() == header_of(all[from[k][0]]).total,
            forall|j: int| 0 <= j < i ==> #[trigger] held@[j] == 0 || announced(all, j + 1, held@[j] as int),
            forall|j: int| 0 <= j < i ==> #[trigger] held@[j] <= RPC_FRAME_PREFIX + MAX_RPC_FRAME_PAYLOAD,
            now matches Some(a) ==> a.wf() && made_of(a.bytes(), all, at) && at.last() < i && a.is_of(header_of(all[at[0]])),
        decreases frames@.len() - i
    {
        if forget[i] { now = None; }
        let frame = &frames[i];
        assert(all[i as int] == bytes_view(frame));
        if let Ok((header, slice)) = FragmentHeader::decode(frame) {
            now = match now {
                None => match Assembly::open(frame, &header, &slice) {
                    Ok(assembly) => {
                        proof {
                            at = seq![i as int];
                            assert(at.take(0) =~= Seq::<int>::empty()); assert(at.drop_last() =~= Seq::<int>::empty());
                            assert(joined(all, at.drop_last()) =~= Seq::<u8>::empty()); assert(at.last() == i);
                            assert(joined(all, at) =~= slice_of(all[i as int]));
                            assert(assembly.bytes() =~= seq![header.dispatch] + all[i as int].subrange(1, 32) + joined(all, at));
                        }
                        Some(assembly)
                    }
                    Err(_) => None,
                },
                Some(assembly) => {
                    let mut assembly = assembly;
                    let ghost before = assembly.bytes();
                    let took = assembly.push(&header, &slice).is_ok();
                    proof { if took { assert(before.len() == 32 + joined(all, at).len()); made_push(before, all, at, i as int); at = at.push(i as int); } }
                    Some(assembly)
                }
            };
        }
        let holds = match &now { Some(assembly) => assembly.prefix().len() + assembly.received().len(), None => 0 };
        proof { if now is Some { assert(is_fragment(all[at[0]])); assert(at[0] <= at.last()); assert(announced(all, i + 1, holds as int)); } }
        held.push(holds);
        now = match now {
            Some(assembly) => if assembly.is_complete() {
                proof { from = from.push(at); }
                whole.push(assembly.into_frame());
                None
            } else { Some(assembly) },
            None => None,
        };
        i += 1;
    }
    (whole, held, Ghost(from))
}
}
