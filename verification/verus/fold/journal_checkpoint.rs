use crate::frame_index::{Backfill, Index, empty, retain, window};
use crate::readback::names_publication;
use crate::chain::{FrameChain, Step, frames, linked};
use crate::version_line::{alignment, earlier_cut, position, version};
use vstd::prelude::*;
use vstd::std_specs::iter::IteratorSpec;

verus! {

// The supplied response trace contains exactly the pages fetched. A row
// carries the result of decoding and projecting its frame, including any
// failure. No assumption of equal page sizes or identical heads is needed.
type Row = (u64, Result<[u8; 32], u64>);
type Response = (u64, Vec<Row>);

#[verifier::opaque]
spec fn rows(pages: Seq<Response>, n: int) -> Seq<Row>
    decreases n,
{
    if n <= 0 { Seq::empty() } else { rows(pages, n - 1) + pages[n - 1].1@ }
}

#[verifier::opaque]
spec fn valid(previous: u64, last: u64, pages: Seq<Response>, n: int) -> bool
    decreases n,
{
    if n <= 0 { true } else {
        let response = pages[n - 1];
        let first = previous + rows(pages, n - 1).len() + 1;
        &&& valid(previous, last, pages, n - 1)
        &&& response.0 >= last
        &&& response.1@.len() > 0
        &&& forall |j: int| 0 <= j < response.1@.len() ==> {
            let member = #[trigger] response.1@[j];
            member.0 == first + j && member.1 is Ok
        }
    }
}

spec fn exact(previous: u64, last: u64, count: usize, pages: Seq<Response>) -> bool {
    count > 0 && last == previous + count &&
    rows(pages, pages.len() as int).len() == count &&
    valid(previous, last, pages, pages.len() as int)
}

proof fn page_prefix(previous: u64, last: u64, pages: Seq<Response>, n: int, m: int)
    requires 0 <= m <= n <= pages.len(), valid(previous, last, pages, n),
    ensures valid(previous, last, pages, m), rows(pages, m).len() <= rows(pages, n).len(),
    decreases n - m,
{
    reveal(valid);
    reveal(rows);
    if m < n { page_prefix(previous, last, pages, n - 1, m); }
}

// A cut at the last version still leaves the next position. Only the head decides whether the log has one.
fn a_cut_at_the_last_version_leaves_a_position(head: u64, current: u64) {
    let cursor = crate::pipeline::after(head, current, u64::MAX);
    assert((cursor is Some) == (head < current));
    assert(cursor matches Some((decided, next)) ==> decided == u64::MAX && next == head + (u64::MAX - current) + 1);
}

// Complete packets and single-frame proofs must address the same member
// of the signed span. This direction starts with the path index. The reverse
// starts from any held physical point, including the final u64 position.
fn signed_member(base: u64, allowed: u64, previous: u64, last: u64, index: u64, at: u64) {
    let ordinary = crate::placement::position(base, allowed, previous, last, index, false);
    let birth = crate::placement::position(base, allowed, previous, last, index, true);
    if let Some(point) = ordinary {
        assert(base <= point && previous < point <= last && last <= allowed);
        assert(index as int == point - previous - 1);
    }
    assert((birth == Some(at)) == (0 < base <= allowed && previous + 1 == base as int
        && last == base && at == base && index == 0));
    if 0 < base && base - 1 <= previous && previous < at && at <= last && last <= allowed {
        let selected = crate::placement::position(base, allowed, previous, last, at - previous - 1, false);
        assert(selected == Some(at));
        assert((ordinary == Some(at)) == (index as int == at - previous - 1));
    }
}

fn birth_identity(database: u128, child: u128, epoch: u64, empty: bool) {
    let fork = crate::placement::origin(database, child, None, empty);
    let created = crate::placement::origin(database, child, Some(epoch), empty);
    assert(fork == (database == child));
    assert(created == (fork && empty && child != 0 && epoch != 0));
}

/// The chain at `base` linked over the next `count` frames.
#[verifier::opaque]
// lean-link: root_chain = RTDB.Multi.RootChain.linkN
spec fn counted<C>(seed: C, step: spec_fn(C, Seq<u8>) -> C, log: spec_fn(int) -> Seq<u8>, base: int, count: nat) -> C
    decreases count,
{
    if count == 0 { seed } else { step(counted(seed, step, log, base, (count - 1) as nat), log(base + count)) }
}

/// The chain that production holds through a position is the one over the frames up to it.
proof fn linked_is_counted<C>(seed: C, step: Step<C>, log: spec_fn(int) -> Seq<u8>, base: int, count: nat)
    ensures linked(seed, step, log, base, base + count) == counted(seed, step, log, base, count),
    decreases count
{
    reveal(counted);
    reveal(linked);
    if count > 0 {
        linked_is_counted(seed, step, log, base, (count - 1) as nat);
        assert(base + count - 1 == base + (count - 1) as nat);
    }
}

/// Folding `count` digests onto the chain at `mid` gives the chain at `mid + count`, where the digests are the log's.
proof fn linked_frames<C>(
    seed: C, step: Step<C>, log: spec_fn(int) -> Seq<u8>, base: int, mid: int, bytes: Seq<u8>, count: nat,
)
    requires
        base <= mid,
        forall |i: int| 0 <= i < count ==> #[trigger] frames(bytes, count)[i] == log(mid + 1 + i),
    ensures
        frames(bytes, count).fold_left(linked(seed, step, log, base, mid), step)
            == linked(seed, step, log, base, mid + count),
    decreases count
{
    let all = frames(bytes, count);
    reveal(linked);
    reveal_with_fuel(Seq::fold_left, 2);
    if count > 0 {
        let less = (count - 1) as nat;
        assert(all.drop_last() =~= frames(bytes, less));
        assert forall |i: int| 0 <= i < less implies #[trigger] frames(bytes, less)[i] == log(mid + 1 + i) by {
            assert(frames(bytes, less)[i] == all[i]);
        }
        linked_frames(seed, step, log, base, mid, bytes, less);
        assert(all.last() == log(mid + count));
    }
}

/// `FlushRead::chain_scan` over resident digests: a root names, for its own cut, the seed linked over every frame of the
/// log from the base through that cut, given that the root before it did.
fn resident_root_chain<C: Copy, F: Fn(C, [u8; 32]) -> C>(
    before: FrameChain<C>, target: u64, bytes: &[u8], link: F,
    Ghost(seed): Ghost<C>, Ghost(step): Ghost<Step<C>>, Ghost(log): Ghost<spec_fn(int) -> Seq<u8>>, Ghost(base): Ghost<int>,
) -> (out: Option<C>)
    requires
        before.of(seed, step, log, base),
        forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next) ==> next == step(c, d@),
        forall |i: int| 0 <= i < target - before.position() ==>
            #[trigger] frames(bytes@, (target - before.position()) as nat)[i] == log(before.position() + 1 + i),
    ensures
        out.is_some() == (bytes@.len() == (target - before.position()) * 32),
        out matches Some(chain) ==> chain == linked(seed, step, log, base, target as int),
{
    let ghost mid = before.position() as int;
    assert(crate::chain::links_as(link, step));
    let next = before.extended(target, bytes, link);
    match next {
        Some(next) => {
            proof { linked_frames(seed, step, log, base, mid, bytes@, (target - mid) as nat); }
            next.covering(target)
        }
        None => None,
    }
}

/// One step of `ChainScan::read` over the log: the frame it links is the next one, or the read is refused.
fn scanned_root_chain<C: Copy, F: Fn(C, [u8; 32]) -> C>(
    before: FrameChain<C>, at: u64, frame: [u8; 32], link: F,
    Ghost(seed): Ghost<C>, Ghost(step): Ghost<Step<C>>, Ghost(log): Ghost<spec_fn(int) -> Seq<u8>>, Ghost(base): Ghost<int>,
) -> (out: Option<FrameChain<C>>)
    requires
        before.of(seed, step, log, base),
        forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next) ==> next == step(c, d@),
        frame@ == log(at as int),
    ensures
        out.is_some() == (at == before.position() + 1),
        out matches Some(next) ==> next.position() == at && next.of(seed, step, log, base),
{
    let next = before.link(at, frame, link);
    assert(next matches Some(chain) ==> chain.of(seed, step, log, base)) by { reveal(linked); }
    next
}

/// `Committed::index_frame`: whatever order frames are read in, the chain a state holds is the log's own. It advances on
/// the next frame, stands still on an older one, and is lost at a gap.
fn replayed_root_chain<C: Copy, F: Fn(C, [u8; 32]) -> C>(
    held: Option<FrameChain<C>>, at: u64, frame: [u8; 32], link: F,
    Ghost(seed): Ghost<C>, Ghost(step): Ghost<Step<C>>, Ghost(log): Ghost<spec_fn(int) -> Seq<u8>>, Ghost(base): Ghost<int>,
) -> (out: Option<FrameChain<C>>)
    requires
        held matches Some(before) ==> before.of(seed, step, log, base),
        forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next) ==> next == step(c, d@),
        frame@ == log(at as int),
    ensures
        out matches Some(next) ==> next.of(seed, step, log, base),
        out.is_some() == (held is Some && at <= held->Some_0.position() + 1),
{
    match held {
        Some(before) => {
            let next = before.read(at, frame, link);
            assert(next matches Some(chain) ==> chain.of(seed, step, log, base)) by { reveal(linked); }
            next
        }
        None => None,
    }
}

/// `Committed::admit_publication`: a root that replay installs carries the digest of exactly the frames below its cut, so
/// the anchor the next root and the next opening start from (`published_chain`) is the log's own chain again.
fn applied_root_chain(
    held: Option<FrameChain<[u8; 32]>>, through: u64, named: [u8; 32],
    Ghost(seed): Ghost<[u8; 32]>, Ghost(step): Ghost<Step<[u8; 32]>>, Ghost(log): Ghost<spec_fn(int) -> Seq<u8>>,
    Ghost(base): Ghost<int>,
) -> (out: Option<FrameChain<[u8; 32]>>)
    requires
        held matches Some(chain) ==> chain.of(seed, step, log, base),
    ensures
        out matches Some(next) ==> next.position() == through && next.of(seed, step, log, base),
        out.is_some() == (held is Some && held->Some_0.position() == through && held->Some_0.at()@ == named@),
{
    match held {
        Some(chain) => if chain.names(through, &named) {
            proof {
                assert forall |i: int| 0 <= i < 32 implies named[i] == chain.at()[i] by {
                    assert(named@[i] == chain.at()@[i]);
                }
                assert(named =~= chain.at());
            }
            Some(FrameChain::anchored(named, through))
        } else {
            None
        },
        None => None,
    }
}

/// The first root's anchor: the seed stands before the log's first frame.
fn seeded_root_chain<C: Copy>(
    seed: C, base: u64, Ghost(step): Ghost<Step<C>>, Ghost(log): Ghost<spec_fn(int) -> Seq<u8>>,
) -> (out: FrameChain<C>)
    ensures out.position() == base, out.of(seed, step, log, base as int),
{
    assert(linked(seed, step, log, base as int, base as int) == seed) by { reveal(linked); }
    FrameChain::anchored(seed, base)
}

/// A root takes no digest from a chain that stands at another position.
fn root_chain_covers_its_cut<C: Copy>(chain: &FrameChain<C>, cut: u64) {
    let named = chain.covering(cut);
    assert(named.is_some() == (cut == chain.position()));
}

// The signed batch supplies all its digests. The archive and the root
// may each cut inside it. Test the read against the original signed
// sequence, independently of the index's logical representation.
spec fn end_of_read(last: u64, through: u64) -> u64 {
    if through < last { through } else { last }
}

fn takeover_packet(
    index: Index, packet: &[[u8; 32]], previous: u64, last: u64, first: u64, through: u64,
) -> (out: Option<Vec<u8>>)
    requires index.valid(),
    ensures
        (out is Some) == (previous < first <= end_of_read(last, through) &&
            last == previous + packet@.len() && (end_of_read(last, through) - first + 1) * 32 <= isize::MAX &&
            forall |p: u64| first <= p <= end_of_read(last, through) ==>
                (#[trigger] index.get(p)).is_none() || index.get(p) == Some(packet@[p - previous - 1]@)),
        out matches Some(bytes) ==> bytes@.len() == (end_of_read(last, through) - first + 1) * 32 &&
            forall |i: int| 0 <= i <= end_of_read(last, through) - first ==>
                #[trigger] bytes@.subrange(i * 32, (i + 1) * 32) == packet@[first - previous - 1 + i]@,
{
    let mut index = index;
    let ghost before = index;
    let ghost project = |d: [u8; 32]| d@;
    let digest = |d: &[u8; 32]| -> (out: [u8; 32])
        ensures out == *d,
    {
        *d
    };
    assert(crate::frame_index::digests_as(digest, project));
    let result = index.backfill(previous, last, packet, first, through, digest);
    assert((result is Invalid) == !(previous < first <= last && first <= through
        && last == previous + packet@.len()));
    let stop = if through < last { through } else { last };
    let ghost agrees = forall |p: u64| first <= p <= stop ==> (#[trigger] before.get(p)).is_none()
        || before.get(p) == Some(packet@[p - previous - 1]@);
    match result {
        Backfill::Invalid => {
            assert(index == before);
            return None;
        }
        Backfill::Conflict(p) => {
            assert(index.get(p) == before.get(p));
            assert(!agrees);
            assert forall |q: u64| first <= q < p implies #[trigger] index.get(q)
                == Some(packet@[q - previous - 1]@) by {}
            assert forall |q: u64| p <= q implies #[trigger] index.get(q) == before.get(q) by {}
            return None;
        }
        Backfill::Continue(next) => { assert(first < next <= through && next == stop + 1); }
        Backfill::Done => { assert(stop == through); }
    }
    assert forall |p: u64| first <= p <= stop implies (#[trigger] before.get(p)).is_none()
        || before.get(p) == Some(packet@[p - previous - 1]@) by {
        assert(index.get(p) == Some(packet@[p - previous - 1]@));
    }
    assert(agrees);
    assert forall |p: u64| p < first || stop < p implies #[trigger] index.get(p) == before.get(p) by {}
    let resident = index.read(first, stop);
    assert forall |p: u64| first <= p <= stop implies #[trigger] index.get(p).is_some() by {}
    assert(resident.is_some() == ((stop - first + 1) * 32 <= isize::MAX));
    if let Some(bytes) = &resident {
        assert forall |i: int| 0 <= i <= stop - first implies
            #[trigger] bytes@.subrange(i * 32, (i + 1) * 32) == packet@[first - previous - 1 + i]@ by {
            let p = (first + i) as u64;
            assert(index.get(p) == Some(packet@[p - previous - 1]@));
        }
    }
    resident
}

// Recovery may fill in the predecessor of an already resident tail.
// The same two-slot read must succeed in either arrival order.
fn backfilled_tail(first: u64, a: [u8; 32], b: [u8; 32], changed: [u8; 32]) {
    if first == 0 || first == u64::MAX { return; }
    let second = first + 1;
    let mut index = empty();
    assert(index.get(second).is_none());
    assert(index.get(first).is_none());
    let later = index.bind(second, &b);
    let hole = index.read(first, second);
    assert(index.get(first).is_none());
    assert(index.get(second) == Some(b@));
    assert(later && hole.is_none());
    let earlier = index.bind(first, &a);
    assert(index.get(first) == Some(a@));
    assert(index.get(second) == Some(b@));
    let duplicate = index.bind(second, &changed);
    assert(earlier && duplicate == (changed@ == b@));
    let assembled = index.read(first, second);
    assert forall |p: u64| first <= p <= second implies #[trigger] index.get(p).is_some() by {
        assert(p == first || p == second);
    }
    assert(assembled.is_some());
    if let Some(data) = assembled {
        assert(index.get(first) == Some(a@));
        assert(index.get(second) == Some(b@));
        assert(data@.subrange(0, 32) == a@);
        assert(data@.subrange(32, 64) == b@);
        assert(data@ =~= a@ + b@);
    }
    index.trim(second);
    let missing = index.read(first, second);
    let kept = index.read(second, second);
    assert(index.get(first).is_none());
    assert(index.get(second) == Some(b@));
    assert(missing.is_none() && kept.is_some());
    if let Some(data) = kept { assert(data@ =~= b@); }
}

// For an arbitrary previously populated representation the floor is
// the only new cause of a miss, even if it bisects an earlier run.
fn resident_after_trim(mut index: Index, floor: u64, first: u64, last: u64)
    requires index.valid(),
{
    let before = index.read(first, last);
    let ghost original = index;
    index.trim(floor);
    let after = index.read(first, last);
    if before.is_some() && floor <= first {
        assert forall |p: u64| first <= p <= last implies #[trigger] index.get(p).is_some() by {
            assert(original.get(p).is_some());
        }
    }
    if after.is_some() {
        assert(index.get(first).is_some());
        assert(floor <= first);
        assert forall |p: u64| first <= p <= last implies #[trigger] original.get(p).is_some() by {
            assert(index.get(p).is_some());
        }
    }
    assert(after.is_some() == (before.is_some() && floor <= first));
    if let (Some(prior), Some(current)) = (before, after) {
        assert forall |i: int| 0 <= i < current@.len() implies #[trigger] current@[i] == prior@[i] by {
            let p = (first + i / 32) as u64;
            assert(first <= p <= last);
            assert(index.get(p) == original.get(p));
            let k = (p - first) * 32;
            assert(current@.subrange(k, k + 32) == prior@.subrange(k, k + 32));
            assert(current@.subrange(k, k + 32)[i - k] == current@[i]);
            assert(prior@.subrange(k, k + 32)[i - k] == prior@[i]);
        }
        assert(current@ =~= prior@);
    }
}

// Physical trim removes exactly the windows that start before the new
// floor. Every surviving range retains all its bytes, in the same order.
fn indexed_trim(bytes: &[u8], base: u64, floor: u64, first: u64, last: u64) {
    let before = window(bytes, base, first, last);
    if let Some((new_base, skip)) = retain(base, bytes.len(), floor) {
        let kept = &bytes[skip..];
        let after = window(kept, new_base, first, last);
        assert(after.is_some() == (before.is_some() && floor <= first));
        if let (Some(prior), Some(current)) = (before, after) {
            assert(prior@ =~= current@);
        }
    } else {
        assert(before.is_none() || first < floor);
    }
}

/// The physical name must bind the database separately from the publication cut and digest.
fn scoped_checkpoint_readback(
    seq: u64, through: u64, database: &[u8; 32], space: &[u8; 32], stored: &[u8; 32], expected: &[u8; 32],
) {
    let scope = crate::readback::top_in_space(seq, database, space);
    let publication = names_publication(seq, through, stored, expected);
    let child = crate::readback::child(seq, false, 0);
    assert(scope ==> !child);
    assert((scope && publication) == (database@ == space@ && stored@ == expected@
        && seq as int == 13_835_058_055_282_163_712u64 + through));
}

// A publication check is about the image's version at its own cut.
// In either direction the inverse recovers the original coordinate, including
// the extreme signed offset that cannot be negated in i64.
fn publication_coordinates(publication: u64, through: u64, frontier: u64, offset: i64) {
    let decision = earlier_cut(publication, through, frontier, offset);
    let mapped = version(through, offset);
    let inverted = position(frontier, offset);
    assert((mapped == Some(frontier)) == (inverted == Some(through)));
    assert((decision == Some(true)) == (through < publication && inverted == Some(through)));
    assert(decision.is_none() == (through < publication && mapped.is_none()));
    if let Some(v) = mapped {
        let original = position(v, offset);
        assert(original == Some(through));
        if offset >= 0 {
            let recovered = alignment(through, v);
            assert(recovered == Some(offset));
        }
    }
    if let Some(at) = inverted {
        let original = version(at, offset);
        assert(original == Some(frontier));
    }
    if let Some(d) = alignment(through, frontier) {
        let admitted = earlier_cut(publication, through, frontier, d);
        assert(admitted == Some(through < publication));
    }
}

}
