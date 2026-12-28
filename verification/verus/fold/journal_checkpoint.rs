use crate::checkpoint::{Announcement, Extent, Image, Opened, Projection, Refused, Scan, last};
use crate::frame_index::{Admission, Backfill, Index, admit, empty, retain, window};
use crate::packet;
use crate::readback::{covered_head, names_publication, representable, same_image, sequence};
use crate::chain::{FrameChain, Step, frames, linked};
use crate::replay_order::{admits_entry, following};
use crate::version_line::{alignment, earlier_cut, position, version};
use vstd::prelude::*;
use vstd::std_specs::iter::IteratorSpec;

verus! {

/// The rows of one accepted page. Logkeeper makes a page only from rows
/// dense from its first position, so the reader never checks them again.
spec fn dense<T>(records: Seq<(u64, T)>) -> bool {
    forall |i: int| 0 <= i < records.len() ==> (#[trigger] records[i]).0 == records[0].0 + i
}

/// Reusing a point read supplies exactly the first bounded request, including at the terminal ordinal.
fn packet_first_page<T>(previous: u64, last: u64, count: usize, at: u64, end: Option<u64>, page: T) {
    let fits = packet::within_fence(last, end);
    let ghost original = page;
    let held = packet::first_page(previous, at, page);
    let Ok(Some(request)) = packet::next(previous, last, count, 0) else { return };
    assert(held == if request.from == at { Some(original) } else { None });
    if fits {
        assert(0 < request.from <= last);
        if let Some(through) = end {
            assert(request.from + request.limit - 1 <= through);
        }
    }
}

/// A point read can rely only on a singleton at the selected ordinal.
/// A page from a weaker quorum has priority even over invalid shape.
fn packet_point<T>(at: u64, last: u64, head: u64, records: &[(u64, T)])
    requires dense(records@),
{
    let from = if records.len() == 0 { at } else { records[0].0 };
    let result = packet::page(packet::Request { from: at, limit: 1 }, last, head, from, records.len());
    assert((result == Err(packet::Issue::Weaker)) == (head < last));
    assert((result is Ok) == (head >= last && 0 < at <= last &&
        records@.len() == 1 && records@[0].0 == at));
}

/// The request is derived from the count of completed openings. An
/// arbitrary short page either fills the span or strictly shrinks the
/// next request. Completion at the terminal ordinal needs no successor.
fn packet_progress<T>(
    previous: u64, last: u64, count: usize, opened: usize,
    head: u64, records: &[(u64, T)],
)
    requires dense(records@),
{
    let request = packet::next(previous, last, count, opened);
    assert((request is Err) == (previous >= last || last != previous + count || opened > count));
    assert((request == Ok(None)) == (previous < last && last == previous + opened && count == opened));
    let Ok(Some(r)) = request else { return };
    assert(r.from == previous + opened + 1 && r.limit == count - opened);
    let from = if records.len() == 0 { r.from } else { records[0].0 };
    let accepted = packet::page(r, last, head, from, records.len());
    let ghost fit = 0 < records@.len() && opened + records@.len() <= count &&
        forall |i: int| 0 <= i < records@.len() ==>
            (#[trigger] records@[i]).0 == previous + opened + i + 1;
    assert((accepted == Err(packet::Issue::Weaker)) == (head < last));
    assert((accepted is Ok) == (head >= last && fit));
    proof {
        if fit { assert(records@[0].0 == previous + opened + 0 + 1); }
    }
    if accepted.is_ok() {
        let page = records;
        let held = opened + page.len();
        let next = packet::next(previous, last, count, held);
        assert(next is Ok);
        assert((next == Ok(None)) == (page@[page@.len() - 1].0 == last));
        if let Ok(Some(more)) = next {
            assert(more.from == page@[page@.len() - 1].0 + 1);
            assert(0 < more.limit < r.limit && more.limit + page@.len() == r.limit);
        }
    }
}

// The supplied response trace contains exactly the pages fetched. A row
// carries the result of decoding and projecting its frame, including any
// failure. No assumption of equal page sizes or identical heads is needed.
type Row = (u64, Result<[u8; 32], u64>);
type Response = (u64, Vec<Row>);

/// Later malformed records must never replace the first decode error.
fn packet_first_failure<T, E>(records: Vec<(u64, Result<T, E>)>, first: usize)
    requires
        first < records@.len(),
        records@[first as int].1 is Err,
        forall |i: int| 0 <= i < first ==> (#[trigger] records@[i]).1 is Ok,
{
    let count = records.len();
    assert(first < count);
    let read = |r: Result<T, E>| -> (v: Result<T, E>) ensures v == r { r };
    let ghost project = |r: Result<T, E>| r;
    assert(packet::decodes_as(read, project));
    let output = packet::append(Vec::new(), records, read);
    proof {
        assert(project(records@[first as int].1) is Err);
        assert(output == Err(records@[first as int].1->Err_0));
    }
}

spec fn rows(pages: Seq<Response>, n: int) -> Seq<Row>
    decreases n,
{
    if n <= 0 { Seq::empty() } else { rows(pages, n - 1) + pages[n - 1].1@ }
}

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
    if m < n { page_prefix(previous, last, pages, n - 1, m); }
}

/// Check the exact read trace in both directions. The ordinal, every
/// byte of its projected digest and its order survive all page splits.
fn packet_trace(previous: u64, last: u64, count: usize, pages: Vec<Response>)
    -> (out: Option<Vec<[u8; 32]>>)
    requires forall |n: int| 0 <= n < pages@.len() ==> dense((#[trigger] pages@[n]).1@),
    ensures
        (out is Some) == exact(previous, last, count, pages@),
        out matches Some(items) ==> items@.len() == count &&
            forall |i: int| 0 <= i < items@.len() ==> {
                let row = #[trigger] rows(pages@, pages@.len() as int)[i];
                row.0 == previous + i + 1 && row.1 == Ok(items@[i])
            },
{
    let total = pages.len();
    let mut replies = pages.into_iter();
    let mut opened: Vec<[u8; 32]> = Vec::new();
    let mut i = 0usize;
    while i < total
        invariant
            i <= total == pages@.len(),
            forall |n: int| 0 <= n < pages@.len() ==> dense((#[trigger] pages@[n]).1@),
            replies.remaining() == pages@.skip(i as int),
            valid(previous, last, pages@, i as int),
            rows(pages@, i as int).len() == opened@.len() <= count,
            forall |j: int| 0 <= j < opened@.len() ==> {
                let row = #[trigger] rows(pages@, i as int)[j];
                row.0 == previous + j + 1 && row.1 == Ok(opened@[j])
            },
        decreases total - i,
    {
        let ghost prior = opened@;
        let ghost prior_rows = rows(pages@, i as int);
        let Some((head, records)) = replies.next() else { return None };
        assert((head, records) == pages@[i as int]);
        assert(replies.remaining() =~= pages@.skip(i + 1));
        proof {
            if exact(previous, last, count, pages@) {
                page_prefix(previous, last, pages@, total as int, i + 1);
                assert(rows(pages@, i + 1) == prior_rows + records@);
                assert(0 < records@.len() && prior.len() + records@.len() <= count);
            }
        }
        let Ok(Some(r)) = packet::next(previous, last, count, opened.len()) else { return None };
        let from = if records.len() == 0 { r.from } else { records[0].0 };
        let check = packet::page(r, last, head, from, records.len());
        assert(dense(pages@[i as int].1@));
        assert(dense(records@));
        proof {
            if valid(previous, last, pages@, i + 1) { assert(records@[0].0 == previous + opened@.len() + 1 + 0); }
        }
        if check.is_err() { return None; }
        let decode = |row: Result<[u8; 32], u64>| -> (v: Result<[u8; 32], u64>)
            ensures v == row { row };
        let ghost project = |row: Result<[u8; 32], u64>| row;
        assert(packet::decodes_as(decode, project));
        let decoded = packet::append(opened, records, decode);
        let Ok(items) = decoded else { return None };
        proof {
            assert(rows(pages@, i + 1) == prior_rows + records@);
            assert forall |k: int| 0 <= k < records@.len() implies
                (#[trigger] records@[k]).1 == Ok(items@[prior.len() + k]) by {
                assert(project(records@[k].1) == Ok(items@[prior.len() + k]));
            }
            assert(valid(previous, last, pages@, i + 1));
            assert forall |j: int| 0 <= j < items@.len() implies {
                let row = #[trigger] rows(pages@, i + 1)[j];
                row.0 == previous + j + 1 && row.1 == Ok(items@[j])
            } by {
                if j < prior.len() {
                    assert(prior_rows[j].1 == Ok(prior[j]));
                    assert(prior[j] == items@[j]);
                } else {
                    let k = j - prior.len();
                    assert(records@[k].1 == Ok(items@[j]));
                }
            }
        }
        opened = items;
        i += 1;
    }
    let Ok(None) = packet::next(previous, last, count, opened.len()) else { return None };
    Some(opened)
}

// The maximum of two physical successors is redundant. A reservation
// on or above version(head) already covers the physical head. An
// exhausted physical successor and an unrepresentable next version are
// separate failures, in that order after the head's version is known.
fn resume_cursor(head: u64, through: u64, offset: i64)
    requires offset >= 0,
{
    let mapped = crate::version_line::version(head, offset);
    let Some(current) = mapped else {
        assert(head + offset > u64::MAX);
        return;
    };
    let decided = through.max(current);
    let covered = crate::version_line::position(decided, offset);
    assert(covered is Some);
    let last = covered.unwrap();
    assert(last >= head);
    let head_next = crate::replay_order::following(head);
    let covered_next = crate::replay_order::following(last);
    let cursor = crate::cursor::after(head, current, through);
    assert((cursor is Some) == (head_next is Some && covered_next is Some));
    let Some((selected, next)) = cursor else {
        assert(offset == 0 && decided == u64::MAX);
        return;
    };
    assert(selected == decided && head < next);
    assert(next == covered_next->Some_0 && next >= head_next->Some_0);
    assert((next as int == head + 1) == (through <= current));
    let version = crate::version_line::version(next, offset);
    assert((version is Some) == (head + offset < u64::MAX && through < u64::MAX));
    let Some(v) = version else {
        assert(offset > 0 && decided == u64::MAX);
        return;
    };
    assert(v as int == decided + 1);
    let inverse = crate::version_line::position(v, offset);
    assert(inverse == Some(next));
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

// Starting at the physical successor of the checkpoint, read and link
// each indexed digest through the target. No algebraic property of the
// chain link is needed, only its specified result on each pair of inputs.
fn link_resident_suffix<C: Copy, F: Fn(C, [u8; 32]) -> C>(
    index: &Index, through: u64, target: u64, seed: C, link: F, Ghost(step): Ghost<Step<C>>,
)
    requires
        index.valid(),
        forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next)
            ==> next == step(c, d@),
{
    if let Some(first) = following(through) {
        let resident = index.read(first, target);
        assert(resident.is_some() == (through < target && (target - through) * 32 <= isize::MAX
            && forall |p: u64| through < p <= target ==> #[trigger] index.get(p).is_some()));
        if let Some(bytes) = resident {
            assert(crate::chain::links_as(link, step));
            let chain = crate::chain::fold(seed, bytes.as_slice(), link);
            let ghost n = (target - through) as nat;
            let ghost expected = Seq::new(n, |i: int| index.get((through + i + 1) as u64).unwrap());
            assert forall |i: int| 0 <= i < n implies
                #[trigger] frames(bytes@, n)[i] == expected[i] by {
                let p = (through + i + 1) as u64;
                assert(index.get(p) == Some(bytes@.subrange(i * 32, (i + 1) * 32)));
            }
            assert(frames(bytes@, n) =~= expected);
            assert(chain == Some(expected.fold_left(seed, step)));
        }
    } else {
        assert(target <= through);
    }
}

/// The chain at `base` linked over the next `count` frames.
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

/// With an empty resident index, materializing a clipped packet from
/// arbitrary physical pages succeeds exactly for a complete readable
/// trace and a representable nonempty clip. Each 32-byte slot comes from
/// the record bearing its ordinal, even when the clip cuts across pages.
fn packet_resident(
    previous: u64, last: u64, count: usize, pages: Vec<Response>, first: u64, through: u64,
) -> (out: Option<Vec<u8>>)
    requires forall |n: int| 0 <= n < pages@.len() ==> dense((#[trigger] pages@[n]).1@),
    ensures
        (out is Some) == (exact(previous, last, count, pages@) &&
            previous < first <= end_of_read(last, through) &&
            (end_of_read(last, through) - first + 1) * 32 <= isize::MAX),
        out matches Some(bytes) ==> bytes@.len() == (end_of_read(last, through) - first + 1) * 32 &&
            forall |i: int| 0 <= i <= end_of_read(last, through) - first ==> {
                let row = rows(pages@, pages@.len() as int)[first - previous - 1 + i];
                row.0 == first + i && row.1 is Ok &&
                    #[trigger] bytes@.subrange(i * 32, (i + 1) * 32) == (row.1->Ok_0)@
            },
{
    let Some(items) = packet_trace(previous, last, count, pages) else { return None };
    let index = empty();
    let resident = takeover_packet(index, items.as_slice(), previous, last, first, through);
    if let Some(bytes) = &resident {
        assert forall |i: int| 0 <= i <= end_of_read(last, through) - first implies {
            let row = rows(pages@, pages@.len() as int)[first - previous - 1 + i];
            row.0 == first + i && row.1 is Ok &&
                #[trigger] bytes@.subrange(i * 32, (i + 1) * 32) == (row.1->Ok_0)@
        } by {
            let j = first - previous - 1 + i;
            let row = rows(pages@, pages@.len() as int)[j];
            assert(row.1 == Ok(items@[j]));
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

// Each 32-byte slot of the exact post-checkpoint tail is the digest
// compared on a takeover reread. No in-range position admits a new run.
fn indexed_tail(
    bytes: &[u8], base: u64, through: u64, target: u64, at: u64, digest: &[u8; 32],
) {
    if let Some(first) = following(through) {
        if let Some(tail) = window(bytes, base, first, target) {
            assert(through < target && tail@.len() == (target - through) * 32);
            if first <= at && at <= target {
                let decision = admit(bytes, base, at, digest);
                let ghost slot = at - first;
                assert(tail@.subrange(slot * 32, (slot + 1) * 32)
                    =~= bytes@.subrange((at - base) * 32, (at - base + 1) * 32));
                assert((decision == Admission::Duplicate)
                    == (tail@.subrange(slot * 32, (slot + 1) * 32) == digest@));
                assert(decision == Admission::Duplicate || decision == Admission::Conflict);
            }
        }
    } else {
        assert(target <= through);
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

// Hold the database fixed. Even byte-identical images at different cuts
// must not substitute for each other. Use the actual physical name, wire
// bound, digest comparisons, publication check and replay successor.
fn physical_checkpoint_readback(
    written: u64, through: u64, publication: u64, offset: i64,
    predecessor: u64, target: u64, applied: u64, frontier: u64, recorded: i64, published: i64,
    object: &[u8; 32], observed: &[u8; 32], fold: &[u8; 32], expected: &[u8; 32], expected_fold: &[u8; 32],
) {
    let seq = sequence(written);
    let fits = representable(written);
    let own = names_publication(seq, written, object, object);
    assert(own == fits);
    if fits {
        let address = names_publication(seq, through, object, expected);
        let image = same_image(observed, fold, expected, expected_fold);
        let metadata = covered_head(applied, frontier, recorded, published);
        assert((address && image && metadata) == (
            written == through && object@ == expected@ && observed@ == expected@ && fold@ == expected_fold@
                && applied <= frontier && recorded == published
        ));
        let placed = earlier_cut(publication, through, frontier, offset);
        let admitted = crate::replay_order::admits_checkpoint(predecessor, through);
        if address && image && metadata && placed == Some(true) && admitted && through <= target {
            let inverse = position(frontier, offset);
            assert(inverse == Some(written));
            assert(predecessor <= written <= target && written < publication);
            if through < target {
                let next = following(written);
                assert(next matches Some(n) && n as int == through + 1 && n <= target);
            }
        }
    }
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

fn admitted_step_is_one_successor(head: u64, position: u64, epoch: u64, entry_epoch: u64) {
    if let Some(next) = following(head) {
        if admits_entry(next, position, epoch, entry_epoch) {
            assert(position as int == head as int + 1);
            assert(epoch <= entry_epoch);
        }
    }
}

spec fn projected(row: (u64, u64, u64)) -> Result<Option<Announcement<u64>>, u8> {
    Ok(Some(Announcement { through: row.0, at: row.1, root: row.2 }))
}

// The intermediate gap hides the earlier basis. A later historical image
// shares the basis announcement's position, then a post-target image arrives.
fn independent_admission_basis(basis: u64, selected: u64, stale: u64, future: u64) {
    let mut rows = Vec::new();
    rows.push((24u64, 25u64, basis));
    rows.push((23, 26, stale));
    rows.push((23, 27, stale));
    rows.push((25, 28, selected));
    rows.push((28, 29, future));
    let ghost original = rows@;
    let decode = |row: &(u64, u64, u64)| -> (out: Result<Option<Announcement<u64>>, u8>)
        ensures out == projected(*row),
    {
        Ok(Some(Announcement { through: row.0, at: row.1, root: row.2 }))
    };
    let ghost project = |row: (u64, u64, u64)| projected(row);
    assert(crate::checkpoint::decodes_as(decode, project));
    let found = crate::checkpoint::prepare(&mut rows, 24, 27, None, decode);
    proof {
        reveal_with_fuel(last, 6);
        assert forall |i: int| 0 <= i < original.len() implies
            (#[trigger] projected(original[i])) is Ok by {}
    }
    assert(found == Ok((Scan::Later(
        Image { anchor: 25, before_publish: true, root: selected }, Some(basis),
    ), Extent::Complete(3))));
    assert(rows@ =~= seq![(24u64, 25u64, basis), (23, 26, stale), (23, 27, stale)]);
}


/// The newest eligible publication never lies above the target.
proof fn newest_below_target<F, T, E>(frames: Seq<F>, project: Projection<F, T, E>, n: int, target: u64)
    ensures last(frames, project, n, target, None) matches Some(b) ==> b.through <= target,
    decreases n,
{
    reveal_with_fuel(last, 2);
    if n > 0 {
        newest_below_target(frames, project, n - 1, target);
    }
}

/// What `CheckpointReadback.announcements` reads of a frame: its position, and the root its payload decodes to.
#[verifier::reject_recursive_types(F)]
#[verifier::reject_recursive_types(T)]
pub struct Decoder<F, T> {
    pub at: spec_fn(F) -> u64,
    pub root: spec_fn(F) -> Option<T>,
    pub through: spec_fn(T) -> u64,
}

/// `CheckpointReadback.announcements`, in log order.
spec fn announcements<F, T>(frames: Seq<F>, decoder: Decoder<F, T>) -> Seq<Announcement<T>>
    decreases frames.len(),
{
    if frames.len() == 0 {
        Seq::empty()
    } else {
        let earlier = announcements(frames.drop_last(), decoder);
        match (decoder.root)(frames.last()) {
            None => earlier,
            Some(root) => earlier.push(Announcement {
                through: (decoder.through)(root), at: (decoder.at)(frames.last()), root,
            }),
        }
    }
}

/// `ReplyPremises.newest` of the Bijection flagship: the last announcement whose cut is at or below the target.
spec fn newest<T>(announced: Seq<Announcement<T>>, target: u64) -> Option<Announcement<T>>
    decreases announced.len(),
{
    if announced.len() == 0 {
        None
    } else if announced.last().through <= target {
        Some(announced.last())
    } else {
        newest(announced.drop_last(), target)
    }
}

/// A frame the scan accepts projects to what the decoder reads of it.
spec fn projects<F, T, E>(project: Projection<F, T, E>, decoder: Decoder<F, T>, frame: F) -> bool {
    project(frame) matches Ok(found) ==> found == match (decoder.root)(frame) {
        None => None,
        Some(root) => Some(Announcement { through: (decoder.through)(root), at: (decoder.at)(frame), root }),
    }
}

/// The scan's own search over frames is `newest` over their announcements.
proof fn scans_announcements<F, T, E>(
    frames: Seq<F>, project: Projection<F, T, E>, decoder: Decoder<F, T>, n: int, target: u64,
)
    requires
        0 <= n <= frames.len(),
        crate::checkpoint::read_prefix(frames, project, n),
        forall |i: int| 0 <= i < n ==> projects(project, decoder, #[trigger] frames[i]),
    ensures last(frames, project, n, target, None) == newest(announcements(frames.take(n), decoder), target),
    decreases n,
{
    reveal_with_fuel(last, 2);
    reveal_with_fuel(announcements, 2);
    reveal_with_fuel(newest, 2);
    if n > 0 {
        scans_announcements(frames, project, decoder, n - 1, target);
        let read = frames.take(n);
        assert(read.drop_last() =~= frames.take(n - 1));
        assert(read.last() == frames[n - 1]);
        assert(project(frames[n - 1]) is Ok);
        assert(projects(project, decoder, frames[n - 1]));
        if let Some(root) = (decoder.root)(frames[n - 1]) {
            let earlier = announcements(frames.take(n - 1), decoder);
            let found = Announcement { through: (decoder.through)(root), at: (decoder.at)(frames[n - 1]), root };
            assert(earlier.push(found).drop_last() =~= earlier);
        }
    }
}

/// A publication's record: it names its own cut.
#[derive(Clone, Copy)]
struct Published {
    through: u64,
    root: u64,
}

/// A retained frame: its position, the publication it decodes to, and whether that one is exact at this frame.
#[derive(Clone, Copy)]
struct Kept {
    at: u64,
    published: Option<Published>,
    exact: bool,
}

spec fn projected_kept(frame: Kept) -> Result<Option<Announcement<Published>>, u8> {
    match frame.published {
        None => Ok(None),
        Some(root) => if frame.exact { Ok(Some(Announcement { through: root.through, at: frame.at, root })) } else { Err(1u8) },
    }
}

/// `Committed::open` scans with `checkpoint::announced`, whose result is `decodeRoot` at the frame's own position. So the
/// image an opening installs is the newest publication that the retained rows announce, as `Reinstalled.found` asks.
fn opens_the_newest_announcement(frames: &mut Vec<Kept>, predecessor: u64, target: u64, extension: Option<u64>) {
    let decode = |frame: &Kept| -> (found: Result<Option<Announcement<Published>>, u8>)
        ensures found == projected_kept(*frame),
    {
        let exact = frame.exact;
        crate::checkpoint::announced(
            frame.at, frame.published,
            |root: &Published| -> (through: u64) ensures through == root.through { root.through },
            |root: &Published| -> (is: Result<bool, u8>) ensures is == Ok::<bool, u8>(exact) { Ok(exact) },
            || -> (error: u8) ensures error == 1u8 { 1 },
        )
    };
    let ghost project: Projection<Kept, Published, u8> = |frame: Kept| projected_kept(frame);
    let ghost original = old(frames)@;
    assert(crate::checkpoint::decodes_as(decode, project));
    let prepared = crate::checkpoint::prepare(frames, predecessor, target, extension, decode);
    if let Ok((scan, extent)) = prepared {
        let opened = crate::checkpoint::opening(scan, extent);
        proof {
            let decoder = Decoder::<Kept, Published> {
                at: |frame: Kept| frame.at, root: |frame: Kept| frame.published, through: |root: Published| root.through,
            };
            assert forall |i: int| 0 <= i < original.len() implies projects(project, decoder, #[trigger] original[i]) by {}
            scans_announcements(original, project, decoder, original.len() as int, target);
            assert(original.take(original.len() as int) =~= original);
            let chosen = newest(announcements(original, decoder), target);
            assert(opened matches Ok(o) ==> (o.image is None <==> chosen is None));
            assert(opened matches Ok(o) ==> (o.image matches Some(image) ==>
                (chosen matches Some(b) && image.root == b.root && predecessor <= b.through)));
        }
    }
}

// Recovery from a newly installed checkpoint after obsolete history was reclaimed, as `Committed::open` runs it:
// prepare the retained frames above the predecessor of the retained floor, then open. The newest publication at or
// below the target is the only image ever opened. If reclamation removed part of its suffix (its cut lies below the
// predecessor), the open refuses for want of a basis and never falls back to an older image. Otherwise the image is
// that publication, its cut lies between the predecessor and the target, and a complete replay keeps exactly the
// retained frames through the target, which contain the image's whole suffix; an interrupted replay keeps every
// frame and stops at an owed unsupported frame. These are the image answer and the clipped rows that
// `CheckpointReadback.selected_replay` takes as premises.
fn installed_opening<F, T, E, D>(
    frames: &mut Vec<F>, predecessor: u64, target: u64, extension: Option<u64>, decode: D,
    Ghost(project): Ghost<Projection<F, T, E>>,
) where D: Fn(&F) -> Result<Option<Announcement<T>>, E>
    requires
        forall |frame: &F| #[trigger] decode.requires((frame,)),
        forall |frame: &F, found: Result<Option<Announcement<T>>, E>|
            #[trigger] decode.ensures((frame,), found) ==> found == project(*frame),
{
    let ghost original = old(frames)@;
    let ghost newest = last(original, project, original.len() as int, target, None);
    assert(crate::checkpoint::decodes_as(decode, project));
    let prepared = crate::checkpoint::prepare(frames, predecessor, target, extension, decode);
    if let Ok((scan, extent)) = prepared {
        let ghost scanned = scan;
        let ghost extended = extent;
        let opened = crate::checkpoint::opening(scan, extent);
        assert((newest matches Some(b) && b.through < predecessor) ==> opened == Err::<Opened<T>, Refused>(Refused::NoBasis));
        assert(newest is None ==> scanned == Scan::<T>::Empty);
        proof {
            newest_below_target(original, project, original.len() as int, target);
            if let Some(b) = newest {
                let image = Image { anchor: if b.at > target { b.through } else { b.at }, before_publish: b.at > target, root: b.root };
                if b.through == predecessor {
                    assert(scanned == Scan::Exact(image));
                } else if b.through > predecessor {
                    assert(scanned matches Scan::Later(i, _) && i == image);
                }
            }
        }
        if let Ok(o) = opened {
            assert(newest is None <==> o.image is None);
            assert(o.image matches Some(image) ==> (newest matches Some(b)
                && predecessor <= b.through && b.through <= target
                && image.root == b.root
                && image.anchor == (if b.at > target { b.through } else { b.at })
                && image.before_publish == (b.at > target)));
            assert(!o.interrupted ==> (extended matches Extent::Complete(n)
                && predecessor + n == target && frames@ == original.take(n as int)
                && (newest matches Some(b) ==> b.through - predecessor <= n)));
            assert(o.interrupted ==> frames@ == original);
            assert(o.interrupted ==> (extension matches Some(at)
                && at <= target && at == predecessor + original.len() + 1));
        }
    }
}

}
