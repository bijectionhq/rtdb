//! RTDB hands the writer unpositioned record descriptors and retains the
//! original positioned slice. Compare both Logkeeper constructors with
//! the same ordered tree, without assuming that either constructor succeeds.
use crate::groups::{self, Width, admitted, greedy, joined, partition, positioned};
use crate::plain_path::repeatable;
use crate::plain_records::{commits, contiguous, positioned_commits};
use crate::plain_tree::{rooted, same_output};
use crate::record::Record;
use crate::{canonical, minimum, prepared};
use crate::{AppendCommitment, AppendExpectation, Digest32, Lsn, MAX_APPEND_RECORDS, SegmentId};
use core::ops::Range;
use vstd::prelude::*;

verus! {

spec fn usable<L, N>(leaf: L, node: N) -> bool
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
{
    &&& repeatable(leaf, node)
    &&& forall |p: Lsn, c: &Digest32| #[trigger] leaf.requires((p, c))
    &&& forall |l: &Digest32, r: &Digest32| #[trigger] node.requires((l, r))
}

spec fn valid<B>(group: Seq<(Lsn, Record<B>)>) -> bool {
    &&& 0 < group.len() <= MAX_APPEND_RECORDS
    &&& 0 < group[0].0.0 && group[0].0.0 + group.len() <= u64::MAX
    &&& contiguous(group, group[0].0)
}

spec fn explains<B, L, N>(
    segment: SegmentId, group: Seq<(Lsn, Record<B>)>, ceiling: Option<i64>, value: AppendExpectation,
    leaf: L, node: N,
) -> bool
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
{
    let c = value.request();
    &&& c.valid()
    &&& c.segment == segment && c.max_wall_us == ceiling
    &&& c.at == group[0].0 && c.last == group.last().0
    &&& c.commitment is PlainRoot
    &&& exists |xs: Seq<Digest32>| #[trigger]
        rooted(c.at, positioned_commits(group), xs, c.commitment.root(), leaf, node)
}

spec fn claim<B, L, N>(
    segment: SegmentId, group: Seq<(Lsn, Record<B>)>, ceiling: Option<i64>, leaf: L, node: N,
) -> Option<AppendExpectation>
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
{
    if valid(group) && exists |v: AppendExpectation| #[trigger] explains(segment, group, ceiling, v, leaf, node) {
        Some(choose |v: AppendExpectation| #[trigger] explains(segment, group, ceiling, v, leaf, node))
    } else { None }
}

proof fn determined<B, L, N>(
    segment: SegmentId, group: Seq<(Lsn, Record<B>)>, ceiling: Option<i64>, leaf: L, node: N,
    value: AppendExpectation,
)
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
    requires
        valid(group), repeatable(leaf, node), explains(segment, group, ceiling, value, leaf, node),
    ensures claim(segment, group, ceiling, leaf, node) == Some(value),
{
    let other = choose |v: AppendExpectation| #[trigger] explains(segment, group, ceiling, v, leaf, node);
    let a = value.request();
    let b = other.request();
    let cs = positioned_commits(group);
    let x = choose |xs: Seq<Digest32>| rooted(a.at, cs, xs, a.commitment.root(), leaf, node);
    let y = choose |ys: Seq<Digest32>| rooted(b.at, cs, ys, b.commitment.root(), leaf, node);
    same_output(a.at, cs, x, y, a.commitment.root(), b.commitment.root(), leaf, node);
    assert(a == b);
    value.fields();
    other.fields();
    assert(value == other);
}

fn sent<B, C, L, N>(
    segment: SegmentId, group: &[(Lsn, Record<B>)], ceiling: Option<i64>, copy: C, leaf: &L, node: &N,
) -> (out: Option<AppendExpectation>)
    where C: Fn(&Record<B>) -> Record<B>,
        L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
    requires groups::copies(copy), usable(*leaf, *node),
    ensures
        out == claim(segment, group@, ceiling, *leaf, *node),
        (out is Some) == valid(group@),
{
    let (at, records) = groups::claim_rows(group, copy)?;
    let result = AppendExpectation::records_request(segment, at, records.as_slice(), ceiling, leaf, node);
    proof {
        assert(contiguous(group@, at));
        if result is Some {
            assert(valid(group@));
            let i = group@.len() - 1;
            assert(group@.last() == group@[i]);
            assert(group@[i].0.0 == at.0 + i);
            assert(commits(records@) =~= positioned_commits(group@)) by {
                assert forall |j: int| 0 <= j < records@.len() implies
                    #[trigger] commits(records@)[j] == positioned_commits(group@)[j] by {
                    assert(records@[j] == group@[j].1);
                }
            }
            assert(explains(segment, group@, ceiling, result.unwrap(), *leaf, *node));
            determined(segment, group@, ceiling, *leaf, *node, result.unwrap());
        }
    }
    result
}

fn received<B, L, N>(
    segment: SegmentId, group: &[(Lsn, Record<B>)], ceiling: Option<i64>, leaf: &L, node: &N,
) -> (out: Option<AppendExpectation>)
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
    requires usable(*leaf, *node),
    ensures
        out == claim(segment, group@, ceiling, *leaf, *node),
        (out is Some) == valid(group@),
        out matches Some(value) ==> explains(segment, group@, ceiling, value, *leaf, *node),
{
    let result = AppendExpectation::positioned_request(segment, group, ceiling, leaf, node);
    proof {
        if result is Some {
            assert(explains(segment, group@, ceiling, result.unwrap(), *leaf, *node));
            determined(segment, group@, ceiling, *leaf, *node, result.unwrap());
        }
    }
    result
}

// For every actual packet chosen by the production splitter both
// constructors succeed, including at the largest valid final position.
fn packet<B, C, W, L, N>(
    records: &[(Lsn, Record<B>)], size: W, copy: C, ordinal: usize, segment: SegmentId,
    ceiling: Option<i64>, leaf: L, node: N, width: Ghost<Width<Record<B>>>,
) -> (out: Result<(Vec<Range<usize>>, Option<AppendExpectation>, Option<AppendExpectation>), bool>)
    where C: Fn(&Record<B>) -> Record<B>, W: Fn(&Record<B>) -> usize,
        L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
    requires groups::copies(copy), groups::readable(size, width@), usable(leaf, node),
    ensures
        (out is Ok) == (records@.len() > 0 && admitted(records@, width@, records@.len() as int)),
        out matches Ok((ranges, first, last)) ==> {
            &&& greedy(records@, width@, ranges@, records@.len() as int)
            &&& first == last
            &&& (first is Some) == (ordinal < ranges@.len())
            &&& first matches Some(value) ==> {
                let g = ranges@[ordinal as int];
                let group = records@.subrange(g.start as int, g.end as int);
                explains(segment, group, ceiling, value, leaf, node)
            }
        },
{
    let mut inspected = Ghost(0nat);
    let ranges = groups::split(records, size, false, true, &mut inspected)?;
    if ordinal >= ranges.len() { return Ok((ranges, None, None)); }
    let g = &ranges[ordinal];
    proof { assert(joined(records@, width@, ranges@, ordinal as int)); }
    let selected = records.split_at(g.end).0.split_at(g.start).1;
    proof {
        let a = g.start as int;
        let b = g.end as int;
        assert(selected@ =~= records@.subrange(a, b));
        assert(positioned(records@, a));
        assert(positioned(records@, b - 1));
        assert(selected@[0] == records@[a]);
        assert forall |j: int| 0 <= j < selected@.len() implies
            (#[trigger] selected@[j]).0.0 == selected@[0].0.0 + j by {
            assert(selected@[j] == records@[a + j]);
            assert(positioned(records@, a + j));
        }
        assert(valid(selected@));
    }
    let first = sent(segment, selected, ceiling, copy, &leaf, &node);
    let last = received(segment, selected, ceiling, &leaf, &node);
    Ok((ranges, first, last))
}

spec fn origin<B, P, L, N>(
    order: spec_fn(Seq<P>) -> bool,
    packet: spec_fn(P) -> (SegmentId, AppendExpectation, Digest32),
    step: prepared::Step<Record<B>>, leaf: L, node: N,
) -> prepared::Evidence<Record<B>, P>
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
{
    prepared::Evidence {
        ordered: order, packet, step,
        caller: |s: SegmentId, rows: Seq<(Lsn, Record<B>)>, c: Option<i64>| claim(s, rows, c, leaf, node),
    }
}

// A successful match exposes the exact range of every receipt and its
// plaintext root, even if a different receipt has the same final end.
spec fn covers<B, P, L, N>(
    group: Seq<(Lsn, Record<B>)>, packet: P, ceiling: Option<i64>,
    read: spec_fn(P) -> (SegmentId, AppendExpectation, Digest32), leaf: L, node: N,
) -> bool
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
{
    let (segment, receipt, _) = read(packet);
    let r = receipt.request();
    &&& valid(group) && r.valid()
    &&& r.segment == segment && r.max_wall_us == ceiling
    &&& r.at == group[0].0 && r.last == group.last().0
    &&& exists |xs: Seq<Digest32>| #[trigger]
        rooted(r.at, positioned_commits(group), xs, r.commitment.root(), leaf, node)
}

proof fn endpoints<B, P, L, N>(
    records: Seq<(Lsn, Record<B>)>, groups: Seq<Range<usize>>, packets: Seq<P>,
    seed: Digest32, ceiling: Option<i64>, width: Width<Record<B>>,
    order: spec_fn(Seq<P>) -> bool, packet: spec_fn(P) -> (SegmentId, AppendExpectation, Digest32),
    chain: prepared::Step<Record<B>>, leaf: L, node: N,
)
    where L: Fn(Lsn, &Digest32) -> Digest32, N: Fn(&Digest32, &Digest32) -> Digest32,
    requires
        0 < groups.len() == packets.len(), partition(records, width, groups, records.len() as int),
        prepared::prefix(origin(order, packet, chain, leaf, node), records, groups, packets,
            seed, ceiling, groups.len() as int),
    ensures
        packet(packets.last()).1.request().last == records.last().0,
        forall |i: int| 0 <= i < packets.len() ==> #[trigger]
            covers(records.subrange(groups[i].start as int, groups[i].end as int),
                packets[i], ceiling, packet, leaf, node),
{
    let m = origin(order, packet, chain, leaf, node);
    assert forall |i: int| 0 <= i < packets.len() implies #[trigger]
        covers(records.subrange(groups[i].start as int, groups[i].end as int),
            packets[i], ceiling, packet, leaf, node) by {
        assert(prepared::binds(m, records, groups[i], packets[i], seed, ceiling));
        let group = records.subrange(groups[i].start as int, groups[i].end as int);
        let (segment, receipt, _) = packet(packets[i]);
        let value = claim(segment, group, ceiling, leaf, node).unwrap();
        assert(explains(segment, group, ceiling, value, leaf, node));
        assert(receipt.request().commitment.root() == value.request().commitment.root());
    }
    let i = packets.len() - 1;
    let last = records.subrange(groups[i].start as int, groups[i].end as int);
    assert(joined(records, width, groups, i));
    assert(groups[i] == groups.last());
    assert(covers(last, packets[i], ceiling, packet, leaf, node));
    assert(packets[i] == packets.last());
    assert(last.last() == records.last());
}

// The receiver starts without the sender's ranges or expected claims.
// The one partition selected by split fixes both, even if a different
// partition would use just as few packets.
fn submission<B, P, F, A, R, S, L, N>(
    records: &[(Lsn, Record<B>)], packets: &[P], seed: Digest32, ceiling: Option<i64>,
    size: F, ordered: A, read: R, step: S, leaf: L, node: N,
    width: Ghost<Width<Record<B>>>, order: Ghost<spec_fn(Seq<P>) -> bool>,
    packet: Ghost<spec_fn(P) -> (SegmentId, AppendExpectation, Digest32)>,
    chain: Ghost<prepared::Step<Record<B>>>,
) -> (out: (Result<Vec<Range<usize>>, bool>, Option<Lsn>))
    where F: Fn(&Record<B>) -> usize + Copy, A: Fn(&[P]) -> bool,
        R: Fn(&P) -> (SegmentId, AppendExpectation, Digest32),
        S: Fn(&Digest32, &Record<B>) -> Digest32,
        L: Fn(Lsn, &Digest32) -> Digest32 + Copy, N: Fn(&Digest32, &Digest32) -> Digest32 + Copy,
    requires
        groups::readable(size, width@), usable(leaf, node), prepared::bound(step, chain@),
        ordered.requires((packets,)),
        forall |b: bool| #[trigger] ordered.ensures((packets,), b) ==> b == (order@)(packets@),
        forall |p: &P| #[trigger] read.requires((p,)),
        forall |p: &P, r: (SegmentId, AppendExpectation, Digest32)|
            #[trigger] read.ensures((p,), r) ==> r == (packet@)(*p),
    ensures
        (out.0 is Ok) == (records@.len() > 0 && admitted(records@, width@, records@.len() as int)),
        out.0 is Err ==> out.1 is None,
        out.0 matches Ok(sent) ==> {
            let m = origin(order@, packet@, chain@, leaf, node);
            &&& greedy(records@, width@, sent@, records@.len() as int)
            &&& forall |other: Seq<Range<usize>>| #[trigger]
                partition(records@, width@, other, records@.len() as int) ==> sent@.len() <= other.len()
            &&& (out.1 is Some) == (sent@.len() == packets@.len() && (order@)(packets@)
                && prepared::prefix(m, records@, sent@, packets@, seed, ceiling, sent@.len() as int))
            &&& out.1 matches Some(end) ==> {
                &&& end == records@.last().0
                &&& end == (packet@)(packets@.last()).1.request().last
                &&& forall |i: int| 0 <= i < packets@.len() ==> #[trigger]
                    covers(records@.subrange(sent@[i].start as int, sent@[i].end as int),
                        packets@[i], ceiling, packet@, leaf, node)
            }
        },
{
    let mut inspected = Ghost(0nat);
    let sent = groups::split(records, size, false, true, &mut inspected);
    let mut reconstructed = Ghost(Seq::empty());
    let mut matched = Ghost(0nat);
    let caller = |segment: SegmentId, group: &[(Lsn, Record<B>)], limit: Option<i64>|
        -> (r: Option<AppendExpectation>)
        ensures r == claim(segment, group@, limit, leaf, node),
    {
        received(segment, group, limit, &leaf, &node)
    };
    let model = Ghost(origin(order@, packet@, chain@, leaf, node));
    proof {
        assert(prepared::projections(model@, read, caller));
        assert(prepared::binds_model(packets, size, ordered, read, caller, step, width@, model@));
    }
    let accepts = prepared::bind(records, packets, seed, ceiling, size, ordered, read, caller, step,
        &mut reconstructed, &mut matched);
    proof {
        if sent is Ok {
            let original = sent.unwrap()@;
            canonical(records@, width@, original, reconstructed@);
            if accepts is Some {
                endpoints(records@, original, packets@, seed, ceiling, width@,
                    order@, packet@, chain@, leaf, node);
            }
            assert forall |other: Seq<Range<usize>>| #[trigger]
                partition(records@, width@, other, records@.len() as int) implies original.len() <= other.len()
                by { minimum(records@, width@, original, other); }
        }
    }
    (sent, accepts)
}
}
