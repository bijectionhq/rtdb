#![feature(proc_macro_hygiene)]

// Use the very record limit and span checker required by the keeper.
extern crate self as logkeeper_law;
extern crate self as logkeeper_contract;
mod acceptance;
mod append_claim;
mod positions;
pub use acceptance::digest_eq;
pub use append_claim::{AppendExpectation, Digest32, MAX_APPEND_RECORDS};
pub use positions::{Lsn, SegmentId};

#[path = "../../../../rust/crates/log/src/segment_log/groups.rs"]
mod groups;
#[path = "../../../../rust/crates/log/src/segment_log/prepared.rs"]
mod prepared;

use append_claim::AppendCommitment;
use core::ops::Range;
use groups::{Width, admitted, greedy, joined, partition, positioned, weight};
use vstd::prelude::*;

verus! {

proof fn subrange<T>(rows: Seq<(Lsn, T)>, width: Width<T>, a: int, b: int, c: int, d: int)
    requires 0 <= a <= b <= c <= d <= rows.len(),
    ensures weight(rows, width, b, c) <= weight(rows, width, a, d),
    decreases d - b,
{
    if d > c {
        subrange(rows, width, a, b, c, d - 1);
    } else if c > b {
        subrange(rows, width, a, b, c - 1, d - 1);
    }
}

// After k groups the implementation covers at least as many records
// as any contiguous schedule obeying both limits.
proof fn dominates<T>(
    rows: Seq<(Lsn, T)>, width: Width<T>, ours: Seq<Range<usize>>, other: Seq<Range<usize>>, i: int,
)
    requires
        greedy(rows, width, ours, rows.len() as int),
        partition(rows, width, other, rows.len() as int),
        0 <= i < ours.len(), i < other.len(),
    ensures other[i].end <= ours[i].end,
    decreases i,
{
    if i > 0 { dominates(rows, width, ours, other, i - 1); }
    let g = ours[i];
    let h = other[i];
    assert(joined(rows, width, ours, i));
    assert(joined(rows, width, other, i));
    assert(h.start <= g.start);
    if g.end < h.end {
        subrange(rows, width, h.start as int, g.start as int, g.end + 1, h.end as int);
        assert(weight(rows, width, g.start as int, g.end + 1)
            == weight(rows, width, g.start as int, g.end as int) + width(rows[g.end as int].1));
        assert(!groups::forced(rows, width, g));
    }
}

proof fn minimum<T>(
    rows: Seq<(Lsn, T)>, width: Width<T>, ours: Seq<Range<usize>>, other: Seq<Range<usize>>,
)
    requires
        greedy(rows, width, ours, rows.len() as int),
        partition(rows, width, other, rows.len() as int),
    ensures ours.len() <= other.len(),
{
    if ours.len() > other.len() {
        let i = other.len() as int;
        assert(joined(rows, width, ours, i));
        if i > 0 {
            dominates(rows, width, ours, other, i - 1);
            assert(other.last() == other[i - 1]);
        }
        assert(ours[i].start >= rows.len());
        assert(ours[i].end > rows.len());
    }
}

proof fn canonical<T>(
    rows: Seq<(Lsn, T)>, width: Width<T>, ours: Seq<Range<usize>>, other: Seq<Range<usize>>,
)
    requires
        greedy(rows, width, ours, rows.len() as int),
        greedy(rows, width, other, rows.len() as int),
    ensures ours == other,
{
    minimum(rows, width, ours, other);
    minimum(rows, width, other, ours);
    assert(ours =~= other) by {
        assert forall |i: int| 0 <= i < ours.len() implies #[trigger] ours[i] == other[i] by {
            dominates(rows, width, ours, other, i);
            dominates(rows, width, other, ours, i);
            assert(joined(rows, width, ours, i));
            assert(joined(rows, width, other, i));
            if i > 0 {
                dominates(rows, width, ours, other, i - 1);
                dominates(rows, width, other, ours, i - 1);
            }
        }
    }
}

// Supply any commitment root and ceiling. Span compatibility with
// Logkeeper must follow just from RTDB's partition, including the last
// group. The root's derivation is a separate content obligation.
fn request<T, F: Fn(&T) -> usize>(
    records: &[(Lsn, T)], size: F, ordinal: usize, segment: SegmentId, root: Digest32,
    ceiling: Option<i64>, width: Ghost<Width<T>>, inspected: &mut Ghost<nat>,
) -> (out: Result<(Vec<Range<usize>>, Option<AppendExpectation>), bool>)
    requires groups::readable(size, width@),
    ensures
        (out is Ok) == (records@.len() > 0 && admitted(records@, width@, records@.len() as int)),
        out matches Ok((ranges, claim)) ==> {
            &&& greedy(records@, width@, ranges@, records@.len() as int)
            &&& (claim is Some) == (ordinal < ranges@.len())
            &&& claim matches Some(value) ==> {
                let g = ranges@[ordinal as int];
                let expected = value.request();
                &&& expected.valid()
                &&& expected.segment == segment && expected.max_wall_us == ceiling
                &&& expected.at == records@[g.start as int].0
                &&& expected.last == records@[g.end - 1].0
                &&& expected.commitment == AppendCommitment::PlainRoot { plain_root: root }
            }
        },
{
    let ranges = groups::split(records, size, false, true, width, inspected)?;
    if ordinal >= ranges.len() { return Ok((ranges, None)); }
    let g = &ranges[ordinal];
    proof { assert(joined(records@, width@, ranges@, ordinal as int)); }
    let selected = records.split_at(g.end).0.split_at(g.start).1;
    proof {
        assert(positioned(records@, g.start as int));
        assert(positioned(records@, g.end - 1));
        assert(selected@[0] == records@[g.start as int]);
        assert(selected@.len() == g.end - g.start);
    }
    let claim = AppendExpectation::for_counted_root(segment, selected[0].0, selected.len(), root, ceiling);
    Ok((ranges, claim))
}

// The sender and the receiver run independently. A receiver must accept
// exactly the replies for the original ranges without being handed those
// ranges, even when another minimum-count partition would be possible.
fn submission<T, P, F: Fn(&T) -> usize + Copy, A: Fn(&[P]) -> bool,
    R: Fn(&P) -> (SegmentId, AppendExpectation, Digest32),
    C: Fn(SegmentId, &[(Lsn, T)], Option<i64>) -> Option<AppendExpectation>,
    S: Fn(&Digest32, &T) -> Digest32>(
    records: &[(Lsn, T)], packets: &[P], seed: Digest32, ceiling: Option<i64>,
    size: F, ordered: A, read: R, caller: C, step: S,
    width: Ghost<Width<T>>, model: Ghost<prepared::Evidence<T, P>>,
) -> (out: (Result<Vec<Range<usize>>, bool>, bool))
    requires
        groups::readable(size, width@),
        prepared::bound(step, model@.step), prepared::projections(model@, read, caller),
        ordered.requires((packets,)),
        forall |b: bool| #[trigger] ordered.ensures((packets,), b) ==> b == (model@.ordered)(packets@),
    ensures
        (out.0 is Ok) == (records@.len() > 0 && admitted(records@, width@, records@.len() as int)),
        out.0 is Err ==> !out.1,
        out.0 matches Ok(sent) ==> {
            &&& greedy(records@, width@, sent@, records@.len() as int)
            &&& forall |other: Seq<Range<usize>>| #[trigger]
                partition(records@, width@, other, records@.len() as int) ==> sent@.len() <= other.len()
            &&& out.1 == (sent@.len() == packets@.len() && (model@.ordered)(packets@)
                && prepared::prefix(model@, records@, sent@, packets@, seed, ceiling, sent@.len() as int))
        },
{
    let mut inspected = Ghost(0nat);
    let sent = groups::split(records, size, false, true, width, &mut inspected);
    let mut reconstructed = Ghost(Seq::empty());
    let mut matched = Ghost(0nat);
    let accepts = prepared::bind(records, packets, seed, ceiling, size, ordered, read, caller, step,
        width, model, &mut reconstructed, &mut matched);
    proof {
        if sent is Ok {
            let original = sent.unwrap()@;
            canonical(records@, width@, original, reconstructed@);
            assert forall |other: Seq<Range<usize>>| #[trigger]
                partition(records@, width@, other, records@.len() as int) implies original.len() <= other.len()
                by { minimum(records@, width@, original, other); }
        }
    }
    (sent, accepts)
}
}

fn main() {}
