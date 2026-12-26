#![feature(proc_macro_hygiene)]

// Use the very record limit and span checker required by the keeper.
extern crate self as logkeeper_law;
extern crate self as logkeeper_contract;
mod acceptance;
mod append_claim;
mod batch_seal;
mod batch_wire;
mod big_endian;
mod equality;
mod head;
mod plain_path;
mod plain_records;
mod plain_tree;
mod positions;
mod positioned;
mod record;
mod segment;
mod settlement;
pub use acceptance::{digest_eq, masking_bound};
pub use append_claim::{AppendCommitment, AppendExpectation, Digest32, EMPTY_PLAIN_ROOT, MAX_APPEND_RECORDS};
pub use positions::{Lsn, SegmentId};
pub use segment::{
    ResealAdmission, SealSpan, reseal_admission, seal_holds, seal_link,
    seal_member_index, seal_span_valid, seals_equivocate,
};

#[path = "../../../../rust/crates/log/src/segment_log/groups.rs"]
mod groups;
#[path = "../../../../rust/crates/log/src/segment_log/sealed_step.rs"]
mod sealed_step;
#[path = "../../../../rust/crates/log/src/segment_log/prepared.rs"]
mod prepared;

use core::ops::Range;
use groups::{Width, greedy, joined, partition, weight};
use vstd::prelude::*;

verus! {

/// One positioned record always gives back its own position and contents at the claim boundary.
fn singleton_claim<T, F: Fn(&T) -> T>(at: Lsn, record: T, copy: F)
    requires groups::copies(copy),
{
    let ghost expected = record;
    let rows = sealed_step::one(at, record);
    assert forall |i: int| 0 <= i < rows@.len() implies
        (#[trigger] rows@[i]).0.0 == rows@[0].0.0 + i by {
        assert(i == 0);
    }
    let claim = groups::claim_rows(rows.as_slice(), copy);
    assert(claim is Some);
    if let Some((first, records)) = claim {
        assert(first == at && records@.len() == 1);
        assert(records@[0] == expected);
    }
}

/// Extending a contiguous prefix preserves every descriptor and accepts exactly its next position.
/// The comparison is over integers, so crossing u64::MAX admits no wrapped successor.
fn extended_claim<T, F: Fn(&T) -> T>(mut rows: Vec<(Lsn, T)>, at: Lsn, record: T, copy: F)
    requires
        groups::copies(copy),
        rows@.len() > 0,
        forall |i: int| 0 <= i < rows@.len() ==> (#[trigger] rows@[i]).0.0 == rows@[0].0.0 + i,
{
    let ghost before = rows@;
    let ghost expected = record;
    sealed_step::push(&mut rows, at, record);
    assert(rows@[0] == before[0]);
    assert(rows@[before.len() as int] == (at, expected));
    proof {
        if at.0 == before[0].0.0 + before.len() {
            assert forall |i: int| 0 <= i < rows@.len() implies
                (#[trigger] rows@[i]).0.0 == rows@[0].0.0 + i by {
                if i < before.len() { assert(rows@[i] == before[i]); }
            }
        }
    }
    let claim = groups::claim_rows(rows.as_slice(), copy);
    if let Some((first, records)) = claim {
        assert(rows@[before.len() as int].0.0 == rows@[0].0.0 + before.len());
        assert(first == before[0].0 && records@.len() == before.len() + 1);
        assert(records@[before.len() as int] == expected);
        assert forall |i: int| 0 <= i < before.len() implies #[trigger] records@[i] == before[i].1 by {
            assert(rows@[i] == before[i]);
        }
    }
    assert((claim is Some) == (at.0 == before[0].0.0 + before.len()));
}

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

}

fn main() {}
