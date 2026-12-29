// What the operations of an arm make of one row, instant by instant.
//
// Each write of an arm to a row holds over a valid time: a put over the interval of its row, a delete from the commit on or
// over all time, and a retract over each part that it cuts. The judge overlays them in their order by `kept_parts`. A read of
// the commit takes the newest version of each instant, which is the last of these writes that covers it.
//
// Read in the source: that `Overlay::replace` puts the row of a write behind the parts that `kept_parts` leaves, that a delete
// writes nothing where no live row holds at the commit, that a retract asks only the live slices, and that the value of an add
// is the checked or clamped sum over the row of the overlay (area `sql_resolution_candidate`).
use crate::valid_time::{holds, kept_parts, part_of, ValidTime};
use vstd::prelude::*;

verus! {

/// A write to the row: the row it puts over `valid`, or none for an end.
#[derive(Clone, Copy)]
pub struct Written {
    pub valid: ValidTime,
    pub put: Option<u64>,
}

/// One of the slices holds `row` at `at`.
pub open spec fn shows(slices: Seq<(ValidTime, u64)>, at: i64, row: u64) -> bool {
    exists|k: int| 0 <= k < slices.len() && holds((#[trigger] slices[k]).0, at) && slices[k].1 == row
}

/// Whether the row at `at` is `row` after `writes`: the last one that covers the instant decides, and where none does, what
/// stood before them.
#[verifier::opaque]
pub open spec fn left_by(before: Seq<(ValidTime, u64)>, writes: Seq<Written>, at: i64, row: u64) -> bool
    decreases writes.len(),
{
    if writes.len() == 0 {
        shows(before, at, row)
    } else if holds(writes.last().valid, at) {
        writes.last().put == Some(row)
    } else {
        left_by(before, writes.drop_last(), at, row)
    }
}

/// A put leaves its row over its interval, an end leaves no row there, and every other instant keeps what it had.
fn a_write_changes_only_the_instants_it_covers(slices: &[(ValidTime, u64)], write: Written) -> (out: Vec<(ValidTime, u64)>)
    ensures
        forall|at: i64, row: u64| at < i64::MAX ==> #[trigger] shows(out@, at, row)
            == if holds(write.valid, at) { write.put == Some(row) } else { shows(slices@, at, row) },
{
    let mut held: Vec<ValidTime> = Vec::new();
    let mut next: usize = 0;
    while next < slices.len()
        invariant
            next <= slices@.len(), held@.len() == next,
            forall|k: int| 0 <= k < next ==> #[trigger] held@[k] == slices@[k].0,
        decreases slices@.len() - next,
    {
        held.push(slices[next].0);
        next += 1;
    }
    let parts = kept_parts(held.as_slice(), write.valid);
    let mut out: Vec<(ValidTime, u64)> = Vec::new();
    let mut next: usize = 0;
    while next < parts.len()
        invariant
            next <= parts@.len(), out@.len() == next,
            forall|k: int| 0 <= k < parts@.len() ==> (#[trigger] parts@[k]).0 < slices@.len(),
            forall|k: int| 0 <= k < next ==> #[trigger] out@[k] == (parts@[k].1, slices@[parts@[k].0 as int].1),
        decreases parts@.len() - next,
    {
        let part = parts[next];
        out.push((part.1, slices[part.0].1));
        next += 1;
    }
    let ghost kept = out@;
    proof {
        assert forall|at: i64, row: u64| at < i64::MAX implies #[trigger] shows(kept, at, row)
            == (!holds(write.valid, at) && shows(slices@, at, row)) by {
            if shows(kept, at, row) {
                let k = choose|k: int| 0 <= k < kept.len() && holds((#[trigger] kept[k]).0, at) && kept[k].1 == row;
                let slice = parts@[k].0 as int;
                assert(part_of(parts@, slice, at));
                assert(held@[slice] == slices@[slice].0);
            }
            if !holds(write.valid, at) && shows(slices@, at, row) {
                let slice = choose|k: int| 0 <= k < slices@.len() && holds((#[trigger] slices@[k]).0, at) && slices@[k].1 == row;
                assert(held@[slice] == slices@[slice].0);
                assert(part_of(parts@, slice, at));
                let k = choose|k: int| 0 <= k < parts@.len() && (#[trigger] parts@[k]).0 as int == slice && holds(parts@[k].1, at);
                assert(kept[k] == (parts@[k].1, slices@[slice].1));
            }
        }
    }
    if let Some(put) = write.put {
        out.push((write.valid, put));
        proof {
            let last = kept.len() as int;
            assert(out@[last] == (write.valid, put));
            assert forall|at: i64, row: u64| at < i64::MAX implies #[trigger] shows(out@, at, row)
                == if holds(write.valid, at) { write.put == Some(row) } else { shows(slices@, at, row) } by {
                assert(shows(kept, at, row) == (!holds(write.valid, at) && shows(slices@, at, row)));
                if shows(kept, at, row) {
                    let k = choose|k: int| 0 <= k < kept.len() && holds((#[trigger] kept[k]).0, at) && kept[k].1 == row;
                    assert(out@[k] == kept[k]);
                }
                if shows(out@, at, row) {
                    let k = choose|k: int| 0 <= k < out@.len() && holds((#[trigger] out@[k]).0, at) && out@[k].1 == row;
                    if k < last { assert(out@[k] == kept[k]); }
                }
            }
        }
    }
    out
}

/// After the writes of an arm, in their order, each instant of the row has what the last write that covers it left there. An
/// instant that none covers has the row that stood before.
fn an_instant_has_what_the_last_write_over_it_left(slices: Vec<(ValidTime, u64)>, writes: &[Written]) -> (out: Vec<(ValidTime, u64)>)
    ensures
        forall|at: i64, row: u64| at < i64::MAX ==> #[trigger] shows(out@, at, row) == left_by(slices@, writes@, at, row),
{
    let ghost before = slices@;
    let mut row_slices = slices;
    let mut next: usize = 0;
    proof { assert(writes@.subrange(0, 0) =~= Seq::<Written>::empty()); }
    assert forall|at: i64, row: u64| at < i64::MAX implies
        #[trigger] shows(before, at, row) == left_by(before, writes@.subrange(0, 0), at, row) by {
        reveal(left_by);
    }
    while next < writes.len()
        invariant
            next <= writes@.len(),
            forall|at: i64, row: u64| at < i64::MAX ==>
                #[trigger] shows(row_slices@, at, row) == left_by(before, writes@.subrange(0, next as int), at, row),
        decreases writes@.len() - next,
    {
        let ghost held = row_slices@;
        let write = writes[next];
        row_slices = a_write_changes_only_the_instants_it_covers(row_slices.as_slice(), write);
        proof {
            let done = writes@.subrange(0, next + 1);
            assert(done.last() == write);
            assert(done.drop_last() =~= writes@.subrange(0, next as int));
            assert forall|at: i64, row: u64| at < i64::MAX implies #[trigger] shows(row_slices@, at, row) == left_by(before, done, at, row) by {
                reveal(left_by);
                assert(shows(held, at, row) == left_by(before, writes@.subrange(0, next as int), at, row));
            }
        }
        next += 1;
    }
    proof { assert(writes@.subrange(0, writes@.len() as int) =~= writes@); }
    row_slices
}

/// One of the spans holds at `at`.
pub open spec fn covers(spans: Seq<ValidTime>, at: i64) -> bool {
    exists|k: int| 0 <= k < spans.len() && holds(#[trigger] spans[k], at)
}

/// The ends that a retract writes cover exactly the instants of its interval at which a slice holds. So the slices end within
/// the interval, and the rest of each stays.
fn a_retract_ends_the_slices_within_its_interval(slices: &[ValidTime], asked: ValidTime) -> (out: Vec<ValidTime>)
    ensures
        forall|at: i64| at < i64::MAX ==> #[trigger] covers(out@, at) == (holds(asked, at) && covers(slices@, at)),
{
    let mut ends: Vec<ValidTime> = Vec::new();
    let mut next: usize = 0;
    while next < slices.len()
        invariant
            next <= slices@.len(),
            forall|k: int, at: i64| 0 <= k < next && at < i64::MAX && holds(#[trigger] slices@[k], at) && #[trigger] holds(asked, at) ==> covers(ends@, at),
            forall|k: int, at: i64| 0 <= k < ends@.len() && #[trigger] holds(ends@[k], at) ==> holds(asked, at) && covers(slices@, at),
        decreases slices@.len() - next,
    {
        let slice = slices[next];
        let ghost before = ends@;
        if let Some(both) = slice.intersection(asked) {
            ends.push(both);
            proof {
                let last = before.len() as int;
                assert(ends@[last] == both);
                assert forall|k: int, at: i64| 0 <= k <= next && at < i64::MAX && holds(#[trigger] slices@[k], at) && #[trigger] holds(asked, at)
                    implies covers(ends@, at) by {
                    if k < next {
                        assert(covers(before, at));
                        let j = choose|j: int| 0 <= j < before.len() && holds(#[trigger] before[j], at);
                        assert(ends@[j] == before[j]);
                    } else {
                        assert(holds(both, at));
                    }
                }
                assert forall|k: int, at: i64| 0 <= k < ends@.len() && #[trigger] holds(ends@[k], at)
                    implies holds(asked, at) && covers(slices@, at) by {
                    if k < last { assert(ends@[k] == before[k]); } else { assert(holds(slices@[next as int], at)); }
                }
            }
        }
        next += 1;
    }
    ends
}

}
