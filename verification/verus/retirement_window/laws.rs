use crate::window::{due, elapsed, following, latest};
use vstd::prelude::*;

verus! {

/// Past its due time, no window keeps the entry any more. An alert that fires then names a real delay.
fn nothing_holds_an_entry_past_its_due_time(erased: i64, lower: i64, witness: u128, lease: u128, inflight: i64, erase_by: i64)
    requires erased >= 0,
{
    let late = due(erased, witness, lease, inflight, erase_by);
    if lower > late {
        assert(lower > latest(erased as int, witness as int));
        assert(lower > latest(erased as int, lease as int));
        let over = elapsed(erased, lower, witness, lease, inflight);
        assert(over);
    }
}

/// While a witness from before the erase can be used, its entry stays, whatever else is over.
fn a_usable_witness_keeps_the_entry(erased: i64, lower: i64, witness: u128, lease: u128, inflight: i64)
    requires lower <= erased + witness,
{
    let over = elapsed(erased, lower, witness, lease, inflight);
    assert(!over);
}

/// Of two entries retired one after the other, the second is the next one by number and stands behind the first.
fn no_entry_is_skipped(previous: Option<(u64, u64)>, first: (u64, u64), second: (u64, u64))
{
    if let Some((floor, entries)) = following(previous, first.0, first.1) {
        if let Some((next_floor, next_entries)) = following(Some((first.0, entries)), second.0, second.1) {
            assert(second.1 == first.1 + 1);
            assert(floor <= second.0 && floor < next_floor && next_entries == entries + 1);
        }
    }
}

}
