//! Laws of the head that a read is answered from, beyond the contracts.

use vstd::prelude::*;

use crate::head_choice::{Health, InstantHead, health, instant_head, retained_cut};
use crate::read_selector::{ReadPoint, ReadSelector};

verus! {

// LAW: a node that is not the seat answers a statement as of a time only with every commit up to that time. A commit
// that its head lacks (`missed`) took a later time.
pub fn a_lagging_head_answers_no_time_that_can_still_change(last: Option<i64>, asked: i64, now: i64, missed: i64)
    requires rtdb_tx::system_time::after(last, missed),
{
    match instant_head(last, asked, false, now) {
        InstantHead::Applied => assert(asked < missed),
        InstantHead::Confirmed => assert(false),
        InstantHead::Ahead => {},
    }
}

// LAW: no statement about the present is answered from a retained head without the writer.
pub fn the_present_is_never_read_from_a_retained_head(at: ReadSelector)
    requires at.point is Linearizable || at.point is AsOf || (at.point is Head && at.floor is None),
{
    let cut = retained_cut(at);
    assert(cut is None);
}

// LAW: a node whose writes are stopped does not say that it writes.
pub fn a_stopped_writer_does_not_say_that_it_writes(epoch: u64, why: u8) {
    let told: Health<u8, u8, u64> = health(None, Some(why), Some(epoch));
    assert(!(told is Writing));
}

}
