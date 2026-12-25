//! Laws of the head that a read is answered from, beyond the contracts.

use vstd::prelude::*;

use rtdb_value::coord::Cut as Basis;

use crate::head_choice::{Health, InstantHead, health, instant_head, replica_selection, retained_cut, tells_the_writer_head};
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

// LAW: a linearizable read of a follower holds every commit acknowledged before it. The writer confirmed a cut at or past
// that commit, and the replica answers from no head below the least cut that it is told.
pub fn a_linearizable_read_of_a_follower_misses_no_acknowledged_commit(at: ReadSelector, confirmed: Basis, acknowledged: u64, shown: u64)
    requires at.point is Linearizable, acknowledged <= confirmed.version.0,
{
    let read = replica_selection(at, Some(confirmed));
    assert(read is Some);
    if let Some(read) = read {
        assert(read.least is Some);
        if let Some(least) = read.least {
            if least.position() <= shown {
                assert(acknowledged <= shown);
            }
        }
    }
}

// LAW: after a takeover no reader is told the old writer's prefix as the head of the writer.
pub fn an_ended_replica_names_no_writer_head(read: Basis, prefix: Basis, position: u64) {
    let told = tells_the_writer_head(true, read, prefix, position);
    assert(!told);
}

// LAW: a node whose writes are stopped does not say that it writes.
pub fn a_stopped_writer_does_not_say_that_it_writes(epoch: u64, why: u8) {
    let told: Health<u8, u8, u64> = health(None, Some(why), Some(epoch));
    assert(!(told is Writing));
}

}
