//! Laws of the head that a followed replica shows for a read of the present.

use vstd::prelude::*;

use crate::parked_step::{Replay, may_replay, replay_result};
use crate::still_head::still_head;

verus! {

// LAW: a prefix that a later writer wrote past is never told as the newest head. `prefix` is what the replica held, and
// `acknowledged` a commit from before the read. The two premises are the log's and the standing's: a replica that follows to
// the tip holds every commit of the writers up to the seat it opened under, and a later writer takes a seat with another epoch
// before it acknowledges anything.
pub fn an_old_prefix_is_not_told_as_the_head(opened: u64, now: u64, later_wrote: Ghost<bool>, prefix: u64, acknowledged: u64)
    requires
        later_wrote@ ==> opened != now,
        !later_wrote@ ==> acknowledged <= prefix,
{
    if still_head(opened, now) {
        assert(acknowledged <= prefix);
    }
}

// LAW: a database that another writer took after the replica opened is followed afresh.
pub fn a_moved_head_is_followed_afresh(opened: u64, now: u64)
    requires opened != now,
{
    let stands = still_head(opened, now);
    assert(!stands);
}

// LAW: a confirmed replay supplies the requested lower bound on the same database throughout a stable park.
pub fn confirmed_parked_cut(
    parked: u64, minimum: u64, seated: bool, loss: bool, serving: bool,
    revision: u64, current: u64, same_log: bool, applied: u64, same_db: bool,
) -> (confirmed: bool)
    ensures
        confirmed ==> minimum <= applied,
        confirmed <==> (serving && !seated && !loss && minimum <= parked
            && revision == current && same_log && applied == parked && same_db),
{
    if !may_replay(parked, minimum, seated, loss, serving) {
        return false;
    }
    match replay_result(revision, current, same_log, applied, parked, same_db) {
        Replay::Confirmed => true,
        Replay::Changed | Replay::Damaged => false,
    }
}

}
