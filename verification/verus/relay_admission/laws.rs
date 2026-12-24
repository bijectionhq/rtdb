// What the drain of a read follower relies on (`rtdb_cell::peer::node::FollowerRelays`).
use crate::relay_admission::{RelayAdmission, permits};
use vstd::prelude::*;

verus! {

/// Nothing is admitted after the close, also when permits come back meanwhile.
pub fn a_closed_follower_takes_no_read(admission: RelayAdmission)
    requires permits(admission) > 0,
{
    let closed = admission.closed();
    let admitted = closed.admitted();
    assert(admitted is None);
    let after = closed.released().admitted();
    assert(after is None);
}

/// The drain is over exactly when the last read that was taken before the close ends.
pub fn the_last_permit_back_ends_the_drain(admission: RelayAdmission)
    requires permits(admission) > 0,
{
    let closed = admission.closed();
    let early = closed.is_drained();
    assert(!early);
    let drained = closed.released().is_drained();
    assert(drained <==> permits(admission) == 1);
}

/// A read that came and went leaves the count as it was, so none keeps the follower from leaving.
pub fn an_ended_read_leaves_nothing_behind(admission: RelayAdmission) {
    if let Some(taken) = admission.admitted() {
        let after = taken.released();
        assert(permits(after) == permits(admission));
    }
}

} // verus!
