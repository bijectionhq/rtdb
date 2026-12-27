//! Relations between the decisions taken for a single watch.
use crate::watch::*;
use vstd::prelude::*;

verus! {

/// Joining never skips a position that would be news to the waiter.
proof fn joined_cut(known: bool, start: u64, cut: u64, pos: u64)
    requires watch_admission_spec(known, start, cut) is Join, passes_cut_spec(pos, cut),
    ensures passes_cut_spec(pos, start),
{
}

/// Only a current registration moves. Only its loss can restore an old one.
proof fn move_and_loss(current: bool, leaving: bool, old: bool)
    ensures
        registration_moves_spec(current, leaving) <==> (registration_role_spec(leaving, current) is Current),
        (lost_registration_spec(registration_role_spec(leaving, current), old) is KeepOld)
            <==> keeps_old_spec(registration_moves_spec(current, leaving), old),
{
}

/// Draining and admitting a new registration are mutually exclusive.
proof fn drained_lane(empty: bool, retiring: bool, full: bool)
    requires lane_after_release_spec(empty, retiring) is Drained,
    ensures !lane_accepts_spec(full, retiring),
{
}

}
