//! Composition laws for the decisions used by the six production callers.

use crate::{export_step, occupancy_step, order_step, range_step, unit_purge_step};
use vstd::prelude::*;

verus! {

/// No destination samples before the first step is over, and each one does before the second is.
proof fn the_first_sample_falls_in_the_second_step(random: int)
    requires 0 <= random,
    ensures export_step::step_at(export_step::delayed(random)) == 1,
{
}

/// Time that goes on never leads back to an earlier step.
proof fn steps_never_go_back(one: int, other: int)
    requires one <= other,
    ensures export_step::step_at(one) <= export_step::step_at(other),
{
}

/// A destination that has published the rolled step owes nothing, so a close never publishes that step twice.
proof fn a_published_step_is_not_owed_again(busy: bool, rolled: i64)
    ensures !export_step::owes(busy, Some(rolled), rolled),
{
}

/// The extent of a place does not depend on the order in which its versions are read.
proof fn an_extent_ignores_the_order_of_versions(extent: (u64, u64), one: u64, other: u64)
    ensures
        occupancy_step::with_version(occupancy_step::with_version(extent, one), other)
            == occupancy_step::with_version(occupancy_step::with_version(extent, other), one),
{
}

/// The payload that a posting writes for any number of units is one that its reader takes.
proof fn every_posting_that_is_written_is_read(units: nat)
    ensures occupancy_step::whole_units((8 + 32 * units) as int),
{
}

/// The two states of an account have two numbers, and neither is the one that says no state.
proof fn a_told_state_is_never_mistaken(one: bool, other: bool)
    ensures
        order_step::numbered(one) != 0,
        order_step::numbered(one) == order_step::numbered(other) ==> one == other,
{
}

/// A cut that is past the empty one keeps its time over the wire.
proof fn a_stated_time_is_told_again(position: u64, time: i64)
    requires position > 0,
    ensures range_step::told(range_step::stated(position, time)) == time,
{
}

/// Two parts of a scan may find a file in either order.
proof fn what_a_file_owes_ignores_the_order_of_findings(one: unit_purge_step::Owing, other: unit_purge_step::Owing)
    ensures unit_purge_step::joined(one, other) == unit_purge_step::joined(other, one),
{
}

/// No later finding puts off what a file owes.
proof fn no_finding_relaxes_a_deadline(held: unit_purge_step::Owing, found: unit_purge_step::Owing)
    ensures
        unit_purge_step::joined(held, found).erase_by <= held.erase_by,
        unit_purge_step::joined(held, found).rewrite <= held.rewrite,
        unit_purge_step::joined(held, found).bytes >= held.bytes,
{
}

/// Of two snapshots, the index is ahead of the earlier one if it is ahead of the later.
proof fn an_index_ahead_of_a_snapshot_is_ahead_of_earlier_ones(at: Option<u64>, earlier: u64, snapshot: u64)
    requires earlier <= snapshot, unit_purge_step::later(at, snapshot),
    ensures unit_purge_step::later(at, earlier),
{
}

}
