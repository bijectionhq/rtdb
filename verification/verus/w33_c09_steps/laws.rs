//! Composition laws for the decisions used by the production callers.

use crate::gate_step::{Lease, may_stand};
use crate::head_evidence_w33_step::bound_as;
use crate::merge_w33_step::{parts_erases, predecessors};
use crate::replication_w33_step::{Advance, advanced, custody_of, ended_as, requested, stands};
use crate::routes_w33_step::rests_at;
use crate::simulation_step::published;
use vstd::prelude::*;

verus! {

/// A reader that asks again for the target that was suggested gets the changes up to it.
proof fn a_suggested_target_is_within_the_budget(position: u64, through: u64, head: u64, turns: u64)
    requires turns > 0, through <= head, advanced(position, through, head, turns) is Exceeds,
    ensures
        requested(position, head, position, advanced(position, through, head, turns)->through),
        advanced(position, advanced(position, through, head, turns)->through, head, turns) is Changes,
{
}

/// A budget of no turns suggests the cursor itself, so a reader never loses his place by it.
proof fn an_empty_budget_suggests_the_cursor(position: u64, through: u64, head: u64)
    requires position < through,
    ensures advanced(position, through, head, 0) == (Advance::Exceeds { through: position }),
{
}

/// A sound request is always answered, except where it asks for no change below the head.
proof fn a_sound_request_goes_on(position: u64, through: u64, head: u64, floor: u64, turns: u64)
    requires requested(floor, head, position, through), position < through || through == head,
    ensures !(advanced(position, through, head, turns) is Invalid),
{
}

/// A predecessor whose rows can still be opened keeps custody by its ancestry alone, never by its birth.
proof fn a_held_predecessor_needs_its_ancestry(durable: bool, position: u64, floor: u64)
    requires stands(true, true, position, floor) is Held,
    ensures custody_of(None, durable, position, floor) is Unproved,
{
}

/// A durable reader whose prefix was collected keeps custody, although he gets no rows.
proof fn custody_outlives_the_rows(position: u64, floor: u64)
    requires stands(true, true, position, floor) is Collected,
    ensures custody_of(None, true, position, floor) is Kept,
{
}

/// The end of a feed and the frontier agree on who lost his prefix.
proof fn an_end_and_a_frontier_collect_alike(floor: u64, after: u64)
    ensures ended_as(true, Some(floor), after) is Collected <==> stands(true, true, after, floor) is Collected,
{
}

/// A lease over which a renewal opens no other may admit a send.
proof fn a_lease_that_is_kept_may_stand(lease: Lease)
    requires lease is Standing,
    ensures may_stand(lease),
{
}

/// The record of a loss matters only for a name that serves another database.
proof fn an_own_name_ignores_the_loss(one: bool, other: bool)
    ensures
        bound_as(true, one) == bound_as(true, other),
        bound_as(false, one) == bound_as(false, other) ==> one == other,
{
}

/// No merge that prunes resolves predecessors, and each one notes its erases.
proof fn a_pruning_merge_notes_and_never_resolves(paired: bool, dated: bool)
    ensures parts_erases(dated, true), !predecessors(paired, true),
{
}

/// A disk without a file holds no database.
proof fn an_empty_disk_holds_nothing(creating: bool)
    ensures !published(0, creating),
{
}

/// A journal write that has no answer yet keeps every absence open.
proof fn a_pending_write_settles_nothing(here: bool)
    ensures !rests_at(true, here),
{
}

}
