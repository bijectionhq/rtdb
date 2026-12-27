//! A replay loses no contribution and lets no stray bytes pass, and a writer has upkeep or is opened again for its stop, never both.

use crate::registered_w41_step::{collects, maintains, needs_collection, needs_maintenance};
use crate::registered_w46_step::{Replayed, has_to_reopen, replay_of, reopens, replayed};
use vstd::prelude::*;

verus! {

/// A replay goes on without the projection only where there is nothing to lose.
proof fn a_kept_step_had_nothing_to_apply(contributes: bool, empty: bool)
    ensures replay_of(contributes, empty) is Kept ==> !contributes && empty,
{
}

/// A contribution reaches the projection whatever its bytes are.
fn a_contribution_is_always_applied(empty: bool) -> (out: bool)
    ensures out,
{
    match replayed(true, empty) {
        Replayed::Applied => true,
        Replayed::Kept | Replayed::Refused => false,
    }
}

/// While upkeep is due the writer runs, so only a publication that is not known to have ended opens it again.
proof fn a_writer_with_upkeep_reopens_only_for_a_claim(uncertain: bool, stopped: bool, outstanding: bool, since: u64, limit: u64)
    requires maintains(stopped, outstanding, since, limit),
    ensures has_to_reopen(uncertain, stopped) <==> uncertain,
{
}

/// A writer that collects history runs as well.
proof fn a_writer_that_collects_reopens_only_for_a_claim(uncertain: bool, stopped: bool, capacity: bool, outstanding: bool)
    requires collects(stopped, capacity, outstanding),
    ensures has_to_reopen(uncertain, stopped) <==> uncertain,
{
}

/// A stopped writer does no upkeep. It is opened again, with or without a claim.
fn a_stopped_writer_is_opened_again(uncertain: bool, capacity: bool, outstanding: bool, since: u64, limit: u64) -> (out: bool)
    ensures out,
{
    let maintained = needs_maintenance(true, outstanding, since, limit);
    let collected = needs_collection(true, capacity, outstanding);
    let reopened = reopens(uncertain, true);
    reopened && !maintained && !collected
}

}
