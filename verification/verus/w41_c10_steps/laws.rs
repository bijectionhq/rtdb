//! Composition laws for observed versions, restores under a version, the head that a move finds, receipts, replays, images and
//! the versions of tables.

use crate::client_write_w41_step::is_versioned;
use crate::decisions_w41_step::{fits, most_restored};
use crate::gate::{Act, Caller, Owner, may_touch};
use crate::{decision_w41_step, log_w41_step, movement_w41_step, state_w41_step, table_versions_w41_step};
use vstd::prelude::*;

verus! {

/// A version is read only from the entry of the table that was asked for, and only as it was sent. None is made up.
proof fn a_version_is_read_as_it_was_sent(aligned: bool, version: Option<u64>)
    ensures table_versions_w41_step::observed(aligned, version) matches Ok(told) ==> aligned && version == Some(told),
{
}

/// A restore that a version stands on stays below every later version.
proof fn a_later_version_stands_on_the_same_restore(marker: u64, version: u64, later: u64)
    requires state_w41_step::under(marker, version), version <= later,
    ensures state_w41_step::under(marker, later),
{
}

/// A move goes on only from a head of the pool that asks, and only while it has not ended.
proof fn a_move_leaves_only_a_head_of_its_pool(ended: bool, held: bool, open: bool)
    ensures ({
        let found = movement_w41_step::stay(ended, held, open);
        (found is Hot || found is Parked) <==> held && !ended
    }),
{
}

/// A decision that is verified again by the same receipt stays as it is.
proof fn a_second_verification_changes_nothing<T>(recorded: bool, held: Option<T>, verified: T)
    ensures ({
        let once = decision_w41_step::held_after(recorded, held, verified);
        decision_w41_step::held_after(recorded, once, verified) == once
    }),
{
}

/// A replay that never left its first decision is whole only where the segment holds no other.
proof fn a_replay_that_stands_still_is_whole_only_without_decisions(first: u64, expected: u64)
    ensures log_w41_step::whole(first, expected) <==> !log_w41_step::moved(first, expected),
{
}

/// An image that a change was written for is restored whole by a caller that allows its size.
fn a_written_image_can_be_restored(previous: usize, current: usize) -> (out: bool)
    ensures out,
{
    !fits(previous, current) || most_restored(current) == current
}

/// The tables with a version are the ones where a client of either kind can put a row.
fn a_table_has_a_version_where_a_client_puts_rows(owner: Owner) -> (out: bool)
    ensures out,
{
    let put = may_touch(Caller::Untyped, owner, Act::Put) || may_touch(Caller::Typed, owner, Act::Put);
    is_versioned(owner) == put
}

}
