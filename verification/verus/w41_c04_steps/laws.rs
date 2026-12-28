//! Composition laws for the decisions of votes, order plans, heads, roots, versions and receipts.

use crate::{
    admission_w41_step, cut_evidence_w41_step, recovery_w41_step, table_versions_w41_step, terminal_segments_w41_step,
    write_retry_w41_step,
};
use vstd::prelude::*;

verus! {

/// Votes that reach a batch reach every earlier batch of the segment.
proof fn votes_reach_every_earlier_batch(voted: u64, sealed: u64, earlier: u64)
    requires
        cut_evidence_w41_step::reaches(voted, sealed),
        earlier <= sealed,
    ensures cut_evidence_w41_step::reaches(voted, earlier),
{
}

/// A receipt with no database prevents a repeated order from choosing one.
fn a_receipt_without_a_plan_blocks_a_new_choice(proposed: u64) {
    let held = admission_w41_step::standing_plan(Some(None), Some(proposed));
    let fresh = admission_w41_step::standing_plan(None, Some(proposed));
    assert(held is None && fresh == Some(proposed));
}

/// However often an order is repeated, it follows the plan of its first receipt, also where that one names no database.
proof fn a_repeated_order_keeps_its_first_plan<D>(first: Option<D>, second: Option<D>, third: Option<D>)
    ensures
        admission_w41_step::standing(Some(admission_w41_step::standing(Some(admission_w41_step::standing(None, first)), second)), third) == first,
{
}

/// The entry of an ending and the proof of a root read a refusal alike: absence is an answer, and any other refusal stays one.
proof fn only_absence_is_an_answer<T, E>(read: Result<T, E>, absent: bool)
    requires read is Err,
    ensures
        terminal_segments_w41_step::shown(read, absent) == recovery_w41_step::proven(read, absent),
        terminal_segments_w41_step::shown(read, absent) is Ok <==> absent,
{
}

/// A walk that a failed read ended never says that the genesis is gone.
proof fn a_failed_read_is_not_told_as_a_missing_genesis<E>(failed: bool, error: E, missing: E)
    requires error != missing,
    ensures recovery_w41_step::ends_walk(failed, error, missing) == missing <==> !failed,
{
}

/// The first write of a table, which advances its version by one, is told from no write at all.
proof fn a_first_write_moves_the_version()
    ensures table_versions_w41_step::in_effect(Some(1)) == table_versions_w41_step::in_effect(None) + 1,
{
}

/// The erasure version that a check observes is one that is in effect, and version 0 is observed as such.
proof fn an_observed_erasure_version_is_in_effect(complete: bool, version: u64)
    ensures
        table_versions_w41_step::observed(complete, version) is Some
            ==> table_versions_w41_step::in_effect(table_versions_w41_step::observed(complete, version)) == version,
        table_versions_w41_step::observed(complete, 0) is Some <==> complete,
{
}

/// The status of a client's key is in doubt at most once: after it was asked for, only a send can leave it so.
proof fn a_key_is_doubted_unasked_once(resumable: bool)
    ensures !write_retry_w41_step::doubted(resumable, true),
{
}

/// A write is resolved again only after a conflict on rows that no client read.
proof fn only_an_unread_conflict_is_resolved_again(conflicted: bool, unread: bool)
    ensures write_retry_w41_step::follows(conflicted, unread) is ResolvesAgain <==> conflicted && unread,
{
}

}
