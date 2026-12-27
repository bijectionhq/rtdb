//! Composition laws for the end of a served segment, the envelope that is held of a pool, and the disposal that is due.

use crate::{
    due_step,
    pool_w38_step::{self, Retention, Room},
    tail_end_step,
};
use vstd::prelude::*;

verus! {

/// One record ends at most one segment, so it settles no claim of another one.
proof fn a_record_ends_one_segment(named: u128, one: u128, other: u128)
    requires tail_end_step::ends(named, one), tail_end_step::ends(named, other),
    ensures one == other,
{
}

/// An end that keeps a claim keeps every claim before it, and so does every later end.
proof fn a_kept_claim_keeps_the_earlier_ones(claim: u64, earlier: u64, end: u64, later: u64)
    requires tail_end_step::kept(claim, end), earlier <= claim, end <= later,
    ensures tail_end_step::kept(earlier, later),
{
}

/// An envelope of another pool is never held in the place of this one, however new it is.
proof fn another_pool_replaces_nothing(newer: bool)
    ensures pool_w38_step::retained(Some((false, newer))) == Retention::Refuse,
{
}

/// The same envelope offered again changes nothing: it is of the same pool and is not newer than itself.
proof fn a_second_offer_changes_nothing(version: u64)
    ensures pool_w38_step::retained(Some((true, version > version))) == Retention::Keep,
{
}

/// A pool grows without bound only on a fresh summary that states no bound.
proof fn an_old_summary_gives_no_room(growth: Option<u32>)
    ensures
        pool_w38_step::roomy(false, growth) == Room::Stale,
        (pool_w38_step::roomy(true, growth) is Unbounded) == (growth is None),
{
}

/// A disposal is due of an ended database alone, and of none that is gone.
proof fn only_an_ended_database_that_remains_is_disposed(ending: Option<u64>, remaining: bool)
    ensures (due_step::owed(ending, remaining) is Some) == (ending is Some && remaining),
{
}

}
