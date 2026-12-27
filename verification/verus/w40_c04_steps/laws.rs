//! Composition laws for the decisions of registries, submissions, births, pages and refusals.

use crate::{
    adapter_changes_w40_step, database_w40_step::{self, Failed}, derivation_w40_step, durable_roots_w40_step, evidence_w40_step,
    rank_windows_w40_step, refusal_w40_step, session_w40_step,
};
use vstd::prelude::*;

verus! {

/// A registry that has no inventory serves any source and owes it nothing, so its first binding meets no debt of another one.
proof fn a_new_registry_owes_nothing<T>()
    ensures
        derivation_w40_step::of_source(None),
        derivation_w40_step::owed::<T>(None) == (0usize, None::<T>),
{
}

/// A doubt is never turned into a refusal: where the log did not exclude the first append, a second attempt that decided
/// nothing leaves the first failure standing, and an uncertain one is told as uncertain.
proof fn a_doubt_survives_the_second_attempt(second: Failed)
    ensures
        database_w40_step::replaces(second, false) ==> second is Unknown || second is Settled,
        database_w40_step::replaces(Failed::Unknown, false),
{
}

/// A failure that the log answered for is final: it is told at once, and it stands over an earlier doubt.
proof fn a_settled_failure_is_final(stopped: bool, excluded: bool)
    ensures
        !database_w40_step::asked_again(Failed::Settled, stopped),
        database_w40_step::replaces(Failed::Settled, excluded),
{
}

/// Two looks go on with one commit of the page only where they show the same version.
proof fn a_commit_joins_one_version(last: Option<u64>, one: u64, other: u64)
    requires
        session_w40_step::joined(last, one),
        session_w40_step::joined(last, other),
    ensures one == other,
{
}

/// The catalog that a child owns stands at the masking of its birth, below every root that the child cuts.
proof fn an_own_catalog_stands_at_the_birth(filtered: bool, shared: bool, parent: u64, cut: u64)
    requires filtered || shared,
    ensures
        durable_roots_w40_step::placed(filtered, shared, parent) == durable_roots_w40_step::masked(None),
        durable_roots_w40_step::placed(filtered, shared, parent) <= durable_roots_w40_step::masked(Some(cut)),
{
}

/// An erase that was in time stays so under any later deadline.
proof fn a_later_deadline_makes_nothing_late(purged_at: i64, erase_by: i64, later: i64)
    requires
        !evidence_w40_step::late(purged_at, erase_by),
        erase_by <= later,
    ensures !evidence_w40_step::late(purged_at, later),
{
}

/// A read at one instant goes on after a row, whatever its table keeps.
proof fn an_instant_shows_one_version(valid_time: bool)
    ensures !rank_windows_w40_step::shows_versions(valid_time, true),
{
}

/// A page that is not full has room for the receipt that it is told next.
proof fn a_page_with_room_stays_within_its_limit(held: usize, limit: usize)
    requires
        held <= limit,
        !adapter_changes_w40_step::full(held, limit),
    ensures held + 1 <= limit,
{
}

/// The refusal of a head is its end only where nothing says that the end is damaged.
proof fn an_end_is_told_only_undamaged<E>(damage: Option<E>, end: E)
    requires damage is Some ==> damage->Some_0 != end,
    ensures refusal_w40_step::heard(damage, end) == end <==> damage is None,
{
}

}
