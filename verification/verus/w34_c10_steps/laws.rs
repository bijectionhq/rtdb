//! Composition laws for the decisions used by the four production callers.

use crate::{control_w34_step as founder, head_access_w34_step as head, images_w34_step as images, plan_w34_step as plan};
use vstd::prelude::*;

verus! {

/// An id without a birth record is neither a family member nor in conflict, so the first create of a database goes on.
proof fn an_unused_id_refuses_no_founder()
    ensures !founder::record_says(None, true), !founder::record_says(None, false),
{
}

/// A birth record gives one answer to each question.
proof fn a_record_never_says_both(answer: Option<bool>)
    ensures !(founder::record_says(answer, true) && founder::record_says(answer, false)),
{
}

/// A caller whose grant does not cover the database cannot tell one failure from another.
proof fn an_uncovered_caller_learns_nothing_of_a_failure<T, E>(one: E, other: E)
    ensures head::failure_told::<T, E>(false, one) == head::failure_told::<T, E>(false, other),
{
}

/// A covered caller never takes a failure for a database that has not ended.
proof fn a_covered_caller_hears_each_failure<T, E>(error: E)
    ensures head::failure_told::<T, E>(true, error) is Err,
{
}

/// A posting file is searched only for what a restore undid, so where nothing was restored it is passed over.
proof fn a_posting_is_searched_below_no_version(shown_now: u64, first: u64)
    ensures !(first < plan::first_version(true, shown_now)),
{
}

/// A table whose rows survive a restore is never searched by unit, whatever it holds.
proof fn rows_that_survive_are_not_searched(posting: bool, rows: bool)
    ensures !plan::searched(true, posting, rows),
{
}

/// The same comparison never makes an ancestor of both a fork and an import.
proof fn a_birth_root_continues_by_its_kind(same: bool)
    ensures plan::continues(plan::BornOn::Fork, same) != plan::continues(plan::BornOn::Import, same),
{
}

/// While the newest root of a member has to answer for its erases, the member answers from each root that it keeps.
proof fn a_standing_member_keeps_its_history<T>(oldest: Option<T>, ended: bool, disposed: bool)
    requires images::stands(ended, disposed),
    ensures images::answered_from(oldest, disposed) == oldest,
{
}

/// A disposed member records position zero, which is before each root that it could have kept.
proof fn a_disposed_member_records_no_root(oldest: Option<u64>, other: Option<u64>)
    ensures
        images::recorded(images::answered_from(oldest, true)) == 0,
        images::recorded(images::answered_from(oldest, true)) <= images::recorded(other),
{
}

}
