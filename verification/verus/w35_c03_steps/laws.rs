//! Composition laws for the decisions of a merge and of a fork that inherits wakeups.

use crate::{merge_w35_step as merge, merge_w35_step::{MetCell, ToldRecency}, wakeup_cuts_w35_step as wakeup};
use vstd::prelude::*;

verus! {

/// A merge that deals rows by date records what it found itself, so no date of an input can hide a row in its output.
proof fn a_dated_row_never_takes_the_date_of_its_input(column: bool)
    ensures merge::recency(column, true) != ToldRecency::Kept,
{
}

/// Whether an output tells a recency does not depend on how its rows are dealt.
proof fn only_a_recorded_recency_is_told(column: bool, one: bool, other: bool)
    ensures (merge::recency(column, one) is Nothing) == (merge::recency(column, other) is Nothing),
{
}

/// Once the first unread cell of a file was told, no later one is.
proof fn a_told_file_is_not_told_again(indexed: bool)
    ensures
        merge::met(indexed, true) != MetCell::First,
        merge::met(indexed, false) is First ==> merge::met(indexed, true) is Known,
{
}

/// What a file told before changes nothing for an indexed output.
proof fn an_indexed_output_takes_no_unread_cell(one: bool, other: bool)
    ensures merge::met(true, one) == merge::met(true, other), merge::met(true, one) is Refused,
{
}

/// Of two paths at most one is the longer, and paths of one length leave the choice to the task.
proof fn one_path_leads_at_most(job: usize, task: usize)
    ensures
        !(merge::longer(job, task) && merge::longer(task, job)),
        !merge::longer(job, task) && !merge::longer(task, job) ==> job == task,
{
}

/// A place that says where its lanes start lets every lane of it through, and so does a lane without a wake.
proof fn a_fork_needs_places_only_for_waking_lanes(started: Option<bool>, wakes: bool)
    ensures
        !wakeup_lane::unplaced_wake(started, false),
        !wakeup_lane::unplaced_wake(Some(true), wakes),
        !wakeup_lane::unplaced_wake(None, wakes),
{
}

}
