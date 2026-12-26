//! Composition laws over the window of whole commits and the gauges of waiting erases.

use crate::{
    delivery::closed_prefix,
    pending_retirements_step::{age_series, count_series},
    whole_step::{admitted, beyond, last_or, overfull},
};
use vstd::prelude::*;

verus! {

/// Once the group at `shed` is left for another page, no later piece of it or of a commit after it is taken.
proof fn a_shed_group_stays_out(at: u64, through: u64, shed: u64)
    requires shed <= at,
    ensures !admitted(at, through, Some(shed)),
{
}

/// The coverage in force never cuts a group that it admits.
proof fn an_admitted_group_is_not_cut(at: u64, through: u64, omitted: Option<u64>)
    requires admitted(at, through, omitted),
    ensures !beyond(Some(at), through),
{
}

/// A page that may hold a group keeps its first one, however large it is. So each page takes its reader on.
proof fn the_only_group_is_never_shed(limit: usize, bytes: u128, target: u128)
    requires limit >= 1,
    ensures !overfull(1, limit, bytes, target),
{
}

/// A page ends at its last group if a later one within the coverage was shed, and never past the coverage.
proof fn a_page_ends_within_its_coverage(through: u64, omitted: Option<u64>, last: Option<u64>)
    requires !beyond(last, through),
    ensures
        closed_prefix(through, omitted, last_or(last, through)) <= through,
        (omitted is Some && omitted->0 <= through && last is Some)
            ==> closed_prefix(through, omitted, last_or(last, through)) == last->0,
{
}

/// The count and the age are two series.
proof fn the_two_gauges_have_two_names()
    ensures count_series() != age_series(),
{
    reveal_strlit("rtdb_erase_retirement_pending");
    reveal_strlit("rtdb_erase_retirement_pending_oldest_age_seconds");
    assert(count_series().len() != age_series().len());
}

}
