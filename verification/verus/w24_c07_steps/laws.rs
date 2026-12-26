//! Composition laws for page evidence, incident evidence, the read follower and the memory of a sort.

use crate::{follower_step, incident_step, page_admission_step, sort_step};
use vstd::prelude::*;

verus! {

/// A window that starts where the last one ended reports only later deadlines, so none is reported twice.
proof fn consecutive_windows_share_no_deadline(after: i64, middle: i64, end: Option<i64>, one: i64, other: i64)
    requires
        page_admission_step::in_window(after, Some(middle), Some(one)),
        page_admission_step::in_window(middle, end, Some(other)),
    ensures one < other,
{
}

/// Two probes in turn fill a page as one probe with the pairs of both would.
proof fn probes_add_up(pairs: int, one: int, other: int, limit: int, middle: int, total: int)
    requires
        page_admission_step::grown(false, pairs, one, limit) == Some(middle),
        page_admission_step::grown(false, middle, other, limit) == Some(total),
    ensures page_admission_step::grown(false, pairs, one + other, limit) == Some(total),
{
}

/// The pairs that a page may hold are a number that a reservation can state.
proof fn the_pairs_of_a_page_have_a_size(pairs: int, size: int, limit: usize)
    requires page_admission_step::grown(false, pairs, size, limit as int) is Some,
    ensures sort_step::sized(pairs + size) is Some,
{
}

/// A workspace that has a size covers sixteen times each part that went into it.
proof fn a_workspace_covers_each_part(bound: int, part: int)
    requires 0 <= bound, 0 <= part, sort_step::sized(sort_step::workspace(bound + part)) is Some,
    ensures
        sort_step::sized(bound + part) is Some,
        sort_step::workspace(bound + part) == sort_step::workspace(bound) + 16 * part,
{
}

/// A held seal that does not decode is never read as one that the record leaves out.
proof fn an_unreadable_seal_is_not_an_absent_one()
    ensures incident_step::read_back::<u64>(true, None) != incident_step::read_back::<u64>(false, None),
{
}

/// A follower that starts to drain stops serving, whatever address its record names.
proof fn a_draining_follower_does_not_serve(names_address: bool)
    ensures !follower_step::serving(names_address, true),
{
}

}
