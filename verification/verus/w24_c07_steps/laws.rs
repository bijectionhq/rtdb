//! Composition laws for page evidence, incident evidence, the read follower and the memory of a sort.

use crate::{follower_step, incident_step, page_admission_step, sort_step};
use crate::page_step::{self, HistoryAccess, HistoryQuestion};
use vstd::prelude::*;

verus! {

/// Losing the watch between opening and release closes the capability path, even on the last page.
fn history_needs_the_watch_at_release(watch: u64, last: u64, through: u64) {
    let before = page_step::history_access(true, Some(watch));
    let after = page_step::history_access(true, None::<u64>);
    assert(before == HistoryAccess::Confirm(watch));
    assert(after is Unavailable);
    let opens = page_step::history_opens(Some(last), through, true, true);
    let more = page_step::history_goes_on(Some(last), through);
    assert((opens && !more) == (last == through));
    assert(more ==> opens);
}

fn only_the_undone_pair_inherits_cap_time(marker: u64, cap: u64, instant: i64) {
    let named = page_step::unsealable_anchor(HistoryQuestion::Restores { from_marker: Some(marker) });
    let retired = page_step::position_only(marker);
    let (restored, previous) = page_step::restored_cuts(marker, cap, Some(instant));
    assert(named == Some(retired) && retired == (marker, None::<i64>));
    assert(restored == (marker, Some(instant)) && previous == (cap, Some(instant)));
}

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
