// What a page tells of the requested ranges, whatever its caller reads. `collect_touches` calls the functions named here.
use crate::range_change::{Removed, RowErase, SeriesEdit, puts_range_again, requested, tells_series};
use vstd::prelude::*;

verus! {

/// A range that the page passes over holds no key, so no change of it is lost.
fn a_range_that_is_passed_over_holds_no_key(low: &[u8], end: Option<&[u8]>, key: &[u8]) {
    let range = requested(low, end);
    let proper = range.is_proper();
    let held = range.contains(key);
    assert(range.holds(key@) == held);
    assert(!proper ==> !held);
}

/// Each erase of the page in its own lane is told of by the history of its row or by the range, and never by both.
fn each_erase_is_told_once(erase: RowErase)
    requires erase.in_page, erase.in_lane,
{
    let by_range = erase.ends_range();
    assert(by_range != erase.named);
}

/// Only a reader who is told of the erase is given the rows again.
fn rows_go_again_only_after_a_told_erase(one_row: bool) {
    let again = puts_range_again(one_row, false);
    assert(!again);
}

/// Beside an erase a removal names its series only for a sample that stands.
fn a_series_is_named_beside_an_erase_for_a_standing_sample(edit: SeriesEdit, stands: bool)
    requires !(edit is Put),
{
    let named = tells_series(edit, Removed { erased: true, stands });
    assert(named ==> stands);
}

}
