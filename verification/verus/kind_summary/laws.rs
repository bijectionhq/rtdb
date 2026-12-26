// What a page's column summary says of one kind (Lean `RTDB.Read.FileReach.kindHeld`): what
// `ColumnStatistics::{numeric, bytes, may_hold}` in `format/src/metadata.rs` answer, and so what every page skip in
// `query-scan/src/page_metadata.rs` reads.
use crate::held::{Held, Limit, overlaps};
use crate::kind_summary::kind_held;
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// No interval containing a covered integer can be dropped, even with either endpoint open.
fn matching_values_keep_the_page(low: i64, high: i64, value: i64, least: i64, greatest: i64, left_open: bool, right_open: bool)
    requires
        low <= value <= high,
        least <= value <= greatest,
        left_open ==> least < value,
        right_open ==> value < greatest,
{
    let left = if high < least { Ordering::Less } else if high == least { Ordering::Equal } else { Ordering::Greater };
    let right = if low < greatest { Ordering::Less } else if low == greatest { Ordering::Equal } else { Ordering::Greater };
    let lower = if left_open { Limit::Excluded(Some(left)) } else { Limit::Included(Some(left)) };
    let upper = if right_open { Limit::Excluded(Some(right)) } else { Limit::Included(Some(right)) };
    let keep = overlaps(Held::Within(upper, lower));
    assert(keep);
}

/// A missing comparison excludes nothing on its own and leaves the other endpoint in force.
fn incomparable_ends_do_not_separate(edge: Limit) {
    let left = overlaps(Held::Within(edge, Limit::Unbounded));
    let right = overlaps(Held::Within(Limit::Unbounded, edge));
    let left_closed = overlaps(Held::Within(edge, Limit::Included(None)));
    let left_open = overlaps(Held::Within(edge, Limit::Excluded(None)));
    let right_closed = overlaps(Held::Within(Limit::Included(None), edge));
    let right_open = overlaps(Held::Within(Limit::Excluded(None), edge));
    assert(left_closed == left && left_open == left);
    assert(right_closed == right && right_open == right);
}

/// A column the summary counts as empty holds no value of any kind.
pub fn an_empty_column_holds_nothing(recorded: bool, records_some: bool, bounds: Option<(u64, u64)>) {
    let held = kind_held(true, recorded, records_some, bounds);
    assert(held matches Held::Absent);
}

/// A recorded kind with bounds holds exactly its bounds.
pub fn a_recorded_kind_holds_its_bounds(records_some: bool, low: u64, high: u64) {
    let held = kind_held(false, true, records_some, Some((low, high)));
    assert(held == Held::Within(low, high));
}

/// A recorded kind without bounds is unbounded, never absent.
pub fn a_recorded_kind_without_bounds_is_unbounded(records_some: bool) {
    let held = kind_held::<u64>(false, true, records_some, None);
    assert(held matches Held::Unbounded);
}

/// A kind the summary omits beside a kind it records is absent from the page.
pub fn an_omitted_kind_beside_a_recorded_one_is_absent(bounds: Option<(u64, u64)>) {
    let held = kind_held(false, false, true, bounds);
    assert(held matches Held::Absent);
}

/// A summary that records no kind bounds nothing, so it excludes nothing.
pub fn a_summary_recording_no_kind_bounds_nothing(bounds: Option<(u64, u64)>) {
    let held = kind_held(false, false, false, bounds);
    assert(held matches Held::Unbounded);
}

/// The answer is absent only for an empty column or an omitted kind beside a recorded one.
pub fn absent_only_where_proved(empty: bool, recorded: bool, records_some: bool, bounds: Option<(u64, u64)>) {
    let held = kind_held(empty, recorded, records_some, bounds);
    if let Held::Absent = held {
        assert(empty || (!recorded && records_some));
    }
}

}
