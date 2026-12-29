use core::cmp::Ordering;
use vstd::prelude::*;

use crate::interval_step::{all_end_before, further, reached, selects, Told, Touch};

verus! {

pub open spec fn compared(a: int, b: int) -> Ordering {
    if a < b { Ordering::Less } else if a > b { Ordering::Greater } else { Ordering::Equal }
}

/// How the key lies to a bound, which is absent where the interval is open.
pub open spec fn lies(key: int, bound: Option<i64>) -> Option<Ordering> {
    match bound { None => None, Some(at) => Some(compared(key, at as int)) }
}

pub open spec fn holds(start: Option<i64>, end: Option<i64>, key: int) -> bool {
    (start is None || key > start->0) && (end is None || key <= end->0)
}

/// Whether no end of the part lies past the furthest one that the node keeps.
pub open spec fn covers(most: Option<i64>, end: Option<i64>) -> bool {
    most is None || (end is Some && end->0 <= most->0)
}

/// A part of the index that a probe skips by its furthest end has no interval that holds the key.
pub(crate) fn a_skipped_part_holds_no_key(key: i64, start: Option<i64>, end: Option<i64>, most: Option<i64>, to_end: Option<Ordering>)
    requires covers(most, end), to_end == lies(key as int, most),
{
    let out = all_end_before(to_end);
    assert(out ==> !holds(start, end, key as int));
}

/// A node is found exactly if its interval holds the key, and what starts no earlier is skipped only if none of it does.
pub(crate) fn a_node_is_found_by_its_keys(
    key: i64, start: Option<i64>, end: Option<i64>, next: i64, last: Option<i64>, to_start: Option<Ordering>, to_end: Option<Ordering>,
)
    requires to_start == lies(key as int, start), to_end == lies(key as int, end), start is None || start->0 <= next,
{
    let out = reached(to_start, to_end);
    assert(out.here == holds(start, end, key as int));
    assert(!out.later ==> !holds(Some(next), last, key as int));
}

/// The end that is kept of two covers both.
pub(crate) fn the_kept_end_covers_both(held: Option<i64>, child: Option<i64>, ends: Option<Ordering>)
    requires ends == (if held is None || child is None { None } else { lies(held->0 as int, child) }),
{
    let out = further(ends);
    assert(out is Held ==> covers(held, held) && covers(held, child));
    assert(out is Child ==> covers(child, held) && covers(child, child));
}

pub(crate) fn the_first_router_touch_selects_both_sets() {
    let out = selects(Touch::Router, Told::default());
    assert(out.whole && out.place);
}

/// A place that changes after its router selects the witnesses of the whole table as well.
pub(crate) fn a_router_hides_no_place(routed: bool) {
    let out = selects(Touch::Place, Told { all: false, whole: false, routed });
    assert(out.whole && out.place);
}

}
