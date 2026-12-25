//! Laws of the instants that staged edits displaced, over the functions that decide them.

use crate::displaced::within;
use crate::masks::{Range, Ranges, Start, apart, held, judge, last_begun, sooner, taken_in};
use vstd::prelude::*;

verus! {

/// Between two steps of an edit: the ranges that are put down and the one in hand displace what they have to.
pub(crate) open spec fn owed(ranges: Ranges, range: (i64, i64), displaced: spec_fn(i64) -> bool) -> bool {
    &&& apart(ranges)
    &&& range.0 <= range.1
    &&& forall|at: i64| #[trigger] displaced(at) == (held(ranges, at) || within(Some(range), at))
}

pub(crate) open spec fn without(ranges: Ranges, gone: (i64, i64)) -> Ranges { |a: (i64, i64)| ranges(a) && a != gone }

pub(crate) open spec fn along_with(ranges: Ranges, new: (i64, i64)) -> Ranges { |a: (i64, i64)| ranges(a) || a == new }

/// STAGED-MASKS-1: an edit displaces its extent and brings no displaced instant back. Each range that it takes in stays
/// displaced in the greater one, and what is put down in the end stands apart from the rest.
fn an_edit_brings_nothing_back(
    range: Range, nearest: Option<Range>, Ghost(ranges): Ghost<Ranges>, Ghost(displaced): Ghost<spec_fn(i64) -> bool>,
)
    requires owed(ranges, range, displaced), last_begun(ranges, range.1, nearest),
{
    match taken_in(range, nearest) {
        Some(whole) => proof {
            let gone = nearest->Some_0;
            let left = without(ranges, gone);
            assert(ranges(gone));
            assert(apart(left)) by {
                assert forall|a: (i64, i64)| #[trigger] left(a) implies a.0 <= a.1 by { assert(ranges(a)); }
                assert forall|a: (i64, i64), b: (i64, i64)| #[trigger] left(a) && #[trigger] left(b) && a != b
                    implies crate::masks::clear(a, b) by { assert(ranges(a) && ranges(b)); }
            }
            assert forall|at: i64| #[trigger] displaced(at) == (held(left, at) || within(Some(whole), at)) by {
                if held(ranges, at) {
                    let a = choose|a: (i64, i64)| #[trigger] ranges(a) && within(Some(a), at);
                    if a != gone { assert(left(a)); } else { assert(within(nearest, at)); }
                }
                if held(left, at) {
                    let a = choose|a: (i64, i64)| #[trigger] left(a) && within(Some(a), at);
                    assert(ranges(a));
                }
                assert(within(nearest, at) ==> held(ranges, at));
            }
            assert(owed(left, whole, displaced));
        },
        None => proof {
            let all = along_with(ranges, range);
            assert(apart(all)) by {
                assert forall|a: (i64, i64)| #[trigger] all(a) implies a.0 <= a.1 by { if a != range { assert(ranges(a)); } }
                assert forall|a: (i64, i64), b: (i64, i64)| #[trigger] all(a) && #[trigger] all(b) && a != b
                    implies crate::masks::clear(a, b) by {
                    if a != range { assert(ranges(a)); }
                    if b != range { assert(ranges(b)); }
                }
            }
            assert forall|at: i64| #[trigger] displaced(at) == held(all, at) by {
                if held(ranges, at) {
                    let a = choose|a: (i64, i64)| #[trigger] ranges(a) && within(Some(a), at);
                    assert(all(a));
                }
                if within(Some(range), at) { assert(all(range)); }
                if held(all, at) {
                    let a = choose|a: (i64, i64)| #[trigger] all(a) && within(Some(a), at);
                    if a != range { assert(ranges(a)); }
                }
            }
        },
    }
}

/// The first start of `starts` that a walk of the window meets and no edit displaced.
pub(crate) open spec fn first_shown(
    starts: spec_fn(i64) -> bool, ranges: Ranges, window: Option<(i64, i64)>, reverse: bool, found: Option<i64>,
) -> bool {
    match found {
        Some(at) => within(window, at) && starts(at) && !held(ranges, at)
            && forall|other: i64| #[trigger] starts(other) && within(window, other) && !held(ranges, other) && other != at
                ==> sooner(reverse, at, other),
        None => forall|other: i64| #[trigger] starts(other) && within(window, other) ==> held(ranges, other),
    }
}

/// STAGED-MASKS-2: a walk that passes a displaced start still comes to the first start that it may show, and shows no other.
fn a_walk_passes_only_displaced_starts(
    nearest: Option<Range>, at: i64, lo: i64, hi: i64, reverse: bool,
    Ghost(ranges): Ghost<Ranges>, Ghost(starts): Ghost<spec_fn(i64) -> bool>, Ghost(found): Ghost<Option<i64>>,
)
    requires
        apart(ranges),
        last_begun(ranges, at, nearest),
        lo <= at <= hi,
        starts(at),
        forall|other: i64| #[trigger] starts(other) && lo <= other <= hi && other != at ==> sooner(reverse, at, other),
{
    match judge(nearest, at, lo, hi, reverse) {
        Start::Shown => proof { assert(first_shown(starts, ranges, Some((lo, hi)), reverse, Some(at))); },
        Start::Displaced(rest) => proof {
            assert(held(ranges, at));
            if first_shown(starts, ranges, rest, reverse, found) {
                if let Some(shown) = found { assert(within(rest, shown)); }
                assert(first_shown(starts, ranges, Some((lo, hi)), reverse, found));
            }
        },
    }
}

}
