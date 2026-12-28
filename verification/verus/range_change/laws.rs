// What a page tells of the requested ranges, whatever its caller reads. `collect_touches` calls the functions named here.
use crate::key_bounds::KeyBounds;
use crate::range_change::{Removed, RowErase, SeriesEdit, puts_range_again, requested, tells_series};
use crate::{birth::{FeedKey, feed_key}, selection::valid};
use vstd::prelude::*;

verus! {

/// Once a database has its feed key, a successor's name cannot change its routing.
fn birth_is_stable(input: &[u8], parent: &[u8; 16], child: &[u8; 16]) {
    let key = feed_key(input, parent);
    let inherited = feed_key(key, child);
    assert(inherited@ == key@);
    let unbounded = valid(KeyBounds { low: inherited, high: None });
    assert(unbounded == (input@.len() <= 64));
    let (low, _) = crate::selection::own(KeyBounds { low: inherited, high: None });
    let owned = FeedKey::new(low);
    assert((owned is Some) == unbounded);
    if let Some(admitted) = owned {
        let borrowed = admitted.as_bytes();
        assert(borrowed@ == key@);
        let stored = admitted.into_bytes();
        assert(stored@ == key@);
    }
}

/// For admitted intervals the overlap test is exact, including an absent upper bound.
fn overlap_is_exact<'a>(one: KeyBounds<'a>, other: KeyBounds<'a>) {
    if !valid(one) || !valid(other) { return; }
    let overlap = one.meets(other);
    let shared = one.shared(other);
    if let Some(both) = shared {
        let proper = both.is_proper();
        assert(proper);
        assert(both.holds(both.low@));
        assert(one.holds(both.low@) && other.holds(both.low@));
        assert(overlap);
    } else if overlap {
        proof {
            let key = choose|key: Seq<u8>| #[trigger] one.holds(key) && other.holds(key);
            assert(one.holds(key) && other.holds(key));
            assert(false);
        }
    }
    assert(overlap == (shared is Some));
}

/// The returned owned interval routes exactly the keys shared by the two admitted inputs.
fn owned_overlap<'a>(one: KeyBounds<'a>, other: KeyBounds<'a>, key: &[u8]) {
    if !valid(one) || !valid(other) { return; }
    let left = one.contains(key);
    let right = other.contains(key);
    if let Some(both) = one.shared(other) {
        let (start, end) = crate::selection::own(both);
        let high = match &end { Some(stop) => Some(stop.as_slice()), None => None };
        let opened = KeyBounds { low: start.as_slice(), high };
        assert(opened.low@ == both.low@ && opened.stop_bytes() == both.stop_bytes());
        assert(opened.proper());
        let admitted = valid(opened);
        assert(admitted);
        let routed = opened.contains(key);
        assert(opened.holds(key@) == both.holds(key@));
        assert(routed == (left && right));
    } else {
        assert(!(left && right));
    }
}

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
