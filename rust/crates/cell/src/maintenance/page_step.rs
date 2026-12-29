//! How the walk over a shard of the due queue goes on after one page.
//!
//! A listing shows the shard page by page, while others arm and end dues in it. What it did not show has to be found by the
//! next listing, and the earliest time of the shard is known only from a listing that nothing changed under.
//! `verification/verus/due_walk` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Keep the first page's revision until the listing ends, even across a second change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        first is None ==> out == (current, false),
        first matches Some(start) ==> out.0 == start,
        out.1 <==> out.0 != current,
))]
pub(crate) fn listing_revision(first: Option<u64>, current: u64) -> (u64, bool) {
    match first {
        Some(start) => (start, start != current),
        None => (current, false),
    }
}

/// Even an unreadable time contributes to the minimum, so a stray key cannot hide a due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        out > 0 ==> parsed == Some(out),
        parsed matches Some(at) ==> at > 0 ==> out == at,
))]
pub(crate) fn indexed_time(parsed: Option<i64>) -> i64 {
    match parsed {
        Some(at) if at > 0 => at,
        _ => 0,
    }
}

/// The earlier one of `at` and the earliest time seen `before`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= at,
        before.is_some() ==> out <= before.unwrap(),
        out == at || before == Some(out),
))]
pub(crate) fn earliest(before: Option<i64>, at: i64) -> i64 {
    match before {
        Some(before) => if before < at { before } else { at },
        None => at,
    }
}

/// Whether the shard is listed once more. `beyond`: more is announced than one page looks at. `later`: this is not the first
/// page of its listing. `revised`: the shard changed since that first page. `announced`: an announcement stands that can be
/// published, and its key can lie behind this page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        beyond ==> out,
        later && (revised || announced) ==> out,
        !beyond && !later ==> !out,
        !beyond && !revised && !announced ==> !out,
))]
pub(crate) fn lists_again(beyond: bool, later: bool, revised: bool, announced: bool) -> bool {
    beyond || (later && (revised || announced))
}

/// Whether the listing gives the shard a new earliest time. `ended`: this was its last page. `revised`: the shard changed since
/// its first page. `held` is the time that the shard has now, and `found` the one of the listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ended && !revised && held != found,
))]
pub(crate) fn writes_minimum(ended: bool, revised: bool, held: Option<i64>, found: Option<i64>) -> bool {
    let same = match (held, found) {
        (Some(held), Some(found)) => held == found,
        (None, None) => true,
        _ => false,
    };
    ended && !revised && !same
}

#[test]
fn a_changed_listing_keeps_its_first_revision_and_cannot_replace_the_minimum() {
    let (first, changed) = listing_revision(None, 7);
    assert_eq!((first, changed), (7, false));
    let (next, changed) = listing_revision(Some(first), 8);
    assert_eq!((next, changed), (7, true));
    let (last, changed) = listing_revision(Some(next), 8);
    assert_eq!((last, changed), (7, true));
    assert!(!writes_minimum(true, changed, Some(1), Some(2)));
    assert!(!writes_minimum(true, false, None, None));
    assert_eq!(earliest(Some(9), indexed_time(None)), 0);
    assert_eq!(indexed_time(Some(i64::MIN)), 0);
    assert_eq!(indexed_time(Some(i64::MAX)), i64::MAX);
}

#[test]
fn a_page_keeps_the_earliest_time_and_asks_again_for_what_it_missed() {
    assert_eq!([earliest(None, 7), earliest(Some(3), 7), earliest(Some(9), 7)], [7, 3, 7]);
    assert!(lists_again(true, false, false, true) && lists_again(false, true, true, false) && lists_again(false, true, false, true));
    assert!(!lists_again(false, false, true, true) && !lists_again(false, true, false, false));
    assert!(writes_minimum(true, false, Some(1), None) && !writes_minimum(true, false, Some(1), Some(1)));
    assert!(!writes_minimum(false, false, Some(1), Some(2)) && !writes_minimum(true, true, Some(1), Some(2)));
}
