//! A scoped feed compares retained batches in raw coordinates and cursors in projected coordinates.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: feed_delivery
pub(super) enum ScopedErase {
    Beyond,
    Stop(u64),
    Expired,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: feed_delivery = RTDB.Read.FeedPage.scopedWindow
pub(super) open spec fn scoped_window(raw: u64, floor: u64, projected: u64, after: u64, upper: u64) -> bool {
    floor < raw && after < projected && projected <= upper
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.eraseAt
pub(super) open spec fn erase_at_spec(raw: u64, projected: u64, upper: u64, descending: bool) -> ScopedErase {
    if upper < projected { ScopedErase::Beyond }
    else if descending { ScopedErase::Expired }
    else { ScopedErase::Stop(raw) }
}
}

/// Clip in the reader's coordinates, but stop the ascending batch scan in raw coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == erase_at_spec(raw, projected, upper, descending),
    out is Expired <==> descending && projected <= upper,
    out == ScopedErase::Stop(raw) <==> !descending && projected <= upper,
))]
pub(super) fn erase_at(raw: u64, projected: u64, upper: u64, descending: bool) -> ScopedErase {
    if projected > upper { return ScopedErase::Beyond; }
    if descending { ScopedErase::Expired } else { ScopedErase::Stop(raw) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == scoped_window(raw, floor, projected, after, upper),
    out <==> floor < raw && after < projected <= upper,
))]
pub(super) fn in_page(raw: u64, floor: u64, projected: u64, after: u64, upper: u64) -> bool {
    raw > floor && projected > after && projected <= upper
}

/// A descending page leaves the last group above the remaining interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !descending ==> out == last,
    descending && last == 0 ==> out == 0,
    descending && last > 0 ==> out + 1 == last,
))]
pub(super) fn resume_at(last: u64, descending: bool) -> u64 {
    if descending && last > 0 { last - 1 } else { last }
}

#[cfg(test)]
#[test]
fn raw_retention_and_projected_resume_are_independent() {
    assert!(!in_page(50, 50, 3, 2, 3));
    assert!(!in_page(51, 50, 2, 2, 3));
    assert!(in_page(51, 50, 3, 2, 3));
    assert!(!in_page(52, 50, 4, 2, 3));
    assert_eq!(resume_at(0, true), 0);
    assert_eq!(resume_at(3, true), 2);
    assert_eq!(resume_at(u64::MAX, false), u64::MAX);
}

#[cfg(test)]
#[test]
fn erase_at_the_projected_end_stops_before_its_raw_batch() {
    assert_eq!(erase_at(51, 3, 3, false), ScopedErase::Stop(51));
    assert_eq!(erase_at(51, 3, 3, true), ScopedErase::Expired);
    for descending in [false, true] {
        assert_eq!(erase_at(51, 3, 2, descending), ScopedErase::Beyond);
    }
}
