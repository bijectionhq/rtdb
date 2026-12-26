//! A scoped feed compares retained batches in raw coordinates and cursors in projected coordinates.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
