#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SCAN_PAGE_ENTRIES: usize = 32;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (count <= SCAN_PAGE_ENTRIES && (!resumes || (count == SCAN_PAGE_ENTRIES && same_cursor))),
))]
pub(super) fn admits_marker_scan_page(count: usize, resumes: bool, same_cursor: bool) -> bool {
    count <= SCAN_PAGE_ENTRIES && (!resumes || (count == SCAN_PAGE_ENTRIES && same_cursor))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exact_effects && !has_capsule),
))]
pub(super) fn covers_native_contributor(exact_effects: bool, has_capsule: bool) -> bool {
    exact_effects && !has_capsule
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((!resuming || previous_complete) && observed_complete),
))]
pub(super) fn preserves_native_coverage(resuming: bool, previous_complete: bool, observed_complete: bool) -> bool {
    (!resuming || previous_complete) && observed_complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exhausted && complete),
))]
pub(super) fn publishes_native_completion(exhausted: bool, complete: bool) -> bool {
    exhausted && complete
}
