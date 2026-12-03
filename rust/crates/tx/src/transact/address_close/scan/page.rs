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
