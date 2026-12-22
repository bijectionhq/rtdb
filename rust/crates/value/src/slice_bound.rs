//! Whether a slice lies inside what it is cut from: the one bounds rule every slicing reader decides by.
//!
//! `start + length <= total`, decided without overflow: a start or a length near `usize::MAX` is refused, never
//! wrapped into range. Arrow slices, retained batch selections, interleaved runs and IPC blocks all slice only after
//! it holds. `verification/verus/slice_bound` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `length` items from `start` lie inside `total` items.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (start as int + length as int <= total as int)))]
pub fn within(start: usize, length: usize, total: usize) -> bool {
    length <= total && start <= total - length
}

#[test]
fn a_slice_fits_only_inside_its_source_and_never_by_wrapping() {
    for (start, length, total, fits) in
        [(0, 0, 0, true), (0, 4, 4, true), (1, 4, 4, false), (4, 0, 4, true), (5, 0, 4, false), (usize::MAX, 2, 8, false), (2, usize::MAX, 8, false)]
    {
        assert_eq!(within(start, length, total), fits);
    }
}
