//! Which window a page of the retained Home stream is for, and how far it was applied.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if windows == 1 && tables == 1 { Some(0usize) } else { None },
))]
pub(crate) fn selected_window(windows: usize, tables: usize) -> Option<usize> {
    if tables == 1 && windows == 1 { Some(0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if through <= applied { through } else { applied },
))]
pub(crate) fn applied_top(through: u64, applied: u64) -> u64 {
    if applied < through { applied } else { through }
}

