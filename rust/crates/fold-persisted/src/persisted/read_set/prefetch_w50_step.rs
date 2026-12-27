//! The first question for a row owns its history and later questions reuse its slot.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn shared_slot(fresh: bool, rows: usize) -> Option<usize> {
    if fresh { None } else { Some((rows - 1) as usize) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows > 0,
    ensures
        out == shared_slot(fresh, rows),
        out.is_none() == fresh,
        out matches Some(row) ==> row < rows && row + 1 == rows,
))]
pub(super) fn reuse_row(fresh: bool, rows: usize) -> Option<usize> {
    if fresh { None } else { Some(rows - 1) }
}
