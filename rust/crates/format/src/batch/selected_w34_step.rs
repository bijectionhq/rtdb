//! What the cells of a plain leaf column take, and which of them the column may hold.
//!
//! `verification/verus/w34_c02_steps` mounts this file and `rust/crates/format` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a cell. A null has none.
pub open spec fn width_of(cell: Option<usize>) -> int {
    match cell { Some(bytes) => bytes as int, None => 0 }
}

/// The end of a column that ends at `total`, after one more cell, where an offset of 32 bits reaches it.
pub open spec fn grown(total: int, cell: Option<usize>) -> Option<int> {
    let end = total + width_of(cell);
    if end <= i32::MAX { Some(end) } else { None }
}

}

/// The bytes of a column after one more cell. None where an offset of 32 bits cannot reach their end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> grown(total as int, cell) == Some(end as int),
    out is None ==> grown(total as int, cell) is None,
))]
pub(super) fn payload_after(total: usize, cell: Option<usize>) -> Option<usize> {
    let most = i32::MAX as usize;
    let bytes = match cell {
        Some(bytes) => bytes,
        None => 0,
    };
    if total <= most && bytes <= most - total { Some(total + bytes) } else { None }
}

/// The null cell of a column that takes nulls. A column that takes none has no such cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    nullable ==> out == Some(None::<T>),
    !nullable ==> out is None,
))]
pub(super) fn null_cell<T>(nullable: bool) -> Option<Option<T>> {
    if nullable { Some(None) } else { None }
}

/// Whether a byte count or a list's element count matches its declared fixed width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length as int == width as int))]
pub(super) fn has_width(length: usize, width: i32) -> bool {
    width >= 0 && length == width as usize
}
