//! Arrow width admission, row validity, field metadata and dense float tags.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn fits(rows: usize) -> bool {
    rows <= i32::MAX
}

pub(crate) open spec fn width_of(rows: usize) -> Option<i32> {
    if fits(rows) { Some(rows as i32) } else { None }
}

pub(crate) open spec fn tag_of(single: bool, singles: i8, doubles: i8) -> i8 {
    if single { singles } else { doubles }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(rows),
))]
pub(crate) fn fits_width(rows: usize) -> bool {
    rows <= i32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width_of(rows),
))]
pub(crate) fn fixed_width(rows: usize) -> Option<i32> {
    if fits_width(rows) { Some(rows as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if floats { Some(kind) } else { None },
))]
pub(crate) fn admitted<T>(kind: T, floats: bool) -> Option<T> {
    if floats { Some(kind) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !null,
))]
pub(crate) fn valid_row(null: bool) -> bool {
    !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_type { Some(id) } else { None },
))]
pub(crate) fn match_tag(same_type: bool, id: i8) -> Option<i8> {
    if same_type { Some(id) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match id { Some(tag) => Ok(tag), None => Err(()) },
))]
pub(crate) fn required_tag(id: Option<i8>) -> Result<i8, ()> {
    match id {
        Some(tag) => Ok(tag),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag_of(single, singles, doubles),
))]
pub(crate) fn component_tag(single: bool, singles: i8, doubles: i8) -> i8 {
    if single { singles } else { doubles }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_type { Ok(array) } else { Err(array) },
))]
pub(crate) fn metadata<T>(array: T, same_type: bool) -> Result<T, T> {
    if same_type { Ok(array) } else { Err(array) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null || float),
))]
pub(crate) fn numeric_leg(null: bool, float: bool) -> bool {
    null || float
}
