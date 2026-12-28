//! Bounds and representation choices for the plain diagnostic projection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn child(depth: usize) -> Option<usize> {
    if depth <= 128 { Some((depth + 1) as usize) } else { None }
}

pub open spec fn arity(tagged: bool) -> usize {
    if tagged { 3 } else { 2 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entries > 0),
))]
pub(crate) fn include_context(entries: usize) -> bool {
    entries > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes != 0),
))]
pub(crate) fn include_code(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == child(depth),
))]
pub(crate) fn child_depth(depth: usize) -> Option<usize> {
    if depth <= 128 { Some(depth + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fields == arity(tagged)),
))]
pub(crate) fn wrapper_size(fields: usize, tagged: bool) -> bool {
    fields == if tagged { 3 } else { 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (items == 2),
))]
pub(crate) fn entry_size(items: usize) -> bool {
    items == 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index != 0),
))]
pub(crate) fn needs_separator(index: usize) -> bool {
    index != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_type),
))]
pub(crate) fn plain_object(has_type: bool) -> bool {
    !has_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (text_keys == entries),
))]
pub(crate) fn project_map(entries: usize, text_keys: usize) -> bool {
    text_keys == entries
}
