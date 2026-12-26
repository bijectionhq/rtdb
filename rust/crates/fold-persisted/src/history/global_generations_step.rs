//! Named global key ordering, version admission and definition visibility.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn key_fits(size: usize, limit: usize) -> bool { 0 < size <= limit }

pub open spec fn follows(previous_less: Option<bool>) -> bool {
    previous_less != Some(false)
}

pub open spec fn starts(first: Option<u64>) -> bool {
    first matches Some(v) && v > 0
}

pub open spec fn reached(position: u64, through: u64) -> bool { position <= through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key_fits(size, limit),
))]
pub(crate) fn key_width(size: usize, limit: usize) -> bool {
    size != 0 && size <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (key_fits(size, limit) && follows(previous_less)),
))]
pub(crate) fn ordered_key(size: usize, limit: usize, previous_less: Option<bool>) -> bool {
    key_width(size, limit) && match previous_less {
        Some(less) => less,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (keys > 0),
))]
pub(crate) fn has_entries(keys: usize) -> bool {
    keys != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> starts(first),
))]
pub(crate) fn first_generation(first: Option<u64>) -> bool {
    match first {
        Some(version) => version > 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordered && starts(first)),
))]
pub(crate) fn can_start(ordered: bool, first: Option<u64>) -> bool {
    ordered && first_generation(first)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining > 0),
))]
pub(crate) fn keep_line(remaining: usize) -> bool {
    remaining > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reached(position, through),
))]
pub(crate) fn definition_reached(position: u64, through: u64) -> bool {
    position <= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !dropped,
))]
pub(crate) fn live_definition(dropped: bool) -> bool {
    !dropped
}
