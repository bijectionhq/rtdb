//! Outstanding leave commands. One live guard owns each unit of the count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn raised(count: usize) -> Option<usize> {
    if count < usize::MAX { Some((count + 1) as usize) } else { None }
}

pub open spec fn lowered(count: usize) -> Option<usize> {
    if count > 0 { Some((count - 1) as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(crate) fn initial() -> usize {
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count > 0),
))]
pub(crate) fn pending(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int + count == usize::MAX,
))]
pub(crate) fn remaining(count: usize) -> usize {
    usize::MAX - count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count < usize::MAX),
))]
pub(crate) fn can_ask(count: usize) -> bool {
    remaining(count) > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < usize::MAX,
    ensures out == count + 1,
))]
pub(crate) fn increment(count: usize) -> usize {
    count + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out + 1 == count,
))]
pub(crate) fn decrement(count: usize) -> usize {
    count - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == raised(count),
))]
pub(crate) fn begin(count: usize) -> Option<usize> {
    if can_ask(count) { Some(increment(count)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lowered(count),
))]
pub(crate) fn finish(count: usize) -> Option<usize> {
    if pending(count) { Some(decrement(count)) } else { None }
}
