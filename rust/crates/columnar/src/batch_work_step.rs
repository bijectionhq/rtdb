//! Shared cancellation cadence, nested cursor stack budget and Arrow refusal routing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn boundary(index: int) -> bool { index % 1024 == 0 }

pub open spec fn bytes(kib: int) -> int { kib * 1024 }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArrowFailure<C> {
    Offset(C, usize),
    Invalid(C),
}

/// Keep the overflowing offset with the limit code, even when the offset is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match offset {
        Some(n) => ArrowFailure::Offset(overflow, n),
        None => ArrowFailure::Invalid(invalid),
    },
))]
pub(crate) fn arrow_failure<C>(offset: Option<usize>, overflow: C, invalid: C) -> ArrowFailure<C> {
    match offset {
        Some(offset) => ArrowFailure::Offset(overflow, offset),
        None => ArrowFailure::Invalid(invalid),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1024))]
fn check_stride() -> usize {
    1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == index % 1024, out < 1024))]
fn row_in_stride(index: usize) -> usize {
    index % check_stride()
}

/// Check before processing the first item of each block, including the first block.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (index % 1024 == 0),
    out == boundary(index as int),
))]
pub(crate) fn check_due(index: usize) -> bool {
    row_in_stride(index) == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bytes(kib as int)))]
fn stack_bytes(kib: u16) -> usize {
    kib as usize * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bytes(512)))]
fn red_zone() -> usize {
    stack_bytes(512)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bytes(2048)))]
fn growth_size() -> usize {
    stack_bytes(2048)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == bytes(512),
    out.1 == bytes(2048),
    out.1 == 4 * out.0,
))]
pub(crate) fn nested_stack() -> (usize, usize) {
    (red_zone(), growth_size())
}
