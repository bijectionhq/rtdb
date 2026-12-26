//! Orientation and bounded resource charges for geometry normalization.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn clamped(amount: int) -> int {
    if amount > usize::MAX as int { usize::MAX as int } else { amount }
}

pub open spec fn reverse(index: usize, ccw: bool) -> bool { ccw != (index == 0) }

pub open spec fn direction(order: Option<i8>) -> bool { order matches Some(d) && d < 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == direction(order),
))]
pub(crate) fn reverse_line(order: Option<i8>) -> bool {
    match order { Some(d) => d < 0, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reverse(index, ccw),
))]
pub(crate) fn reverse_ring(index: usize, ccw: bool) -> bool {
    ccw != (index == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (planar && positions > 0),
))]
pub(crate) fn orient(planar: bool, positions: usize) -> bool {
    planar && positions != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1 && (slots > 0 ==> out == slots) && (slots == 0 ==> out == 1),
))]
pub(crate) fn log_input(slots: usize) -> usize {
    if slots == 0 { 1 } else { slots }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires log <= 63,
    ensures out == log + 3,
))]
pub(crate) fn scan_factor(log: usize) -> usize {
    log + 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(base + added),
))]
pub(crate) fn combine(base: usize, added: usize) -> usize {
    if added > usize::MAX - base { usize::MAX } else { base + added }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(count * 8),
))]
pub(crate) fn retained_bytes(count: usize) -> usize {
    if count > usize::MAX / 8 { usize::MAX } else { count * 8 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(count * 32),
))]
pub(crate) fn position_bytes(count: usize) -> usize {
    if count > usize::MAX / 32 { usize::MAX } else { count * 32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(count * 256),
))]
pub(crate) fn component_bytes(count: usize) -> usize {
    if count > usize::MAX / 256 { usize::MAX } else { count * 256 }
}

/// Empty members still occupy comparison slots. Each component also takes a traversal step.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(slots * factor + components),
))]
pub(crate) fn scan_steps(slots: usize, factor: usize, components: usize) -> usize {
    combine(slots.saturating_mul(factor), components)
}

/// The three allocations saturate to the same amount as their combined mathematical size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(8 * retained + 32 * positions + 256 * components),
))]
pub(crate) fn workspace_bytes(retained: usize, positions: usize, components: usize) -> usize {
    let points = combine(retained_bytes(retained), position_bytes(positions));
    combine(points, component_bytes(components))
}
