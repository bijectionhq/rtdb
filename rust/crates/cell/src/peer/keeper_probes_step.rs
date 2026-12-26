//! Rank other writers without counting the caller, then decode a keeper roll age.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Selection {
    Skip(u8),
    Ask,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn selected(remaining: u8, local: bool) -> Selection {
    if local { Selection::Skip(remaining) }
    else if remaining == 0 { Selection::Ask }
    else { Selection::Skip((remaining - 1) as u8) }
}

pub(crate) open spec fn parts(millis: u64) -> (u64, u32) {
    ((millis / 1000) as u64, ((millis % 1000) * 1_000_000) as u32)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remaining == 0,
))]
pub(crate) fn at_rank(remaining: u8) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires remaining > 0,
    ensures out + 1 == remaining,
))]
pub(crate) fn skip_other(remaining: u8) -> u8 {
    remaining - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(remaining, false),
))]
pub(crate) fn other(remaining: u8) -> Selection {
    if at_rank(remaining) { Selection::Ask } else { Selection::Skip(skip_other(remaining)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(remaining, local),
))]
pub(crate) fn select_peer(remaining: u8, local: bool) -> Selection {
    if local { Selection::Skip(remaining) } else { other(remaining) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == millis / 1000,
))]
pub(crate) fn seconds(millis: u64) -> u64 {
    millis / 1000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == millis % 1000 && out < 1000,
))]
pub(crate) fn fraction(millis: u64) -> u32 {
    (millis % 1000) as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fraction_ms < 1000,
    ensures out == fraction_ms * 1_000_000 && out < 1_000_000_000,
))]
pub(crate) fn nanos(fraction_ms: u32) -> u32 {
    fraction_ms * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == parts(millis) && out.1 < 1_000_000_000,
))]
pub(crate) fn age(millis: u64) -> (u64, u32) {
    (seconds(millis), nanos(fraction(millis)))
}
