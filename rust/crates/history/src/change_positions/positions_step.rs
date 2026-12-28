//! The prefixes that hold one hash, how often a position is posted, and which windows still hold receipts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn width(level: u32) -> u32 {
    if level < 8 { (level * 4) as u32 } else { 32 }
}

pub(crate) open spec fn block(hash: u32, bits: u32) -> u32 {
    (((hash as u64) >> bits) << bits) as u32
}

pub(crate) open spec fn added(count: usize) -> usize {
    if count < usize::MAX { (count + 1) as usize } else { count }
}

pub(crate) open spec fn left(count: usize) -> Option<usize> {
    if count <= 1 { None } else { Some((count - 1) as usize) }
}
}

/// One prefix for each radix-16 digit, and the one that holds every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 9))]
pub(crate) fn levels() -> u32 {
    9
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(level), out <= 32,
))]
pub(crate) fn suffix_bits(level: u32) -> u32 {
    if level < 8 { level * 4 } else { 32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bits <= 32,
    ensures out == block(hash, bits),
))]
pub(crate) fn block_start(hash: u32, bits: u32) -> u32 {
    (((hash as u64) >> bits) << bits) as u32
}

/// The start of the block at `level` that holds `hash`, and the width of its suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == block(hash, width(level)), out.1 == width(level),
))]
pub(crate) fn prefix_at(hash: u32, level: u32) -> (u32, u32) {
    let bits = suffix_bits(level);
    (block_start(hash, bits), bits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == added(count)))]
pub(crate) fn posted(count: usize) -> usize {
    if count < usize::MAX { count + 1 } else { count }
}

/// The count after one posting is gone. Nothing when that was the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left(count)))]
pub(crate) fn remaining(count: usize) -> Option<usize> {
    if count <= 1 { None } else { Some(count - 1) }
}

/// A window that starts past the last receipt to read holds none. An open window has no start to compare.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> beyond == Some(true)))]
pub(crate) fn passed(beyond: Option<bool>) -> bool {
    match beyond {
        Some(past) => past,
        None => false,
    }
}

/// Streams are merged in receipt order, so only the last delivery can repeat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    repeated ==> out is None && *final(last) == *old(last),
    !repeated ==> out == Some(position) && *final(last) == Some(position),
))]
pub(super) fn deliver<P: Copy>(last: &mut Option<P>, position: P, repeated: bool) -> Option<P> {
    if repeated { return None; }
    *last = Some(position);
    Some(position)
}
