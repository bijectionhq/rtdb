//! How many regions a filter has, and which bits of one region a key sets.
//!
//! `verification/verus/w30_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The regions of a filter: one for every 32 entries that are begun, and one for a table without entries.
pub open spec fn regions(entries: int) -> int { if entries <= 0 { 1 } else { (entries - 1) / 32 + 1 } }

/// The bytes of so many regions.
pub open spec fn sized(regions: int) -> int { regions * 64 }

/// The byte in which one bit of eight stands alone.
pub open spec fn lone_bit(at: int) -> u8 {
    if at == 0 { 1 } else if at == 1 { 2 } else if at == 2 { 4 } else if at == 3 { 8 }
    else if at == 4 { 16 } else if at == 5 { 32 } else if at == 6 { 64 } else { 128 }
}

/// The bit that a key sets after `bit`.
pub open spec fn follows(bit: int, stride: int) -> int { (bit % 512 + stride % 512) % 512 }

}

/// The regions of the filter of a table with so many entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == regions(entries as int)))]
pub(super) fn regions_for(entries: u64) -> u64 {
    if entries == 0 { 1 } else { (entries - 1) / 32 + 1 }
}

/// The bytes of a filter. `None` where no memory could hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> sized(regions as int) <= usize::MAX,
    out matches Some(bytes) ==> bytes as int == sized(regions as int),
))]
pub(super) fn filter_bytes(regions: u64) -> Option<usize> {
    if regions <= (usize::MAX / 64) as u64 { Some(regions as usize * 64) } else { None }
}

/// The whole regions that so many bytes hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == bytes as int / 64))]
pub(super) fn regions_in(bytes: usize) -> usize {
    bytes / 64
}

/// Whether a filter has exactly the regions that its entries ask for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes as int == sized(regions as int)))]
pub(super) fn is_filter(bytes: usize, regions: u64) -> bool {
    bytes % 64 == 0 && (bytes / 64) as u64 == regions
}

/// The first byte of the region that a key selects. A filter without regions has none to select.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    regions == 0 ==> out == 0,
    regions > 0 && sized(selector as int % regions as int) <= usize::MAX ==> out as int == sized(selector as int % regions as int),
))]
pub(super) fn region_base(selector: u32, regions: usize) -> usize {
    if regions == 0 { return 0; }
    let index = selector as usize % regions;
    if index <= usize::MAX / 64 { index * 64 } else { usize::MAX }
}

/// The first bit that a key sets in its region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out < 512, out as int == probes as int % 512))]
pub(super) fn first_bit(probes: u32) -> usize {
    (probes % 512) as usize
}

/// The step from one bit of a key to the next. It is odd, so that eight steps meet eight bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out < 512,
    out % 2 == 1,
    out as int / 2 == (probes as int / 65_536) % 512 / 2,
))]
pub(super) fn stride(probes: u32) -> usize {
    let high = probes / 65_536 % 512;
    if high % 2 == 0 { (high + 1) as usize } else { high as usize }
}

/// The next bit of a key in its region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out < 512, out as int == follows(bit as int, stride as int)))]
pub(super) fn next_bit(bit: usize, stride: usize) -> usize {
    (bit % 512 + stride % 512) % 512
}

/// The byte of the filter that holds a bit of the region at `base`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    base + bit as int % 512 / 8 <= usize::MAX ==> out as int == base + bit as int % 512 / 8,
    base + bit as int % 512 / 8 > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn byte_of(base: usize, bit: usize) -> usize {
    let within = bit % 512 / 8;
    if base <= usize::MAX - within { base + within } else { usize::MAX }
}

/// The mask of a bit within its byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lone_bit(bit as int % 8)))]
pub(super) fn mask_of(bit: usize) -> u8 {
    match bit % 8 {
        0 => 1,
        1 => 2,
        2 => 4,
        3 => 8,
        4 => 16,
        5 => 32,
        6 => 64,
        _ => 128,
    }
}

/// Whether a byte of the filter holds the bit of a mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> byte & mask != 0))]
pub(super) fn holds(byte: u8, mask: u8) -> bool {
    byte & mask != 0
}
