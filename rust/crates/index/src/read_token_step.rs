//! Widths and payload limits of derived read tokens and held answer addresses.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn framed(payload: int, overhead: int) -> int {
    overhead + payload
}

pub open spec fn fits(bytes: usize, limit: usize) -> bool {
    limit >= bytes
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == database + 8 + purpose,
))]
pub(crate) const fn locator_width(database: u8, purpose: u8) -> usize {
    database as usize + 8 + purpose as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == magic + 2 + tag,
))]
pub(crate) const fn record_overhead(magic: u8, tag: u8) -> usize {
    magic as usize + 2 + tag as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires locator + record <= usize::MAX,
    ensures out == framed(record as int, locator as int),
))]
pub(crate) const fn token_overhead(locator: usize, record: usize) -> usize {
    locator + record
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires payload + overhead <= usize::MAX,
    ensures out == framed(payload as int, overhead as int),
))]
pub(crate) const fn sealed_limit(payload: usize, overhead: usize) -> usize {
    payload + overhead
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 16384,
))]
pub(crate) const fn witness_limit() -> usize {
    16 * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 33554432,
))]
pub(crate) const fn cursor_limit() -> usize {
    32 * 1024 * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(bytes, limit),
))]
pub(crate) fn payload_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes <= width && bytes >= width),
))]
pub(crate) fn handle_width(bytes: usize, width: usize) -> bool {
    bytes == width
}
