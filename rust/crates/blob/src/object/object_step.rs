//! Provider page limits, CRC32C encoding and read response framing.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Seen {
    Duplicate,
    Child,
    Unreadable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn named_end(length: bool, chunked: bool) -> bool {
    length || chunked
}

pub open spec fn whole(has_range: bool, names_end: bool) -> bool {
    !has_range && names_end
}

pub open spec fn expected_status(status: u16, ranged: bool) -> bool {
    status == if ranged { 206u16 } else { 200u16 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires requested > 0, maximum > 0,
    ensures
        out == (requested <= maximum),
))]
pub(crate) fn requested_page_fits(requested: usize, maximum: usize) -> bool {
    requested <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit > 0,
    ensures
        out == (index >= limit),
))]
pub(crate) fn beyond_page(index: usize, limit: usize) -> bool {
    index >= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Duplicate) == twice,
        (out is Child) == (!twice && named),
        (out is Unreadable) == (!twice && !named),
))]
pub(crate) fn entry_kind(twice: bool, named: bool) -> Seen {
    if twice { Seen::Duplicate } else if named { Seen::Child } else { Seen::Unreadable }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (crc ^ (byte as u32)),
))]
pub(crate) fn crc_inject(crc: u32, byte: u8) -> u32 {
    crc ^ (byte as u32)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if (crc & 1u32) == 1 { (crc >> 1) ^ 0x82F6_3B78u32 } else { crc >> 1 },
))]
pub(crate) fn crc_round(crc: u32) -> u32 {
    let shifted = crc >> 1;
    if (crc & 1u32) == 1 { shifted ^ 0x82F6_3B78u32 } else { shifted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!crc),
))]
pub(crate) fn crc_finish(crc: u32) -> u32 {
    !crc
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out[0] == a >> 2, out[1] == (((a & 3u8) << 4) | (b >> 4)),
        out[2] == (((b & 15u8) << 2) | (c >> 6)), out[3] == (c & 63u8),
        out[4] == d >> 2, out[5] == ((d & 3u8) << 4),
))]
pub(crate) fn crc_sextets(a: u8, b: u8, c: u8, d: u8) -> [u8; 6] {
    [a >> 2, ((a & 3) << 4) | (b >> 4), ((b & 15) << 2) | (c >> 6),
     c & 63, d >> 2, (d & 3) << 4]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value < 64,
    ensures
        out as int == if value < 26 { 65 + value as int }
            else if value < 52 { 71 + value as int }
            else if value < 62 { value as int - 4 }
            else if value == 62 { 43 } else { 47 },
))]
pub(crate) fn base64_digit(value: u8) -> u8 {
    if value < 26 { 65 + value }
    else if value < 52 { 97 + (value - 26) }
    else if value < 62 { 48 + (value - 52) }
    else if value == 62 { 43 }
    else { 47 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == named_end(length, chunked),
))]
pub(crate) fn framed(length: bool, chunked: bool) -> bool {
    chunked || length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == whole(has_range, names_end),
))]
pub(crate) fn whole_response(has_range: bool, names_end: bool) -> bool {
    names_end && !has_range
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == expected_status(status, ranged),
))]
pub(crate) fn status_matches(status: u16, ranged: bool) -> bool {
    if ranged { status == 206 } else { status == 200 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!extra && matches_range),
))]
pub(crate) fn range_response(extra: bool, matches_range: bool) -> bool {
    !extra && matches_range
}
