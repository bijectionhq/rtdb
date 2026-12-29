//! How the pages of the series catalog are cut, and which of them a reader refuses.
//!
//! `verification/verus/w39_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn held(count: usize, most: usize) -> bool { 1 <= count <= most }

/// A register chunk stands before every value, and only the last one may be short.
pub(super) open spec fn in_place(full: bool, values: usize) -> bool { full && values == 0 }

}

/// Whether a node has something in it and is no wider than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held(count, most)))]
pub(super) fn is_filled(count: usize, most: usize) -> bool {
    count >= 1 && count <= most
}

/// A metadata page may occupy exactly its byte budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(bytes <= width)))]
pub(super) fn exceeds_width(bytes: usize, width: usize) -> bool {
    bytes > width
}

/// Whether a page takes no further item.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires items <= most,
    ensures out <==> !(items < most),
))]
pub(super) fn is_full(items: usize, most: usize) -> bool {
    items == most
}

/// Whether the pages of a level still need one above them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pages >= 2))]
pub(super) fn needs_level(pages: usize) -> bool {
    pages > 1
}

/// Whether a reader takes a page: none twice, and none below `most` levels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first_time && depth <= most))]
pub(super) fn may_open(first_time: bool, depth: usize, most: usize) -> bool {
    first_time && depth <= most
}

/// The bytes that a reader holds once it has read `more`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if held + more <= usize::MAX { held + more } else { usize::MAX as int },
))]
pub(super) fn held_with(held: usize, more: usize) -> usize {
    if held > usize::MAX - more { usize::MAX } else { held + more }
}

/// Takes the next chunk of the register, of `length` bytes, and says whether it was a full one. None where it is misplaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> in_place(full, values),
    out matches Some(next) ==> next == (length == most),
))]
pub(super) fn after_chunk(full: bool, values: usize, length: usize, most: usize) -> Option<bool> {
    if full && values == 0 { Some(length == most) } else { None }
}

/// A further record chunk can follow only a whole number of chunks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires chunk > 0,
    ensures out <==> bytes % chunk == 0,
))]
pub(super) fn may_append_record(bytes: usize, chunk: usize) -> bool {
    bytes % chunk == 0
}

/// The bits of byte `index` retained in a high-bit radix prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        depth <= 8 * index ==> out == 0,
        depth >= 8 * index + 8 ==> out == 255,
        8 * index < depth < 8 * index + 8 ==> out == (255u8 << ((8 * index + 8 - depth) as u32)),
))]
pub(super) fn prefix_mask(depth: u16, index: u16) -> u8 {
    let first = index as u32 * 8;
    let end = depth as u32;
    if end <= first { 0 } else if end >= first + 8 { 255 } else { 255u8 << (first + 8 - end) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    empty ==> out == 0,
    !empty ==> out == charge,
))]
pub(super) fn resident_bytes(empty: bool, charge: usize) -> usize {
    if empty { 0 } else { charge }
}

/// A short part may terminate either a record or a value directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> last || length == width,
))]
pub(super) fn accepts_part(last: bool, length: usize, width: usize) -> bool {
    last || matches!(after_chunk(true, 0, length, width), Some(true))
}

/// The first part already owns its buffer. Reserve full interior parts and the actual tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if middle * width + tail > usize::MAX { usize::MAX as int } else { middle * width + tail },
))]
pub(super) fn overflow_room(middle: usize, width: usize, tail: usize) -> usize {
    held_with(middle.saturating_mul(width), tail)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if 2 * bytes > usize::MAX { usize::MAX as int } else { 2 * bytes },
))]
pub(super) fn patch_charge(bytes: usize) -> usize {
    held_with(bytes, bytes)
}

/// Only resident bytes carry forward. The current scratch space must also fit at this step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == if prior + resident > usize::MAX { usize::MAX as int } else { prior + resident },
    out.1 as int == if prior + resident + scratch > usize::MAX { usize::MAX as int } else { prior + resident + scratch },
))]
pub(super) fn read_charge(prior: usize, resident: usize, scratch: usize) -> (usize, usize) {
    let held = held_with(prior, resident);
    (held, held_with(held, scratch))
}

/// Overflow records count bytes, while directories count page references.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if count * width > usize::MAX { usize::MAX as int } else { count * width },
))]
pub(super) fn buffer_bytes(count: usize, width: usize) -> usize {
    count.saturating_mul(width)
}

/// The directory retains five references per page in addition to its fixed charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if 2048 + 5 * (pages * width) > usize::MAX { usize::MAX as int }
        else { 2048 + 5 * (pages * width) },
))]
pub(super) fn directory_charge(pages: usize, width: usize) -> usize {
    let bytes = buffer_bytes(pages, width);
    held_with(2048, bytes.saturating_mul(5))
}
