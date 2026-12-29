//! Where the next value of an arena goes, and how large its next chunk is.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The least alignment of a chunk.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const LEAST_ALIGN: usize = 16;

/// The least size of the first chunk.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const LEAST_FIRST_CHUNK: usize = 64;

/// The size at which chunks stop growing by themselves.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const LARGEST_CHUNK: usize = 65_536;

#[cfg(verus_keep_ghost)]
verus! {

/// `address` moved up until no bit of `mask` is set in it.
pub(super) open spec fn moved_up(address: int, mask: int) -> int {
    let top = address + mask;
    top - ((top as u64) & (mask as u64))
}

/// The first byte and the end of a value in a chunk at `base` with `used` bytes in use, unless it ends behind `capacity`.
pub(super) open spec fn placed(base: int, used: int, mask: int, size: int, capacity: int) -> Option<(int, int)> {
    let start = moved_up(base + used, mask) - base;
    if base + used + mask > usize::MAX || start + size > capacity { None } else { Some((start, start + size)) }
}

/// The larger of two sizes.
pub(super) open spec fn larger(one: usize, other: usize) -> usize { if one < other { other } else { one } }

}

/// Only an empty layout can use its alignment as an address without backing storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> size == 0,
    out matches Some(address) ==> address == align,
))]
pub(super) fn empty_address(size: usize, align: usize) -> Option<usize> {
    if size == 0 { Some(align) } else { None }
}

/// The bits of `mask` that are set in `address`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == address & mask,
        out <= address,
        out <= mask,
))]
fn bits_over(address: u64, mask: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(address & mask <= address) by (bit_vector);
        assert(address & mask <= mask) by (bit_vector);
    }
    address & mask
}

/// The first byte and the end of a value of `size` bytes in a chunk of `capacity` bytes at `base`, of which `used` are in
/// use. `mask` is the alignment less one. None if the value does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> placed(base as int, used as int, mask as int, size as int, capacity as int) is None,
        out matches Some(place) ==> {
            &&& place.0 == moved_up(base + used, mask as int) - base
            &&& place.1 == place.0 + size
            &&& used <= place.0
            &&& place.0 <= used + mask
            &&& place.1 <= capacity
        },
))]
pub(super) fn place(base: usize, used: usize, mask: usize, size: usize, capacity: usize) -> Option<(usize, usize)> {
    if used > usize::MAX - base {
        return None;
    }
    let current = base + used;
    if mask > usize::MAX - current {
        return None;
    }
    let top = current + mask;
    let over = bits_over(top as u64, mask as u64) as usize;
    let start = top - over - base;
    if start > capacity || size > capacity - start {
        return None;
    }
    Some((start, start + size))
}

/// The size that a chunk is allocated with. No allocation is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == larger(asked, 1)))]
pub(super) fn chunk_size(asked: usize) -> usize {
    if asked == 0 { 1 } else { asked }
}

/// The alignment that a chunk is allocated with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == larger(asked, LEAST_ALIGN)))]
pub(super) fn chunk_align(asked: usize) -> usize {
    if asked < LEAST_ALIGN { LEAST_ALIGN } else { asked }
}

/// The size of the first chunk of an arena.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == larger(asked, LEAST_FIRST_CHUNK)))]
pub(super) fn first_chunk(asked: usize) -> usize {
    if asked < LEAST_FIRST_CHUNK { LEAST_FIRST_CHUNK } else { asked }
}

/// The bytes that a value needs in a chunk of its own wherever the chunk lies, or none where a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> size + align > usize::MAX,
        out matches Some(bytes) ==> bytes == size + align,
))]
pub(super) fn needed(size: usize, align: usize) -> Option<usize> {
    if align > usize::MAX - size { None } else { Some(size + align) }
}

/// The size of the next chunk: that of the plan, or more for a value that needs more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == larger(planned, needed)))]
pub(super) fn wanted(planned: usize, needed: usize) -> usize {
    if planned < needed { needed } else { planned }
}

/// Whether a refused chunk is tried again at the size that the value needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> wanted <= needed))]
fn may_shrink(wanted: usize, needed: usize) -> bool {
    wanted > needed
}

/// Retry only a refused allocation, and only at the smaller size that still covers the layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> refused && needed < wanted,
    out matches Some(bytes) ==> bytes == needed && bytes < wanted,
))]
pub(super) fn retry_size(refused: bool, wanted: usize, needed: usize) -> Option<usize> {
    if refused && may_shrink(wanted, needed) { Some(needed) } else { None }
}

/// The size that is planned for the chunk after one that was planned with `planned` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        2 * planned <= LARGEST_CHUNK ==> out == 2 * planned,
        2 * planned > LARGEST_CHUNK ==> out == LARGEST_CHUNK,
))]
pub(super) fn chunk_after(planned: usize) -> usize {
    if planned <= LARGEST_CHUNK / 2 { planned * 2 } else { LARGEST_CHUNK }
}

/// The sum of a counter and what is added to it, or the largest `usize` where the sum lies above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        total + more <= usize::MAX ==> out == total + more,
        total + more > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn counted(total: usize, more: usize) -> usize {
    if more <= usize::MAX - total { total + more } else { usize::MAX }
}
