//! RTDBAF01 byte offsets shared by the reader and writer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const HEADER: usize = 16;
pub(super) const ENTRY: usize = 16;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: aligned_frame = RTDB.Read.AlignedFrame.advance
pub open spec fn aligned_spec(stop: nat) -> nat {
    (stop + 7) / 8 * 8
}

// lean-link: aligned_frame = RTDB.Read.AlignedFrame.directory
pub open spec fn payload_spec(count: nat) -> nat {
    16 + 16 * count
}

// lean-link: aligned_frame = RTDB.Read.AlignedFrame.epochFits
pub open spec fn epoch_end_spec(start: nat, limit: nat) -> bool {
    start + 8 <= limit
}
}

/// Advance by exactly the padding of RTDB.Read.AlignedFrame.advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> n as int + 7 <= usize::MAX,
        out matches Some(next) ==> {
            &&& next == aligned_spec(n as nat)
            &&& next as int == n as int + (8 - n as int % 8) % 8
            &&& next % 8 == 0
            &&& n <= next < n as int + 8
        },
))]
pub(super) fn aligned(n: usize) -> Option<usize> {
    let rounded = n.checked_add(7)?;
    Some(rounded - rounded % 8)
}

/// A directory must fit both the host and a wire offset.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (16 + 16 * count as int <= usize::MAX && 16 + 16 * count as int <= u32::MAX),
        out matches Some(start) ==> start == payload_spec(count as nat),
        out matches Some(start) ==> start as int == 16 + 16 * count as int,
))]
pub(super) fn payload(count: usize) -> Option<usize> {
    let start = count.checked_mul(ENTRY)?.checked_add(HEADER)?;
    if start > u32::MAX as usize { None } else { Some(start) }
}

/// Space for a complete epoch word, including one ending exactly at the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start as int + 8 <= limit,
        out is Some <==> epoch_end_spec(start as nat, limit as nat),
        out matches Some(end) ==> end as int == start as int + 8,
))]
pub(super) fn epoch_end(start: usize, limit: usize) -> Option<usize> {
    let end = start.checked_add(8)?;
    if end > limit { None } else { Some(end) }
}

/// Alignment slack consumes allocation space but is outside the wire frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (size <= u32::MAX && size as int + 7 <= usize::MAX),
        out matches Some(needed) ==> needed as int == size as int + 7,
))]
pub(super) fn capacity(size: usize) -> Option<usize> {
    if size > u32::MAX as usize { return None; }
    size.checked_add(7)
}
