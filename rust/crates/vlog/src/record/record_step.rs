//! Where a record of the value log ends, and whether it lies in its segment.
//!
//! `verification/verus/w30_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether `size` bytes at `offset` lie in the first `segment` bytes.
pub(super) open spec fn within(offset: int, size: int, segment: int) -> bool {
    offset + size <= segment
}

}

/// The bytes of a record: its header, its key and its value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header <= 4096,
    ensures out == header + key + value,
))]
pub(super) fn record_size(header: u64, key: u32, value: u32) -> u64 {
    header + key as u64 + value as u64
}

/// Where the record at `offset` ends, or `None` if its segment ends before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> within(offset as int, size as int, segment as int),
    out matches Some(end) ==> end == offset + size,
))]
pub(super) fn record_end(offset: u64, size: u64, segment: u64) -> Option<u64> {
    if offset <= segment && size <= segment - offset { Some(offset + size) } else { None }
}

/// Whether a read of `length` bytes got all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == length))]
pub(super) fn is_whole(count: usize, length: u32) -> bool {
    count as u64 == length as u64
}
