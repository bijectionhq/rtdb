//! What a value log directory may hold, and what recovery makes of a segment that its manifest names.
//!
//! `verification/verus/w30_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the file of a segment compares with the length that the manifest commits.
#[derive(Clone, Copy)]
pub(super) enum Tail {
    /// It lacks committed bytes.
    Short,
    Exact,
    /// It has bytes that no manifest committed.
    Excess,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The manifest may name segment `id` of `len` bytes: it issued the number, the segment holds something, and its unit is not
/// erased.
pub(super) open spec fn may_name(id: u32, last_id: u32, len: u64, erased: bool) -> bool {
    1 <= id <= last_id && len > 0 && !erased
}

pub(super) open spec fn tail(len: u64, committed: u64) -> Tail {
    if len < committed { Tail::Short } else if len == committed { Tail::Exact } else { Tail::Excess }
}

}

/// Whether a directory without a manifest is still a new one, when it holds this file. An interrupted first start leaves
/// the lock and the manifest that was not renamed yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lock || unpublished))]
pub(super) fn is_of_new_log(lock: bool, unpublished: bool) -> bool {
    lock || unpublished
}

/// Whether the body of a manifest has the digest that was written after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digest@ == written@))]
pub(super) fn is_intact(digest: &[u8; 32], written: &[u8; 32]) -> bool {
    let same = *digest == *written;
    #[cfg(verus_keep_ghost)]
    proof! { assert(same == (digest@ =~= written@)); }
    same
}

/// Whether a manifest may name this segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_name(id, last_id, len, erased)))]
pub(super) fn is_valid_segment(id: u32, last_id: u32, len: u64, erased: bool) -> bool {
    id > 0 && id <= last_id && len > 0 && !erased
}

/// What recovery finds past the committed end of a segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tail(len, committed)))]
pub(super) fn tail_of(len: u64, committed: u64) -> Tail {
    if len < committed {
        Tail::Short
    } else if len == committed {
        Tail::Exact
    } else {
        Tail::Excess
    }
}

/// Whether an erasure wrote over each byte of a file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> written == len))]
pub(super) fn is_wiped(written: u64, len: u64) -> bool {
    written == len
}
