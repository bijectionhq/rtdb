//! Where a page lies on a device, what a barrier persists of it, and when a device holds nothing.
//!
//! `verification/verus/w30_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn offset(id: int, page: int) -> int { id * page }

pub open spec fn persisted(torn: bool, header: usize, page: usize) -> int {
    if torn { header as int / 8 } else { page as int / 8 }
}

}

/// The byte at which page `id` begins, or `None` where the range of offsets does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> offset(id as int, page as int) > u64::MAX,
    out matches Some(at) ==> at == offset(id as int, page as int),
))]
pub(super) fn page_offset(id: u64, page: u64) -> Option<u64> {
    id.checked_mul(page)
}

/// Whether a file of `len` bytes has no page yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len == 0))]
pub(super) fn is_new_file(len: u64) -> bool {
    len == 0
}

/// Whether a device in memory holds nothing: no write waits for a barrier, and no page has a durable image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> waiting == 0 && !persisted))]
pub(super) fn holds_nothing(waiting: usize, persisted: bool) -> bool {
    waiting == 0 && !persisted
}

/// The slot of page `id` among `slots`, or `None` for a page past the end of the device.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> slots as int <= id as int,
    out matches Some(at) ==> at as int == id as int && at < slots,
))]
pub(super) fn slot_of(id: u64, slots: usize) -> Option<usize> {
    if id < slots as u64 { Some(id as usize) } else { None }
}

/// Whether page `id` is one of the two superblocks, which alone a planted power loss tears.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id == 0 || id == 1))]
pub(super) fn is_superblock(id: u64) -> bool {
    id < 2
}

/// The words of a page that a barrier persists: all of them, or only those of the header where the power is lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header <= page,
    ensures
        out == persisted(torn, header, page),
        out <= page / 8,
))]
pub(super) fn persisted_words(torn: bool, header: usize, page: usize) -> usize {
    if torn { header / 8 } else { page / 8 }
}
