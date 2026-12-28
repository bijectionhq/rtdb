//! Byte and count limits for the embedded journal, checkpoint images and expiry pages.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> size <= limit))]
pub(crate) fn fits(size: u64, limit: u64) -> bool {
    size <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (count > 0 && all_remove)))]
pub(crate) fn removal_only(count: usize, all_remove: bool) -> bool {
    count != 0 && all_remove
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if reducing { maximum } else { configured })))]
pub(crate) fn image_limit(reducing: bool, configured: usize, maximum: usize) -> usize {
    if reducing { maximum } else { configured }
}
