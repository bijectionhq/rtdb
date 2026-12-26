//! What a worker takes for its disk cache and its metrics where its configuration leaves them out.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// 1 GiB.
pub open spec fn cached(configured: Option<u64>) -> u64 {
    match configured { Some(bytes) => bytes, None => 1_073_741_824 }
}
}

/// The size of a worker's disk cache. Settings that give only a path take 1 GiB.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cached(configured)))]
pub(crate) fn cache_bytes(configured: Option<u64>) -> u64 {
    match configured {
        Some(bytes) => bytes,
        None => 1_073_741_824,
    }
}

/// Whether a metric module is there to read a registry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> modules > 0))]
pub(crate) fn has_reader(modules: usize) -> bool {
    modules > 0
}
