//! What a provider of observed counters charges to the memory budget.
//!
//! `verification/verus/w23_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `total` where a `usize` holds it, and none otherwise.
pub open spec fn charged(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes == total,
        None => total > usize::MAX,
    }
}

}

/// The bytes of a provider with one more tag of a series.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures charged(out, bytes + key + value)))]
pub(crate) fn with_tag(bytes: usize, key: usize, value: usize) -> Option<usize> {
    let Some(keyed) = bytes.checked_add(key) else { return None; };
    keyed.checked_add(value)
}

/// The bytes of a provider with one more series beside its tags: its name, its counter and its place in the list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures charged(out, bytes + name + 64)))]
pub(crate) fn with_series(bytes: usize, name: usize) -> Option<usize> {
    let Some(named) = bytes.checked_add(name) else { return None; };
    named.checked_add(64)
}

/// The bytes that the rows of one reading reserve.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures charged(out, series * 512 + 256)))]
pub(crate) fn reading_bytes(series: usize) -> Option<usize> {
    let Some(rows) = series.checked_mul(512) else { return None; };
    rows.checked_add(256)
}
