//! The successor of a counter that never wraps: versions, generations, and the identifiers of columns, tables and
//! parameters. A counter at the end of its type is refused, so no number is given twice.
//!
//! `verification/verus/counter` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What `saturating_add` makes of a sum: a total past the greatest number stays at it.
pub open spec fn saturated(total: int) -> u64 { if total > u64::MAX { u64::MAX } else { total as u64 } }

}

/// The number after `n`, or what `refuse` says of a counter that has none left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(refuse, ()),
    ensures match out {
        Ok(next) => next as int == n + 1,
        Err(refusal) => n == u32::MAX && call_ensures(refuse, (), refusal),
    },
))]
pub fn next_u32<E, F: FnOnce() -> E>(n: u32, refuse: F) -> Result<u32, E> {
    match n.checked_add(1) {
        Some(next) => Ok(next),
        None => Err(refuse()),
    }
}

/// The number after `n`, or what `refuse` says of a counter that has none left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(refuse, ()),
    ensures match out {
        Ok(next) => next as int == n + 1,
        Err(refusal) => n == u64::MAX && call_ensures(refuse, (), refusal),
    },
))]
pub fn next_u64<E, F: FnOnce() -> E>(n: u64, refuse: F) -> Result<u64, E> {
    match n.checked_add(1) {
        Some(next) => Ok(next),
        None => Err(refuse()),
    }
}

/// The number after `n`, or what `refuse` says of a counter that has none left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(refuse, ()),
    ensures match out {
        Ok(next) => next as int == n + 1,
        Err(refusal) => n == usize::MAX && call_ensures(refuse, (), refusal),
    },
))]
pub fn next_usize<E, F: FnOnce() -> E>(n: usize, refuse: F) -> Result<usize, E> {
    match n.checked_add(1) {
        Some(next) => Ok(next),
        None => Err(refuse()),
    }
}

/// Adds one to a count of work. A count at the end of its type stays there: it is told, and names nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures *final(count) == saturated(*old(count) + 1), *final(count) >= *old(count),
))]
pub fn count(count: &mut u64) {
    *count = count.saturating_add(1);
}
