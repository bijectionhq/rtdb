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

/// Whether `n` is the number right after `before`. No number follows the last one, and 0 follows none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (n == before + 1)))]
pub fn follows(n: u64, before: u64) -> bool { before < n && n - before == 1 }

/// The number after `n`, and the last number for itself. For a bound that is only compared: at the end of the type it is
/// not after `n`, so it names no new version. [`next_u64`] is for a number that is given out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == saturated(n + 1)))]
pub fn next_or_last(n: u64) -> u64 { if n == u64::MAX { n } else { n + 1 } }

/// The number before `n`, and 0 for itself. For the end of what lies below `n`, where 0 names nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if n > 0 { n - 1 } else { 0 }))]
pub fn previous_or_first(n: u64) -> u64 { n.saturating_sub(1) }

/// Adds one to a count of work. A count at the end of its type stays there: it is told, and names nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures *final(count) == saturated(*old(count) + 1), *final(count) >= *old(count),
))]
pub fn count(count: &mut u64) {
    *count = count.saturating_add(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_follows_the_last_number() {
        assert!(follows(1, 0) && follows(u64::MAX, u64::MAX - 1));
        assert!(!follows(0, u64::MAX) && !follows(u64::MAX, u64::MAX) && !follows(3, 1) && !follows(1, 2));
    }

    #[test]
    fn a_bound_stops_at_the_ends_of_its_type() {
        assert_eq!((next_or_last(4), next_or_last(u64::MAX)), (5, u64::MAX));
        assert_eq!((previous_or_first(4), previous_or_first(0)), (3, 0));
    }
}
