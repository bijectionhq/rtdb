//! The counts of a maintained view, and why a view refuses a change. No count wraps, and none falls below zero.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Refusal {
    InvalidMultiplicity,
    Overflow,
    ScalarInexact,
    ByZero,
    InvalidMeasure,
    Fanout,
    GroupBound,
    DistinctBound,
    RowBound,
    MemoryBound,
    KeyOutOfScope,
    InvalidPlan,
    Poisoned,
}

/// The multiplicity after a change. A row leaves no more often than it came.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(next) ==> next == count + delta,
        out is Ok == (0 <= count + delta <= i64::MAX),
))]
pub(super) fn counted(count: i64, delta: i64) -> Result<i64, Refusal> {
    match count.checked_add(delta) {
        Some(next) => if next < 0 { Err(Refusal::InvalidMultiplicity) } else { Ok(next) },
        None => Err(Refusal::Overflow),
    }
}

/// Takes the change into the count, which a refused change leaves as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok == (0 <= *old(count) + delta <= i64::MAX),
        *final(count) == if out is Ok { *old(count) + delta } else { *old(count) as int },
))]
pub(super) fn advance(count: &mut i64, delta: i64) -> Result<(), Refusal> {
    *count = counted(*count, delta)?;
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(sum) ==> sum == a + b,
        out is Ok == (a + b <= u64::MAX),
))]
pub(super) fn checked_add_u64(a: u64, b: u64) -> Result<u64, Refusal> {
    match a.checked_add(b) {
        Some(sum) => Ok(sum),
        None => Err(Refusal::MemoryBound),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(product) ==> product == a * b,
        out is Ok == (a * b <= u64::MAX),
))]
pub(super) fn checked_mul_u64(a: u64, b: u64) -> Result<u64, Refusal> {
    match a.checked_mul(b) {
        Some(product) => Ok(product),
        None => Err(Refusal::MemoryBound),
    }
}
