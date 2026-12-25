//! The counts of a maintained view, and why a view refuses a change. No count wraps, and none falls below zero.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// The multiplicity after all changes of a batch, whose sum may lie outside of what a count holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(next) ==> next == prior + delta,
        out is Ok == (0 <= prior + delta <= i64::MAX),
))]
pub(super) fn next_count(prior: i64, delta: i128) -> Result<i64, Refusal> {
    match (prior as i128).checked_add(delta) {
        Some(next) => {
            if next < 0 {
                Err(Refusal::InvalidMultiplicity)
            } else if next > i64::MAX as i128 {
                Err(Refusal::Overflow)
            } else {
                Ok(next as i64)
            }
        },
        None => Err(Refusal::Overflow),
    }
}

/// The rows that a relation holds, copies counted, against the most that it may hold.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct HeldRows {
    live: usize,
    max: usize,
}

/// The change of the rows by one batch. It may leave the bounds on the way and come back.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RowsMoved {
    by: i128,
}

#[cfg(verus_keep_ghost)]
verus! {

impl HeldRows {
    pub closed spec fn live(self) -> int { self.live as int }
    pub closed spec fn max(self) -> int { self.max as int }
}

impl RowsMoved {
    pub closed spec fn by(self) -> int { self.by as int }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowsMoved {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.by() == 0))]
    pub(super) fn none() -> Self { Self { by: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok ==> final(self).by() == old(self).by() + weight,
            out is Err ==> *final(self) == *old(self),
            i128::MIN <= old(self).by() + weight <= i128::MAX ==> out is Ok,
    ))]
    pub(super) fn add(&mut self, weight: i64) -> Result<(), Refusal> {
        match self.by.checked_add(weight as i128) {
            Some(by) => {
                self.by = by;
                Ok(())
            },
            None => Err(Refusal::Overflow),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeldRows {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.live() == 0, out.max() == max))]
    pub(super) fn within(max: usize) -> Self { Self { live: 0, max } }

    /// Takes one row with its copies.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).max() == old(self).max(),
            out is Ok ==> final(self).live() == old(self).live() + weight
                && 0 <= final(self).live() && (final(self).live() <= final(self).max()),
            out is Err ==> *final(self) == *old(self),
            0 <= old(self).live() + weight <= old(self).max() ==> out is Ok,
    ))]
    pub(super) fn take_row(&mut self, weight: i64) -> Result<(), Refusal> { self.take(RowsMoved { by: weight as i128 }) }

    /// Takes a whole batch. A refusal leaves the count as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).max() == old(self).max(),
            out is Ok ==> final(self).live() == old(self).live() + moved.by()
                && 0 <= final(self).live() && (final(self).live() <= final(self).max()),
            out is Err ==> *final(self) == *old(self),
            0 <= old(self).live() + moved.by() <= old(self).max() ==> out is Ok,
    ))]
    pub(super) fn take(&mut self, moved: RowsMoved) -> Result<(), Refusal> {
        let next = match (self.live as i128).checked_add(moved.by) {
            Some(next) => next,
            None => return Err(Refusal::Overflow),
        };
        if next < 0 {
            return Err(Refusal::InvalidMultiplicity);
        }
        if next > self.max as i128 {
            return Err(Refusal::RowBound);
        }
        self.live = next as usize;
        Ok(())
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
