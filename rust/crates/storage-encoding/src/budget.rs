//! The catalog's Budget shape (Logkeeper `Logkeeper.Budget`) as RTDB's one admission rule for every internal limit: a
//! holder asks a charge beside what is already held, and it is admitted exactly when the sum stays within the limit.
//!
//! - A count or a byte total under a limit is `Budget.slots limit`: [`budget_admits`] decides `admit held ask`,
//!   [`slot_admits`] the one-slot case, and [`count_admits`] and [`count_admits_one`] the same over `usize` counts.
//! - A class partition (the pin register's `PinLimits`) is `Budget.classes`: beside a register whose every class fits, a
//!   class admits by its own count alone (`Budget.classes_admit_one`), so each class decides by [`count_admits_one`] on
//!   its own count (R45 `PinRegisterBudget`).
//! - A quota inside an installed total (a pin account inside its class, a scoped-hold owner inside its database, a child
//!   memory budget inside its parent, a traffic lane inside the gate) is a `slots` of its own, and the holder is admitted
//!   only when every level admits. Quotas whose sum fits the installed total never let their uses exceed it
//!   (`Budget.quotas_compose`), so a holder that sizes its quotas within the total is never refused by the total while
//!   within its quota.
//! - What a register holds is the owner's own count (`Budget.usage`, a Fold of its holders' charges): the rule decides on
//!   a count, it never counts.
//!
//! Each limit has one owner, which states its instance and level beside its constant (`spec/rtdb.allium`, the Budget
//! primitive).
//!
//! Where one task holds the count, it holds a [`Budget`] and not two numbers: the count, its limit and its unit in one
//! value, whose type invariant keeps the one within the other (Lean `Logkeeper.Spending`). [`Fuel`] is the turns of a
//! loop, and [`BoundedVec`] a queue with its capacity in its type. A budget is not `Copy`, since a copy would be spent
//! twice. A count that several threads charge ([`count_admits`] in `rtdb_budget::memory`) or that may pass its limit
//! once stays a number.

#![allow(unexpected_cfgs)]

use std::{collections::VecDeque, marker::PhantomData};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: pin_charge = Logkeeper.Budget.slots
pub open spec fn count_admits_one_spec(held: usize, limit: usize) -> bool {
    held as int + 1 <= limit as int
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == count_admits_one_spec(held, limit)))]
pub fn count_admits_one(held: usize, limit: usize) -> bool { held < limit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + ask <= limit)))]
pub fn count_admits(held: usize, ask: usize, limit: usize) -> bool {
    ask <= limit && held <= limit - ask
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + ask <= limit)))]
pub fn budget_admits(held: u64, ask: u64, limit: u64) -> bool {
    held <= limit && ask <= limit - held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held < limit)))]
pub fn slot_admits(held: u64, limit: u64) -> bool { held < limit }

#[derive(Debug)]
pub struct Budget<Unit> {
    limit: u64,
    remaining: u64,
    unit: PhantomData<Unit>,
}

#[derive(Debug)]
pub enum Bytes {}
#[derive(Debug)]
pub enum Turns {}

pub type ByteBudget = Budget<Bytes>;
pub type Fuel = Budget<Turns>;

impl<Unit> Budget<Unit> {
    pub fn new(limit: u64) -> Self { Self { limit, remaining: limit, unit: PhantomData } }
    pub fn spent(&self) -> u64 { self.limit - self.remaining }
    pub fn left(&self) -> u64 { self.remaining }
    pub fn limit(&self) -> u64 { self.limit }
    pub fn admits(&self, ask: u64) -> bool { ask <= self.remaining }

    pub fn spend(&mut self, ask: u64) -> bool {
        let Some(left) = self.remaining.checked_sub(ask) else { return false };
        self.remaining = left;
        true
    }

    pub fn carve(&mut self, share: u64) -> Option<Self> {
        self.spend(share).then(|| Self::new(share))
    }
}

impl Budget<Turns> {
    pub fn burn(&mut self) -> bool { self.spend(1) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundedVec<T, const N: usize>(VecDeque<T>);

impl<T, const N: usize> Default for BoundedVec<T, N> {
    fn default() -> Self { Self::new() }
}

impl<T, const N: usize> BoundedVec<T, N> {
    pub fn new() -> Self { Self(VecDeque::new()) }
    pub fn len(&self) -> usize { self.0.len() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &T> + ExactSizeIterator { self.0.iter() }
    pub fn back_mut(&mut self) -> Option<&mut T> { self.0.back_mut() }
    pub fn pop_front(&mut self) -> Option<T> { self.0.pop_front() }
    pub fn retain(&mut self, keep: impl Fn(&T) -> bool) { self.0.retain(keep); }

    pub fn push(&mut self, item: T) -> Result<(), T> {
        if !count_admits_one(self.len(), N) { return Err(item); }
        self.0.push_back(item);
        Ok(())
    }

    pub fn push_evicting(&mut self, item: T) -> Option<T> {
        if N == 0 { return Some(item); }
        let evicted = if self.len() == N { self.pop_front() } else { None };
        self.0.push_back(item);
        evicted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carving_reserves_capacity_and_failed_spends_leave_it_unchanged() {
        let mut budget = ByteBudget::new(u64::MAX);
        let mut part = budget.carve(u64::MAX - 1).unwrap();
        assert!(!budget.spend(2));
        assert!(budget.spend(1));
        assert!(part.spend(u64::MAX - 1));
        assert_eq!((budget.left(), part.left()), (0, 0));
        assert!(!budget_admits(u64::MAX, 1, u64::MAX));
        assert!(!count_admits(usize::MAX, 1, usize::MAX));
    }

    #[test]
    fn bounded_queues_preserve_order_and_return_every_displaced_value() {
        let mut queue = BoundedVec::<_, 1>::new();
        assert_eq!(queue.push(1), Ok(()));
        assert_eq!(queue.push(2), Err(2));
        assert_eq!(queue.push_evicting(3), Some(1));
        assert_eq!(queue.pop_front(), Some(3));
        assert_eq!(BoundedVec::<_, 0>::new().push_evicting(4), Some(4));
    }
}
