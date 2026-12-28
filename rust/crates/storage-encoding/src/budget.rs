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

use std::collections::VecDeque;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limits;
pub use limits::{Budget, budget_admits, count_admits, count_admits_one, slot_admits};

#[derive(Debug)]
pub enum Bytes {}
#[derive(Debug)]
pub enum Turns {}

pub type ByteBudget = Budget<Bytes>;
pub type Fuel = Budget<Turns>;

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
        let evicted = match limits::evicting_push(self.len(), N) {
            limits::Push::ReturnItem => return Some(item),
            limits::Push::DisplaceFront => self.pop_front(),
            limits::Push::Append => None,
        };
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
    fn a_refused_carve_keeps_every_remaining_turn() {
        let mut fuel = Fuel::new(2);
        assert!(fuel.burn());
        assert!(!fuel.admits(2));
        assert!(fuel.carve(2).is_none());
        assert_eq!((fuel.limit(), fuel.spent(), fuel.left()), (2, 1, 1));
        assert!(fuel.carve(0).is_some());
        assert!(fuel.burn());
        assert!(!fuel.burn());
    }

    #[test]
    fn bounded_queues_preserve_order_and_return_every_displaced_value() {
        let mut pair = BoundedVec::<_, 2>::new();
        assert_eq!(pair.push_evicting(1), None);
        assert_eq!(pair.push_evicting(2), None);
        assert_eq!(pair.push_evicting(3), Some(1));
        assert_eq!(pair.pop_front(), Some(2));
        assert_eq!(pair.pop_front(), Some(3));
        let mut queue = BoundedVec::<_, 1>::new();
        assert_eq!(queue.push(1), Ok(()));
        assert_eq!(queue.push(2), Err(2));
        assert_eq!(queue.push_evicting(3), Some(1));
        assert_eq!(queue.pop_front(), Some(3));
        assert_eq!(BoundedVec::<_, 0>::new().push_evicting(4), Some(4));
    }
}
