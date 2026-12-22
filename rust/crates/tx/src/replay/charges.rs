//! Retained frame charges in physical order. The total is the exact sum
//! for the applied prefix, including any tentative replay suffix.

#![allow(unexpected_cfgs)]

use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Charges {
    rows: VecDeque<u64>,
    held: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn sum(rows: Seq<u64>) -> nat
        decreases rows.len(),
    {
        if rows.len() == 0 { 0 } else { sum(rows.drop_last()) + rows.last() as nat }
    }

    proof fn front(rows: Seq<u64>)
        requires rows.len() > 0,
        ensures sum(rows) == rows[0] + sum(rows.skip(1)),
        decreases rows.len(),
    {
        if rows.len() == 1 {
            assert(rows.skip(1) =~= rows.drop_last());
        } else {
            front(rows.drop_last());
            assert(rows.skip(1).drop_last() =~= rows.drop_last().skip(1));
            assert(rows.skip(1).last() == rows.last());
        }
    }

    /// A leading part never exceeds the whole, so summing it cannot overflow.
    proof fn leading_fits(rows: Seq<u64>, count: int)
        requires 0 <= count <= rows.len(),
        ensures sum(rows.take(count)) <= sum(rows),
        decreases rows.len(),
    {
        if count == rows.len() {
            assert(rows.take(count) =~= rows);
        } else {
            leading_fits(rows.drop_last(), count);
            assert(rows.drop_last().take(count) =~= rows.take(count));
        }
    }

    impl Charges {
        pub(super) closed spec fn records(&self) -> Seq<u64> { self.rows@ }

        pub(super) closed spec fn exact(&self) -> bool { self.held == sum(self.rows@) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.exact(), out.records() == Seq::<u64>::empty()))]
pub(super) fn empty() -> Charges {
    Charges { rows: VecDeque::new(), held: 0 }
}

impl Charges {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.exact(), ensures out == sum(self.records())))]
    pub(super) fn bytes(&self) -> u64 {
        self.held
    }

    /// The charges of the `oldest` first records.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.exact(),
        ensures out == sum(self.records().take(
            if oldest < self.records().len() { oldest as int } else { self.records().len() as int })),
    ))]
    pub(super) fn leading(&self, oldest: usize) -> u64 {
        let count = oldest.min(self.rows.len());
        let mut total = 0u64;
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= count,
                count == if oldest < self.rows@.len() { oldest as int } else { self.rows@.len() as int },
                self.held == sum(self.rows@),
                total == sum(self.rows@.take(i as int)),
            decreases count - i,
        ))]
        while i < count {
            #[cfg(verus_keep_ghost)]
            proof! {
                let next = self.rows@.take(i + 1);
                assert(next.drop_last() =~= self.rows@.take(i as int));
                leading_fits(self.rows@, i + 1);
            }
            total += self.rows[i];
            i += 1;
        }
        total
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.records().len()))]
    pub(super) fn len(&self) -> usize { self.rows.len() }

    /// Reject an unrepresentable total without keeping even the charge.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).exact(),
        ensures
            final(self).exact(),
            out == (sum(old(self).records()) + charge <= u64::MAX),
            final(self).records() == if out { old(self).records().push(charge) } else { old(self).records() },
    ))]
    pub(super) fn add(&mut self, charge: u64) -> bool {
        let Some(next) = self.held.checked_add(charge) else { return false; };
        self.rows.push_back(charge);
        self.held = next;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.rows@.drop_last() =~= old(self).records()); }
        true
    }

    /// Undo the charges added by an interrupted or refused candidate.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).exact(),
        ensures
            final(self).exact(),
            final(self).records() == if kept < old(self).records().len() {
                old(self).records().take(kept as int)
            } else { old(self).records() },
    ))]
    pub(super) fn rollback(&mut self, kept: usize) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.rows@ =~= old(self).records().take(self.rows@.len() as int));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.rows@.len() <= old(self).records().len(),
                self.rows@.len() == old(self).records().len() || kept <= self.rows@.len(),
                self.rows@ == old(self).records().take(self.rows@.len() as int),
                self.held == sum(self.rows@),
            decreases self.rows@.len(),
        ))]
        while self.rows.len() > kept {
            let charge = self.rows.pop_back().expect("nonempty suffix");
            #[cfg(verus_keep_ghost)]
            proof! {
                let prior = old(self).records().take(self.rows@.len() as int + 1);
                assert(self.rows@ =~= prior.drop_last());
                assert(self.rows@ =~= old(self).records().take(self.rows@.len() as int));
            }
            self.held -= charge;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if kept >= old(self).records().len() { assert(self.rows@ =~= old(self).records()); }
        }
    }

    /// Touch only the discarded prefix, even with a long retained suffix.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).exact(),
        ensures
            final(self).exact(),
            final(self).records() == if removed < old(self).records().len() {
                old(self).records().skip(removed as int)
            } else { Seq::<u64>::empty() },
    ))]
    pub(super) fn trim(&mut self, removed: usize) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.rows@ =~= old(self).records().skip(0));
        }
        let count = removed.min(self.rows.len());
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= count,
                count == if removed < old(self).records().len() { removed as int } else { old(self).records().len() as int },
                self.rows@ == old(self).records().skip(i as int),
                self.held == sum(self.rows@),
            decreases count - i,
        ))]
        while i < count {
            let charge = self.rows.pop_front().expect("nonempty prefix");
            #[cfg(verus_keep_ghost)]
            proof! {
                front(old(self).records().skip(i as int));
                assert(self.rows@ =~= old(self).records().skip(i + 1));
            }
            self.held -= charge;
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if removed >= old(self).records().len() { assert(self.rows@ =~= Seq::<u64>::empty()); }
        }
    }
}
