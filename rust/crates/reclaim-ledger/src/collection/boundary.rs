//! Decide a boundary edit on the exact register observed for this write.
//! Covered roots have unique positions but their storage order is arbitrary.
//! A losing upload remains pending until a later projection retires its hold.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use super::register::{CoveredRoot, RegisteredEntry, RegisteredRoot, RootRegister};
#[cfg(not(verus_keep_ghost))]
use crate::root_history::RootHistory;
#[cfg(verus_keep_ghost)]
use super::coverage::{self, RootHistory};
#[cfg(verus_keep_ghost)]
use super::register::Coverage;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn positioned(entries: Seq<RegisteredEntry>) -> bool {
    &&& forall|i: int| 0 <= i < entries.len() ==> #[trigger] entries[i].admissible()
    &&& forall|i: int, j: int| 0 <= i < j < entries.len() ==>
        #[trigger] entries[i].root.0 != #[trigger] entries[j].root.0
}

impl RootRegister {
    pub(super) closed spec fn newer(self, at: u64) -> bool {
        exists|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root.0 > at
    }

    closed spec fn first_at(self, at: u64, i: int) -> bool {
        &&& 0 <= i < self.covered@.len()
        &&& self.covered@[i].root.0 == at
        &&& forall|j: int| 0 <= j < i ==> self.covered@[j].root.0 != at
    }

    pub(super) closed spec fn occupant(self, at: u64) -> Option<RegisteredRoot> {
        if exists|i: int| self.first_at(at, i) {
            Some(self.covered@[choose|i: int| self.first_at(at, i)].root)
        } else { None }
    }

    closed spec fn pending_at(self, root: RegisteredRoot, i: int) -> bool {
        &&& 0 <= i < self.pending@.len()
        &&& self.pending@[i] == root
        &&& forall|j: int| 0 <= j < i ==> self.pending@[j] != root
    }

    closed spec fn unstage(self, root: RegisteredRoot) -> Seq<RegisteredRoot> {
        if exists|i: int| self.pending_at(root, i) {
            self.pending@.remove(choose|i: int| self.pending_at(root, i))
        } else { self.pending@ }
    }

    pub(super) closed spec fn withheld(self, root: RegisteredRoot) -> bool {
        self.pending@.contains(root)
    }

    pub(super) open spec fn answer(self, root: RegisteredRoot) -> RegisteredRoot {
        match self.occupant(root.0) { Some(held) => held, None => root }
    }

    pub(super) open spec fn authorized(self, epoch: u64, root: RegisteredRoot, requires_stage: bool) -> bool {
        &&& !self.newer(root.0)
        &&& !requires_stage || (self.epoch == epoch
            && (self.occupant(root.0) == Some(root) || self.withheld(root)))
    }

    pub(super) open spec fn carried(self, epoch: u64) -> Option<RegisteredRoot> {
        if self.epoch == epoch { self.first_split_scan } else { None }
    }

    pub(super) open spec fn advanced(self, next: Self, epoch: u64) -> bool {
        next.epoch == epoch && next.first_split_scan == self.carried(epoch)
    }

    closed spec fn protected_pending(self, root: RegisteredRoot) -> Seq<RegisteredRoot> {
        if self.occupant(root.0) == Some(root) || self.withheld(root) {
            self.pending@
        } else { self.pending@.push(root) }
    }

    pub(super) closed spec fn staged(self, next: Self, epoch: u64, root: RegisteredRoot) -> bool {
        &&& self.advanced(next, epoch)
        &&& next.covered@ == self.covered@
        &&& next.pending@ == self.protected_pending(root)
    }

    pub(super) closed spec fn promoted(self, next: Self, epoch: u64, record: CoveredRoot) -> bool {
        &&& self.advanced(next, epoch)
        &&& if self.occupant(record.root.0).is_some() {
            next.covered@ == self.covered@ && next.pending@ == self.pending@
        } else {
            next.covered@ == self.covered@.push(record.observation()) && next.pending@ == self.unstage(record.root)
        }
    }

    proof fn selected(&self, at: u64, i: int)
        requires self.first_at(at, i),
        ensures self.occupant(at) == Some(self.covered@[i].root),
    {
        assert(exists|j: int| self.first_at(at, j));
        let j = choose|j: int| self.first_at(at, j);
        assert(i == j);
    }

    proof fn removable(&self, root: RegisteredRoot, i: int)
        requires self.pending_at(root, i),
        ensures self.unstage(root) == self.pending@.remove(i),
    {
        assert(exists|j: int| self.pending_at(root, j));
        let j = choose|j: int| self.pending_at(root, j);
        assert(i == j);
    }

    // These are the three independent uniqueness tests in the register
    // envelope, together with the structural rule for each observation.
    pub(super) open spec fn consistent(self) -> bool {
        &&& positioned(self.covered@)
        &&& forall|i: int, j: int| 0 <= i < j < self.pending@.len() ==>
            self.pending@[i] != self.pending@[j]
        &&& forall|i: int, j: int| 0 <= i < self.pending@.len() && 0 <= j < self.covered@.len() ==>
            self.pending@[i] != self.covered@[j].root
    }

    proof fn position_of(&self, i: int)
        requires self.consistent(), 0 <= i < self.covered@.len(),
        ensures self.occupant(self.covered@[i].root.0) == Some(self.covered@[i].root),
    {
        let at = self.covered@[i].root.0;
        assert forall|j: int| 0 <= j < i implies self.covered@[j].root.0 != at by {}
        self.selected(at, i);
    }

    pub(super) proof fn winner_record(&self, at: u64)
        requires self.consistent(),
        ensures self.occupant(at) == match coverage::lookup(self.covered@, at) {
            Some(record) => Some(record.root),
            None => None,
        },
    {
        if coverage::lookup(self.covered@, at).is_some() {
            let i = choose|i: int| coverage::holds(self.covered@, at, i);
            self.position_of(i);
        } else {
            assert forall|i: int| !self.first_at(at, i) by {
                assert(!coverage::holds(self.covered@, at, i));
            }
        }
    }

    pub(super) proof fn read_position(&self, root: RegisteredRoot)
        requires self.consistent(),
        ensures self.lookup(root) == super::register::reading(coverage::lookup(self.covered@, root.0), root),
    {
        self.winner_record(root.0);
        self.winner_at(root);
        if self.lookup(root).is_some() {
            let i = choose|i: int| coverage::holds(self.covered@, root.0, i);
            assert forall|j: int| 0 <= j < i implies self.covered@[j].root.0 != self.covered@[i].root.0 by {}
            self.publication_at(i);
        }
    }

    proof fn winner_at(&self, root: RegisteredRoot)
        requires self.consistent(),
        ensures self.lookup(root).is_some() == (self.occupant(root.0) == Some(root)),
    {
        self.occurrence(root);
        if self.lookup(root).is_some() {
            let i = choose|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root;
            self.position_of(i);
        }
        if self.occupant(root.0) == Some(root) {
            let i = choose|i: int| self.first_at(root.0, i);
            assert(self.covered@[i].root == root);
            assert(self.lookup(root).is_some());
        }
    }

    pub(super) proof fn same_winner(&self, other: &Self, at: u64)
        requires self.covered@ == other.covered@,
        ensures self.occupant(at) == other.occupant(at),
    {
        if self.occupant(at).is_some() {
            let i = choose|i: int| self.first_at(at, i);
            other.selected(at, i);
        } else {
            assert forall|i: int| !other.first_at(at, i) by {
                if other.first_at(at, i) { assert(self.first_at(at, i)); }
            }
        }
    }

    proof fn protected_holds(&self, next: &Self, root: RegisteredRoot)
        requires self.consistent(), self.staged(*next, self.epoch, root),
        ensures
            next.consistent(), next.epoch == self.epoch, next.first_split_scan == self.first_split_scan,
            next.pending@ == Self::append_hold(self.covered@, self.pending@, Some(root)),
            self.withheld(root) || self.lookup(root).is_some() ==> next.pending@ == self.pending@,
            next.covered@ == self.covered@,
            forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
                (self.withheld(r) || (r == root && self.lookup(root).is_none())),
    {
        self.stage_consistent(next, self.epoch, root);
        self.read_position(root);
        self.winner_at(root);
        assert forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
            (self.withheld(r) || (r == root && self.lookup(root).is_none())) by {
            if next.pending@ != self.pending@ {
                assert(next.pending@ == self.pending@.push(root));
                vstd::seq_lib::lemma_seq_contains_after_push(self.pending@, root, r);
            }
        }
    }

    // A retry can carry an exact upload even if no floor currently
    // names its position. Otherwise it could rotate to the end of the
    // pending list and cause an unnecessary tagged write.
    spec fn requested(
        required: Set<u64>, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    ) -> ISet<RegisteredRoot> {
        ISet::new(|r: RegisteredRoot| required.contains(r.0) || newest == Some(r) || staging == Some(r))
    }

    // The order is part of the stored value. Carry old protections in
    // order, then append each missing request once, newest before staging.
    spec fn pending_filter(
        covered: Seq<RegisteredEntry>, wanted: ISet<RegisteredRoot>,
    ) -> spec_fn(RegisteredRoot) -> bool {
        |r: RegisteredRoot| wanted.contains(r) &&
            super::register::reading(coverage::lookup(covered, r.0), r).is_none()
    }

    spec fn append_hold(
        covered: Seq<RegisteredEntry>, held: Seq<RegisteredRoot>, candidate: Option<RegisteredRoot>,
    ) -> Seq<RegisteredRoot> {
        match candidate {
            Some(r) => if super::register::reading(coverage::lookup(covered, r.0), r).is_some() ||
                held.contains(r) { held } else { held.push(r) },
            None => held,
        }
    }

    pub(super) closed spec fn holds_in_order(
        self, epoch: u64, covered: Seq<RegisteredEntry>, required: Set<u64>,
        newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    ) -> Seq<RegisteredRoot> {
        let before = if self.epoch == epoch {
            self.pending@.filter(Self::pending_filter(covered, Self::requested(required, newest, staging)))
        } else { Seq::empty() };
        Self::append_hold(covered, Self::append_hold(covered, before, newest), staging)
    }

    // A takeover starts without holds, so only its own uploads and the
    // winners at their positions decide what it withholds.
    pub(super) proof fn takeover_holds(
        &self, other: &Self, epoch: u64, a: Seq<RegisteredEntry>, b: Seq<RegisteredEntry>, required: Set<u64>,
        newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    )
        requires
            self.epoch != epoch, other.epoch != epoch,
            forall|p: u64| #[trigger] coverage::lookup(a, p) == #[trigger] coverage::lookup(b, p),
        ensures self.holds_in_order(epoch, a, required, newest, staging)
            == other.holds_in_order(epoch, b, required, newest, staging),
    {
        if let Some(root) = newest { assert(coverage::lookup(a, root.0) == coverage::lookup(b, root.0)); }
        if let Some(root) = staging { assert(coverage::lookup(a, root.0) == coverage::lookup(b, root.0)); }
    }

    pub(super) closed spec fn settled_holds(
        self, required: Set<u64>, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    ) -> bool {
        forall|r: RegisteredRoot| #[trigger] self.withheld(r) ==
            (((self.withheld(r) && required.contains(r.0)) || newest == Some(r) || staging == Some(r))
                && self.lookup(r).is_none())
    }

    pub(super) proof fn same_holds(
        &self, other: &Self, required: Set<u64>, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    )
        requires
            self.covered@ == other.covered@, self.pending@ == other.pending@,
            self.settled_holds(required, newest, staging),
        ensures other.settled_holds(required, newest, staging),
    {
        assert forall|r: RegisteredRoot| #[trigger] other.withheld(r) ==
            (((other.withheld(r) && required.contains(r.0)) || newest == Some(r) || staging == Some(r))
                && other.lookup(r).is_none()) by {
            self.same_publications(other, r);
            assert(self.withheld(r) == (((self.withheld(r) && required.contains(r.0)) || newest == Some(r)
                || staging == Some(r)) && self.lookup(r).is_none()));
        }
    }

    spec fn filtered(self, next: Self, wanted: ISet<RegisteredRoot>, n: int) -> bool {
        &&& next.pending@ == self.pending@.take(n).filter(Self::pending_filter(next.covered@, wanted))
        &&& forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
            (wanted.contains(r) && self.pending@.take(n).contains(r) && next.lookup(r).is_none())
    }

    proof fn filter_step(&self, before: &Self, next: &Self, wanted: ISet<RegisteredRoot>, i: int)
        requires
            self.consistent(), before.consistent(), 0 <= i < self.pending@.len(),
            self.filtered(*before, wanted, i),
            before.covered@ == next.covered@, before.epoch == next.epoch,
            before.first_split_scan == next.first_split_scan,
            next.pending@ == if wanted.contains(self.pending@[i]) && before.lookup(self.pending@[i]).is_none() {
                before.pending@.push(self.pending@[i])
            } else { before.pending@ },
        ensures next.consistent(), self.filtered(*next, wanted, i + 1),
    {
        let root = self.pending@[i];
        let seen = self.pending@.take(i);
        before.read_position(root);
        seen.lemma_filter_push(root, Self::pending_filter(before.covered@, wanted));
        assert(self.pending@.take(i + 1) =~= seen.push(root));
        if seen.contains(root) {
            let j = choose|j: int| 0 <= j < seen.len() && seen[j] == root;
            assert(self.pending@[j] == root);
            assert(self.pending@[j] != self.pending@[i]);
        }
        if wanted.contains(root) {
            before.winner_at(root);
            assert(!before.withheld(root));
            before.protected_holds(next, root);
        }
        assert forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
            (wanted.contains(r) && self.pending@.take(i + 1).contains(r) && next.lookup(r).is_none()) by {
            before.same_publications(next, r);
            vstd::seq_lib::lemma_seq_contains_after_push(seen, root, r);
            assert(before.withheld(r) ==
                (wanted.contains(r) && seen.contains(r) && before.lookup(r).is_none()));
        }
    }

    // A replayed position is overwritten exactly when the register
    // publishes an object constraint there. Pending holds and both
    // forms of unsealed observation cannot create a recovery basis.
    pub(super) open spec fn installed(self, at: u64) -> Option<CoveredRoot> {
        match self.occupant(at) {
            Some(root) => match self.lookup(root) {
                Some(Some(object)) => Some(CoveredRoot { root, evidence: Coverage::Seal { object } }),
                _ => None,
            },
            None => None,
        }
    }

    pub(super) proof fn seal_at(&self, at: u64)
        requires self.consistent(),
        ensures self.installed(at) == match coverage::lookup(self.covered@, at) {
            Some(record) => record.installed(),
            None => None,
        },
    {
        self.winner_record(at);
        if coverage::lookup(self.covered@, at).is_some() {
            let i = choose|i: int| coverage::holds(self.covered@, at, i);
            self.position_of(i);
            self.publication_at(i);
        }
    }

    pub(super) open spec fn recovered(self, prior: Seq<CoveredRoot>, at: u64) -> Option<CoveredRoot> {
        if self.installed(at).is_some() { self.installed(at) } else { coverage::lookup(prior, at) }
    }

    pub closed spec fn resumable(self, history: RootHistory) -> bool {
        self.consistent() && coverage::ordered(history.covered@)
    }

    pub closed spec fn restores(self, prior: RootHistory, next: RootHistory) -> bool {
        &&& coverage::ordered(next.covered@)
        &&& next.publications@ == prior.publications@
        &&& forall|at: u64| #[trigger] coverage::lookup(next.covered@, at)
            == self.recovered(prior.covered@, at)
    }

    pub(super) proof fn resume_input(&self, history: &RootHistory)
        requires self.consistent(), coverage::ordered(history.covered@),
        ensures self.resumable(*history),
    {}

    pub(super) proof fn resume_result(&self, prior: &RootHistory, next: &RootHistory)
        requires self.resumable(*prior), self.restores(*prior, *next),
        ensures
            self.resumable(*next), coverage::ordered(next.covered@),
            next.publications@ == prior.publications@,
            forall|at: u64| #[trigger] coverage::lookup(next.covered@, at)
                == self.recovered(prior.covered@, at),
    {}

    closed spec fn visited(self, n: int, at: u64) -> bool {
        exists|i: int| 0 <= i < n && self.covered@[i].root.0 == at
    }

    closed spec fn resumed(self, prior: Seq<CoveredRoot>, next: Seq<CoveredRoot>, n: int) -> bool {
        &&& coverage::ordered(next)
        &&& forall|at: u64| #[trigger] coverage::lookup(next, at) ==
            (if self.visited(n, at) { self.recovered(prior, at) } else { coverage::lookup(prior, at) })
    }

    proof fn resume_step(
        &self, prior: Seq<CoveredRoot>, before: Seq<CoveredRoot>, after: Seq<CoveredRoot>, n: int,
    )
        requires
            self.consistent(), 0 <= n < self.covered@.len(),
            self.resumed(prior, before, n),
            if self.covered@[n].evidence is Seal {
                coverage::installs(before, after, self.covered@[n].installed().unwrap())
            } else { after == before },
        ensures self.resumed(prior, after, n + 1),
    {
        let entry = self.covered@[n];
        let here = entry.root.0;
        self.position_of(n);
        assert forall|i: int| 0 <= i < n implies self.covered@[i].root.0 != here by {}
        self.publication_at(n);
        assert(!self.visited(n, here));
        assert(self.visited(n + 1, here));
        assert forall|at: u64| #[trigger] coverage::lookup(after, at) ==
            (if self.visited(n + 1, at) { self.recovered(prior, at) } else { coverage::lookup(prior, at) }) by {
            if at != here {
                assert(self.visited(n, at) == self.visited(n + 1, at)) by {
                    if self.visited(n + 1, at) {
                        let k = choose|i: int| 0 <= i < n + 1 && self.covered@[i].root.0 == at;
                        assert(k < n);
                    }
                    if self.visited(n, at) {
                        let k = choose|i: int| 0 <= i < n && self.covered@[i].root.0 == at;
                        assert(k < n + 1);
                    }
                }
                assert(coverage::lookup(before, at) == coverage::lookup(after, at));
            } else if entry.evidence is Seal {
                assert(self.installed(here) == entry.installed());
            } else {
                assert(self.installed(here).is_none());
            }
        }
    }

    proof fn removed(&self, root: RegisteredRoot)
        requires self.consistent(),
        ensures
            !self.unstage(root).contains(root),
            forall|r: RegisteredRoot| #[trigger] self.unstage(root).contains(r) ==>
                self.pending@.contains(r),
            forall|j: int, k: int| 0 <= j < k < self.unstage(root).len() ==>
                self.unstage(root)[j] != self.unstage(root)[k],
    {
        let t = self.unstage(root);
        if self.withheld(root) {
            let i = choose|i: int| 0 <= i < self.pending@.len() && self.pending@[i] == root;
            assert forall|j: int| 0 <= j < i implies self.pending@[j] != root by {}
            self.removable(root, i);
            assert forall|j: int| 0 <= j < t.len() implies t[j] != root by {
                if j < i { assert(t[j] == self.pending@[j]); }
                else { assert(t[j] == self.pending@[j + 1]); }
            }
            assert forall|r: RegisteredRoot| #[trigger] t.contains(r) implies self.pending@.contains(r) by {
                let j = choose|j: int| 0 <= j < t.len() && t[j] == r;
                assert(t[j] == self.pending@[if j < i { j } else { j + 1 }]);
            }
            assert forall|j: int, k: int| 0 <= j < k < t.len() implies t[j] != t[k] by {
                let x = if j < i { j } else { j + 1 };
                let y = if k < i { k } else { k + 1 };
                assert(t[j] == self.pending@[x] && t[k] == self.pending@[y]);
                assert(self.pending@[x] != self.pending@[y]);
            }
        } else {
            assert forall|j: int| !self.pending_at(root, j) by {}
        }
    }

    pub(super) proof fn stage_consistent(&self, next: &Self, epoch: u64, root: RegisteredRoot)
        requires self.consistent(), self.staged(*next, epoch, root),
        ensures
            next.consistent(),
            next.occupant(root.0) == self.occupant(root.0),
            next.withheld(root) == (self.occupant(root.0) != Some(root)),
            next.authorized(epoch, root, true) == !self.newer(root.0),
            next.epoch == epoch,
            next.answer(root) == self.answer(root),
            next.lookup(self.answer(root)) == self.lookup(self.answer(root)),
    {
        self.same_publications(next, self.answer(root));
        if let Some(held) = self.occupant(root.0) {
            let i = choose|i: int| self.first_at(root.0, i);
            assert(self.covered@[i].root == held);
            assert forall|j: int| 0 <= j < self.pending@.len() implies self.pending@[j] != held by {}
            assert(next.first_at(root.0, i));
            next.selected(root.0, i);
        } else {
            assert forall|i: int| !next.first_at(root.0, i) by {
                if next.first_at(root.0, i) { self.position_of(i); }
            }
        }
        if next.pending@ != self.pending@ {
            assert(next.pending@ == self.pending@.push(root));
            assert forall|i: int, j: int| 0 <= i < j < next.pending@.len() implies
                next.pending@[i] != next.pending@[j] by {
                assert(next.pending@[i] == self.pending@[i]);
                if j < self.pending@.len() { assert(next.pending@[j] == self.pending@[j]); }
            }
            assert forall|i: int, j: int| 0 <= i < next.pending@.len() && 0 <= j < next.covered@.len() implies
                next.pending@[i] != next.covered@[j].root by {
                if i < self.pending@.len() { assert(next.pending@[i] == self.pending@[i]); }
                else { self.position_of(j); }
            }
            assert(next.pending@[self.pending@.len() as int] == root);
        }
    }

    pub(super) proof fn promotion_consistent(&self, next: &Self, epoch: u64, record: CoveredRoot)
        requires self.consistent(), record.well_formed(), self.promoted(*next, epoch, record),
        ensures
            self.advanced(*next, epoch),
            next.consistent(),
            next.occupant(record.root.0) == Some(self.answer(record.root)),
            !next.withheld(self.answer(record.root)),
            self.occupant(record.root.0).is_none() ==> next.covered@ == self.covered@.push(record.observation()),
            self.occupant(record.root.0).is_some() ==> next.covered@ == self.covered@,
            next.lookup(self.answer(record.root)) == match self.occupant(record.root.0) {
                Some(held) => self.lookup(held),
                None => Some(match record.evidence {
                    Coverage::Seal { object } => Some(object),
                    _ => None,
                }),
            },
    {
        let root = record.root;
        if let Some(held) = self.occupant(root.0) {
            self.same_publications(next, held);
            let i = choose|i: int| self.first_at(root.0, i);
            assert(self.covered@[i].root == held);
            assert forall|j: int| 0 <= j < self.pending@.len() implies self.pending@[j] != held by {}
            assert(next.first_at(root.0, i));
            next.selected(root.0, i);
        } else {
            let n = self.covered@.len() as int;
            self.removed(root);
            assert forall|j: int| 0 <= j < n implies self.covered@[j].root.0 != root.0 by {
                self.position_of(j);
            }
            assert forall|i: int| 0 <= i < next.covered@.len() implies
                #[trigger] next.covered@[i].admissible() by {
                if i < n { assert(next.covered@[i] == self.covered@[i]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < next.covered@.len() implies
                #[trigger] next.covered@[i].root.0 != #[trigger] next.covered@[j].root.0 by {
                assert(next.covered@[i] == self.covered@[i]);
                if j < n { assert(next.covered@[j] == self.covered@[j]); }
            }
            assert forall|i: int, j: int| 0 <= i < next.pending@.len() && 0 <= j < next.covered@.len() implies
                next.pending@[i] != next.covered@[j].root by {
                let r = next.pending@[i];
                assert(next.pending@.contains(r));
                if j < n {
                    assert(next.covered@[j] == self.covered@[j]);
                    let k = choose|k: int| 0 <= k < self.pending@.len() && self.pending@[k] == r;
                    assert(self.pending@[k] != self.covered@[j].root);
                }
            }
            assert(next.consistent());
            next.position_of(n);
            next.publication_at(n);
        }
    }

    pub(super) proof fn may_retry(&self, next: &Self, epoch: u64, record: CoveredRoot)
        requires
            self.consistent(), record.well_formed(), self.promoted(*next, epoch, record),
            self.authorized(epoch, record.root, true),
        ensures
            next.authorized(epoch, record.root, true),
            next.epoch == epoch, next.answer(record.root) == self.answer(record.root),
            next.withheld(record.root) == (self.answer(record.root) != record.root),
    {
        self.promotion_consistent(next, epoch, record);
        assert forall|i: int| 0 <= i < next.covered@.len() implies
            next.covered@[i].root.0 <= record.root.0 by {
            if i < self.covered@.len() { assert(next.covered@[i] == self.covered@[i]); }
        }
    }

    pub(super) proof fn retry_preserves(&self, next: &Self, epoch: u64, record: CoveredRoot)
        requires
            self.epoch == epoch, self.occupant(record.root.0).is_some(),
            self.promoted(*next, epoch, record),
        ensures
            next.epoch == self.epoch, next.first_split_scan == self.first_split_scan,
            next.pending@ == self.pending@, next.covered@ == self.covered@,
            next.lookup(self.answer(record.root)) == self.lookup(self.answer(record.root)),
    {
        self.same_publications(next, self.answer(record.root));
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    /// Only writerless observations can be absent from an otherwise complete log.
    /// A sealed winner predating the hot projection survives a racing publication.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.resumable(*old(history)),
        ensures self.restores(*old(history), *final(history)),
    ))]
    pub fn resume_seals(&self, history: &mut RootHistory) {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.covered@.len(), self.consistent(),
                self.resumed(old(history).covered@, history.covered@, i as int),
                history.publications@ == old(history).publications@,
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            #[cfg(verus_keep_ghost)]
            let before = verus_exec_expr! { Ghost(history.covered@) };
            if let Some(installed) = self.covered[i].seal() { history.resume_seal(installed); }
            #[cfg(verus_keep_ghost)]
            proof! { self.resume_step(old(history).covered@, before@, history.covered@, i as int); }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: u64| #[trigger] coverage::lookup(history.covered@, at)
                == self.recovered(old(history).covered@, at) by {
                if self.occupant(at).is_some() {
                    let k = choose|j: int| self.first_at(at, j);
                    assert(self.visited(i as int, at));
                }
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.epoch <= epoch)))]
    pub(super) fn permits(&self, epoch: u64) -> bool { self.epoch <= epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.carried(epoch)))]
    pub(super) fn scan_at(&self, epoch: u64) -> Option<RegisteredRoot> {
        if self.epoch == epoch { self.first_split_scan } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        current.advanced(out, epoch),
        out.covered@ == covered@, out.pending@ == pending@,
    ))]
    pub(super) fn successor(
        current: &Self, epoch: u64, covered: Vec<RegisteredEntry>, pending: Vec<RegisteredRoot>,
    ) -> Self {
        Self { epoch, covered, pending, first_split_scan: current.scan_at(epoch) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).epoch <= epoch,
        ensures
            out == (old(self).carried(epoch) == next
                || expected.is_none() || old(self).carried(epoch) == expected),
            final(self).covered@ == old(self).covered@,
            final(self).pending@ == old(self).pending@,
            if !out || old(self).carried(epoch) == next { *final(self) == *old(self) }
            else { final(self).epoch == epoch && final(self).first_split_scan == next },
    ))]
    pub(super) fn edit_scan(
        &mut self, epoch: u64, expected: Option<RegisteredRoot>, next: Option<RegisteredRoot>,
    ) -> bool {
        let held = self.scan_at(epoch);
        if held == next { return true; }
        if expected.is_some() && held != expected { return false; }
        self.epoch = epoch;
        self.first_split_scan = next;
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            old(self).advanced(*final(self), epoch),
            final(self).covered@ == old(self).covered@,
            final(self).pending@ == old(self).pending@,
    ))]
    fn advance(&mut self, epoch: u64) {
        self.first_split_scan = self.scan_at(epoch);
        self.epoch = epoch;
    }

    // The old register already proved its pending identities distinct.
    // Copy each requested survivor once, suppressing only an exact winner.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.consistent(), old(next).consistent(), old(next).pending@.len() == 0,
            btree_set_inv(required),
        ensures
            final(next).consistent(), final(next).covered@ == old(next).covered@,
            final(next).epoch == old(next).epoch,
            final(next).first_split_scan == old(next).first_split_scan,
            final(next).pending@ == self.pending@.filter(Self::pending_filter(final(next).covered@,
                Self::requested(required@, newest, staging))),
            self.covered@ == final(next).covered@ && self.settled_holds(required@, newest, staging)
                ==> final(next).pending@ == self.pending@,
            forall|r: RegisteredRoot| #[trigger] final(next).withheld(r) ==
                (Self::requested(required@, newest, staging).contains(r) &&
                    self.withheld(r) && final(next).lookup(r).is_none()),
    ))]
    fn carry_pending(
        &self, next: &mut Self, required: &BTreeSet<u64>,
        newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    ) {
        #[cfg(verus_keep_ghost)]
        proof! {
            super::projection::key_order();
            assert(self.pending@.take(0).filter(Self::pending_filter(next.covered@,
                Self::requested(required@, newest, staging))) =~= Seq::<RegisteredRoot>::empty());
            assert(next.pending@ =~= Seq::<RegisteredRoot>::empty());
        }
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.pending@.len(), self.consistent(), next.consistent(),
                next.covered@ == old(next).covered@, next.epoch == old(next).epoch,
                next.first_split_scan == old(next).first_split_scan,
                btree_set_inv(required), obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
                self.filtered(*next, Self::requested(required@, newest, staging), i as int),
                self.covered@ == next.covered@ && self.settled_holds(required@, newest, staging)
                    ==> next.pending@ == self.pending@.take(i as int),
            decreases self.pending@.len() - i,
        ))]
        while i < self.pending.len() {
            let root = self.pending[i];
            #[cfg(verus_keep_ghost)]
            let before = verus_exec_expr! { Ghost(*next) };
            let needed = required.contains(&root.0);
            #[cfg(verus_keep_ghost)]
            proof! { lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq(required, &root.0, needed); }
            let wanted = needed || newest == Some(root) || staging == Some(root);
            #[cfg(verus_keep_ghost)]
            let mut inspected = verus_exec_expr! { Ghost(0nat) };
            if wanted && next.publication(root, #[cfg(verus_keep_ghost)] &mut inspected).is_none() {
                next.pending.push(root);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                self.filter_step(&before@, next, Self::requested(required@, newest, staging), i as int);
                if self.covered@ == next.covered@ && self.settled_holds(required@, newest, staging) {
                    self.same_publications(&before@, root);
                    assert(self.withheld(root));
                    assert(self.pending@.take(i + 1) =~= self.pending@.take(i as int).push(root));
                }
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.pending@.take(i as int) =~= self.pending@); }
    }

    /// Reconcile both requested uploads against the winners of this projection.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.consistent(), self.epoch <= epoch, positioned(covered@), btree_set_inv(required),
        ensures
            self.advanced(out.0, epoch), out.0.consistent(), out.0.covered@ == covered@,
            out.0.settled_holds(required@, newest, staging),
            out.0.pending@ == self.holds_in_order(epoch, covered@, required@, newest, staging),
            self.epoch == epoch && self.covered@ == covered@ && self.settled_holds(required@, newest, staging)
                ==> out.0.pending@ == self.pending@,
            out.1 == match newest { Some(root) => out.0.occupant(root.0), None => None },
            forall|r: RegisteredRoot| #[trigger] out.0.withheld(r) ==
                (((self.epoch == epoch && self.withheld(r) && required@.contains(r.0))
                    || newest == Some(r) || staging == Some(r)) && out.0.lookup(r).is_none()),
    ))]
    pub(super) fn writer_roots(
        &self, epoch: u64, covered: Vec<RegisteredEntry>, newest: Option<RegisteredRoot>,
        staging: Option<RegisteredRoot>, required: &BTreeSet<u64>,
    ) -> (Self, Option<RegisteredRoot>) {
        let mut next = Self::successor(self, epoch, covered, Vec::new());
        if self.epoch == epoch { self.carry_pending(&mut next, required, newest, staging); }
        #[cfg(verus_keep_ghost)]
        let carried = verus_exec_expr! { Ghost(next) };
        let winner = match newest { Some(root) => next.protect(root), None => None };
        #[cfg(verus_keep_ghost)]
        let selected = verus_exec_expr! { Ghost(next) };
        if let Some(root) = staging { let _ = next.protect(root); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if self.epoch != epoch { assert(carried@.pending@ =~= Seq::<RegisteredRoot>::empty()); }
            if let Some(root) = newest { carried@.protected_holds(&selected@, root); }
            if let Some(root) = staging { selected@.protected_holds(&next, root); }
            if let Some(root) = newest { carried@.same_winner(&next, root.0); }
            if self.epoch == epoch && self.covered@ == covered@ && self.settled_holds(required@, newest, staging) {
                if let Some(root) = newest {
                    self.same_publications(&carried@, root);
                    assert(self.withheld(root) || self.lookup(root).is_some());
                }
                if let Some(root) = staging {
                    self.same_publications(&selected@, root);
                    assert(self.withheld(root) || self.lookup(root).is_some());
                }
                assert(next.pending@ == self.pending@);
            }
            assert forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
                (((self.epoch == epoch && self.withheld(r) && required@.contains(r.0))
                    || newest == Some(r) || staging == Some(r)) && next.lookup(r).is_none()) by {
                carried@.same_publications(&next, r);
                selected@.same_publications(&next, r);
                assert(selected@.withheld(r) == (carried@.withheld(r) ||
                    (newest == Some(r) && carried@.lookup(r).is_none())));
            }
        }
        (next, winner)
    }

    /// Parking replaces the writer's obligations with one installed head.
    /// The split scan belongs to this epoch independently of that head.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).epoch <= epoch, record.well_formed(),
        ensures
            old(self).advanced(*final(self), epoch),
            final(self).consistent(),
            final(self).covered@ == seq![record.observation()],
            final(self).pending@.len() == 0,
            final(self).occupant(record.root.0) == Some(record.root),
            final(self).lookup(record.root) == Some(match record.evidence {
                Coverage::Seal { object } => Some(object),
                _ => None,
            }),
    ))]
    pub(super) fn park(&mut self, epoch: u64, record: CoveredRoot) {
        self.advance(epoch);
        self.pending.clear();
        self.covered.clear();
        self.covered.push(record.recorded());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.covered@ =~= seq![record.observation()]);
            self.position_of(0);
            self.publication_at(0);
        }
    }

    // Only boundary operations refuse a newer cut. Hot writers also
    // protect older bases. The first equal position decides both cases.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_err() == (boundary && self.newer(at)),
        out matches Ok(held) ==> held == self.occupant(at),
    ))]
    fn winner(&self, at: u64, boundary: bool) -> Result<Option<RegisteredRoot>, ()> {
        let mut incumbent = None;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.covered@.len(),
                boundary ==> forall|j: int| 0 <= j < i ==> self.covered@[j].root.0 <= at,
                incumbent.is_none() ==> forall|j: int| 0 <= j < i ==> self.covered@[j].root.0 != at,
                incumbent.is_some() ==> incumbent == self.occupant(at),
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            let held = self.covered[i].root;
            if boundary && held.0 > at {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.covered@[i as int].root.0 > at); }
                return Err(());
            }
            if held.0 == at && incumbent.is_none() {
                #[cfg(verus_keep_ghost)]
                proof! { self.selected(at, i as int); }
                if !boundary { return Ok(Some(held)); }
                incumbent = Some(held);
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if incumbent.is_none() { assert forall|j: int| !self.first_at(at, j) by {} }
        }
        Ok(incumbent)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.withheld(root),
        out matches Some(i) ==> i < self.pending@.len() && self.pending_at(root, i as int),
        out.is_none() ==> self.unstage(root) == self.pending@,
    ))]
    fn pending_slot(&self, root: RegisteredRoot) -> Option<usize> {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.pending@.len(),
                forall|j: int| 0 <= j < i ==> self.pending@[j] != root,
            decreases self.pending@.len() - i,
        ))]
        while i < self.pending.len() {
            if self.pending[i] == root {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.pending@[i as int] == root); }
                return Some(i);
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert forall|j: int| !self.pending_at(root, j) by {} }
        None
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires winner == old(self).occupant(root.0),
        ensures
            final(self).covered@ == old(self).covered@,
            final(self).pending@ == old(self).protected_pending(root),
            final(self).epoch == old(self).epoch,
            final(self).first_split_scan == old(self).first_split_scan,
    ))]
    fn keep(&mut self, root: RegisteredRoot, winner: Option<RegisteredRoot>) {
        if winner != Some(root) && self.pending_slot(root).is_none() {
            self.pending.push(root);
        }
    }

    /// Every staging decision retains a rival's files without publishing it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == old(self).occupant(root.0),
        old(self).staged(*final(self), old(self).epoch, root),
    ))]
    pub(super) fn protect(&mut self, root: RegisteredRoot) -> Option<RegisteredRoot> {
        let winner = self.winner(root.0, false).unwrap();
        self.keep(root, winner);
        winner
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).epoch <= epoch,
        ensures
            out.is_none() == old(self).newer(root.0),
            out.is_none() ==> *final(self) == *old(self),
            out matches Some(held) ==> held == old(self).answer(root)
                && old(self).staged(*final(self), epoch, root),
    ))]
    pub(super) fn stage(&mut self, epoch: u64, root: RegisteredRoot) -> Option<RegisteredRoot> {
        let Ok(winner) = self.winner(root.0, true) else { return None; };
        self.keep(root, winner);
        self.advance(epoch);
        Some(winner.unwrap_or(root))
    }

    /// A staged proposal needs its exact same-epoch hold or incumbent.
    /// A verified wake can restore a predecessor without a staging write.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).epoch <= epoch,
        ensures
            out.is_some() == old(self).authorized(epoch, record.root, requires_stage),
            out.is_none() ==> *final(self) == *old(self),
            out matches Some(held) ==> held == old(self).answer(record.root)
                && old(self).promoted(*final(self), epoch, record),
    ))]
    pub(super) fn boundary(
        &mut self, epoch: u64, record: CoveredRoot, requires_stage: bool,
    ) -> Option<RegisteredRoot> {
        if requires_stage && self.epoch != epoch { return None; }
        let Ok(winner) = self.winner(record.root.0, true) else { return None; };
        let needs_hold = requires_stage && winner != Some(record.root);
        let pending = if winner.is_none() || needs_hold { self.pending_slot(record.root) } else { None };
        if needs_hold && pending.is_none() { return None; }

        self.advance(epoch);
        if winner.is_some() { return winner; }
        if let Some(i) = pending {
            #[cfg(verus_keep_ghost)]
            proof! { old(self).removable(record.root, i as int); }
            self.pending.remove(i);
        }
        self.covered.push(record.recorded());
        Some(record.root)
    }
}
