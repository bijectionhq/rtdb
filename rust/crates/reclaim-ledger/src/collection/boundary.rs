//! Decide a boundary edit on the exact register observed for this write.
//! Both stored lists ascend, so their order carries no information.
//! A losing upload remains pending until a later projection retires its hold.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use super::register::{CoveredRoot, RegisteredEntry, RegisteredRoot, RootRegister};
use super::validation::before;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::root_history::RootHistory;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{coverage::{self, RootHistory}, validation::{self, ascending, precedes}, winners::positions};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::register::Coverage;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn positioned(entries: Seq<RegisteredEntry>) -> bool {
    &&& forall|i: int| 0 <= i < entries.len() ==> #[trigger] entries[i].admissible()
    &&& forall|i: int, j: int| 0 <= i < j < entries.len() ==>
        #[trigger] entries[i].root.0 < #[trigger] entries[j].root.0
}

// Some covered entry of `new` reaches `at`.
pub(super) open spec fn covers_cut(new: Seq<RegisteredEntry>, at: u64) -> bool {
    exists|j: int| #![trigger new[j]] 0 <= j < new.len() && at <= new[j].root.0
}

// Every covered cut has one at or beyond it after the edit. A trim decided
// on an old entry then still has a covered root that answers for it.
pub(super) open spec fn reaches(old: Seq<RegisteredEntry>, new: Seq<RegisteredEntry>) -> bool {
    forall|i: int| #![trigger covers_cut(new, old[i].root.0)] #![trigger old[i]]
        0 <= i < old.len() ==> covers_cut(new, old[i].root.0)
}

// The same statement over the cuts alone. It is linked to the Lean contract
// `RegisteredDrop.Kept` in verification/rtdb/link/areas/register_edit.
// lean-link: register_edit = RTDB.System.Multi.RegisteredDrop.Kept
pub(super) open spec fn cuts_kept(old: Seq<u64>, new: Seq<u64>) -> bool {
    forall|i: int| #![trigger old[i]] 0 <= i < old.len() ==>
        exists|j: int| #![trigger new[j]] 0 <= j < new.len() && old[i] <= new[j]
}

proof fn max_entry(s: Seq<RegisteredEntry>) -> (k: int)
    requires s.len() > 0,
    ensures
        0 <= k < s.len(),
        forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).root.0 <= s[k].root.0,
    decreases s.len(),
{
    if s.len() == 1 {
        0
    } else {
        let rest = s.drop_last();
        let m = max_entry(rest);
        assert(rest[m] == s[m]);
        let last = s.len() - 1;
        let k = if s[last].root.0 >= s[m].root.0 { last } else { m };
        assert forall|i: int| 0 <= i < s.len() implies (#[trigger] s[i]).root.0 <= s[k].root.0 by {
            if i < last { assert(rest[i] == s[i]); }
        }
        k
    }
}

pub(super) proof fn kept_by_cuts(old: Seq<RegisteredEntry>, new: Seq<RegisteredEntry>)
    ensures reaches(old, new) == cuts_kept(positions(old), positions(new)),
{
    let a = positions(old);
    let b = positions(new);
    if reaches(old, new) {
        if old.len() > 0 {
            let k = max_entry(old);
            assert(covers_cut(new, old[k].root.0));
            let j = choose|j: int| #![trigger new[j]] 0 <= j < new.len() && old[k].root.0 <= new[j].root.0;
            assert(b[j] == new[j].root.0);
            assert forall|i: int| 0 <= i < a.len() implies (#[trigger] a[i]) <= b[j] by {
                assert(a[i] == old[i].root.0);
            }
        }
    }
    if cuts_kept(a, b) {
        assert forall|i: int| 0 <= i < old.len() implies #[trigger] covers_cut(new, old[i].root.0) by {
            assert(a[i] == old[i].root.0);
            let j = choose|j: int| #![trigger b[j]] 0 <= j < b.len() && a[i] <= b[j];
            assert(b[j] == new[j].root.0);
            assert(old[i].root.0 <= new[j].root.0);
        }
    }
}

// Some covered root answers for every position through `at`.
pub(super) open spec fn answers(entries: Seq<RegisteredEntry>, at: Option<u64>) -> bool {
    at matches Some(at) ==> exists|j: int| 0 <= j < entries.len() && at <= (#[trigger] entries[j]).root.0
}

pub(super) open spec fn newest_of(entries: Seq<RegisteredEntry>, at: Option<u64>) -> bool {
    match at {
        Some(at) => entries.len() > 0 && at == entries.last().root.0,
        None => entries.len() == 0,
    }
}

// Answering for the newest cut is the whole contract of an edit.
pub(super) proof fn newest_decides(old: Seq<RegisteredEntry>, held: Option<u64>, new: Seq<RegisteredEntry>)
    requires positioned(old), newest_of(old, held),
    ensures answers(new, held) == reaches(old, new),
{
    if let Some(at) = held {
        let last = old.len() - 1;
        assert(old[last].root.0 == at);
        if answers(new, held) {
            let j = choose|j: int| 0 <= j < new.len() && at <= (#[trigger] new[j]).root.0;
            assert forall|i: int| 0 <= i < old.len() implies exists|j: int| 0 <= j < new.len()
                && (#[trigger] old[i]).root.0 <= (#[trigger] new[j]).root.0 by {
                if i < last { assert(old[i].root.0 < old[last].root.0); }
                assert(old[i].root.0 <= new[j].root.0);
            }
        }
        if reaches(old, new) {
            let j = choose|j: int| 0 <= j < new.len() && old[last].root.0 <= (#[trigger] new[j]).root.0;
            assert(at <= new[j].root.0);
        }
    }
}

// An edit that only adds entries keeps every cut.
pub(super) proof fn extended(old: Seq<RegisteredEntry>, new: Seq<RegisteredEntry>)
    requires old.len() <= new.len(), forall|i: int| 0 <= i < old.len() ==> #[trigger] new[i] == old[i],
    ensures reaches(old, new),
{
    assert forall|i: int| 0 <= i < old.len() implies #[trigger] covers_cut(new, old[i].root.0) by {
        assert(new[i] == old[i]);
        assert(old[i].root.0 <= new[i].root.0);
    }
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

    // Collection deletes no file of a pending or published root. A root it
    // released stays listed until its object goes, so once nothing newer is
    // covered it may stand as the newest object with part of its files gone.
    pub closed spec fn supplied(self, root: RegisteredRoot) -> bool {
        self.holding(root) || self.newer(root.0)
    }

    pub closed spec fn holding(self, root: RegisteredRoot) -> bool {
        self.withheld(root) || self.lookup(root).is_some()
    }

    pub(super) open spec fn answer(self, root: RegisteredRoot) -> RegisteredRoot {
        match self.occupant(root.0) { Some(held) => held, None => root }
    }

    pub(super) open spec fn authorized(self, epoch: u64, root: RegisteredRoot, requires_stage: bool) -> bool {
        &&& !self.newer(root.0)
        &&& !requires_stage || (self.epoch == epoch
            && (self.occupant(root.0) == Some(root) || self.withheld(root)))
    }

    pub(super) closed spec fn staged(self, next: Self, epoch: u64, root: RegisteredRoot) -> bool {
        &&& next.epoch == epoch
        &&& next.covered@ == self.covered@
        &&& ascending(next.pending@)
        &&& forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
            (self.withheld(r) || (r == root && self.occupant(root.0) != Some(root)))
    }

    pub(super) closed spec fn promoted(self, next: Self, epoch: u64, record: CoveredRoot) -> bool {
        &&& next.epoch == epoch
        &&& !self.newer(record.root.0)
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

    // Each list has one storage order, no catalog is both pending and
    // covered, and each observation satisfies its structural rule.
    pub(super) open spec fn consistent(self) -> bool {
        &&& positioned(self.covered@)
        &&& ascending(self.pending@)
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

    // The answer of `RootRegister::publication` for a root is whether that
    // root occupies its position: on a consistent register the register
    // winner at a cut is exactly what the verified read publishes there
    // (RTDB.System.Multi.NativeOpening.publication_occupant). Checked in the
    // segment_collection dependency area, which mounts this file.
    pub(super) proof fn publication_occupies(&self, root: RegisteredRoot)
        requires self.consistent(),
        ensures self.lookup(root).is_some() == (self.occupant(root.0) == Some(root)),
    {
        self.occurrence(root);
        if exists|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root {
            let i = choose|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root;
            self.position_of(i);
        }
        if self.occupant(root.0) == Some(root) {
            let i = choose|i: int| self.first_at(root.0, i);
            assert(0 <= i < self.covered@.len() && self.covered@[i].root == root);
        }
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
        self.publication_occupies(root);
        if self.lookup(root).is_some() {
            let i = choose|i: int| coverage::holds(self.covered@, root.0, i);
            assert forall|j: int| 0 <= j < i implies self.covered@[j].root.0 != self.covered@[i].root.0 by {}
            self.publication_at(i);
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

    // The hold set and the storage order determine the stored list.
    pub(super) proof fn same_pending(&self, other: &Self)
        requires
            self.consistent(), other.consistent(),
            forall|r: RegisteredRoot| #[trigger] self.withheld(r) == #[trigger] other.withheld(r),
        ensures self.pending@ == other.pending@,
    {
        assert forall|r: RegisteredRoot| #[trigger] self.pending@.contains(r) ==
            #[trigger] other.pending@.contains(r) by {
            assert(self.withheld(r) == other.withheld(r));
        }
        validation::same_members(self.pending@, other.pending@);
    }

    // A retry can carry an exact upload even if no floor currently
    // names its position.
    spec fn requested(
        required: Set<u64>, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>, r: RegisteredRoot,
    ) -> bool {
        required.contains(r.0) || newest == Some(r) || staging == Some(r)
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
            ascending(self.unstage(root)),
    {
        let t = self.unstage(root);
        if self.withheld(root) {
            let i = choose|i: int| 0 <= i < self.pending@.len() && self.pending@[i] == root;
            assert forall|j: int| 0 <= j < i implies self.pending@[j] != root by {
                validation::compared(self.pending@[j], self.pending@[i]);
            }
            self.removable(root, i);
            assert forall|j: int| 0 <= j < t.len() implies t[j] != root by {
                if j < i { assert(t[j] == self.pending@[j]); }
                else {
                    assert(t[j] == self.pending@[j + 1]);
                    validation::compared(self.pending@[i], self.pending@[j + 1]);
                }
            }
            assert forall|r: RegisteredRoot| #[trigger] t.contains(r) implies self.pending@.contains(r) by {
                let j = choose|j: int| 0 <= j < t.len() && t[j] == r;
                assert(t[j] == self.pending@[if j < i { j } else { j + 1 }]);
            }
            assert forall|j: int, k: int| 0 <= j < k < t.len() implies
                precedes(#[trigger] t[j], #[trigger] t[k]) by {
                let x = if j < i { j } else { j + 1 };
                let y = if k < i { k } else { k + 1 };
                assert(t[j] == self.pending@[x] && t[k] == self.pending@[y]);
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
        assert forall|i: int, j: int| 0 <= i < next.pending@.len() && 0 <= j < next.covered@.len() implies
            next.pending@[i] != next.covered@[j].root by {
            let r = next.pending@[i];
            assert(next.withheld(r));
            self.position_of(j);
            if self.withheld(r) {
                let k = choose|k: int| 0 <= k < self.pending@.len() && self.pending@[k] == r;
                assert(self.pending@[k] != self.covered@[j].root);
            }
        }
    }

    pub(super) proof fn promotion_consistent(&self, next: &Self, epoch: u64, record: CoveredRoot)
        requires self.consistent(), record.well_formed(), self.promoted(*next, epoch, record),
        ensures
            next.epoch == epoch,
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
                #[trigger] next.covered@[i].root.0 < #[trigger] next.covered@[j].root.0 by {
                assert(next.covered@[i] == self.covered@[i]);
                assert(self.covered@[i].root.0 <= root.0);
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
            next.epoch == self.epoch,
            next.pending@ == self.pending@, next.covered@ == self.covered@,
            next.lookup(self.answer(record.root)) == self.lookup(self.answer(record.root)),
    {
        self.same_publications(next, self.answer(record.root));
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RootRegister {
    /// Only writerless observations can be absent from an otherwise complete log.
    /// A sealed winner predating the hot projection survives a racing publication.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires self.resumable(*old(history)),
        ensures self.restores(*old(history), *final(history)),
    ))]
    pub fn resume_seals(&self, history: &mut RootHistory) {
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self.covered@.len(), self.consistent(),
                self.resumed(old(history).covered@, history.covered@, i as int),
                history.publications@ == old(history).publications@,
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            let before = verus_exec_expr! { Ghost(history.covered@) };
            if let Some(installed) = self.covered[i].seal() { history.resume_seal(installed); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { self.resume_step(old(history).covered@, before@, history.covered@, i as int); }
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self.epoch <= epoch)))]
    pub(super) fn permits(&self, epoch: u64) -> bool { self.epoch <= epoch }

    /// Whether a head sealed at `at` would reach every cut this register covers: exactly when [`Self::park`] at `at`
    /// keeps the newest one.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == !self.newer(at)))]
    pub(super) fn admits_park(&self, at: u64) -> bool { self.winner(at, true).is_ok() }

    /// Whether a recovery may replay from the listed object of `root`: this register holds the root pending or
    /// publishes it, or publishes one past it. Any other listed root is an upload its writer gave up, which
    /// collection deletes file by file and whose object goes after its pages.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.supplied(root)))]
    pub fn supplies(&self, root: RegisteredRoot) -> bool {
        self.holds(root) || self.winner(root.0, true).is_err()
    }

    /// Whether this register holds the files of `root`: pending or published. Collection deletes no file of such a root.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.holding(root)))]
    pub fn holds(&self, root: RegisteredRoot) -> bool {
        if self.pending_slot(root).is_some() { return true; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let mut inspected = verus_exec_expr! { Ghost(0nat) };
        self.publication(root, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] &mut inspected).is_some()
    }

    /// The newest covered cut. Covered roots ascend, so it is stored last.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures newest_of(self.covered@, out)))]
    pub(super) fn newest_cut(&self) -> Option<u64> {
        let n = self.covered.len();
        if n == 0 { None } else { Some(self.covered[n - 1].root.0) }
    }

    /// Whether this register still covers a root at or beyond `held`, the newest cut covered before an edit. That
    /// decides it for every cut covered then ([`reaches`], by `newest_decides`).
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.consistent(),
        ensures out == answers(self.covered@, held),
    ))]
    pub(super) fn keeps_newest(&self, held: Option<u64>) -> bool {
        let out = match (held, self.newest_cut()) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(held), Some(kept)) => held <= kept,
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let new = self.covered@;
            if held is Some && new.len() > 0 {
                let at = held.unwrap();
                let last = new.len() - 1;
                if out {
                    assert(at <= new[last].root.0);
                } else {
                    assert forall|j: int| 0 <= j < new.len() implies (#[trigger] new[j]).root.0 < at by {
                        if j < last { assert(new[j].root.0 < new[last].root.0); }
                    }
                }
            }
        }
        out
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires self.consistent(), old(next).consistent(), old(next).pending@.len() == 0,
            btree_set_inv(required),
        ensures
            final(next).consistent(), final(next).covered@ == old(next).covered@,
            final(next).epoch == old(next).epoch,
            forall|r: RegisteredRoot| #[trigger] final(next).withheld(r) ==
                (Self::requested(required@, newest, staging, r) &&
                    self.withheld(r) && final(next).lookup(r).is_none()),
    ))]
    fn carry_pending(
        &self, next: &mut Self, required: &BTreeSet<u64>,
        newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    ) {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { super::projection::key_order(); }
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self.pending@.len(), self.consistent(), next.consistent(),
                next.covered@ == old(next).covered@, next.epoch == old(next).epoch,
                btree_set_inv(required), obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
                forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
                    (Self::requested(required@, newest, staging, r) &&
                        self.pending@.take(i as int).contains(r) && next.lookup(r).is_none()),
            decreases self.pending@.len() - i,
        ))]
        while i < self.pending.len() {
            let root = self.pending[i];
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            let before = verus_exec_expr! { Ghost(*next) };
            let needed = required.contains(&root.0);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq(required, &root.0, needed); }
            if needed || newest == Some(root) || staging == Some(root) { next.hold(root); }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(self.pending@.take(i + 1) =~= self.pending@.take(i as int).push(root));
                assert forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
                    (Self::requested(required@, newest, staging, r) &&
                        self.pending@.take(i + 1).contains(r) && next.lookup(r).is_none()) by {
                    before@.same_publications(next, r);
                    vstd::seq_lib::lemma_seq_contains_after_push(self.pending@.take(i as int), root, r);
                    assert(before@.withheld(r) == (Self::requested(required@, newest, staging, r) &&
                        self.pending@.take(i as int).contains(r) && before@.lookup(r).is_none()));
                }
            }
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(self.pending@.take(i as int) =~= self.pending@); }
    }

    /// Reconcile both requested uploads against the winners of this projection.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.consistent(), self.epoch <= epoch, positioned(covered@), btree_set_inv(required),
        ensures
            out.0.epoch == epoch, out.0.consistent(), out.0.covered@ == covered@,
            out.0.settled_holds(required@, newest, staging),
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
        let mut next = Self { epoch, covered, pending: Vec::new() };
        if self.epoch == epoch { self.carry_pending(&mut next, required, newest, staging); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let carried = verus_exec_expr! { Ghost(next) };
        let winner = match newest { Some(root) => next.protect(root), None => None };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let selected = verus_exec_expr! { Ghost(next) };
        if let Some(root) = staging { next.hold(root); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if let Some(root) = newest { carried@.same_winner(&next, root.0); }
            assert forall|r: RegisteredRoot| #[trigger] next.withheld(r) ==
                (((self.epoch == epoch && self.withheld(r) && required@.contains(r.0))
                    || newest == Some(r) || staging == Some(r)) && next.lookup(r).is_none()) by {
                carried@.same_publications(&next, r);
                selected@.same_publications(&next, r);
                assert(selected@.withheld(r) == (carried@.withheld(r) ||
                    (newest == Some(r) && carried@.lookup(r).is_none())));
            }
            if self.epoch == epoch && self.covered@ == covered@ && self.settled_holds(required@, newest, staging) {
                assert forall|r: RegisteredRoot| #[trigger] self.withheld(r) == #[trigger] next.withheld(r) by {
                    self.same_publications(&next, r);
                }
                self.same_pending(&next);
            }
        }
        (next, winner)
    }

    /// Parking replaces the writer's obligations with one installed head. It
    /// keeps the newest cut exactly when no covered root lies past that head.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires old(self).epoch <= epoch, record.well_formed(),
        ensures
            final(self).epoch == epoch,
            final(self).consistent(),
            final(self).covered@ == seq![record.observation()],
            final(self).pending@.len() == 0,
            final(self).occupant(record.root.0) == Some(record.root),
            final(self).lookup(record.root) == Some(match record.evidence {
                Coverage::Seal { object } => Some(object),
                _ => None,
            }),
            reaches(old(self).covered@, final(self).covered@) == !old(self).newer(record.root.0),
    ))]
    pub(super) fn park(&mut self, epoch: u64, record: CoveredRoot) {
        self.epoch = epoch;
        self.pending.clear();
        self.covered.clear();
        self.covered.push(record.recorded());
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(self.covered@ =~= seq![record.observation()]);
            self.position_of(0);
            self.publication_at(0);
            let prior = old(self).covered@;
            assert(self.covered@[0].root == record.root);
            if old(self).newer(record.root.0) {
                let i = choose|i: int| 0 <= i < prior.len() && prior[i].root.0 > record.root.0;
                assert(prior[i].root.0 > record.root.0);
                assert(!reaches(prior, self.covered@));
            } else {
                assert forall|i: int| 0 <= i < prior.len() implies exists|j: int| 0 <= j < self.covered@.len()
                    && (#[trigger] prior[i]).root.0 <= (#[trigger] self.covered@[j]).root.0 by {
                    assert(prior[i].root.0 <= self.covered@[0].root.0);
                }
            }
        }
    }

    // Only boundary operations refuse a newer cut. Hot writers also
    // protect older bases. The first equal position decides both cases.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.is_err() == (boundary && self.newer(at)),
        out matches Ok(held) ==> held == self.occupant(at),
    ))]
    fn winner(&self, at: u64, boundary: bool) -> Result<Option<RegisteredRoot>, ()> {
        let mut incumbent = None;
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(self.covered@[i as int].root.0 > at); }
                return Err(());
            }
            if held.0 == at && incumbent.is_none() {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { self.selected(at, i as int); }
                if !boundary { return Ok(Some(held)); }
                incumbent = Some(held);
            }
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if incumbent.is_none() { assert forall|j: int| !self.first_at(at, j) by {} }
        }
        Ok(incumbent)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.is_some() == self.withheld(root),
        out matches Some(i) ==> i < self.pending@.len() && self.pending_at(root, i as int),
        out.is_none() ==> self.unstage(root) == self.pending@,
    ))]
    fn pending_slot(&self, root: RegisteredRoot) -> Option<usize> {
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self.pending@.len(),
                forall|j: int| 0 <= j < i ==> self.pending@[j] != root,
            decreases self.pending@.len() - i,
        ))]
        while i < self.pending.len() {
            if self.pending[i] == root {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(self.pending@[i as int] == root); }
                return Some(i);
            }
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert forall|j: int| !self.pending_at(root, j) by {} }
        None
    }

    /// Withhold a root's files unless it is already published. The hold
    /// goes to its one place in the stored list, and a repeat changes nothing.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires old(self).consistent(),
        ensures
            final(self).consistent(),
            old(self).staged(*final(self), old(self).epoch, root),
            final(self).covered@ == old(self).covered@,
            final(self).epoch == old(self).epoch,
            forall|r: RegisteredRoot| #[trigger] final(self).withheld(r) ==
                (old(self).withheld(r) || (r == root && old(self).lookup(root).is_none())),
    ))]
    fn hold(&mut self, root: RegisteredRoot) {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let mut inspected = verus_exec_expr! { Ghost(0nat) };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { self.publication_occupies(root); }
        if self.publication(root, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] &mut inspected).is_some() { return; }
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self.pending@.len(), *self == *old(self),
                forall|k: int| 0 <= k < i ==> precedes(#[trigger] self.pending@[k], root),
            decreases self.pending@.len() - i,
        ))]
        while i < self.pending.len() && before(self.pending[i], root) { i += 1; }
        if i < self.pending.len() && !before(root, self.pending[i]) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                validation::compared(self.pending@[i as int], root);
                assert(self.pending@[i as int] == root);
                assert(self.withheld(root));
            }
            return;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|k: int| i <= k < self.pending@.len() implies
                precedes(root, #[trigger] self.pending@[k]) by {
                if k > i { validation::chained(root, self.pending@[i as int], self.pending@[k]); }
            }
            validation::placed(self.pending@, i as int, root);
        }
        self.pending.insert(i, root);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|r: RegisteredRoot| #[trigger] self.withheld(r) ==
                (old(self).withheld(r) || r == root) by {
                assert(self.pending@.contains(r) == (old(self).pending@.contains(r) || r == root));
            }
            old(self).stage_consistent(self, old(self).epoch, root);
        }
    }

    /// Every staging decision retains a rival's files without publishing it.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).consistent(),
        ensures
            final(self).consistent(), out == old(self).occupant(root.0),
            final(self).covered@ == old(self).covered@,
            final(self).epoch == old(self).epoch,
            forall|r: RegisteredRoot| #[trigger] final(self).withheld(r) ==
                (old(self).withheld(r) || (r == root && old(self).lookup(root).is_none())),
    ))]
    pub(super) fn protect(&mut self, root: RegisteredRoot) -> Option<RegisteredRoot> {
        let winner = self.winner(root.0, false).unwrap();
        self.hold(root);
        winner
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).epoch <= epoch, old(self).consistent(),
        ensures
            out.is_none() == old(self).newer(root.0),
            final(self).consistent(), final(self).covered@ == old(self).covered@,
            out.is_some() ==> final(self).epoch == epoch,
            out.is_none() ==> *final(self) == *old(self),
            out matches Some(held) ==> held == old(self).answer(root)
                && old(self).staged(*final(self), epoch, root),
    ))]
    pub(super) fn stage(&mut self, epoch: u64, root: RegisteredRoot) -> Option<RegisteredRoot> {
        let Ok(winner) = self.winner(root.0, true) else { return None; };
        self.hold(root);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let held = verus_exec_expr! { Ghost(*self) };
        self.epoch = epoch;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|r: RegisteredRoot| #[trigger] self.withheld(r) == held@.withheld(r) by {}
        }
        Some(winner.unwrap_or(root))
    }

    /// A staged proposal needs its exact same-epoch hold or incumbent.
    /// A verified wake can restore a predecessor without a staging write.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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

        self.epoch = epoch;
        if winner.is_some() { return winner; }
        if let Some(i) = pending {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { old(self).removable(record.root, i as int); }
            self.pending.remove(i);
        }
        self.covered.push(record.recorded());
        Some(record.root)
    }
}
