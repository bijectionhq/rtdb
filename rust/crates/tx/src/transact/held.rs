//! The head a transaction state holds, with the only steps that change it.
//!
//! A head tells which retry keys its log decided, by the receipts it shows and the keeper bound it folded. It may
//! therefore change in three ways: it applies the next records of its log, another image of the same prefix takes its
//! place, or a stamped restore to its own end moves its cut to that restore's record, which decides nothing. The cuts of
//! both heads decide which, and a head that is none of these is refused. Each time the new head folds the bound of the
//! one it replaces. The Verus area `decided_once` shows each to be a step of `RTDB.Core.DecidedOnce`, and
//! that a decision made after the receipt lookup at such a head was never made before in its log.

#![allow(unexpected_cfgs)]

use crate::model::RecordOrder;
use rtdb_storage_encoding::coord::{TimedCut, Version};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Held<H> {
    head: H,
}

/// The records one step applies: from the cut the first follows through the cut of the last.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Records {
    from: TimedCut,
    through: TimedCut,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<H> Held<H> {
        pub(super) closed spec fn image(&self) -> H { self.head }
    }

    impl Records {
        pub(super) closed spec fn span(&self) -> (TimedCut, TimedCut) { (self.from, self.through) }

        #[verifier::type_invariant]
        closed spec fn ordered(&self) -> bool {
            &&& self.from.basis.database == self.through.basis.database
            &&& self.from.basis.version.0 < self.through.basis.version.0
            &&& self.through.after(self.from)
        }
    }

    pub(super) open spec fn reads<H, Cut: Fn(&H) -> TimedCut>(cut: Cut, at: spec_fn(H) -> TimedCut) -> bool {
        &&& forall|head: &H| #[trigger] cut.requires((head,))
        &&& forall|head: &H, out: TimedCut| #[trigger] cut.ensures((head,), out) ==> out == at(*head)
    }

    /// `next` is `held` moved to the later version `record`, at the same time in the same database.
    pub(super) open spec fn moved_to(held: TimedCut, record: Version, next: TimedCut) -> bool {
        &&& held.basis.version.0 < record.0
        &&& next.basis.database == held.basis.database
        &&& next.basis.version == record
        &&& next.system_time == held.system_time
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a == b)))]
fn same_cut(a: TimedCut, b: TimedCut) -> bool {
    a.basis.is_at(b.basis.database_id(), b.basis.position()) && a.system_time.0 == b.system_time.0
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Records {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.span() == order.pair()))]
    pub(super) fn of(order: &RecordOrder) -> Self {
        let (from, through) = order.cuts();
        Self { from, through }
    }

    /// These records and then `next`, which follows the last of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> next.span().0 == self.span().1,
        out matches Some(both) ==> both.span() == (self.span().0, next.span().1),
    ))]
    pub(super) fn then(self, next: Self) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(&self);
            use_type_invariant(&next);
        }
        if !same_cut(next.from, self.through) { return None; }
        Some(Self { from: self.from, through: next.through })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg(verus_keep_ghost)]
verus! {
    pub type CutModel<H> = spec_fn(H) -> TimedCut;
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H> Held<H> {
    /// The head a state starts from: a birth, or a root opened from storage.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.image() == head))]
    pub(super) fn opened(head: H) -> Self { Self { head } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.image()))]
    pub(super) fn get(&self) -> &H { &self.head }

    /// `next` in this head's place, at the same cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|head: &H| #[trigger] cut.requires((head,)),
            keep.requires((next, &self.image())),
        ensures
            forall|at: CutModel<H>| #[trigger] reads(cut, at) ==> (out is Some <==> at(next) == at(self.image())),
            out matches Some(held) ==> keep.ensures((next, &self.image()), held.image()),
    ))]
    pub(super) fn replaced<Cut: Fn(&H) -> TimedCut, Keep: FnOnce(H, &H) -> H>(
        &self, next: H, cut: Cut, keep: Keep,
    ) -> Option<Self> {
        if !same_cut(cut(&next), cut(&self.head)) { return None; }
        Some(Self { head: keep(next, &self.head) })
    }

    /// `next`, which applies `records` to this head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|head: &H| #[trigger] cut.requires((head,)),
            keep.requires((next, &self.image())),
        ensures
            forall|at: CutModel<H>| #[trigger] reads(cut, at) ==> {
                &&& out is Some <==> records.span() == (at(self.image()), at(next))
                &&& out matches Some(_) ==> at(self.image()).basis.version.0 < at(next).basis.version.0
                    && at(next).after(at(self.image()))
            },
            out matches Some(held) ==> keep.ensures((next, &self.image()), held.image()),
    ))]
    pub(super) fn appended<Cut: Fn(&H) -> TimedCut, Keep: FnOnce(H, &H) -> H>(
        &self, records: Records, next: H, cut: Cut, keep: Keep,
    ) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&records); }
        if !same_cut(records.from, cut(&self.head)) || !same_cut(records.through, cut(&next)) { return None; }
        Some(Self { head: keep(next, &self.head) })
    }

    /// `next`, over which the stamped restore at `record` restored this head to its own end. No other record that decides
    /// nothing moves the cut: a control record goes through [`Self::replaced`], which refuses a moved one. The caller
    /// owes that the log decides nothing after this head through `record`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|head: &H| #[trigger] cut.requires((head,)),
            keep.requires((next, &self.image())),
        ensures
            forall|at: CutModel<H>| #[trigger] reads(cut, at) ==> (out is Some <==> moved_to(at(self.image()), record, at(next))),
            out matches Some(held) ==> keep.ensures((next, &self.image()), held.image()),
    ))]
    pub(super) fn restored_to_its_end<Cut: Fn(&H) -> TimedCut, Keep: FnOnce(H, &H) -> H>(
        &self, record: Version, next: H, cut: Cut, keep: Keep,
    ) -> Option<Self> {
        let (held, moved) = (cut(&self.head), cut(&next));
        if held.basis.position() >= record.0 { return None; }
        if !moved.basis.is_at(held.basis.database_id(), record.0) || moved.system_time.0 != held.system_time.0 { return None; }
        Some(Self { head: keep(next, &self.head) })
    }

    /// This head as the successor of `previous`, whose bound `keep` folds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires keep.requires((self.image(), &previous.image())),
        ensures keep.ensures((self.image(), &previous.image()), out.image()),
    ))]
    pub(super) fn succeeding<Keep: FnOnce(H, &H) -> H>(self, previous: &Self, keep: Keep) -> Self {
        Self { head: keep(self.head, &previous.head) }
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<H> std::ops::Deref for Held<H> {
    type Target = H;

    fn deref(&self) -> &H { &self.head }
}
