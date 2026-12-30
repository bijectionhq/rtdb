//! What one record changes in a transaction state, and what a group of records changes at once.
//!
//! A commit, a promoted group of commits, a replay, a follower and a birth all install a [`GroupChange`], and only
//! [`super::TransactState::install`] takes one. A [`RecordChange`] names every part of the state that a record can change. No
//! function takes it, or the state itself, apart with `..`. So a new part of the state does not compile before it is said here
//! how a record changes it.
//!
//! The Verus area `one_step` mounts this file. Its laws say that the state after a commit is the state after a replay of the
//! same records, and that a row whose value differs after a group is one that the conflict check sees.
//!
//! Two things that a writer holds beside this state follow from it. The masks of its decisions must hold the newest erase that
//! the state folded before the next decision is made (`WriterCore::unmasked_erase`). The deadlines of a row are what the folded
//! rows give (area `deadline_rebuild`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one record changes. `rows` is the write that also gives the keys of the conflict check.
pub(super) struct RecordChange<Records, Rows, Meta, Event, Notice> {
    /// The checked step of the cut.
    pub(super) records: Records,
    pub(super) rows: Rows,
    /// The metadata that the record leaves.
    pub(super) meta: Meta,
    /// What an erase tells the catalog of files.
    pub(super) events: Vec<Event>,
    /// The ledger entry that an erase owes.
    pub(super) owed: Option<Notice>,
}

/// What the records of a group change, in their order. A record with events or a notice stands alone: its events act on the head
/// that it leaves, and not on the one after a later record.
pub(super) struct GroupChange<Records, Rows, Meta, Event, Notice> {
    pub(super) records: Records,
    pub(super) rows: Vec<Rows>,
    pub(super) meta: Meta,
    pub(super) events: Vec<Event>,
    pub(super) owed: Option<Notice>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<Records, Rows, Meta, Event, Notice> RecordChange<Records, Rows, Meta, Event, Notice> {
    pub(super) open spec fn is_plain(self) -> bool { self.events@.len() == 0 && self.owed is None }
}

pub(super) open spec fn rows_of<Records, Rows, Meta, Event, Notice>(
    changes: Seq<RecordChange<Records, Rows, Meta, Event, Notice>>,
) -> Seq<Rows> {
    changes.map_values(|change: RecordChange<Records, Rows, Meta, Event, Notice>| change.rows)
}

impl<Records, Rows, Meta, Event, Notice> GroupChange<Records, Rows, Meta, Event, Notice> {
    /// This is what the records with `changes` change together.
    pub(super) open spec fn holds(self, changes: Seq<RecordChange<Records, Rows, Meta, Event, Notice>>) -> bool {
        &&& changes.len() > 0
        &&& self.rows@ == rows_of(changes)
        &&& self.meta == changes.last().meta
        &&& self.events@ == changes.last().events@
        &&& self.owed == changes.last().owed
        &&& changes.len() > 1 ==> forall|i: int| 0 <= i < changes.len() ==> (#[trigger] changes[i]).is_plain()
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Records, Rows, Meta, Event, Notice> GroupChange<Records, Rows, Meta, Event, Notice> {
    /// The group of one record.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.holds(seq![change]), out.records == change.records))]
    pub(super) fn first(change: RecordChange<Records, Rows, Meta, Event, Notice>) -> Self {
        let RecordChange { records, rows, meta, events, owed } = change;
        let mut all = Vec::with_capacity(1);
        all.push(rows);
        #[cfg(verus_keep_ghost)]
        proof! { assert(all@ =~= rows_of(seq![change])); }
        Self { records, rows: all, meta, events, owed }
    }

    /// These records and then the one that `change` is of. `None` where `follows` refuses the order, or where one of them does
    /// not stand in a group with others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(follows, (self.records, change.records)),
        ensures
            out matches Some(both) ==> call_ensures(follows, (self.records, change.records), Some(both.records)),
            out matches Some(both) ==> forall|changes: Seq<RecordChange<Records, Rows, Meta, Event, Notice>>|
                #[trigger] self.holds(changes) ==> both.holds(changes.push(change)),
            out is None ==> !change.is_plain() || self.events@.len() > 0 || self.owed is Some
                || call_ensures(follows, (self.records, change.records), None),
    ))]
    pub(super) fn then(
        self, change: RecordChange<Records, Rows, Meta, Event, Notice>, follows: impl FnOnce(Records, Records) -> Option<Records>,
    ) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost group = self; }
        let Self { records, rows: earlier_rows, meta: _, events: earlier_events, owed: earlier_owed } = self;
        let RecordChange { records: next, rows, meta, events, owed } = change;
        if earlier_events.len() != 0 || events.len() != 0 || earlier_owed.is_some() || owed.is_some() { return None; }
        let Some(records) = follows(records, next) else { return None };
        let mut all = earlier_rows;
        all.push(rows);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|changes: Seq<RecordChange<Records, Rows, Meta, Event, Notice>>| #[trigger] group.holds(changes) implies {
                &&& all@ == rows_of(changes.push(change))
                &&& forall|i: int| 0 <= i < changes.push(change).len() ==> (#[trigger] changes.push(change)[i]).is_plain()
            } by {
                assert(all@ =~= rows_of(changes.push(change)));
                assert forall|i: int| 0 <= i < changes.push(change).len() implies (#[trigger] changes.push(change)[i]).is_plain() by {
                    if i < changes.len() {
                        assert(changes.push(change)[i] == changes[i]);
                        if changes.len() == 1 { assert(changes[i] == changes.last()); }
                    }
                }
            }
        }
        Some(Self { records, rows: all, meta, events, owed })
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn change(at: u64, events: Vec<u8>, owed: Option<u8>) -> RecordChange<u64, u64, u64, u8, u8> {
        RecordChange { records: at, rows: at, meta: at * 10, events, owed }
    }

    #[test]
    fn a_group_keeps_every_write_and_the_metadata_of_the_last_record() {
        let follows = |earlier: u64, next: u64| (earlier < next).then_some(next);
        let group = GroupChange::first(change(1, vec![], None)).then(change(2, vec![], None), follows)
            .and_then(|group| group.then(change(3, vec![], None), follows)).unwrap();
        assert_eq!((group.rows, group.meta, group.records), (vec![1, 2, 3], 30, 3));
        assert!(GroupChange::first(change(2, vec![], None)).then(change(1, vec![], None), follows).is_none());
    }

    #[test]
    fn an_erase_stands_alone() {
        let follows = |_: u64, next: u64| Some(next);
        let erase = || change(2, vec![7], Some(8));
        assert_eq!(GroupChange::first(erase()).owed, Some(8));
        assert!(GroupChange::first(change(1, vec![], None)).then(erase(), follows).is_none());
        assert!(GroupChange::first(erase()).then(change(3, vec![], None), follows).is_none());
    }
}
