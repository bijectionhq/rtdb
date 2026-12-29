//! What the ledger entries of one table hide once they are bound to a receiving history.
//!
//! An entry names its rows in its issuer's own order. A receiving history shares that order through a last common version.
//! An entry in the shared part takes effect at its own place, any other one where a record of this history reflected it. An
//! exact source beyond the shared part is no version of this history.
//!
//! [`Binding::bind_table`] walks every row of the table and every entry of the row. An entry that it passed over would show
//! erased rows again, and one that it took for more would hide live ones. The contract says neither happens.
//!
//! Verus area `bound_erases`.
#![allow(unexpected_cfgs)]

use std::{collections::BTreeMap, sync::Arc};

use rtdb_storage_encoding::{coord::Version, id::Iid};
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

use super::{
    join_step::{admitted_before, later, note, wider}, mark_step::{EraseMark, takes_effect_at}, posting_step::{Posting, under_erase},
};
#[cfg(verus_keep_ghost)]
use super::{join_step::{at, met, one_more_is_met, pairs_walk, sound, walks}, mark_step::takes, posting_step::decided_here};

/// A ledger erase keeps its issuer and source coordinate until it is projected onto a receiving history.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LedgerBoundary {
    pub issuer: [u8; 16],
    pub version: Version,
    pub time: Timestamp,
    pub target: LedgerTarget,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LedgerTarget {
    Whole { ordinal: u64 },
    /// The exact versions the erase named, ascending.
    Exact(Arc<[EraseMark]>),
}

/// The ledger entries that name one row, ascending, in one allocation that every copy of the masks shares: a chain holds
/// one of these for each row it ever erased.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowBoundaries(pub(super) Arc<[LedgerBoundary]>);

/// One table's masks: its erased iids, each with the latest erase mark at or below which its versions read as absent,
/// and its exactly erased versions, each with the admission time of the erase that named it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ErasedIids {
    pub(super) erased: BTreeMap<Iid, EraseMark>,
    /// One flat map: a map for each iid would spend a whole node on a row of one version.
    pub(super) versions: BTreeMap<(Iid, EraseMark), (Timestamp, u64)>,
    /// The postings that another database erased, each with the latest `t_e`. They are not hidden, but a page of them whose key
    /// is lost is explained. Only the reads of a family resolution hold any.
    pub(super) taken: BTreeMap<Iid, Timestamp>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ErasedIids {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.erased@ == Map::<Iid, EraseMark>::empty(),
            out.versions@ == Map::<(Iid, EraseMark), (Timestamp, u64)>::empty(),
            out.taken@ == Map::<Iid, Timestamp>::empty(),
            btree_map_inv(&out.erased), btree_map_inv(&out.versions), btree_map_inv(&out.taken),
    ))]
    fn default() -> Self {
        Self { erased: BTreeMap::new(), versions: BTreeMap::new(), taken: BTreeMap::new() }
    }
}

/// A ledger entry on a receiving history.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Standing {
    /// The receipts below this version were decided before the erase. An erase not yet reflected follows them all.
    pub(super) below: u64,
    /// The last version the history shares with the issuer, whose exact sources beyond it name no row here.
    pub(super) shared: Option<u64>,
}

/// A receiving history, as the entries of a ledger are bound to it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Binding<S, R> {
    pub(super) receiving: [u8; 16],
    /// The last version that the history takes from another issuer's.
    pub(super) shared: S,
    /// The version of this history that first reflected the erase at a position of an issuer.
    pub(super) seen: R,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    axiom_key_obeys_cmp_spec_meaning,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

impl ErasedIids {
    pub(super) open spec fn well(&self) -> bool { sound(&self.erased) && sound(&self.versions) && sound(&self.taken) }

    /// The whole-row mark of `iid` hides the version at `place`.
    pub(super) open spec fn hides_whole(&self, iid: Iid, place: EraseMark) -> bool {
        at(self.erased@, iid) matches Some(mark) && mark.reaches(place.time, place.version, place.ordinal)
    }

    pub(super) open spec fn named(&self, iid: Iid, source: EraseMark) -> Option<(Timestamp, u64)> { at(self.versions@, (iid, source)) }

    /// The masks of `iid` are those that `other` holds.
    pub(super) open spec fn same_row(&self, other: &Self, iid: Iid) -> bool {
        &&& at(self.erased@, iid) == at(other.erased@, iid)
        &&& at(self.taken@, iid) == at(other.taken@, iid)
        &&& forall|source: EraseMark| #[trigger] self.named(iid, source) == other.named(iid, source)
    }
}

pub(super) open spec fn before(a: (Timestamp, u64), b: (Timestamp, u64)) -> bool {
    a.0.0 < b.0.0 || (a.0.0 == b.0.0 && a.1 < b.1)
}

/// `kept` is the earlier of what was held and what comes.
pub(super) open spec fn earliest(was: Option<(Timestamp, u64)>, coming: Option<(Timestamp, u64)>, kept: Option<(Timestamp, u64)>) -> bool {
    match (was, coming) {
        (Some(was), Some(coming)) => kept == Some(if before(coming, was) { coming } else { was }),
        (None, coming) => kept == coming,
        (was, None) => kept == was,
    }
}

/// One of the first `upto` sources is `source`.
pub(super) open spec fn listed(sources: Seq<EraseMark>, upto: int, source: EraseMark) -> bool {
    exists|k: int| 0 <= k < upto && #[trigger] sources[k] == source
}

impl<S: Fn([u8; 16]) -> Option<u64>, R: Fn([u8; 16], u64) -> Option<Version>> Binding<S, R> {
    pub(super) open spec fn shared_of(&self, issuer: [u8; 16]) -> Option<u64> {
        choose|said: Option<u64>| call_ensures(self.shared, (issuer,), said)
    }

    pub(super) open spec fn seen_of(&self, issuer: [u8; 16], position: u64) -> Option<Version> {
        choose|said: Option<Version>| call_ensures(self.seen, (issuer, position), said)
    }

    /// The history answers each question, and always the same.
    pub(super) open spec fn well(&self) -> bool {
        &&& forall|issuer: [u8; 16]| #[trigger] call_requires(self.shared, (issuer,))
        &&& forall|issuer: [u8; 16], said: Option<u64>| #[trigger] call_ensures(self.shared, (issuer,), said)
            ==> said == self.shared_of(issuer)
        &&& forall|issuer: [u8; 16], position: u64| #[trigger] call_requires(self.seen, (issuer, position))
        &&& forall|issuer: [u8; 16], position: u64, said: Option<Version>| #[trigger] call_ensures(self.seen, (issuer, position), said)
            ==> said == self.seen_of(issuer, position)
    }

    /// The last version that this history shares with the issuer. It shares all of its own.
    pub(super) open spec fn prefix(&self, issuer: [u8; 16]) -> Option<u64> {
        if issuer == self.receiving { Some(u64::MAX) } else { self.shared_of(issuer) }
    }

    pub(super) open spec fn reflection(&self, issuer: [u8; 16], position: u64) -> Option<u64> {
        match self.seen_of(issuer, position) { Some(version) => Some(version.0), None => None }
    }

    /// The entry hides the version of its row at `place`. `found` says that this table is read to resolve erases of the family.
    pub(super) open spec fn hides(&self, entry: LedgerBoundary, found: bool, place: EraseMark) -> bool {
        entry.target matches LedgerTarget::Whole { ordinal } && {
            let here = decided_here(self.prefix(entry.issuer), entry.version.0);
            &&& !found || here
            &&& takes(entry.time, entry.version.0, ordinal, here, self.reflection(entry.issuer, entry.version.0),
                place.time, place.version, place.ordinal)
        }
    }

    /// The entry leaves its row to be found, as a posting that another database erased.
    pub(super) open spec fn leaves(&self, entry: LedgerBoundary, found: bool) -> bool {
        entry.target is Whole && found && !decided_here(self.prefix(entry.issuer), entry.version.0)
    }

    /// The entry names `source`, which is a version of this history.
    pub(super) open spec fn names(&self, entry: LedgerBoundary, source: EraseMark) -> bool {
        entry.target matches LedgerTarget::Exact(sources) && {
            &&& listed(sources@, sources@.len() as int, source)
            &&& decided_here(self.prefix(entry.issuer), source.version)
        }
    }

    /// When the erase of the entry was admitted here.
    pub(super) open spec fn admission(&self, entry: LedgerBoundary) -> (Timestamp, u64) {
        (entry.time, match self.reflection(entry.issuer, entry.version.0) { Some(version) => version, None => entry.version.0 })
    }

    /// What one entry changes in the masks of its row.
    pub(super) open spec fn takes_one(&self, entry: LedgerBoundary, found: bool, iid: Iid, was: ErasedIids, now: ErasedIids) -> bool {
        &&& forall|place: EraseMark| #[trigger] now.hides_whole(iid, place) == (was.hides_whole(iid, place) || self.hides(entry, found, place))
        &&& forall|source: EraseMark| #![trigger now.named(iid, source)] earliest(
                was.named(iid, source), if self.names(entry, source) { Some(self.admission(entry)) } else { None }, now.named(iid, source))
        &&& at(now.taken@, iid) is Some <==> (at(was.taken@, iid) is Some || self.leaves(entry, found))
        &&& at(was.taken@, iid) matches Some(held) ==> (at(now.taken@, iid) matches Some(kept) && held.0 <= kept.0)
        &&& self.leaves(entry, found) ==> (at(now.taken@, iid) matches Some(kept) && entry.time.0 <= kept.0)
    }

    pub(super) open spec fn some_hides(&self, row: Seq<LedgerBoundary>, upto: int, found: bool, place: EraseMark) -> bool {
        exists|i: int| 0 <= i < upto && self.hides(#[trigger] row[i], found, place)
    }

    pub(super) open spec fn some_names(&self, row: Seq<LedgerBoundary>, upto: int, source: EraseMark) -> bool {
        exists|i: int| 0 <= i < upto && self.names(#[trigger] row[i], source)
    }

    pub(super) open spec fn some_leaves(&self, row: Seq<LedgerBoundary>, upto: int, found: bool) -> bool {
        exists|i: int| 0 <= i < upto && self.leaves(#[trigger] row[i], found)
    }

    /// The masks of `iid` hold what they held and what the first `upto` entries of its row take, and nothing else.
    pub(super) open spec fn bound(
        &self, row: Seq<LedgerBoundary>, upto: int, found: bool, iid: Iid, was: ErasedIids, now: ErasedIids,
    ) -> bool {
        &&& forall|place: EraseMark| #[trigger] now.hides_whole(iid, place)
                == (was.hides_whole(iid, place) || self.some_hides(row, upto, found, place))
        &&& forall|source: EraseMark| #![trigger now.named(iid, source)]
                now.named(iid, source) is Some <==> (was.named(iid, source) is Some || self.some_names(row, upto, source))
        &&& forall|source: EraseMark, i: int| #![trigger now.named(iid, source), row[i]]
                0 <= i < upto && self.names(row[i], source)
                    ==> (now.named(iid, source) matches Some(kept) && !before(self.admission(row[i]), kept))
        &&& forall|source: EraseMark| #![trigger now.named(iid, source)]
                was.named(iid, source) matches Some(held) ==> (now.named(iid, source) matches Some(kept) && !before(held, kept))
        &&& at(now.taken@, iid) is Some <==> (at(was.taken@, iid) is Some || self.some_leaves(row, upto, found))
        &&& forall|i: int| 0 <= i < upto && self.leaves(#[trigger] row[i], found)
                ==> (at(now.taken@, iid) matches Some(kept) && row[i].time.0 <= kept.0)
    }

    proof fn one_more_entry(
        &self, row: Seq<LedgerBoundary>, upto: int, found: bool, iid: Iid, was: ErasedIids, mid: ErasedIids, now: ErasedIids,
    )
        requires
            0 <= upto < row.len(),
            self.bound(row, upto, found, iid, was, mid),
            self.takes_one(row[upto], found, iid, mid, now),
        ensures self.bound(row, upto + 1, found, iid, was, now),
    {
        let entry = row[upto];
        assert forall|place: EraseMark| #[trigger] now.hides_whole(iid, place)
            == (was.hides_whole(iid, place) || self.some_hides(row, upto + 1, found, place)) by {
            let _ = mid.hides_whole(iid, place);
            if self.some_hides(row, upto, found, place) {
                let i = choose|i: int| 0 <= i < upto && self.hides(#[trigger] row[i], found, place);
                assert(0 <= i < upto + 1 && self.hides(row[i], found, place));
            }
        }
        assert forall|source: EraseMark| #![trigger now.named(iid, source)]
            now.named(iid, source) is Some <==> (was.named(iid, source) is Some || self.some_names(row, upto + 1, source)) by {
            let _ = mid.named(iid, source);
            if self.some_names(row, upto, source) {
                let i = choose|i: int| 0 <= i < upto && self.names(#[trigger] row[i], source);
                assert(0 <= i < upto + 1 && self.names(row[i], source));
            }
        }
        assert forall|source: EraseMark, i: int| #![trigger now.named(iid, source), row[i]]
            0 <= i < upto + 1 && self.names(row[i], source)
                implies (now.named(iid, source) matches Some(kept) && !before(self.admission(row[i]), kept)) by {
            let _ = mid.named(iid, source);
            if i == upto { assert(self.names(entry, source)); }
        }
        assert forall|source: EraseMark| #![trigger now.named(iid, source)] was.named(iid, source) is Some
            implies (now.named(iid, source) matches Some(kept) && !before(was.named(iid, source)->Some_0, kept)) by {
            let _ = mid.named(iid, source);
        }
        if self.some_leaves(row, upto, found) {
            let i = choose|i: int| 0 <= i < upto && self.leaves(#[trigger] row[i], found);
            assert(0 <= i < upto + 1 && self.leaves(row[i], found));
        }
        if self.leaves(entry, found) { assert(self.some_leaves(row, upto + 1, found)); }
    }

    /// Work on other rows changes nothing in what the entries of this one took.
    proof fn other_rows_are_apart(
        &self, row: Seq<LedgerBoundary>, found: bool, iid: Iid, first: ErasedIids, was: ErasedIids, now: ErasedIids, last: ErasedIids,
    )
        requires
            was.same_row(&first, iid), last.same_row(&now, iid),
            self.bound(row, row.len() as int, found, iid, was, now),
        ensures self.bound(row, row.len() as int, found, iid, first, last),
    {
        assert forall|place: EraseMark| #[trigger] last.hides_whole(iid, place)
            == (first.hides_whole(iid, place) || self.some_hides(row, row.len() as int, found, place)) by {
            let _ = (now.hides_whole(iid, place), was.hides_whole(iid, place));
        }
        assert forall|source: EraseMark| #[trigger] last.named(iid, source) == now.named(iid, source)
            && was.named(iid, source) == first.named(iid, source) by {}
        assert forall|source: EraseMark, i: int| #![trigger last.named(iid, source), row[i]]
            0 <= i < row.len() && self.names(row[i], source)
                implies (last.named(iid, source) matches Some(kept) && !before(self.admission(row[i]), kept)) by {
            let _ = now.named(iid, source);
        }
    }

    /// To bind a row again takes nothing more.
    proof fn a_row_bound_twice(
        &self, row: Seq<LedgerBoundary>, found: bool, iid: Iid, was: ErasedIids, mid: ErasedIids, now: ErasedIids,
    )
        requires
            self.bound(row, row.len() as int, found, iid, was, mid),
            self.bound(row, row.len() as int, found, iid, mid, now),
        ensures self.bound(row, row.len() as int, found, iid, was, now),
    {
        assert forall|place: EraseMark| #[trigger] now.hides_whole(iid, place)
            == (was.hides_whole(iid, place) || self.some_hides(row, row.len() as int, found, place)) by {
            let _ = mid.hides_whole(iid, place);
        }
        assert forall|source: EraseMark| #![trigger now.named(iid, source)]
            now.named(iid, source) is Some <==> (was.named(iid, source) is Some || self.some_names(row, row.len() as int, source)) by {
            let _ = mid.named(iid, source);
        }
        assert forall|source: EraseMark| #![trigger now.named(iid, source)] was.named(iid, source) is Some
            implies (now.named(iid, source) matches Some(kept) && !before(was.named(iid, source)->Some_0, kept)) by {
            let _ = mid.named(iid, source);
        }
    }

    /// What the masks of `iid` hold once the first `upto` rows of a walk are bound.
    spec fn half_bound(
        &self, rows: Map<Iid, RowBoundaries>, all: Seq<(&Iid, &RowBoundaries)>, upto: int, found: bool, iid: Iid, was: ErasedIids, now: ErasedIids,
    ) -> bool {
        if met(all, upto, iid) { self.bound(rows[iid].0@, rows[iid].0@.len() as int, found, iid, was, now) } else { now.same_row(&was, iid) }
    }
}

}

/// Whether the version at `position` lies in the part that ends at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decided_here(through, position)))]
pub(super) fn lies_in(position: u64, through: Option<u64>) -> bool {
    match through {
        Some(through) => position <= through,
        None => false,
    }
}

/// Names each source that lies in the shared part, under the earliest admission.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires sound(old(versions)),
    ensures
        sound(final(versions)),
        forall|source: EraseMark| #![trigger at(final(versions)@, (iid, source))] earliest(
            at(old(versions)@, (iid, source)),
            if listed(sources@, sources@.len() as int, source) && decided_here(through, source.version) { Some(admission) } else { None },
            at(final(versions)@, (iid, source))),
        forall|key: (Iid, EraseMark)| key.0 != iid ==> #[trigger] at(final(versions)@, key) == at(old(versions)@, key),
))]
fn name_shared(
    versions: &mut BTreeMap<(Iid, EraseMark), (Timestamp, u64)>, iid: Iid, sources: &[EraseMark], through: Option<u64>,
    admission: (Timestamp, u64),
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost was = versions@; }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= sources@.len(), sound(&*versions),
            forall|source: EraseMark| #![trigger at(versions@, (iid, source))] earliest(
                at(was, (iid, source)),
                if listed(sources@, next as int, source) && decided_here(through, source.version) { Some(admission) } else { None },
                at(versions@, (iid, source))),
            forall|key: (Iid, EraseMark)| key.0 != iid ==> #[trigger] at(versions@, key) == at(was, key),
        decreases sources@.len() - next,
    ))]
    while next < sources.len() {
        let source = sources[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = versions@; }
        if lies_in(source.version, through) { note(versions, (iid, source), admission, admitted_before); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: EraseMark| #![trigger at(versions@, (iid, other))] earliest(
                at(was, (iid, other)),
                if listed(sources@, next + 1, other) && decided_here(through, other.version) { Some(admission) } else { None },
                at(versions@, (iid, other))) by {
                let _ = at(held, (iid, other));
                if listed(sources@, next as int, other) {
                    let k = choose|k: int| 0 <= k < next && #[trigger] sources@[k] == other;
                    assert(0 <= k < next + 1 && sources@[k] == other);
                }
                if other == source {
                    assert(sources@[next as int] == other);
                } else {
                    assert((iid, other) != (iid, source));
                    if listed(sources@, next + 1, other) {
                        let k = choose|k: int| 0 <= k < next + 1 && #[trigger] sources@[k] == other;
                        assert(0 <= k < next && sources@[k] == other);
                    }
                }
            }
        }
        next += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S: Fn([u8; 16]) -> Option<u64>, R: Fn([u8; 16], u64) -> Option<Version>> Binding<S, R> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.prefix(issuer)))]
    fn through(&self, issuer: [u8; 16]) -> Option<u64> {
        let own = issuer == self.receiving;
        #[cfg(verus_keep_ghost)]
        proof! { if own { assert(issuer =~= self.receiving); } }
        if own { Some(u64::MAX) } else { (self.shared)(issuer) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == self.reflection(issuer, position)))]
    fn reflected(&self, issuer: [u8; 16], position: u64) -> Option<u64> {
        match (self.seen)(issuer, position) {
            Some(version) => Some(version.0),
            None => None,
        }
    }

    /// Where the entry at `position` stands on this history.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out.shared == self.prefix(issuer),
            out.below == (if decided_here(self.prefix(issuer), position) { position } else {
                match self.reflection(issuer, position) { Some(version) => version, None => u64::MAX }
            }),
    ))]
    pub(super) fn standing(&self, issuer: [u8; 16], position: u64) -> Standing {
        let shared = self.through(issuer);
        let below = takes_effect_at(position, lies_in(position, shared), self.reflected(issuer, position));
        Standing { below, shared }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.well(), old(masks).well(),
        ensures
            final(masks).well(),
            self.takes_one(*entry, found, iid, *old(masks), *final(masks)),
            forall|other: Iid| other != iid ==> #[trigger] final(masks).same_row(old(masks), other),
    ))]
    fn bind_entry(&self, masks: &mut ErasedIids, iid: Iid, entry: &LedgerBoundary, found: bool) {
        let through = self.through(entry.issuer);
        let position = entry.version.0;
        let reflected = self.reflected(entry.issuer, position);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = *masks; }
        match &entry.target {
            LedgerTarget::Whole { ordinal } => match under_erase(found, through, position) {
                Posting::Found => note(&mut masks.taken, iid, entry.time, later),
                Posting::Hidden => match EraseMark::of_row(entry.time, position, *ordinal, lies_in(position, through), reflected) {
                    Some(mark) => note(&mut masks.erased, iid, mark, wider),
                    None => {}
                },
            },
            LedgerTarget::Exact(sources) => {
                let admitted = match reflected { Some(version) => version, None => position };
                name_shared(&mut masks.versions, iid, &**sources, through, (entry.time, admitted));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let _ = (at(was.erased@, iid), at(masks.erased@, iid));
            assert forall|source: EraseMark| #![trigger masks.named(iid, source)] earliest(
                was.named(iid, source), if self.names(*entry, source) { Some(self.admission(*entry)) } else { None },
                masks.named(iid, source)) by {
                let _ = at(masks.versions@, (iid, source));
            }
            assert forall|other: Iid| other != iid implies #[trigger] masks.same_row(&was, other) by {
                let _ = (at(masks.erased@, other), at(masks.taken@, other));
                assert forall|source: EraseMark| #[trigger] masks.named(other, source) == was.named(other, source) by {
                    let _ = at(masks.versions@, (other, source));
                }
            }
        }
    }

    /// Binds every entry of one row.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.well(), old(masks).well(),
        ensures
            final(masks).well(),
            self.bound(row@, row@.len() as int, found, iid, *old(masks), *final(masks)),
            forall|other: Iid| other != iid ==> #[trigger] final(masks).same_row(old(masks), other),
    ))]
    fn bind_row(&self, masks: &mut ErasedIids, iid: Iid, row: &[LedgerBoundary], found: bool) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = *masks; }
        let mut next = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), masks.well(), next <= row@.len(),
                self.bound(row@, next as int, found, iid, was, *masks),
                forall|other: Iid| other != iid ==> #[trigger] masks.same_row(&was, other),
            decreases row@.len() - next,
        ))]
        while next < row.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = *masks; }
            self.bind_entry(masks, iid, &row[next], found);
            #[cfg(verus_keep_ghost)]
            proof! {
                self.one_more_entry(row@, next as int, found, iid, was, held, *masks);
                assert forall|other: Iid| other != iid implies #[trigger] masks.same_row(&was, other) by {
                    assert(masks.same_row(&held, other) && held.same_row(&was, other));
                    assert forall|source: EraseMark| #[trigger] masks.named(other, source) == was.named(other, source) by {
                        let _ = held.named(other, source);
                    }
                }
            }
            next += 1;
        }
    }

    /// Binds every entry of every row of a table.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.well(), old(masks).well(), sound(rows),
        ensures
            final(masks).well(),
            forall|iid: Iid| #[trigger] rows@.contains_key(iid)
                ==> self.bound(rows@[iid].0@, rows@[iid].0@.len() as int, found, iid, *old(masks), *final(masks)),
            forall|iid: Iid| !(#[trigger] rows@.contains_key(iid)) ==> final(masks).same_row(old(masks), iid),
    ))]
    pub(super) fn bind_table(&self, masks: &mut ErasedIids, rows: &BTreeMap<Iid, RowBoundaries>, found: bool) {
        let entries = rows.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = entries.remaining();
            let ghost was = *masks;
        }
        #[cfg(verus_keep_ghost)]
        proof! { pairs_walk(all, rows@); }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all, self.well(), masks.well(), walks(all, rows@),
                forall|iid: Iid| #[trigger] self.half_bound(rows@, all, iter.index@ as int, found, iid, was, *masks),
        ))]
        for (iid, row) in entries {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = *masks; }
            self.bind_row(masks, *iid, &*row.0, found);
            #[cfg(verus_keep_ghost)]
            proof! {
                let upto = iter.index@ as int;
                one_more_is_met(all, upto);
                assert(*all[upto].0 == *iid && rows@[*iid] == *row);
                assert forall|other: Iid| #[trigger] self.half_bound(rows@, all, upto + 1, found, other, was, *masks) by {
                    assert(self.half_bound(rows@, all, upto, found, other, was, held));
                    if other == *iid {
                        if met(all, upto, other) {
                            self.a_row_bound_twice(row.0@, found, other, was, held, *masks);
                        } else {
                            assert(held.same_row(&was, other));
                            self.other_rows_are_apart(row.0@, found, other, was, held, *masks, *masks);
                        }
                    } else {
                        assert(masks.same_row(&held, other));
                        if met(all, upto, other) {
                            self.other_rows_are_apart(rows@[other].0@, found, other, was, was, held, *masks);
                        } else {
                            assert forall|source: EraseMark| #[trigger] masks.named(other, source) == was.named(other, source) by {
                                let _ = held.named(other, source);
                            }
                        }
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|iid: Iid| #[trigger] rows@.contains_key(iid)
                implies self.bound(rows@[iid].0@, rows@[iid].0@.len() as int, found, iid, was, *masks) by {
                assert(self.half_bound(rows@, all, all.len() as int, found, iid, was, *masks));
            }
            assert forall|iid: Iid| !(#[trigger] rows@.contains_key(iid)) implies masks.same_row(&was, iid) by {
                assert(self.half_bound(rows@, all, all.len() as int, found, iid, was, *masks));
                if met(all, all.len() as int, iid) {
                    let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == iid;
                    assert(rows@.contains_key(*all[k].0));
                }
            }
        }
    }
}
