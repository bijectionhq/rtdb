//! The effect tag determines suspension eligibility without reading any row or index payload.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::{CountedGroup, GroupCount};
use rtdb_storage_encoding::id::Iid;
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_value::time::Interval};
#[cfg(all(verus_keep_ghost, tx_area))]
use vstd::prelude::*;

use super::{EffectKind, KeptCount};

/// One effect of a resolved transaction on its rows, as the record carries it.
/// Replaying the list after its metadata reproduces the leader's staged write.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
pub enum Effect {
    Put { table: TableRef, valid: Interval, cells: StructFields<Value> },
    /// Deletes the row over `valid`. `units` are what the removal depends on.
    Delete { table: TableRef, id: EntityId, valid: Interval, units: BTreeSet<Vec<u8>> },
    Erase { table: TableRef, id: EntityId },
    /// A grouped constraint's group count after the record's writes, written as its row of `store.group_counts`.
    CountGroup { group: CountedGroup, count: GroupCount },
    EraseIid { table: TableRef, id: EntityId, iid: Iid },
    /// An erase by unit of exactly `versions` of `id`'s row, keyed at `iid`, each by its system time and event ordinal.
    /// It stages no event: the ledger entry it owes masks each version as a tombstone over its own valid-time slice.
    /// `ends_visible` when one of them is the row's visible version, so the erase removes the row.
    EraseVersions {
        table: TableRef, id: EntityId, iid: Iid, versions: Vec<rtdb_fold_core::erasure::EraseMark>,
        ends_visible: bool, kept_counts: BTreeSet<KeptCount>,
    },
    /// Fixes `table`'s placement class, which the record's later puts key their rows by (SHARD-v1 §7).
    Place { table: TableRef, placement: rtdb_storage_encoding::id::PlacementClass },
    /// Deletes `id`'s row of a table placed by a column other than `_id` over `valid`, at `iid`: the iid its locality
    /// value keys it at, which `id` alone does not give (SHARD-v1 §7).
    DeletePlaced { table: TableRef, id: EntityId, iid: Iid, valid: Interval, units: BTreeSet<Vec<u8>> },
    /// Recomputes census secondary-index bytes for surviving pre-existing rows of `table` after an index declaration or drop.
    CensusIndex { table: TableRef, rows: Vec<(Iid, Vec<(Interval, u64)>)> },
    /// A fork family member's resolution of the erase by unit `issuer` issued at `position`, closing `units`: the
    /// record's [`Self::EraseVersions`] name the versions of the member's own history carrying one of them. It stages
    /// no event, and owes the member's own ledger entry, which records the resolution. Where one record cannot name every
    /// version, `part` counts the records and `more` says that a later one names the rest and resolves the erase. The
    /// `issuer` owes such records itself where its erase left its rows to them ([`Self::RowsOwed`]).
    FamilyErase { issuer: [u8; 16], position: u64, units: Vec<[u8; 32]>, part: u64, more: bool },
    /// The record closes its units and leaves versions that carry them to later [`Self::FamilyErase`] records of the same
    /// database. It names only those of rows that its batch changes in another way too. The later ones add at most `subjects` to what the readers of its ledger hold.
    RowsOwed { subjects: u64 },
    FoldExpired {
        table: rtdb_typed_model::model::TableName, place: Vec<u8>, projection: [u8; 32],
        events: BTreeSet<rtdb_typed_model::submit::ExpiredEvent>,
    },
}

impl Effect {
    /// What it is, apart from the rows and values that it carries.
    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out =>
        ensures
            (out is Put) <==> (self is Put),
            (out is Delete) <==> (self is Delete),
            (out is DeletePlaced) <==> (self is DeletePlaced),
            (out is Erase) <==> (self is Erase),
            (out is EraseIid) <==> (self is EraseIid),
            (out is EraseVersions) <==> (self is EraseVersions),
            (out is FamilyErase) <==> (self is FamilyErase),
            (out is RowsOwed) <==> (self is RowsOwed),
            (out is CountGroup) <==> (self is CountGroup),
            (out is CensusIndex) <==> (self is CensusIndex),
            (out is FoldExpired) <==> (self is FoldExpired),
            (out is Place) <==> (self is Place),
    ))]
    pub(crate) fn kind(&self) -> EffectKind {
        match self {
            Self::Put { .. } => EffectKind::Put,
            Self::Delete { .. } => EffectKind::Delete,
            Self::DeletePlaced { .. } => EffectKind::DeletePlaced,
            Self::Erase { .. } => EffectKind::Erase,
            Self::EraseIid { .. } => EffectKind::EraseIid,
            Self::EraseVersions { .. } => EffectKind::EraseVersions,
            Self::FamilyErase { .. } => EffectKind::FamilyErase,
            Self::RowsOwed { .. } => EffectKind::RowsOwed,
            Self::CountGroup { .. } => EffectKind::CountGroup,
            Self::CensusIndex { .. } => EffectKind::CensusIndex,
            Self::FoldExpired { .. } => EffectKind::FoldExpired,
            Self::Place { .. } => EffectKind::Place,
        }
    }

    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out =>
        ensures out <==> (self is Put || self is Delete || self is DeletePlaced || self is CensusIndex || self is Place),
    ))]
    pub(crate) fn commits_beyond_erasure(&self) -> bool { self.kind().commits_beyond_erasure() }
}
