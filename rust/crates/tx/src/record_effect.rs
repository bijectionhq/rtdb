//! The committed row and index effects carried by a transaction record.

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::{CountedGroup, GroupCount, StructuralMask};
use rtdb_value::{id::{EntityId, Iid, TableRef}, ordered::StructFields, time::Interval, unit_digest::UnitDigest, value::Value};

use crate::erased_units::marker_table;

/// The kept count an ended row version contributed to an index.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct KeptCount {
    pub index: String,
    pub projection: [u8; 32],
    /// The counted event this erase ends, with its expiry evidence. Older count-only records lack this witness.
    pub event: Option<rtdb_index::kept_total::KeptEvent>,
    pub group: Option<rtdb_index::kept_total::KeptGroup>,
}

/// One effect of a resolved transaction on its rows, as the record carries it.
/// Replaying the list after its metadata reproduces the leader's staged write.
#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    Put { table: TableRef, valid: Interval, cells: StructFields<Value> },
    Delete { table: TableRef, id: EntityId, valid: Interval },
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
    Place { table: TableRef, placement: rtdb_value::id::PlacementClass },
    /// Deletes `id`'s row of a table placed by a column other than `_id` over `valid`, at `iid`: the iid its locality
    /// value keys it at, which `id` alone does not give (SHARD-v1 §7).
    DeletePlaced { table: TableRef, id: EntityId, iid: Iid, valid: Interval },
    /// Recomputes census secondary-index bytes for surviving pre-existing rows of `table` after an index declaration or drop.
    CensusIndex { table: TableRef, rows: Vec<(Iid, Vec<(Interval, u64)>)> },
    /// A fork family member's resolution of the erase by unit `issuer` issued at `position`, closing `units`: the
    /// record's [`Self::EraseVersions`] name the versions of the member's own history carrying one of them. It stages
    /// no event, and owes the member's own ledger entry, which records the resolution.
    FamilyErase { issuer: [u8; 16], position: u64, units: Vec<[u8; 32]> },
    FoldExpired {
        table: rtdb_typed::model::TableName, place: Vec<u8>, projection: [u8; 32],
        events: BTreeSet<rtdb_typed::submit::ExpiredEvent>,
    },
    /// The binding point and verdict the carrier owner folds with its registered write.
    BindingPremise {
        carrier: rtdb_value::cell::Cell,
        point: rtdb_typed::erase::binding::BindingPoint,
        decision: rtdb_typed::erase::binding::BindingDecision,
        adopted_from: Option<rtdb_value::coord::DatabaseId>,
    },
    /// The recorded basis of a journal attachment, with no live binding premise.
    LineageAttach(rtdb_typed::erase::binding::LineageAttach),
}

impl Effect {
    pub(crate) fn row_key(&self) -> Option<(&TableRef, EntityId)> {
        match self {
            Self::Put { table, cells, .. } => Some((table, cells.get("_id")?.owned_entity_id().ok()?)),
            Self::Delete { table, id, .. } | Self::Erase { table, id } | Self::DeletePlaced { table, id, .. }
            | Self::EraseVersions { table, id, .. } => Some((table, id.clone())),
            Self::EraseIid { .. }
            | Self::CountGroup { .. } | Self::Place { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. }
            | Self::FoldExpired { .. } | Self::BindingPremise { .. } | Self::LineageAttach(_) => None,
        }
    }

    pub fn is_erase(&self) -> bool {
        matches!(self, Self::Erase { .. } | Self::EraseIid { .. } | Self::EraseVersions { .. } | Self::FamilyErase { .. })
    }

    /// Whether this effect records a legal erase deadline, including closure of a unit with no matching row.
    pub(crate) fn records_erasure(&self) -> bool {
        self.is_erase() || matches!(self, Self::Put { table, .. } if *table == crate::erased_units::marker_table())
    }

    /// The table a row or placement class this effect writes lives in.
    pub(crate) fn written_table(&self) -> Option<&TableRef> {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } | Self::Erase { table, .. } | Self::EraseIid { table, .. }
            | Self::DeletePlaced { table, .. } | Self::EraseVersions { table, .. } | Self::Place { table, .. } => Some(table),
            Self::CountGroup { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::FoldExpired { .. }
            | Self::BindingPremise { .. } | Self::LineageAttach(_) => None,
        }
    }

    /// Whether it is fold state its record's row writes moved, rather than a change of its own.
    pub(crate) fn is_tally(&self) -> bool {
        matches!(self, Self::CountGroup { .. } | Self::CensusIndex { .. } | Self::FoldExpired { .. })
    }
}

/// The structural epochs a committed record advances (spec/writer.allium `StructuralEpochs`): the catalog when it
/// defines or drops a table or fixes a placement class, erasure when it erases, and the epoch of every `sys.*` table
/// family its rows write, a `sys.grants*` row advancing the grant bucket of its place. The leader's resolve and every
/// replica's apply stage the same record, so they advance alike.
pub fn structural_change(defines: bool, effects: &[Effect]) -> StructuralMask {
    let bucket_key = |id: &EntityId| match id {
        EntityId::Binary(key) => rtdb_value::place::split_key(key).map_or_else(|| key.clone(), |(place, _)| place.to_vec()),
        id => id.handle_bytes(),
    };
    let mut mask = if defines { StructuralMask::CATALOG_ONLY } else { StructuralMask::default() };
    for effect in effects {
        if matches!(effect, Effect::Place { .. }) {
            mask = mask.union(StructuralMask::CATALOG_ONLY);
        }
        if effect.records_erasure() {
            mask = mask.union(StructuralMask::ERASURE_ONLY);
        }
        let written = match effect {
            Effect::EraseIid { table, id, .. } => Some((table, bucket_key(id))),
            effect => effect.row_key().map(|(table, id)| (table, bucket_key(&id))),
        };
        if let Some((table, key)) = written {
            mask = mask.union(StructuralMask::of_row_write(table, &key));
        }
    }
    mask
}

/// The unit digests closed by marker puts or named by a member's `Effect::FamilyErase`.
/// The single-log fold uses these digests when recording an erase ledger entry.
/// A scoped Xact carries its closure independently in `Effect::Closure` (R56 K6).
pub fn closed_by(effects: &[Effect]) -> Vec<UnitDigest> {
    let table = marker_table();
    effects.iter().flat_map(|effect| -> Vec<UnitDigest> {
        match effect {
            Effect::Put { table: put, .. } if *put == table => {
                effect.row_key().and_then(|(_, id)| UnitDigest::of_marker_id(&id)).into_iter().collect()
            }
            Effect::FamilyErase { units, .. } => units.iter().map(|unit| UnitDigest(*unit)).collect(),
            _ => Vec::new(),
        }
    }).collect()
}

/// The units put into rows and registered at a place or an anchor. A receipt row's `_units` attachment names the units
/// its receipt depends on, not units it writes, so it is never counted here (`spec/erasure.allium`
/// ReceiptsRedactWhatErasureCovers).
pub fn written_units(effects: &[Effect]) -> impl Iterator<Item = [u8; 32]> + '_ {
    let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
    effects.iter().flat_map(move |effect| match effect {
        Effect::Put { table, cells, .. } if *table != receipts => crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS)).into_iter()
            .map(|unit| UnitDigest::of(&unit).0).collect::<Vec<_>>(),
        _ => Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_family_resolution_closes_every_digest_it_names() {
        let resolution = [Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![UnitDigest::of(b"a").0, UnitDigest::of(b"b").0] }];
        assert_eq!(closed_by(&resolution), vec![UnitDigest::of(b"a"), UnitDigest::of(b"b")]);
        assert!(closed_by(&[]).is_empty());
    }

    #[test]
    fn a_record_advances_the_epochs_of_what_it_defines_erases_and_writes_in_sys_tables() {
        use rtdb_fold_persisted::history::GrantBucket;

        let row = |table: TableRef, place: &[u8]| Effect::Delete {
            table, id: EntityId::Binary(rtdb_value::place::row_key(place, b"row")), valid: Interval::new(rtdb_value::timestamp::Timestamp(0), rtdb_value::timestamp::Timestamp::MAX).unwrap(),
        };
        let grants = row(TableRef::new("sys", "grants"), b"principal:alice");
        let stops = row(TableRef::new("sys", "stops"), b"home");
        let app = row(TableRef::new("app", "grants"), b"principal:alice");
        let erase = Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![[1; 32]] };

        assert!(structural_change(false, std::slice::from_ref(&app)).is_empty());
        assert_eq!(structural_change(true, &[]), StructuralMask::CATALOG_ONLY);
        assert_eq!(structural_change(false, &[grants, stops, erase, app]),
            StructuralMask::grant(GrantBucket::of_key(b"principal:alice"))
                .union(StructuralMask::CONTROL_ONLY).union(StructuralMask::ERASURE_ONLY));
    }
}
