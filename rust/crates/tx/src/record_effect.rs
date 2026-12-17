//! The committed row and index effects carried by a transaction record.

use std::collections::BTreeSet;

use rtdb_fold_persisted::{
    history::{CountedGroup, DomainAdvance, GroupCount, StructuralMask},
    meta::BranchTable,
};
use rtdb_value::{
    domain::{DomainBucket, DomainDecl},
    id::{EntityId, Iid, TableRef}, ordered::StructFields, time::Interval, unit_digest::UnitDigest, value::Value,
};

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
    Place { table: TableRef, placement: rtdb_value::id::PlacementClass },
    /// Deletes `id`'s row of a table placed by a column other than `_id` over `valid`, at `iid`: the iid its locality
    /// value keys it at, which `id` alone does not give (SHARD-v1 §7).
    DeletePlaced { table: TableRef, id: EntityId, iid: Iid, valid: Interval, units: BTreeSet<Vec<u8>> },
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

/// The structural epochs a committed record advances (spec/writer.allium `StructuralEpochs`), derived from what it
/// actually writes under the domains its tables declare (`rtdb_value::domain`): the catalog when it defines or drops a
/// table or fixes a placement class, erasure when it erases or writes a row of the database's own tables that gate what
/// an erase reaches (legal holds and unit bindings), the whole of a table's domain when it defines or drops a
/// table that declares one, and for each row it puts, deletes or erases in a table declaring a domain, that domain: the
/// whole of a whole domain, and of a partitioned one the bucket of the row's key and of each partition column's value in
/// the image a put writes. A put whose image carries no readable `_id` names no row bucket, so it advances every epoch of
/// the domain rather than none. `domain_of` is the declaration of a table as the record's head holds it, dropped tables
/// included. No table name is classified: a table that declares no domain advances only the intrinsic epochs. The
/// leader's resolve and every replica's apply stage the same record over the same head, so they advance alike.
pub fn structural_change<'d>(
    defines: &[(TableRef, BranchTable)], effects: &[Effect], domain_of: &dyn Fn(&TableRef) -> Option<&'d DomainDecl>,
) -> StructuralMask {
    let key_bytes = |id: &EntityId| match id {
        EntityId::Binary(key) => key.clone(),
        id => id.handle_bytes(),
    };
    let mut mask = if defines.is_empty() { StructuralMask::default() } else { StructuralMask::CATALOG_ONLY };
    for domain in defines.iter().filter_map(|(_, definition)| definition.domain.as_ref()) {
        mask.add(&domain.name, DomainAdvance::all(domain.shape()));
    }
    for effect in effects {
        if matches!(effect, Effect::Place { .. }) {
            mask = mask.union(&StructuralMask::CATALOG_ONLY);
        }
        if effect.records_erasure() {
            mask = mask.union(&StructuralMask::ERASURE_ONLY);
        }
        let written = match effect {
            Effect::Put { table, .. } => Some((table, effect.row_key().map(|(_, id)| id))),
            Effect::EraseIid { table, id, .. } => Some((table, Some(id.clone()))),
            effect => effect.row_key().map(|(table, id)| (table, Some(id))),
        };
        let Some((table, id)) = written else { continue };
        if gates_erasure(table) {
            mask = mask.union(&StructuralMask::ERASURE_ONLY);
        }
        let Some(domain) = domain_of(table) else { continue };
        let advance = match &id {
            Some(id) => domain.row_advance(&key_bytes(id), |column| match effect {
                Effect::Put { cells, .. } => cells.get(column).and_then(|value| DomainBucket::of_value(column, value)),
                _ => None,
            }),
            None => DomainAdvance::all(domain.shape()),
        };
        mask.add(&domain.name, advance);
    }
    mask
}

/// Whether `table` is one of the database's own tables whose rows change what an erase reaches: legal hold storage, or
/// the unit binding and lineage attachment tables.
fn gates_erasure(table: &TableRef) -> bool {
    crate::typed::hold_places::is_legal_hold_storage(table)
        || rtdb_typed::model::TableName::new(&table.schema, &table.table).is_some_and(|name| rtdb_typed::erase::binding::is_system_table(&name))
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

/// The units put into rows, or carried by deletes, and registered at a place or an anchor. A receipt row's `_units` attachment names the units
/// its receipt depends on, not units it writes, so it is never counted here (`spec/erasure.allium`
/// ReceiptsRedactWhatErasureCovers).
pub fn written_units(effects: &[Effect]) -> impl Iterator<Item = [u8; 32]> + '_ {
    let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
    effects.iter().flat_map(move |effect| match effect {
        Effect::Put { table, cells, .. } if *table != receipts => crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS)).into_iter()
            .map(|unit| UnitDigest::of(&unit).0).collect::<Vec<_>>(),
        Effect::Delete { units, .. } | Effect::DeletePlaced { units, .. } =>
            units.iter().map(|unit| UnitDigest::of(unit).0).collect::<Vec<_>>(),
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
    fn a_record_advances_the_domains_its_tables_declare_and_no_undeclared_table() {
        use rtdb_value::domain::DomainName;

        let grants = TableRef::new("app", "grants");
        let held = TableRef::new("sys", "grants");
        let decl = DomainDecl { name: DomainName::new("grants").unwrap(), partition: Some(vec!["holder".to_owned()]) };
        let control = DomainDecl { name: DomainName::new("control").unwrap(), partition: None };
        let stops = TableRef::new("app", "stops");
        let domain_of = |table: &TableRef| if *table == grants { Some(&decl) } else if *table == stops { Some(&control) } else { None };
        let delete = |table: &TableRef, key: &[u8]| Effect::Delete {
            table: table.clone(), id: EntityId::Binary(key.to_vec()),
            valid: Interval::new(rtdb_value::timestamp::Timestamp(0), rtdb_value::timestamp::Timestamp::MAX).unwrap(), units: BTreeSet::new(),
        };
        let put = Effect::Put {
            table: grants.clone(), valid: Interval::ALL,
            cells: StructFields::from([("_id".to_owned(), Value::Binary(b"g2".to_vec())), ("holder".to_owned(), Value::Utf8("alice".into()))]),
        };
        let erase = Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![[1; 32]] };
        let row = |key: &[u8]| 1u64 << DomainBucket::of_row(key).index();
        let holder = 1u64 << DomainBucket::of_value("holder", &Value::Utf8("alice".into())).unwrap().index();

        assert!(structural_change(&[], std::slice::from_ref(&delete(&held, b"g1")), &domain_of).is_empty(),
            "a table that declares no domain advances nothing, whatever its name");
        assert_eq!(structural_change(&[], &[delete(&grants, b"g1")], &domain_of),
            StructuralMask::domain(decl.name.clone(), DomainAdvance::Partitioned { buckets: row(b"g1") }));
        assert_eq!(structural_change(&[], &[put, delete(&stops, b"s"), erase], &domain_of),
            StructuralMask::domain(decl.name.clone(), DomainAdvance::Partitioned { buckets: row(b"g2") | holder })
                .union(&StructuralMask::domain(control.name.clone(), DomainAdvance::Whole)).union(&StructuralMask::ERASURE_ONLY));
        let hold = rtdb_typed::model::legal_hold_definition().table.table_ref();
        let binding = rtdb_typed::erase::binding::table().table_ref();
        for gate in [hold, binding] {
            assert_eq!(structural_change(&[], &[delete(&gate, b"h")], &domain_of), StructuralMask::ERASURE_ONLY,
                "a legal hold or unit binding changes what an erase reaches");
        }
        // A put that names no readable row still changes its table: it invalidates the whole domain, never nothing.
        let unnamed = |table: &TableRef, cells: &[(&str, Value)]| Effect::Put {
            table: table.clone(), valid: Interval::ALL,
            cells: cells.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect(),
        };
        for cells in [&[("holder", Value::Utf8("alice".into()))][..], &[("_id", Value::Null), ("holder", Value::Utf8("alice".into()))][..]] {
            assert_eq!(structural_change(&[], &[unnamed(&grants, cells)], &domain_of),
                StructuralMask::domain(decl.name.clone(), DomainAdvance::EVERY_BUCKET));
            assert_eq!(structural_change(&[], &[unnamed(&stops, cells)], &domain_of),
                StructuralMask::domain(control.name.clone(), DomainAdvance::Whole));
            assert_eq!(structural_change(&[], &[unnamed(&rtdb_typed::erase::binding::table().table_ref(), cells)], &domain_of),
                StructuralMask::ERASURE_ONLY);
            assert!(structural_change(&[], &[unnamed(&held, cells)], &domain_of).is_empty());
        }
        let defined = [(grants.clone(), BranchTable { domain: Some(decl.clone()), ..BranchTable::default() })];
        assert_eq!(structural_change(&defined, &[], &domain_of),
            StructuralMask::CATALOG_ONLY.union(&StructuralMask::domain(decl.name.clone(), DomainAdvance::EVERY_BUCKET)));
    }
}
