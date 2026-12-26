//! The committed row and index effects carried by a transaction record.

use std::collections::BTreeSet;

use rtdb_fold_persisted::{
    history::{CountedGroup, GroupCount, StructuralMask, held_copies_step::HeldCopiesStep},
    meta::BranchTable,
    persisted::ReadKey,
};
use rtdb_format::event::StoredEvent;
use rtdb_value::{
    coord::TimedCut,
    domain::{DomainBucket, DomainDecl},
    epochs::Entry,
    id::{EntityId, Iid, TableRef}, ordered::StructFields, time::Interval, timestamp::Timestamp, unit_digest::UnitDigest, value::Value,
};

use crate::erased_units::is_marker_table;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kind;

use kind::LedgerPart;
pub(crate) use kind::{EffectKind, RowChange};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effect_step;
use effect_step::BindingTable;

/// What staging an effect changes beside rows, with what it carries for it. [`LedgerPart`] says which part an effect may
/// change.
pub(crate) enum LedgerChange<'e> {
    Keeps,
    Closes(Vec<UnitDigest>),
    Versions { table: &'e TableRef, iid: Iid, versions: &'e [rtdb_fold_core::erasure::EraseMark] },
    Places { table: &'e TableRef, placement: &'e rtdb_value::id::PlacementClass },
}

/// The kept count an ended row version contributed to an index.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct KeptCount {
    pub index: String,
    pub projection: [u8; 32],
    /// The counted event this erase ends, with its expiry evidence. Older count-only records lack this witness.
    pub event: Option<rtdb_index::kept_total::KeptEvent>,
    pub group: Option<rtdb_index::kept_total::KeptGroup>,
}

/// Whether two images of a row are one. `==` would find a row with a NaN to differ from itself, so its record would be refused.
pub(crate) fn same_image(one: &StructFields<Value>, other: &StructFields<Value>) -> bool {
    one.len() == other.len() && one.iter().all(|(name, value)| other.get(name).is_some_and(|other| match (value, other) {
        (Value::Struct(one), Value::Struct(other)) => same_image(one, other),
        _ => value == other || value.is_same(other),
    }))
}

#[test]
fn a_row_that_holds_a_nan_is_the_same_as_itself() {
    let row = |cell: Value| StructFields::from([("_id".to_owned(), Value::I64(1)), ("x".to_owned(), cell)]);
    let held = |value: f64| row(Value::Struct(StructFields::from([("lon".to_owned(), Value::F64(value))])));
    let list = |value: f32| row(Value::List(vec![Value::F32(value)].into()));
    assert!(same_image(&row(Value::F64(f64::NAN)), &row(Value::F64(f64::NAN))));
    assert!(same_image(&held(f64::NAN), &held(f64::NAN)) && same_image(&list(f32::NAN), &list(f32::NAN)));
    assert!(!same_image(&held(f64::NAN), &held(1.0)) && !same_image(&list(f32::NAN), &list(1.0)));
    // The two zeros are one here, as `==` has them: a record that holds the other one is not refused.
    assert!(same_image(&row(Value::F64(0.0)), &row(Value::F64(-0.0))) && same_image(&held(0.0), &held(-0.0)));
    assert!(!same_image(&row(Value::Null), &StructFields::from([("_id".to_owned(), Value::I64(1))])));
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
    /// no event, and owes the member's own ledger entry, which records the resolution. Where one record cannot name every
    /// version, `part` counts the records and `more` says that a later one names the rest and resolves the erase. The
    /// `issuer` owes such records itself where its erase left its rows to them ([`Self::RowsOwed`]).
    FamilyErase { issuer: [u8; 16], position: u64, units: Vec<[u8; 32]>, part: u64, more: bool },
    /// The record closes its units and leaves versions that carry them to later [`Self::FamilyErase`] records of the same
    /// database. It names only those of rows that its batch changes in another way too. The later ones add at most `subjects` to what the readers of its ledger hold.
    RowsOwed { subjects: u64 },
    /// One step of the preparation of held copies whose rows carry the unit with digest `unit`: the record writes copies
    /// ahead of an erase, is the erase that keeps them, or takes away those that no erase kept.
    HeldCopies { unit: [u8; 32], step: HeldCopiesStep },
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
            | Self::CountGroup { .. } | Self::Place { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::RowsOwed { .. }
            | Self::HeldCopies { .. } | Self::FoldExpired { .. } | Self::BindingPremise { .. } | Self::LineageAttach(_) => None,
        }
    }

    /// The row that this effect changes, by its table and storage key: what a reaction is matched with, and what the commit
    /// signs an address of ([`crate::transact::db_writer`]). Both read it here, so no change is matched and left unnamed.
    ///
    /// An erase that reached no version changed no row. A put without a typed key names no row, as do the effects that keep
    /// counts, places, bindings and the closure of a family. A series edit is no effect: the metadata carries it.
    pub fn changed_row(&self) -> Option<(&TableRef, &[u8])> {
        match self {
            Self::Put { table, cells, .. } => match cells.get("_id") {
                Some(Value::Binary(key)) => Some((table, key)),
                _ => None,
            },
            Self::EraseVersions { versions, .. } if versions.is_empty() => None,
            Self::Delete { table, id, .. } | Self::DeletePlaced { table, id, .. } | Self::Erase { table, id }
            | Self::EraseIid { table, id, .. } | Self::EraseVersions { table, id, .. } => match id {
                EntityId::Binary(key) => Some((table, key)),
                _ => None,
            },
            Self::CountGroup { .. } | Self::Place { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::RowsOwed { .. }
            | Self::HeldCopies { .. } | Self::FoldExpired { .. } | Self::BindingPremise { .. } | Self::LineageAttach(_) => None,
        }
    }

    /// What it is, apart from the rows and values that it carries.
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
            Self::HeldCopies { .. } => EffectKind::HeldCopies,
            Self::BindingPremise { .. } => EffectKind::BindingPremise,
            Self::LineageAttach(_) => EffectKind::LineageAttach,
        }
    }

    /// Whether it puts the marker of a closed unit.
    fn marks_a_closure(&self) -> bool { matches!(self, Self::Put { table, .. } if is_marker_table(table)) }

    /// What staging it changes beside rows. An effect that carries nothing for its part changes nothing: the units whose
    /// rows are owed are closed by the family's erase.
    pub(crate) fn ledger_change(&self) -> LedgerChange<'_> {
        match (self.kind().ledger_part(self.marks_a_closure()), self) {
            (LedgerPart::Closes, Self::Put { .. }) => {
                LedgerChange::Closes(self.row_key().and_then(|(_, id)| UnitDigest::of_marker_id(&id)).into_iter().collect())
            }
            (LedgerPart::Closes, Self::FamilyErase { units, .. }) => {
                LedgerChange::Closes(units.iter().map(|unit| UnitDigest(*unit)).collect())
            }
            (LedgerPart::Versions, Self::EraseVersions { table, iid, versions, .. }) => LedgerChange::Versions { table, iid: *iid, versions },
            (LedgerPart::Places, Self::Place { table, placement }) => LedgerChange::Places { table, placement },
            (LedgerPart::Keeps | LedgerPart::Closes | LedgerPart::Versions | LedgerPart::Places, _) => LedgerChange::Keeps,
        }
    }

    pub fn is_erase(&self) -> bool { self.kind().erases() }

    pub(crate) fn commits_beyond_erasure(&self) -> bool { self.kind().commits_beyond_erasure() }

    pub(crate) fn row_change(&self) -> Option<RowChange> { self.kind().row_change() }

    /// Whether this effect records a legal erase deadline, including closure of a unit with no matching row.
    pub(crate) fn records_erasure(&self) -> bool {
        self.is_erase() || self.marks_a_closure()
    }

    /// The table a row or placement class this effect writes lives in.
    pub(crate) fn written_table(&self) -> Option<&TableRef> {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } | Self::Erase { table, .. } | Self::EraseIid { table, .. }
            | Self::DeletePlaced { table, .. } | Self::EraseVersions { table, .. } | Self::Place { table, .. } => Some(table),
            Self::CountGroup { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::RowsOwed { .. } | Self::FoldExpired { .. }
            | Self::HeldCopies { .. } | Self::BindingPremise { .. } | Self::LineageAttach(_) => None,
        }
    }

    pub(crate) fn stages_row(&self) -> bool { self.kind().stages_row() }

    pub(crate) fn is_tally(&self) -> bool { self.kind().is_tally() }
}

/// The structural epochs a committed record advances (spec/writer.allium `StructuralEpochs`), derived from what it
/// actually writes under the domains its tables declare (`rtdb_value::domain`): the catalog when it defines or drops a
/// table or fixes a placement class, erasure when it erases, writes legal hold storage, or deletes, erases or writes a
/// non-live row of the unit binding or lineage attachment tables (creating a live binding or lineage attachment row
/// advances no erasure epoch), the whole of a table's domain when it defines or drops a
/// table that declares one, and for each row it puts, deletes or erases in a table declaring a domain, that domain: the
/// whole of a whole domain, and of a partitioned one the bucket of the row's key and of each partition column's value in
/// the image a put writes. A put whose image carries no readable `_id` names no row bucket, so it advances every epoch of
/// the domain rather than none. `domain_of` is the declaration of a table as the record's head holds it, dropped tables
/// included. No table name is classified: a table that declares no domain advances only the intrinsic epochs. The
/// leader's resolve and every replica's apply stage the same record over the same head, so they advance alike.
pub fn structural_change<'d>(
    defines: &[(TableRef, BranchTable)], effects: &[Effect], domain_of: &dyn Fn(&TableRef) -> Option<&'d DomainDecl>,
) -> StructuralMask {
    let mut mask = StructuralMask::default();
    for (_, definition) in defines {
        mask.record(Entry::Defines, false, definition.domain.as_ref());
    }
    // Copies ahead of their erase show nothing until it closes. The erase then advances the epoch, or their removal does.
    let ahead = effects.iter().any(writes_held_copies);
    for effect in effects {
        let (entry, row) = epoch_entry(effect);
        let Some((table, id)) = row else {
            mask.record(entry, false, None);
            continue;
        };
        let key = id.map_or_else(Vec::new, key_bytes);
        let gates = effect_step::shows(ahead, gates_erasure(table, effect));
        mask.record_row(entry, gates, domain_of(table), &key, |column| written_bucket(effect, column));
    }
    mask
}

/// Whether the effect writes copies for a hold ahead of the erase that keeps them.
fn writes_held_copies(effect: &Effect) -> bool {
    matches!(effect, Effect::HeldCopies { step: HeldCopiesStep::Written { .. }, .. })
}

fn key_bytes(id: EntityId) -> Vec<u8> {
    match id {
        EntityId::Binary(key) => key,
        id => id.handle_bytes(),
    }
}

/// The bucket of the value that a put writes to a partition column. No other effect writes one.
fn written_bucket(effect: &Effect, column: &str) -> Option<DomainBucket> {
    match effect {
        Effect::Put { cells, .. } => cells.get(column).and_then(|value| DomainBucket::of_value(column, value)),
        _ => None,
    }
}

/// What `effect` is to the structural epochs, with the table and the row that it names ([`EffectKind::epoch_entry`]). The
/// marker of a closed unit names no row here.
fn epoch_entry(effect: &Effect) -> (Entry, Option<(&TableRef, Option<EntityId>)>) {
    let marks = effect.marks_a_closure();
    let row = match effect {
        Effect::Put { .. } if marks => None,
        Effect::Put { table, .. } => Some((table, effect.row_key().map(|(_, id)| id))),
        Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } | Effect::Erase { table, id }
        | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, .. } => Some((table, Some(id.clone()))),
        Effect::Place { .. } | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::CountGroup { .. }
        | Effect::CensusIndex { .. } | Effect::FoldExpired { .. } | Effect::BindingPremise { .. } | Effect::HeldCopies { .. }
        | Effect::LineageAttach(_) => None,
    };
    let keyed = effect_step::is_keyed(row.as_ref().map(|(_, id)| id.is_some()));
    (effect.kind().epoch_entry(marks, keyed), row)
}

/// The tables that a put of a held copy writes: `sys.held` and its index tables.
pub(crate) fn held_tables() -> BTreeSet<TableRef> {
    let held = rtdb_typed::model::legal_hold_definition().table;
    rtdb_typed::seek::Index::ALL.map(|kind| kind.of(&held)).into_iter().chain([held.table_ref()]).collect()
}

/// Whether `effect` on `table` writes legal hold storage or changes non-live state of the unit binding or lineage
/// attachment tables. Creating a live binding or lineage attachment row (`BindingRef::live_row` / `attachment_row`)
/// does not advance the erasure epoch.
fn gates_erasure(table: &TableRef, effect: &Effect) -> bool {
    let live_put = rtdb_typed::model::TableName::new(&table.schema, &table.table)
        .filter(rtdb_typed::erase::binding::is_system_table)
        .map(|name| is_live_binding_put(&name, effect));
    effect_step::gates(table.stores_legal_holds(), live_put)
}

fn is_live_binding_put(name: &rtdb_typed::model::TableName, effect: &Effect) -> bool {
    let Effect::Put { valid, cells, .. } = effect else { return false };
    if !effect_step::is_lasting(*valid == Interval::ALL, cells.get(rtdb_typed::model::EXPIRES).is_some()) {
        return false;
    }
    let (Some(id), Some(unit), Some(subject)) = (placed_id(cells), bound_unit(cells), bound_subject(cells)) else { return false };
    let is_anchor = effect_step::is_same(id, unit.anchor().digest().0.as_slice());
    effect_step::is_keyed_live(binding_table(name), effect_step::is_same(id, subject), is_anchor, descendant_length(cells))
}

fn binding_table(name: &rtdb_typed::model::TableName) -> BindingTable {
    use rtdb_typed::erase::binding;
    if *name == binding::table() {
        BindingTable::Bindings
    } else if *name == binding::attachment_table() {
        BindingTable::Attachments
    } else {
        BindingTable::Other
    }
}

/// The id in the key of a binding row, whose place is the one that the row states.
fn placed_id(cells: &StructFields<Value>) -> Option<&[u8]> {
    let Some(Value::Binary(key)) = cells.get("_id") else { return None };
    let (place, id) = rtdb_value::place::split_key(key)?;
    let Some(Value::Binary(stated)) = cells.get(rtdb_typed::model::PLACE) else { return None };
    (effect_step::place_fits(place.len(), rtdb_typed::model::MAX_KEY_BYTES) && effect_step::is_same(stated, place)).then_some(id)
}

/// The unit of a binding row that carries this unit and no other.
fn bound_unit(cells: &StructFields<Value>) -> Option<rtdb_typed::erase::binding::BoundUnit> {
    let Some(Value::Binary(bytes)) = cells.get(rtdb_typed::erase::binding::UNIT) else { return None };
    let unit = rtdb_typed::erase::binding::BoundUnit::from_bytes(bytes)?;
    (crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS)) == vec![bytes.clone()]).then_some(unit)
}

fn bound_subject(cells: &StructFields<Value>) -> Option<&[u8]> {
    use rtdb_typed::erase::binding;
    let Some(Value::Binary(subject)) = cells.get(binding::SUBJECT) else { return None };
    let issued = matches!(cells.get(binding::ISSUED), Some(Value::I64(_)));
    effect_step::names_subject(subject.len(), issued).then_some(subject.as_slice())
}

fn descendant_length(cells: &StructFields<Value>) -> Option<usize> {
    match cells.get(rtdb_typed::erase::binding::DESCENDANT) {
        Some(Value::Binary(descendant)) => Some(descendant.len()),
        _ => None,
    }
}

/// The unit digests closed by marker puts or named by a member's `Effect::FamilyErase`.
/// The single-log fold uses these digests when recording an erase ledger entry.
/// A scoped Xact carries its closure independently in `Effect::Closure` (R56 K6).
pub fn closed_by(effects: &[Effect]) -> Vec<UnitDigest> {
    effects.iter().flat_map(|effect| match effect.ledger_change() {
        LedgerChange::Closes(units) => units,
        LedgerChange::Keeps | LedgerChange::Versions { .. } | LedgerChange::Places { .. } => Vec::new(),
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

/// The `[lo, hi)` key range covering every entity of a table; an empty `hi` is unbounded.
pub(crate) fn whole_table(table: &TableRef) -> ReadKey {
    ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }
}

pub(crate) fn event_version(event: &StoredEvent) -> Option<u64> {
    event.position.and_then(|position| crate::claim_step::numbered(position.transaction.0))
}

fn written_after(position: Option<u64>, time: Timestamp, cut: TimedCut) -> bool {
    crate::claim_step::written_after(cut.basis.position(), cut.system_time.0, position, time.0)
}

pub(crate) fn event_after(event: &StoredEvent, cut: TimedCut) -> bool {
    written_after(event_version(event), event.system_from, cut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::history::DomainAdvance;

    #[test]
    fn a_family_resolution_closes_every_digest_it_names() {
        let resolution = [Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![UnitDigest::of(b"a").0, UnitDigest::of(b"b").0], part: 0, more: false }];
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
        let erase = Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![[1; 32]], part: 0, more: false };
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

    #[test]
    fn live_unit_binding_creation_does_not_advance_erasure_epoch() {
        use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};
        use rtdb_value::{coord::DatabaseId, domain::DomainName};

        let grants = TableRef::new("app", "grants");
        let decl = DomainDecl { name: DomainName::new("grants").unwrap(), partition: None };
        let domain_of = |table: &TableRef| (*table == grants).then_some(&decl);

        let unit = BoundUnit::new_dated(7, 1_000, [3; 10]).unwrap();
        let binding_ref = BindingRef {
            place: b"tenant:1".to_vec(),
            subject: [9; 32],
            intent: BindingIntent::Propose(unit),
        };
        let lowered_put = |table: TableRef, row: &rtdb_typed::model::Row| {
            let mut cells = crate::typed::cells::cells(row).unwrap();
            cells.insert("_id".to_owned(), Value::Binary(row.key()));
            Effect::Put { table, valid: Interval::ALL, cells }
        };

        let live_binding = lowered_put(binding::table().table_ref(), &binding_ref.live_row(unit, 42));
        assert!(structural_change(&[], std::slice::from_ref(&live_binding), &domain_of).is_empty(),
            "creating a live unit binding must not advance erasure");

        let carrier = Effect::Put {
            table: grants.clone(), valid: Interval::ALL,
            cells: StructFields::from([("_id".to_owned(), Value::Binary(b"g1".to_vec()))]),
        };
        assert_eq!(structural_change(&[], &[live_binding.clone(), carrier], &domain_of),
            StructuralMask::domain(decl.name.clone(), DomainAdvance::Whole),
            "PutBound advances only its carrier table's domain");

        let attach_ref = BindingRef {
            intent: BindingIntent::Attach { unit, descendant: DatabaseId([2; 16]) },
            ..binding_ref.clone()
        };
        let live_attachment = lowered_put(
            binding::attachment_table().table_ref(),
            &attach_ref.attachment_row(DatabaseId([2; 16]), 42),
        );
        assert!(structural_change(&[], &[live_attachment], &domain_of).is_empty(),
            "creating a live lineage attachment must not advance erasure");

        let Effect::Put { table: binding_table, cells: mut bad_cells, .. } = live_binding.clone() else { unreachable!() };
        bad_cells.remove(binding::UNIT);
        assert_eq!(
            structural_change(&[], &[Effect::Put { table: binding_table.clone(), valid: Interval::ALL, cells: bad_cells }], &domain_of),
            StructuralMask::ERASURE_ONLY,
            "a malformed unit binding put still fails closed to ERASURE_ONLY"
        );
        let Effect::Put { cells: live_cells, .. } = live_binding else { unreachable!() };
        let finite = Interval::new(rtdb_value::timestamp::Timestamp(0), rtdb_value::timestamp::Timestamp(10)).unwrap();
        assert_eq!(
            structural_change(&[], &[Effect::Put { table: binding_table.clone(), valid: finite, cells: live_cells }], &domain_of),
            StructuralMask::ERASURE_ONLY,
            "a non-ALWAYS unit binding put still fails closed to ERASURE_ONLY"
        );

        let hold_put = Effect::Put {
            table: rtdb_typed::model::legal_hold_definition().table.table_ref(),
            valid: Interval::ALL,
            cells: StructFields::from([("_id".to_owned(), Value::Binary(b"h1".to_vec()))]),
        };
        assert_eq!(structural_change(&[], &[hold_put], &domain_of), StructuralMask::ERASURE_ONLY);

        let delete_binding = Effect::Delete {
            table: binding_table.clone(),
            id: EntityId::Binary(binding_ref.key()),
            valid: Interval::ALL,
            units: BTreeSet::new(),
        };
        assert_eq!(structural_change(&[], &[delete_binding], &domain_of), StructuralMask::ERASURE_ONLY);

        let erase_binding = Effect::Erase { table: binding_table, id: EntityId::Binary(binding_ref.key()) };
        assert_eq!(structural_change(&[], &[erase_binding], &domain_of), StructuralMask::ERASURE_ONLY);
    }
}
