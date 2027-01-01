//! The committed row and index effects carried by a transaction record.

use rtdb_fold_persisted::{
    history::VersionMask,
    meta::BranchTable,
    persisted::ReadKey,
};
use rtdb_format::event::StoredEvent;
use rtdb_bounds::client_write::keeps_version;
use rtdb_series::instant::Edit;
use {
    rtdb_storage_encoding::{coord::TimedCut, id::Iid, key_id::KeyId},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_value::timestamp::Timestamp,
    rtdb_domain::table_versions::Entry,
};

use crate::erased_units::is_marker_table;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kind;

mod recorded;
pub use recorded::Effect;

use kind::LedgerPart;
pub use kind::{EffectKind, RowChange};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effect_step;

/// What staging an effect changes beside rows, with what it carries for it. [`LedgerPart`] says which part an effect may
/// change.
pub enum LedgerChange<'e> {
    Keeps,
    Closes(Vec<KeyId>),
    Versions { table: &'e TableRef, iid: Iid, versions: &'e [rtdb_fold_core::erasure::EraseMark] },
    Places { table: &'e TableRef, placement: &'e rtdb_storage_encoding::id::PlacementClass },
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
pub fn same_image(one: &StructFields<Value>, other: &StructFields<Value>) -> bool {
    one.len() == other.len() && one.iter().all(|(name, value)| other.get(name).is_some_and(|other| same_value(value, other)))
}

fn same_value(one: &Value, other: &Value) -> bool {
    match (one, other) {
        (Value::Struct(one), Value::Struct(other)) => same_image(one, other),
        _ => one == other || one.is_same(other),
    }
}

fn binary_cell(cell: &Value) -> Option<&[u8]> {
    match cell {
        Value::Binary(bytes) => Some(bytes),
        _ => None,
    }
}

fn binary_key(id: &EntityId) -> Option<&[u8]> {
    match id {
        EntityId::Binary(key) => Some(key),
        _ => None,
    }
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

impl Effect {
    pub fn row_key(&self) -> Option<(&TableRef, EntityId)> {
        match self {
            Self::Put { table, cells, .. } => Some((table, cells.get("_id")?.owned_entity_id().ok()?)),
            Self::Delete { table, id, .. } | Self::Erase { table, id } | Self::DeletePlaced { table, id, .. }
            | Self::EraseVersions { table, id, .. } => Some((table, id.clone())),
            Self::EraseIid { .. }
            | Self::CountGroup { .. } | Self::Place { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::RowsOwed { .. }
            | Self::FoldExpired { .. } => None,
        }
    }

    /// Whether [`Self::row_key`] would return `Some`, without cloning the entity id.
    pub fn has_row_key(&self) -> bool {
        let readable = matches!(self, Self::Put { cells, .. } if cells.get("_id").is_some_and(Value::is_owned_entity_id));
        self.kind().keys_its_row(readable)
    }

    /// The table and storage key signed in the commit for this row change.
    ///
    /// An erase that reached no version changed no row. A put without a typed key names no row, as do the effects that keep
    /// counts, places and the closure of a family. A series edit is no effect: the metadata carries it.
    pub fn changed_row(&self) -> Option<(&TableRef, &[u8])> {
        match self {
            Self::Put { table, cells, .. } => Some((table, binary_cell(cells.get("_id")?)?)),
            Self::EraseVersions { versions, .. } if versions.is_empty() => None,
            Self::Delete { table, id, .. } | Self::DeletePlaced { table, id, .. } | Self::Erase { table, id }
            | Self::EraseIid { table, id, .. } | Self::EraseVersions { table, id, .. } => Some((table, binary_key(id)?)),
            Self::CountGroup { .. } | Self::Place { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::RowsOwed { .. }
            | Self::FoldExpired { .. } => None,
        }
    }

    /// Whether it puts the marker of a closed unit.
    fn marks_a_closure(&self) -> bool { matches!(self, Self::Put { table, .. } if is_marker_table(table)) }

    /// What staging it changes beside rows. An effect that carries nothing for its part changes nothing: the units whose
    /// rows are owed are closed by the family's erase.
    pub fn ledger_change(&self) -> LedgerChange<'_> {
        match (self.kind().ledger_part(self.marks_a_closure()), self) {
            (LedgerPart::Closes, Self::Put { .. }) => {
                LedgerChange::Closes(self.row_key().and_then(|(_, id)| KeyId::of_marker_id(&id)).into_iter().collect())
            }
            (LedgerPart::Closes, Self::FamilyErase { units, .. }) => LedgerChange::Closes(units.iter().copied().map(KeyId).collect()),
            (LedgerPart::Versions, Self::EraseVersions { table, iid, versions, .. }) => LedgerChange::Versions { table, iid: *iid, versions },
            (LedgerPart::Places, Self::Place { table, placement }) => LedgerChange::Places { table, placement },
            (LedgerPart::Keeps | LedgerPart::Closes | LedgerPart::Versions | LedgerPart::Places, _) => LedgerChange::Keeps,
        }
    }

    pub fn is_erase(&self) -> bool { self.kind().erases() }

    pub fn row_change(&self) -> Option<RowChange> { self.kind().row_change() }

    /// Whether this effect records a legal erase deadline, including closure of a unit with no matching row.
    pub fn records_erasure(&self) -> bool {
        self.is_erase() || self.marks_a_closure()
    }

    /// The table a row or placement class this effect writes lives in.
    pub fn written_table(&self) -> Option<&TableRef> {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } | Self::Erase { table, .. } | Self::EraseIid { table, .. }
            | Self::DeletePlaced { table, .. } | Self::EraseVersions { table, .. } | Self::Place { table, .. } => Some(table),
            Self::CountGroup { .. } | Self::CensusIndex { .. } | Self::FamilyErase { .. } | Self::RowsOwed { .. } | Self::FoldExpired { .. } => None,
        }
    }

    pub fn stages_row(&self) -> bool { self.kind().stages_row() }

    pub fn is_tally(&self) -> bool { self.kind().is_tally() }
}

/// The versions a committed record advances (spec/writer.allium `TableVersions`), derived from what it actually writes: the
/// catalog when it defines or drops a table or fixes a placement class, erasure when it erases,
/// and each table when it defines, drops or changes its rows. A table that only the database writes has no version
/// ([`rtdb_bounds::client_write::keeps_version`]). `instant_edits` are its samples, which no effect names. The samples that end
/// with a closed unit advance erasure alone, as the rows that a family's erase does not name.
/// The leader's resolve and every replica's apply stage the same record over the same head, so they advance alike.
pub fn version_change(defines: &[(TableRef, BranchTable)], effects: &[Effect], instant_edits: &[Edit]) -> VersionMask {
    let mut mask = VersionMask::default();
    for (table, _) in defines { record_version(&mut mask, Entry::Defines, Some(table)); }
    for edit in instant_edits { record_version(&mut mask, Entry::Row, Some(&edit.table.table_ref())); }
    for effect in effects {
        let (entry, table) = version_entry(effect);
        record_version(&mut mask, entry, table);
    }
    mask
}

fn record_version(mask: &mut VersionMask, entry: Entry, table: Option<&TableRef>) {
    mask.record(entry, table.filter(|table| keeps_version(table)));
}

/// The table of the row that `effect` names, and whether it names it by a key that can be read.
fn named_row(effect: &Effect) -> Option<(&TableRef, bool)> {
    match effect {
        Effect::Put { table, .. } => Some((table, effect.has_row_key())),
        Effect::Delete { table, .. } | Effect::DeletePlaced { table, .. } | Effect::Erase { table, .. }
        | Effect::EraseIid { table, .. } | Effect::EraseVersions { table, .. } => Some((table, true)),
        Effect::Place { .. } | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::CountGroup { .. }
        | Effect::CensusIndex { .. } | Effect::FoldExpired { .. } => None,
    }
}

/// What `effect` is to the versions, with the table of the row that it names ([`EffectKind::version_entry`]). The marker of a
/// closed unit names no row here.
fn version_entry(effect: &Effect) -> (Entry, Option<&TableRef>) {
    let marks = effect.marks_a_closure();
    let row = if marks { None } else { named_row(effect) };
    let keyed = effect_step::is_keyed(row.map(|(_, keyed)| keyed));
    (effect.kind().version_entry(marks, keyed), row.map(|(table, _)| table))
}

/// The unit digests closed by marker puts or named by a member's `Effect::FamilyErase`.
/// The single-log fold uses these digests when recording an erase ledger entry.
/// A scoped Xact carries its closure independently in `Effect::Closure` (R56 K6).
pub fn closed_by(effects: &[Effect]) -> Vec<KeyId> {
    effects.iter().flat_map(|effect| match effect.ledger_change() {
        LedgerChange::Closes(units) => units,
        LedgerChange::Keeps | LedgerChange::Versions { .. } | LedgerChange::Places { .. } => Vec::new(),
    }).collect()
}

/// The units put into rows, or carried by deletes, by the request. A receipt row's `_units` attachment names the units
/// its receipt depends on, not units it writes, so it is never counted here (`spec/erasure.allium`
/// ReceiptsRedactWhatErasureCovers).
pub fn written_units(effects: &[Effect]) -> impl Iterator<Item = [u8; 32]> + '_ {
    let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
    effects.iter().flat_map(move |effect| match effect {
        Effect::Put { table, cells, .. } if *table != receipts => crate::erased_units::row_units(cells.get(rtdb_schema::model::UNITS)).into_iter()
            .map(|unit| KeyId::of(&unit).0).collect::<Vec<_>>(),
        Effect::Delete { units, .. } | Effect::DeletePlaced { units, .. } =>
            units.iter().map(|unit| KeyId::of(unit).0).collect::<Vec<_>>(),
        _ => Vec::new(),
    })
}

/// The `[lo, hi)` key range covering every entity of a table; an empty `hi` is unbounded.
pub fn whole_table(table: &TableRef) -> ReadKey {
    ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }
}

pub fn event_version(event: &StoredEvent) -> Option<u64> {
    event.position.and_then(|position| crate::claim_step::numbered(position.transaction.0))
}

/// The newest version of `event` and of the events before it, whose newest is `newest`.
pub fn newest_version(newest: u64, event: &StoredEvent) -> u64 {
    effect_step::newest_version(newest, event_version(event))
}

fn written_after(position: Option<u64>, time: Timestamp, cut: TimedCut) -> bool {
    crate::claim_step::written_after(cut.basis.position(), cut.system_time.0, position, time.0)
}

pub fn event_after(event: &StoredEvent, cut: TimedCut) -> bool {
    written_after(event_version(event), event.system_from, cut)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_value::time::Interval;

    use super::*;

    #[test]
    fn a_family_resolution_closes_every_digest_it_names() {
        let resolution = [Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![KeyId::of(b"a").0, KeyId::of(b"b").0], part: 0, more: false }];
        assert_eq!(closed_by(&resolution), vec![KeyId::of(b"a"), KeyId::of(b"b")]);
        assert!(closed_by(&[]).is_empty());
    }

    #[test]
    fn an_effect_has_a_row_key_exactly_where_one_can_be_read() {
        let (table, id) = (TableRef::new("app", "grants"), EntityId::Binary(b"g".to_vec()));
        let iid = Iid([1; 16]);
        let put = |cells: &[(&str, Value)]| Effect::Put {
            table: table.clone(), valid: Interval::ALL,
            cells: cells.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect(),
        };
        for (effect, keyed) in [
            (put(&[("_id", Value::Binary(b"g".to_vec()))]), true),
            (put(&[("_id", Value::Null)]), false),
            (put(&[]), false),
            (Effect::Delete { table: table.clone(), id: id.clone(), valid: Interval::ALL, units: BTreeSet::new() }, true),
            (Effect::Erase { table: table.clone(), id: id.clone() }, true),
            (Effect::EraseIid { table: table.clone(), id: id.clone(), iid }, false),
            (Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![[1; 32]], part: 0, more: false }, false),
        ] {
            assert_eq!(effect.has_row_key(), keyed, "{effect:?}");
            assert_eq!(effect.row_key().is_some(), keyed, "{effect:?}");
        }
    }

    #[test]
    fn a_record_advances_each_table_that_it_writes_and_no_table_of_the_database() {
        let grants = TableRef::new("app", "grants");
        let stops = TableRef::new("app", "stops");
        let advanced = |tables: &[&TableRef]| VersionMask::new(false, false, tables.iter().map(|table| (*table).clone()).collect());
        let written = |effects: &[Effect]| version_change(&[], effects, &[]);
        let delete = |table: &TableRef, key: &[u8]| Effect::Delete {
            table: table.clone(), id: EntityId::Binary(key.to_vec()),
            valid: Interval::new(rtdb_value::timestamp::Timestamp(0), rtdb_value::timestamp::Timestamp::MAX).unwrap(), units: BTreeSet::new(),
        };
        let put = |table: &TableRef, cells: &[(&str, Value)]| Effect::Put {
            table: table.clone(), valid: Interval::ALL,
            cells: cells.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect(),
        };
        let row = |key: &[u8]| [("_id", Value::Binary(key.to_vec()))];
        let erase = Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![[1; 32]], part: 0, more: false };

        assert_eq!(written(&[delete(&grants, b"g1")]), advanced(&[&grants]));
        assert_eq!(written(&[put(&grants, &row(b"g2")), delete(&grants, b"g1"), delete(&stops, b"s"), erase]),
            advanced(&[&grants, &stops]).union(&VersionMask::ERASURE_ONLY), "each table once, whatever the number of its rows");
        for (schema, name) in [("rtdb", "receipts"), ("rtdb", "bounds"), ("app", "grants$units")] {
            let own = TableRef::new(schema, name);
            assert!(written(&[put(&own, &row(b"k"))]).is_empty(), "{own}: only the database writes it");
        }
        // A put that names no readable row still changes its table.
        for cells in [&[("holder", Value::Utf8("alice".into()))][..], &[("_id", Value::Null)][..]] {
            assert_eq!(written(&[put(&grants, cells)]), advanced(&[&grants]));
        }
        assert_eq!(version_change(&[(grants.clone(), BranchTable::default())], &[], &[]),
            VersionMask::CATALOG_ONLY.union(&advanced(&[&grants])));
    }

}
