use rtdb_storage_encoding::key_id::attached;

use super::{*, read_set_step::FoldSource};

#[path = "cells_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cells_step;

/// The document an entity's newest-first `events` show at `valid_at`; an erasure ends the history below it, while a
/// newer version written after the erase is visible.
pub(super) fn visible_at(events: &[StoredEvent], valid_at: Timestamp) -> Option<&StructFields<Value>> {
    visible::selected_event(events, valid_at, None)?.operation.document()
}

/// The rows one count counted and their erasure units: what a decision judging the count depends on, as it depends on
/// a row it read ([`ReadSet::dependencies`]). Receipt rows carry no application units and add none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Counted(Dependencies);

impl Counted {
    pub(super) fn extend_row(&mut self, table: &TableRef, iid: Iid, cells: &StructFields<Value>) {
        let Some(iid) = read_set_step::counted_row(*table == receipts_table(), iid) else { return };
        self.0.row(table, iid);
        depend_on_units(&mut self.0, table, cells);
    }

    /// Every put among `events`: an over-approximation of the counted version that never misses it.
    pub(super) fn extend_events(&mut self, table: &TableRef, events: &[StoredEvent]) {
        for event in events {
            if let Some((iid, cells)) = cells_step::is_depended_on(event.iid, event.operation.document()) {
                self.extend_row(table, iid, cells);
            }
        }
    }

    pub(super) fn dependencies(&self) -> &Dependencies { &self.0 }
}

/// The table whose rows a fold row of `table` counts, as its own cells name it: a bound's parent by its table column, a
/// constraint group's count by its key. `None` for a lent block, which names its bound by digest alone.
pub(super) fn folded_table(groups: &TableRef, table: &TableRef, cells: &StructFields<Value>) -> Option<TableRef> {
    let key = match cells.get("_id") { Some(Value::Binary(id)) => Some(id), _ => None };
    let name = match cells.get("table") { Some(Value::Utf8(name)) => Some(name), _ => None };
    match read_set_step::fold_source(table == groups, key, name) {
        FoldSource::Group(id) => crate::history::CountedGroup::counted_table(id),
        FoldSource::Bound(name) => {
            let (end, start) = cells_step::qualified(name.as_bytes())?;
            Some(TableRef::new(name.get(..end)?, name.get(start..)?))
        }
        FoldSource::Unknown => None,
    }
}

/// Adds the units of a row's attachment cell to `read`. A cell that does not list them leaves the unit unknown, so what reads the
/// row depends on every erase.
pub(super) fn depend_on_units(read: &mut Dependencies, table: &TableRef, cells: &StructFields<Value>) {
    for column in rtdb_domain::typed_tables::unit_columns(table) {
        match attached(cells.get(*column), <[u8]>::to_vec) {
            Some(units) => read.units(units),
            None => read.any(),
        }
    }
}

/// The units that a stored row lists in `column`. A cell that lists none is refused, since an erase that skipped it would leave
/// its row.
pub(super) fn listed_units(table: &TableRef, column: &str, cells: &StructFields<Value>) -> Result<Vec<Vec<u8>>> {
    attached(cells.get(column), <[u8]>::to_vec).ok_or_else(||
        Anomaly::from_code(crate::errors::CORRUPT_PAGE, format!("A row of {table} holds units that are not a list of binaries")))
}

pub(super) fn unordered_id(table: &TableRef) -> Anomaly {
    Anomaly::from_code(crate::errors::UNORDERED_ID,
        format!("The table {table} holds an entity whose id is not bytes or a string, so a key range over it has no order"))
}

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
pub(super) fn byte_range(lo: &[u8], hi: &[u8]) -> Result<TypedRange> {
    let end = cells_step::is_bounded(hi.len()).then(|| EntityId::Binary(hi.to_vec()));
    TypedRange::between(&EntityId::Binary(lo.to_vec()), end.as_ref())
}

/// The key bytes a seek's entry names its entity by, as [`index_key`] reads them off `_id`.
pub(super) fn id_bytes(id: EntityId) -> Vec<u8> {
    match id {
        EntityId::Binary(bytes) => bytes,
        EntityId::String(text) => text.into_bytes(),
        other => other.handle_bytes(),
    }
}

// The key and binary cell readers are fold meta's: a read set and a fold count read a cell the same way.
pub(super) use crate::meta::{binary_cell, index_key};

pub(super) fn time_cell(value: Option<&Value>) -> Option<Timestamp> {
    match value? {
        Value::I64(micros) | Value::Timestamp { value: micros, .. } => Some(Timestamp(*micros)),
        _ => None,
    }
}
