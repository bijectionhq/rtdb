//! The versions of the embedded engine (spec/writer.allium `TableVersions`).
//!
//! Each retained state carries the versions in force at its cut, so a read at any retained cut checks an expectation
//! against that cut's own. The values, their check and what an entry advances are the persisted fold's
//! (`rtdb_domain::table_versions`); this module says which entries the writes of a batch and the purge of a family's erase are.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_versions_step;

use super::*;
use rtdb_typed_model::model::TableDef;
use rtdb_typed_model::{client_write::keeps_version, erase::binding};
use rtdb_domain::table_versions::{Entry, ObservedVersions, VersionExpectation, VersionMask, VersionRefusal};

/// The versions that `writes` advance: the catalog when they define or drop a table, erasure when they erase (`erases`), write
/// retention hold storage, or delete, erase or write a non-live row of the unit binding or lineage attachment tables (creating
/// a live binding or lineage attachment row advances no erasure version), and the version of each table that they define or
/// drop, or a row or a sample of which they put, delete or erase.
pub(super) fn version_change(writes: &[Write], erases: bool) -> VersionMask {
    let mut mask = VersionMask::default();
    if erases { mask.record(Entry::Closes, false, None); }
    for write in writes {
        record_write(&mut mask, write);
    }
    mask
}

fn record_write(mask: &mut VersionMask, write: &Write) {
    match write {
        Write::Define { def: TableDef { table, .. }, .. } | Write::Drop(table) => record(mask, Entry::Defines, false, table),
        Write::Put { table, row } => {
            let live = binding::is_system_table(table).then(|| binding::is_live_system_row(table, row));
            record(mask, Entry::Row, memory_step::epoch_gates_erasure(table.is_retention_hold(), live), table);
        }
        Write::Delete { table, .. } => record(mask, Entry::Row, gates_erasure(table), table),
        Write::Erase { table, .. } => record(mask, Entry::Erases, gates_erasure(table), table),
        Write::InstantSeries(edit) => record(mask, Entry::Row, false, &edit.table),
        // Expired events that fold into a kept total had each ended with its own time.
        Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } => mask.record(Entry::Keeps, false, None),
    }
}

/// Records `entry` of `table`, which advances no version of a table that only the database writes.
fn record(mask: &mut VersionMask, entry: Entry, gates: bool, table: &TableName) {
    mask.record(entry, gates, Some(&table.table_ref()).filter(|table| keeps_version(table)));
}

impl State {
    /// The versions that this member's resolution of a family erase of `units` advances: erasure, and that of each table with a
    /// row version that `owner` wrote under one of them. `closed` are the units whose erases it has resolved already.
    /// A row that an ancestor wrote is masked by the ancestor's erase, as in the persisted fold, and no table version of a
    /// descendant tells of it. The samples that end with a unit advance erasure alone, in both.
    pub(super) fn purge_change(&self, owner: [u8; 16], units: &BTreeSet<KeyId>, closed: &BTreeSet<KeyId>) -> VersionMask {
        let mut mask = VersionMask::default();
        mask.record(Entry::Closes, false, None);
        let ends = |event: &Event| !event.excluded_from_purge(owner, units, closed);
        for (name, table) in self.tables.iter() {
            let carrying = table.unit_row_keys(units);
            if carrying.iter().any(|key| table.rows.get(key).is_some_and(|events| events.iter().any(ends))) {
                record(&mut mask, Entry::Erases, gates_erasure(name), name);
            }
        }
        mask
    }
}

/// Whether the rows of `table` decide what an erase reaches.
fn gates_erasure(table: &TableName) -> bool {
    memory_step::epoch_gates_erasure(table.is_retention_hold(), table_versions_step::removed_row(binding::is_system_table(table)))
}

impl MemoryDatabase {
    /// The versions in force at the head.
    #[cfg(test)]
    pub(super) fn table_versions(&self) -> &rtdb_domain::table_versions::TableVersions { &self.state.table_versions }

    /// Checks `expected` against the versions in force at the retained cut `version`, or at the head when `None`
    /// ([`rtdb_domain::table_versions::TableVersions::check`]). A cut this database does not retain is refused as a read at it is.
    /// On a fork child an expectation of erasure is refused Unsupported and a hit observes no erasure version, because an
    /// ancestor's erase masks the child without a commit of its own.
    pub fn check_table_versions(&self, version: Option<Version>, expected: &VersionExpectation) -> Result<ObservedVersions, VersionRefusal> {
        self.require_ordinary_history().map_err(VersionRefusal::Refused)?;
        let state = self.retained(table_versions_step::checked_version(version.map(|version| version.0), self.head)).map_err(VersionRefusal::Refused)?;
        let independent = self.erasures.lock().expect("memory erase ledger").independent(DatabaseId(self.id));
        state.table_versions.check(expected, independent)
    }
}
