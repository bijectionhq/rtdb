//! The structural epochs of the embedded engine (spec/writer.allium `StructuralEpochs`).
//!
//! Each retained state carries the epochs in force at its cut, so a read at any retained cut checks an expectation
//! against that cut's own epochs. The values, their check and what an entry advances are the persisted fold's
//! (`rtdb_value::epochs`); this module says which entries the writes of a batch and the purge of a family's erase are.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epochs_step;

use super::*;
use rtdb_typed::erase::binding;
use rtdb_value::{
    domain::{DomainBucket, DomainDecl},
    epochs::{Entry, EpochExpectation, EpochRefusal, ObservedEpochs, StructuralMask},
};

impl State {
    /// The epochs the judged batch advances over this state, from what it writes under its tables' declarations: the
    /// catalog and the whole of a table's domain when it defines or drops the table, erasure when it erases, writes
    /// retention hold storage, or deletes, erases or writes a non-live row of the unit binding or lineage attachment tables
    /// (creating a live binding or lineage attachment row advances no erasure epoch), and the domain of every row it
    /// puts, deletes or erases. Refuses the table whose definition declares a domain in another shape than the database
    /// holds it, or one domain more than it admits.
    pub(super) fn structural_change(&self, writes: &[Write], erases: bool) -> Result<StructuralMask, TableName> {
        let mut judged = JudgedEpochs { state: self, mask: StructuralMask::default(), declared: BTreeMap::new() };
        if erases { judged.mask.record(Entry::Closes, false, None); }
        for write in writes { judged.take(write)?; }
        Ok(judged.mask)
    }

    /// The epochs that this member's resolution of a family erase of `units` advances: erasure, and the domain of each row
    /// with a version that `owner` wrote under one of them. `closed` are the units whose erases it has resolved already.
    /// A row that an ancestor wrote is masked by the ancestor's erase, as in the persisted fold, and no domain of a
    /// descendant tells of it.
    pub(super) fn purge_change(&self, owner: [u8; 16], units: &BTreeSet<KeyId>, closed: &BTreeSet<KeyId>) -> StructuralMask {
        let mut mask = StructuralMask::default();
        mask.record(Entry::Closes, false, None);
        let ends = |event: &Event| !event.excluded_from_purge(owner, units, closed);
        for (name, table) in self.tables.iter() {
            let carrying = table.unit_row_keys(units);
            for key in carrying.iter().filter(|key| table.rows.get(*key).is_some_and(|events| events.iter().any(ends))) {
                mask.record_row(Entry::Erases, gates_erasure(name), table.def.def.domain.as_ref(), key, |_| None);
            }
        }
        mask
    }
}

/// What the writes of one batch advance so far, and the domains of the tables that they defined.
struct JudgedEpochs<'a> {
    state: &'a State,
    mask: StructuralMask,
    declared: BTreeMap<&'a TableName, Option<&'a DomainDecl>>,
}

impl<'a> JudgedEpochs<'a> {
    /// The domain that `table` declares: the batch's own definition stands before the retained one.
    fn held(&self, table: &TableName) -> Option<&'a DomainDecl> {
        let state = self.state;
        self.declared.get(table).copied()
            .unwrap_or_else(|| state.tables.get(table).and_then(|table| table.def.def.domain.as_ref()))
    }

    fn take(&mut self, write: &'a Write) -> Result<(), TableName> {
        match write {
            Write::Define { def, .. } => self.define(def)?,
            Write::Drop(table) => self.mask.record(Entry::Defines, false, self.held(table)),
            Write::Put { table, row } => self.put(table, row),
            Write::Delete { table, key, .. } => self.remove(Entry::Row, table, key),
            Write::Erase { table, key, .. } => self.remove(Entry::Erases, table, key),
            // A table of series declares no domain (`TableDef::validate`), and expired events that fold into a kept total
            // had each ended with its own time.
            Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) =>
                self.mask.record(Entry::Keeps, false, None),
        }
        Ok(())
    }

    fn define(&mut self, def: &'a rtdb_typed::model::TableDef) -> Result<(), TableName> {
        if let Some(domain) = &def.domain {
            self.state.epochs.admit_domain(self.declared.values().filter_map(|domain| *domain), domain).map_err(|_| def.table.clone())?;
        }
        self.mask.record(Entry::Defines, false, def.domain.as_ref());
        self.declared.insert(&def.table, def.domain.as_ref());
        Ok(())
    }

    fn put(&mut self, table: &TableName, row: &Row) {
        let live = binding::is_system_table(table).then(|| binding::is_live_system_row(table, row));
        let gates = memory_step::epoch_gates_erasure(table.is_retention_hold(), live);
        let shows = memory_step::epoch_arrival(row.expires, row.valid.from);
        self.mask.record_row(Entry::Row, gates, self.held(table), &row.key(), |column| {
            epochs_step::shown_value(row.partition_value(column), shows).and_then(|value| DomainBucket::of_partition(column, value))
        });
    }

    /// Records that `entry` ends the row at `key`. It leaves no image, so it moves no bucket but that of the key.
    fn remove(&mut self, entry: Entry, table: &TableName, key: &[u8]) {
        self.mask.record_row(entry, gates_erasure(table), self.held(table), key, |_| None);
    }
}

/// Whether the rows of `table` decide what an erase reaches.
fn gates_erasure(table: &TableName) -> bool {
    memory_step::epoch_gates_erasure(table.is_retention_hold(), epochs_step::removed_row(binding::is_system_table(table)))
}

impl MemoryDatabase {
    /// The structural epochs in force at the head.
    #[cfg(test)]
    pub(super) fn structural_epochs(&self) -> &rtdb_value::epochs::StructuralEpochs { &self.state.epochs }

    /// Checks `expected` against the epochs in force at the retained cut `version`, or at the head when `None`
    /// ([`rtdb_value::epochs::StructuralEpochs::check`]). A cut this database does not retain is refused as a read at it is. On a fork child
    /// an expectation of erasure is refused Unsupported and a hit observes no erasure epoch, because an ancestor's erase
    /// masks the child without a commit of its own.
    pub fn check_structural_epochs(&self, version: Option<Version>, expected: &EpochExpectation) -> Result<ObservedEpochs, EpochRefusal> {
        self.require_ordinary_history().map_err(EpochRefusal::Refused)?;
        let state = self.retained(epochs_step::checked_version(version.map(|version| version.0), self.head)).map_err(EpochRefusal::Refused)?;
        let independent = self.erasures.lock().expect("memory erase ledger").independent(DatabaseId(self.id));
        state.epochs.check(expected, independent)
    }
}
