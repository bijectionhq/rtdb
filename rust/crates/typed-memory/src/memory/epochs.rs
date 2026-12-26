//! The structural epochs of the embedded engine (spec/writer.allium `StructuralEpochs`).
//!
//! Each retained state carries the epochs in force at its cut, so a read at any retained cut checks an expectation
//! against that cut's own epochs. The values, their check and what an entry advances are the persisted fold's
//! (`rtdb_value::epochs`); this module says which entries the writes of a batch and the purge of a family's erase are.

use super::*;
use rtdb_typed::erase::binding;
use rtdb_value::{
    domain::{DomainBucket, DomainDecl},
    epochs::{Entry, EpochExpectation, EpochRefusal, ObservedEpochs, StructuralEpochs, StructuralMask},
};

impl State {
    /// The epochs the judged batch advances over this state, from what it writes under its tables' declarations: the
    /// catalog and the whole of a table's domain when it defines or drops the table, erasure when it erases, writes
    /// legal hold storage, or deletes, erases or writes a non-live row of the unit binding or lineage attachment tables
    /// (creating a live binding or lineage attachment row advances no erasure epoch), and the domain of every row it
    /// puts, deletes or erases. Refuses the table whose definition declares a domain in another shape than the database
    /// holds it, or one domain more than it admits.
    pub(super) fn structural_change(&self, writes: &[Write], erases: bool) -> Result<StructuralMask, TableName> {
        let mut mask = StructuralMask::default();
        if erases { mask.record(Entry::Closes, false, None); }
        let mut declared = BTreeMap::<&TableName, Option<&DomainDecl>>::new();
        for write in writes {
            let held = |table: &TableName| declared.get(table).copied()
                .unwrap_or_else(|| self.tables.get(table).and_then(|table| table.def.def.domain.as_ref()));
            match write {
                Write::Define { def, .. } => {
                    if let Some(domain) = &def.domain
                        && self.epochs.admit_domain(declared.values().filter_map(|domain| *domain), domain).is_err()
                    {
                        return Err(def.table.clone());
                    }
                    mask.record(Entry::Defines, false, def.domain.as_ref());
                    declared.insert(&def.table, def.domain.as_ref());
                }
                Write::Drop(table) => mask.record(Entry::Defines, false, held(table)),
                Write::Put { table, row } => {
                    let live = binding::is_system_table(table).then(|| binding::is_live_system_row(table, row));
                    let gates = memory_step::epoch_gates_erasure(table.is_legal_hold(), live);
                    let shows = memory_step::epoch_arrival(row.expires, row.valid.from);
                    mask.record_row(Entry::Row, gates, held(table), &row.key(), |column| row.partition_value(column)
                        .filter(|_| shows).and_then(|value| DomainBucket::of_partition(column, value)));
                }
                Write::Delete { table, key, .. } => mask.record_row(Entry::Row, gates_erasure(table), held(table), key, |_| None),
                Write::Erase { table, key, .. } => mask.record_row(Entry::Erases, gates_erasure(table), held(table), key, |_| None),
                // A table of series declares no domain (`TableDef::validate`), and expired events that fold into a kept total
                // had each ended with its own time.
                Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) =>
                    mask.record(Entry::Keeps, false, None),
            }
        }
        Ok(mask)
    }

    /// The epochs that this member's resolution of a family erase of `units` advances: erasure, and the domain of each row
    /// with a version that `owner` wrote under one of them. `closed` are the units whose erases it has resolved already.
    /// A row that an ancestor wrote is masked by the ancestor's erase, as in the persisted fold, and no domain of a
    /// descendant tells of it.
    pub(super) fn purge_change(&self, owner: [u8; 16], units: &BTreeSet<UnitDigest>, closed: &BTreeSet<UnitDigest>) -> StructuralMask {
        let mut mask = StructuralMask::default();
        mask.record(Entry::Closes, false, None);
        let ends = |event: &Event| event.owner == owner && event.erased(units) && !event.erased(closed);
        for (name, table) in self.tables.iter() {
            let carrying: BTreeSet<_> = units.iter().flat_map(|unit| {
                table.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))
                    .filter_map(|key| rtdb_typed::seek::unit_row(key))
            }).collect();
            for key in carrying.iter().filter(|key| table.rows.get(*key).is_some_and(|events| events.iter().any(ends))) {
                mask.record_row(Entry::Erases, gates_erasure(name), table.def.def.domain.as_ref(), key, |_| None);
            }
        }
        mask
    }
}

/// Whether the rows of `table` decide what an erase reaches.
fn gates_erasure(table: &TableName) -> bool {
    memory_step::epoch_gates_erasure(table.is_legal_hold(), binding::is_system_table(table).then_some(false))
}

impl MemoryDatabase {
    /// The structural epochs in force at the head.
    pub fn structural_epochs(&self) -> &StructuralEpochs { &self.state.epochs }

    /// Checks `expected` against the epochs in force at the retained cut `version`, or at the head when `None`
    /// ([`StructuralEpochs::check`]). A cut this database does not retain is refused as a read at it is. On a fork child
    /// an expectation of erasure is refused Unsupported and a hit observes no erasure epoch, because an ancestor's erase
    /// masks the child without a commit of its own.
    pub fn check_structural_epochs(&self, version: Option<Version>, expected: &EpochExpectation) -> Result<ObservedEpochs, EpochRefusal> {
        let state = self.retained(version.map_or(self.head, |version| version.0)).map_err(EpochRefusal::Refused)?;
        let independent = self.erasures.lock().expect("memory erase ledger").independent(DatabaseId(self.id));
        state.epochs.check(expected, independent)
    }
}
