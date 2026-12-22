//! The structural epochs of the embedded engine (spec/writer.allium `StructuralEpochs`).
//!
//! Each retained state carries the epochs in force at its cut, so a read at any retained cut checks an expectation
//! against that cut's own epochs. The values, their check and how a row write advances a domain are the persisted fold's
//! (`rtdb_value::epochs`); this module derives a batch's advance from the writes the judge prepared.

use super::*;
use rtdb_typed::erase::binding;
use rtdb_value::{
    domain::{DomainBucket, DomainDecl},
    epochs::{DomainAdvance, EpochExpectation, EpochRefusal, ObservedEpochs, StructuralEpochs, StructuralMask},
};

impl State {
    /// The epochs the judged batch advances over this state, from what it writes under its tables' declarations: the
    /// catalog and the whole of a table's domain when it defines or drops the table, erasure when it erases, writes
    /// legal hold storage, or deletes, erases or writes a non-live row of the unit binding or lineage attachment tables
    /// (creating a live binding or lineage attachment row advances no erasure epoch), and the domain of every row it
    /// puts, deletes or erases. Refuses the table whose definition declares a domain in another shape than the database
    /// holds it, or one domain more than it admits.
    pub(super) fn structural_change(&self, writes: &[Write], erases: bool) -> Result<StructuralMask, TableName> {
        let mut mask = if erases { StructuralMask::ERASURE_ONLY } else { StructuralMask::default() };
        let mut declared = BTreeMap::<&TableName, Option<&DomainDecl>>::new();
        for write in writes {
            let held = |table: &TableName| declared.get(table).copied()
                .unwrap_or_else(|| self.tables.get(table).and_then(|table| table.def.def.domain.as_ref()));
            match write {
                Write::Define { def, .. } => {
                    mask = mask.union(&StructuralMask::CATALOG_ONLY);
                    if let Some(domain) = &def.domain {
                        if self.epochs.admit_domain(declared.values().filter_map(|domain| *domain), domain).is_err() {
                            return Err(def.table.clone());
                        }
                        mask.add(&domain.name, DomainAdvance::all(domain.shape()));
                    }
                    declared.insert(&def.table, def.domain.as_ref());
                }
                Write::Drop(table) => {
                    mask = mask.union(&StructuralMask::CATALOG_ONLY);
                    if let Some(domain) = held(table) {
                        mask.add(&domain.name, DomainAdvance::all(domain.shape()));
                    }
                }
                Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } => {
                    let (table, key) = write.row_key().expect("a row write names its row");
                    let advances_erasure = table.is_legal_hold()
                        || (binding::is_system_table(table)
                            && !matches!(write, Write::Put { table, row } if binding::is_live_system_row(table, row)));
                    if advances_erasure {
                        mask = mask.union(&StructuralMask::ERASURE_ONLY);
                    }
                    let Some(domain) = held(table) else { continue };
                    mask.add(&domain.name, domain.row_advance(&key, |column| match write {
                        Write::Put { row, .. } => row.partition_value(column).and_then(|value| DomainBucket::of_partition(column, value)),
                        _ => None,
                    }));
                }
                Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) => {}
            }
        }
        Ok(mask)
    }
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
