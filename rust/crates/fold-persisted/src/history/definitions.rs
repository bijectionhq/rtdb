//! The table definitions a database has folded: each table's history of them, and the basis of the newest change.

use std::sync::Arc;

use rtdb_typed::fence::FenceNamespace;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Cut as Basis};

use rtdb_value::coord::TimedCut as Cut;

use crate::meta::{BranchTable, Carried, CountRange, Defined, GroupedCount, IndexDefinition, Map};

#[derive(Clone, Debug, Default)]
pub(crate) struct Definitions {
    pub(crate) tables: Map<TableRef, Arc<Vec<Defined>>>,
    /// Set by a definition or a restore; a fork child starts without one.
    pub(crate) changed: Option<Basis>,
}

impl Definitions {
    pub fn changed_catalog(&self) -> Option<Basis> { self.changed }

    pub fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable> {
        self.tables.get(table)?.iter().rev().find(|defined| defined.basis <= basis).map(|defined| &defined.definition)
    }

    pub(super) fn tenancy_namespace(&self, table: &TableRef, basis: Basis) -> Option<FenceNamespace> {
        self.tables.get(table)?.iter().rev().find(|defined| defined.basis <= basis)?.tenancy_namespace
    }

    /// The definition of `table` current at system time `time`: the newest set by a transaction at or before it.
    /// An as-of read resolves its tables' definitions here at its cut's system time.
    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        self.tables.get(table)?.iter().rev().find(|defined| defined.set_by(time)).map(|defined| &defined.definition)
    }

    /// The tables live at system time `time`, with their definitions then.
    pub fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.tables.keys().filter_map(move |table| {
            let definition = self.definition_at(table, time)?;
            (!definition.dropped).then_some((table, definition))
        })
    }

    /// The basis since which `index` has been declared unchanged on `table`, as of `at`.
    pub fn index_version(&self, table: &TableRef, index: &IndexDefinition, at: Basis) -> Option<Basis> {
        let mut since = None;
        for (offset, defined) in self.tables.get(table)?.iter().enumerate().rev().skip_while(|(_, defined)| defined.basis > at) {
            if defined.definition.dropped || defined.definition.indexes.get(&index.name) != Some(index) { break; }
            since = Some(match offset {
                0 => defined.carried.index_since.get(&index.name).copied().unwrap_or(defined.basis),
                _ => defined.basis,
            });
        }
        since
    }

    /// The basis of the newest definition of `table`, if any.
    pub fn defined_at(&self, table: &TableRef) -> Option<Basis> {
        self.tables.get(table)?.last().map(|defined| defined.basis)
    }

    pub fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.tables.keys().filter_map(move |table| {
            let definition = self.definition(table, basis)?;
            (!definition.dropped).then_some((table, definition))
        })
    }

    pub fn count_constraints(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &str, &CountRange)> {
        self.tables(basis).flat_map(|(table, definition)| {
            definition.constraints.iter().map(move |(name, range)| (table, name.as_str(), range))
        })
    }

    pub fn grouped_constraints(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &str, &GroupedCount)> {
        self.tables(basis).flat_map(|(table, definition)| {
            definition.grouped_constraints.iter().map(move |(name, rule)| (table, name.as_str(), rule))
        })
    }

    /// Retained definitions also carry visibility rules for historical reads.
    pub fn has_visibility_history(&self) -> bool {
        self.tables.values().any(|history| history.iter().any(|defined| defined.definition.visibility.is_some()))
    }

    /// Appends `definition` to `table`'s history at `head`, first evicting what no read at or after `floor` resolves
    /// to once the history holds `limit`.
    pub(crate) fn define(&mut self, table: TableRef, definition: BranchTable, head: Cut, floor: Timestamp, limit: usize) -> Result<()> {
        self.define_qualified(table, definition, head, floor, limit, None)
    }

    pub(super) fn define_qualified(
        &mut self, table: TableRef, definition: BranchTable, head: Cut, floor: Timestamp, limit: usize,
        namespace: Option<FenceNamespace>,
    ) -> Result<()> {
        let history = Arc::make_mut(self.tables.entry(table.clone()).or_default());
        if definition.dropped && namespace.is_some() {
            return Err(super::snapshots::invalid("A dropped definition cannot declare sliced placement"));
        }
        if !definition.dropped && history.last().is_some_and(|prior| !prior.definition.dropped && prior.tenancy_namespace != namespace) {
            return Err(super::snapshots::invalid("A live definition must retain its placement qualifier"));
        }
        if history.len() >= limit {
            evict_superseded(history, floor);
        }
        if history.len() >= limit {
            return Err(Anomaly::from_code(crate::errors::DEFINITION_HISTORY_FULL,
                "Every definition the table's history holds can still be read at or after its history floor")
                .with_context("table", table.to_string().into()));
        }
        history.push(Defined {
            basis: head.basis, system_time: Some(head.system_time), definition, tenancy_namespace: namespace, carried: Carried::default(),
        });
        self.changed = Some(head.basis);
        Ok(())
    }
}

/// Evicts the oldest definitions of `history` that no read at or after `floor` resolves to: those whose successor was
/// set strictly before it. The definition in force at the first retained version of a tie stays.
fn evict_superseded(history: &mut Vec<Defined>, floor: Timestamp) {
    let evicted = history.windows(2).take_while(|pair| Defined::superseded_by(&pair[1], floor)).count();
    if evicted == 0 { return; }
    for offset in 0..evicted {
        let (older, newer) = history.split_at_mut(offset + 1);
        older[offset].carry_into(&mut newer[0]);
    }
    history.drain(..evicted);
}
