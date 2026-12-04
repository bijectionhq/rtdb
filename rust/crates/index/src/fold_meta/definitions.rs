//! The table definitions a database has folded: each table's history of them, and the basis of the newest change.

use std::sync::Arc;

use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp, rtdb_v1::Basis};

use super::{BranchTable, Carried, Cut, Defined, Map};

#[derive(Clone, Debug, Default)]
pub(super) struct Definitions {
    pub(super) tables: Map<TableRef, Arc<Vec<Defined>>>,
    /// Set by a definition or a restore; a fork child starts without one.
    pub(super) changed: Option<Basis>,
}

impl Definitions {
    /// Appends `definition` to `table`'s history at `head`, first evicting what no read at or after `floor` resolves
    /// to once the history holds `limit`.
    pub(super) fn define(&mut self, table: TableRef, definition: BranchTable, head: Cut, floor: Timestamp, limit: usize) -> Result<()> {
        let history = Arc::make_mut(self.tables.entry(table.clone()).or_default());
        if history.len() >= limit {
            evict_superseded(history, floor);
        }
        if history.len() >= limit {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/definition-history-full",
                "Every definition the table's history holds can still be read at or after its history floor")
                .with_context("table", table.to_string().into()));
        }
        history.push(Defined { basis: head.basis, system_time: Some(head.system_time), definition, carried: Carried::default() });
        self.changed = Some(head.basis);
        Ok(())
    }
}

/// Evicts the oldest definitions of `history` that no read at or after `floor` resolves to: those whose successor was
/// set at or before it. The newest at or before the floor stays, as the one in force there.
fn evict_superseded(history: &mut Vec<Defined>, floor: Timestamp) {
    let evicted = history.windows(2).take_while(|pair| Defined::superseded_by(&pair[1], floor)).count();
    if evicted == 0 { return; }
    for offset in 0..evicted {
        let (older, newer) = history.split_at_mut(offset + 1);
        older[offset].carry_into(&mut newer[0]);
    }
    history.drain(..evicted);
}
