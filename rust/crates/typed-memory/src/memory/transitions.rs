//! The retained entry that feeds the typed change stream also determines
//! which addresses a projection must reread. Never infer absence from a gap.
use super::*;

impl MemoryDatabase {
    pub(crate) fn transition_ancestry(&self, position: u64) -> Option<[u8; 32]> {
        Some(self.history.get(&position)?.state.ancestry.0)
    }

    pub(crate) fn transition_closures(&self) -> BTreeSet<[u8; 32]> {
        self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id))
            .into_iter().map(|unit| unit.0).collect()
    }

    /// None means that a full comparison is necessary. A nonempty list
    /// is only a candidate set. Values always come from admitted reads.
    pub(crate) fn changed_addresses(
        &self, table: &TableName, place: &[u8], position: u64,
    ) -> Option<BTreeSet<Vec<u8>>> {
        let entry = self.history.get(&position)?;
        let prior = self.history.get(&position.checked_sub(1)?)?;
        let current = entry.state.tables.get(table)?;
        let previous = prior.state.tables.get(table)?;
        if entry.state.incarnation != prior.state.incarnation
            || current.generation != previous.generation || current.def != previous.def
            || entry.erased.of(table).next().is_some()
            || entry.changes.get(table).is_some_and(|change| change.wholesale.is_some() || change.redacted.is_some()) {
            return None;
        }
        let mut ids = BTreeSet::new();
        if let Some(change) = entry.changes.get(table) {
            for (_, row) in &change.images {
                if row.place == place { ids.insert(row.id.clone()); }
            }
        }
        for item in entry.feed.iter().filter(|item| item.change.table == *table) {
            let change = &item.change;
            if matches!(change.action, ChangeAction::Schema | ChangeAction::ErasedAddress) { return None; }
            if change.place == place { ids.insert(change.id.clone()); }
            for row in &change.before {
                if row.place == place { ids.insert(row.id.clone()); }
            }
        }
        Some(ids)
    }
}
