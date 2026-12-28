//! The retained entry that feeds the typed change stream also determines
//! which addresses a projection must reread. Never infer absence from a gap.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transitions_step;

use super::*;
use transitions_step::Told;

impl MemoryDatabase {
    pub(crate) fn transition_ancestry(&self, position: u64) -> Option<[u8; 32]> {
        Some(self.history.get(&position)?.state.ancestry.0)
    }

    pub(crate) fn closure_revision(&self) -> [u8; 32] {
        self.erasures.lock().expect("memory erase ledger").closure_revision(DatabaseId(self.id))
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
        let prior = self.history.get(&transitions_step::prior(position)?)?;
        if !entry.lists_changes(prior, table)? { return None; }
        let mut ids = BTreeSet::new();
        entry.collect_images(table, place, &mut ids);
        entry.collect_edits(table, place, &mut ids)?;
        Some(ids)
    }
}

impl Entry {
    /// Whether this commit names each row of `table` that differs from `prior`. None where either of them has no such table.
    fn lists_changes(&self, prior: &Entry, table: &TableName) -> Option<bool> {
        let current = self.state.tables.get(table)?;
        let previous = prior.state.tables.get(table)?;
        let same_table = transitions_step::is_same_table(
            self.state.incarnation == prior.state.incarnation,
            current.generation == previous.generation, current.def == previous.def,
        );
        let change = self.changes.get(table);
        Some(same_table && transitions_step::names_each_row(
            self.erased.of(table).next().is_some(),
            change.is_some_and(|change| change.wholesale.is_some()),
            change.is_some_and(|change| change.redacted.is_some()),
        ))
    }

    fn collect_images(&self, table: &TableName, place: &[u8], ids: &mut BTreeSet<Vec<u8>>) {
        let Some(change) = self.changes.get(table) else { return };
        ids.extend(change.images.iter().filter(|(_, row)| row.key.prefix == place).map(|(_, row)| row.key.suffix.clone()));
    }

    /// Adds the rows of `place` that the feed names. None where an edit of the table does not name its rows.
    fn collect_edits(&self, table: &TableName, place: &[u8], ids: &mut BTreeSet<Vec<u8>>) -> Option<()> {
        for item in self.feed.iter().filter(|item| item.change.table == *table) {
            let change = &item.change;
            let schema = matches!(change.action, ChangeAction::Schema);
            match transitions_step::edit(schema, matches!(change.action, ChangeAction::ErasedAddress), change.place == place) {
                Told::Unlisted => return None,
                Told::Here => { ids.insert(change.id.clone()); }
                Told::Elsewhere => {}
            }
            ids.extend(change.before.iter().filter(|row| row.key.prefix == place).map(|row| row.key.suffix.clone()));
        }
        Some(())
    }
}
