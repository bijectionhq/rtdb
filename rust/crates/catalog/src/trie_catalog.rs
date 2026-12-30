//! The live tries and cold archive of each table.

use std::{collections::{BTreeMap, btree_map::Entry}, sync::Arc};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_storage_encoding::id::TableRef;
use rtdb_value::error::{Anomaly, Result};

use crate::{CatalogTrie, manifest::{ColdManifest, ColdManifestSummary}, published_object::invalid, trie_catalog_step};

/// Result of atomically offloading historical hot runs from [`TrieCatalog`] into a [`ColdManifest`].
#[derive(Clone, Debug)]
pub struct ColdOffloadOutcome {
    pub catalog: TrieCatalog,
    pub manifest: ColdManifest,
    pub summary: ColdManifestSummary,
}

#[derive(Clone, Debug, Default)]
struct TableTries {
    /// Indexed by level, recency, partition, through version and ordinal, independent of naming epoch.
    tries: BTreeMap<TrieKey, CatalogTrie>,
    /// Whether `tries` are the table's live files. An entry made for a cold archive alone lists none of them.
    listed: bool,
    capped: usize,
    /// Compact cold-manifest archive root for historical runs offloaded out of `tries`.
    cold: crate::manifest::ColdArchiveRoot,
}

#[derive(Clone, Debug, Default)]
pub struct TrieCatalog {
    tables: imbl::OrdMap<TableRef, Arc<TableTries>>,
}

/// The files of one view read under a fork's cap, per table: while a view holds any, an access path that answers from
/// a file's metadata or a derived index, rather than resolving its events, stands aside for the scans that read it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestoringIndexes(BTreeMap<TableRef, usize>);

impl RestoringIndexes {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    /// The capped files left across every table.
    pub fn remaining(&self) -> usize { self.0.values().sum() }
    /// The capped files left in `table`.
    pub fn table(&self, table: &TableRef) -> usize { self.0.get(table).copied().unwrap_or(0) }
    /// Each table with capped files left, and how many.
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, usize)> { self.0.iter().map(|(table, capped)| (table, *capped)) }
}

impl TrieCatalog {
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    /// Whether this view lists the live files of `table`. Its cold archive alone does not: a read that took the entry for the
    /// whole listing would leave the files out.
    pub fn holds(&self, table: &TableRef) -> bool { self.tables.get(table).is_some_and(|state| state.listed) }

    /// Whether any file in this view is read under a fork's cap.
    #[cfg(test)]
    pub fn fork_capped(&self) -> bool { self.tables.values().any(|tries| tries.capped > 0) }

    /// The files in this view read under a fork's cap, per table.
    #[cfg(any(test, feature = "test-support"))]
    pub fn restoring_indexes(&self) -> RestoringIndexes {
        RestoringIndexes(self.tables.iter().filter(|(_, tries)| tries.capped > 0).map(|(table, tries)| (table.clone(), tries.capped)).collect())
    }

    /// The view with the table's entry replaced by the live files selected by the bounded catalog.
    /// Preserves any existing cold archive root for `table`.
    /// Refuses two files at the same trie position.
    pub fn with_live_tries(&self, table: TableRef, tries: impl IntoIterator<Item = CatalogTrie>) -> Result<Self> {
        let existing_cold = self.tables.get(&table).map(|existing| existing.cold.clone()).unwrap_or_default();
        let mut state = TableTries { cold: existing_cold, listed: true, ..TableTries::default() };
        for trie in tries {
            let position = trie.key.position();
            match state.tries.entry(position) {
                Entry::Vacant(slot) => {
                    state.capped = trie_catalog_step::capped_increment(state.capped, trie.fork_cap.is_some());
                    slot.insert(trie);
                }
                Entry::Occupied(_) => return Err(invalid(format!("Two live files share the trie position of {}", trie.key))),
            }
        }
        let mut next = self.clone();
        next.tables.insert(table, Arc::new(state));
        Ok(next)
    }

    /// Returns the compact cold archive root of `table`, if it has any cold manifests.
    pub fn cold_archive(&self, table: &TableRef) -> Option<&crate::manifest::ColdArchiveRoot> {
        self.tables.get(table).map(|state| &state.cold).filter(|cold| !cold.is_empty())
    }

    /// Iterates every table that holds at least one cold manifest summary.
    pub fn cold_archives(&self) -> impl Iterator<Item = (&TableRef, &crate::manifest::ColdArchiveRoot)> {
        self.tables.iter().filter_map(|(table, state)| (!state.cold.is_empty()).then_some((table, &state.cold)))
    }

    /// Replaces `table`'s [`crate::ColdArchiveRoot`] while keeping its hot tries intact.
    pub fn with_cold_archive(
        &self,
        table: TableRef,
        cold: crate::manifest::ColdArchiveRoot,
    ) -> Result<Self> {
        cold.validate()?;
        let mut next = self.clone();
        let mut state = next.tables.get(&table).map(|existing| (**existing).clone()).unwrap_or_default();
        state.cold = cold;
        if trie_catalog_step::table_entry_empty(state.tries.is_empty(), state.cold.is_empty()) {
            next.tables.remove(&table);
        } else {
            next.tables.insert(table, Arc::new(state));
        }
        Ok(next)
    }

    /// Synchronizes cold archive roots across all tables from `archives`, preserving hot tries.
    pub fn with_cold_archives(
        &self,
        archives: &BTreeMap<TableRef, crate::manifest::ColdArchiveRoot>,
    ) -> Result<Self> {
        for cold in archives.values() {
            cold.validate()?;
        }
        let mut next = self.clone();
        next.clear_absent_cold_archives(archives);
        next.upsert_cold_archives(archives);
        Ok(next)
    }

    fn clear_absent_cold_archives(
        &mut self,
        archives: &BTreeMap<TableRef, crate::manifest::ColdArchiveRoot>,
    ) {
        let existing_tables: Vec<TableRef> = self.tables.keys().cloned().collect();
        for table in existing_tables {
            if !archives.contains_key(&table) {
                self.clear_table_cold_archive(&table);
            }
        }
    }

    fn clear_table_cold_archive(&mut self, table: &TableRef) {
        let Some(held) = self.tables.get(table).filter(|state| !state.cold.is_empty()) else { return; };
        let mut state = (**held).clone();
        state.cold = crate::manifest::ColdArchiveRoot::default();
        if trie_catalog_step::table_entry_empty(state.tries.is_empty(), true) {
            self.tables.remove(table);
        } else {
            self.tables.insert(table.clone(), Arc::new(state));
        }
    }

    fn upsert_cold_archives(
        &mut self,
        archives: &BTreeMap<TableRef, crate::manifest::ColdArchiveRoot>,
    ) {
        for (table, cold) in archives {
            if cold.is_empty() || self.tables.get(table).is_some_and(|state| state.cold == *cold) {
                continue;
            }
            let mut state = self.tables.get(table).map(|existing| (**existing).clone()).unwrap_or_default();
            state.cold = cold.clone();
            self.tables.insert(table.clone(), Arc::new(state));
        }
    }

    /// Atomically offloads aged historical (`r<date>`, level > 0) runs out of `table`'s hot `CatalogTrie`
    /// into an immutable [`crate::ColdManifest`] and records its summary in `ColdArchiveRoot`.
    pub fn offload_to_cold_manifest(
        &self,
        table: &TableRef,
        runs: Vec<crate::manifest::ColdRunEntry>,
        manifest_key: ObjectKey,
    ) -> Result<ColdOffloadOutcome> {
        let manifest = crate::manifest::ColdManifest::new(runs)?;
        let Some(existing) = self.tables.get(table) else {
            return Err(Anomaly::from_code(
                crate::errors::COLD_MANIFEST,
                format!("Cannot offload cold runs for table {table}: table has no hot tries"),
            ));
        };
        let mut state = (**existing).clone();
        for entry in &manifest.entries {
            remove_offloaded_hot_trie(table, entry, &mut state)?;
        }
        let summary = manifest.summary(manifest_key)?;
        state.cold.push_summary(summary.clone())?;
        let mut next = self.clone();
        next.tables.insert(table.clone(), Arc::new(state));
        Ok(ColdOffloadOutcome {
            catalog: next,
            manifest,
            summary,
        })
    }

    /// Atomically replaces one [`crate::ColdManifestSummary`] in `table`'s [`crate::ColdArchiveRoot`] by its successor's.
    pub fn replace_cold_manifest(
        &self,
        table: &TableRef,
        old_manifest_key: &ObjectKey,
        new_summary: crate::manifest::ColdManifestSummary,
    ) -> Result<Self> {
        let Some(existing) = self.tables.get(table) else {
            return Err(Anomaly::from_code(
                crate::errors::COLD_MANIFEST,
                format!("Table {table} has no cold archive to replace manifest {old_manifest_key}"),
            ));
        };
        let mut state = (**existing).clone();
        state.cold.replace_summary(old_manifest_key, new_summary)?;
        let mut next = self.clone();
        next.tables.insert(table.clone(), Arc::new(state));
        Ok(next)
    }

    /// The view of only the tables the predicate admits.
    pub fn retaining(&self, keep: impl Fn(&TableRef) -> bool) -> Self {
        let tables = self.tables.iter().filter(|(table, _)| keep(table)).map(|(table, tries)| (table.clone(), Arc::clone(tries))).collect();
        Self { tables }
    }

    pub fn iter_tries(&self, table: &TableRef) -> impl Iterator<Item = &CatalogTrie> {
        self.tables.get(table).into_iter().flat_map(|table| table.tries.values())
    }

    pub fn current_tries(&self, table: &TableRef) -> Vec<&CatalogTrie> {
        let mut tries: Vec<_> = self.iter_tries(table).collect();
        tries.sort_by(|left, right| left.key.scan_precedence().cmp(&right.key.scan_precedence()));
        tries
    }

    pub fn trie(&self, table: &TableRef, key: &TrieKey) -> Option<&CatalogTrie> {
        self.tables.get(table)?.tries.get(&key.position()).filter(|trie| &trie.key == key)
    }

    pub fn has_current_tries(&self, table: &TableRef) -> bool {
        self.tables.get(table).is_some_and(|table| !table.tries.is_empty())
    }
}

fn remove_offloaded_hot_trie(
    table: &TableRef,
    entry: &crate::manifest::ColdRunEntry,
    state: &mut TableTries,
) -> Result<()> {
    if !trie_catalog_step::offload_key_eligible(entry.trie_key.level(), entry.trie_key.recency().is_some()) {
        return Err(Anomaly::from_code(
            crate::errors::COLD_MANIFEST,
            format!("Only aged historical r<date> runs may offload to cold manifests: {}", entry.trie_key),
        ));
    }
    let position = entry.trie_key.position();
    let Some(removed) = state.tries.remove(&position) else {
        return Err(Anomaly::from_code(
            crate::errors::COLD_MANIFEST,
            format!("Hot trie {} is not live in table {table}", entry.trie_key),
        ));
    };
    if removed.key != entry.trie_key {
        return Err(Anomaly::from_code(
            crate::errors::COLD_MANIFEST,
            format!("Hot trie epoch mismatch for {}: expected {}, found {}", table, entry.trie_key, removed.key),
        ));
    }
    state.capped = trie_catalog_step::capped_decrement(state.capped, removed.fork_cap.is_some());
    Ok(())
}
