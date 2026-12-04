use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::{log::proto::{RetiredSearchRun, RetiredTermDirectory, SearchRun, SearchRunChange, TermDirectoryRoot}, term_directory};
use rtdb_types::object_keys::ArtefactId;
use rtdb_types::{ReplicaPosition, Timestamp};
#[cfg(test)]
use rtdb_types::{Anomaly, Result};

#[derive(Clone, Debug, Default)]
pub(crate) struct SearchManifest {
    active: BTreeMap<[u8; 32], SearchRun>,
    retired: BTreeMap<[u8; 32], RetiredSearchRun>,
    term_directories: BTreeMap<(ArtefactId, i64), TermDirectoryRoot>,
    /// Replaced term directories with pages, each with the system time it was replaced at, until the collector
    /// releases their pages on the garbage window.
    retired_term_directories: Vec<RetiredTermDirectory>,
}

impl SearchManifest {
    #[cfg(test)]
    pub fn load(active: &[SearchRun], retired: &[RetiredSearchRun]) -> Result<Self> {
        let mut manifest = Self::default();
        for run in active {
            if !manifest.publish(SearchRunChange { run: Some(run.clone()), ..Default::default() }, Timestamp(0)) {
                return Err(invalid("Checkpoint contains overlapping search extents"));
            }
        }
        for retired in retired {
            let run = retired.run.as_ref().ok_or_else(|| invalid("Retired search object has no receipt"))?;
            run.validate()?;
            if retired.superseded_at.is_none() {
                return Err(invalid("Retired search object has no recorded supersession time"));
            }
            match retired.settled_at_replica_msg_id {
                Some(position) if position >= 0 && retired.abandoned() && retired.released() => (),
                None if !retired.released() => (),
                _ => return Err(invalid("Released search abandonment requires its settlement position")),
            }
            let id = run.identity()?;
            if manifest.active.contains_key(&id) || manifest.retired.insert(id, retired.clone()).is_some() {
                return Err(invalid("Checkpoint repeats a retired search object"));
            }
        }
        Ok(manifest)
    }

    pub fn active(&self) -> impl Iterator<Item = &SearchRun> { self.active.values() }

    pub fn active_run(&self, digest: &[u8; 32]) -> Option<&SearchRun> { self.active.get(digest) }

    pub fn retired(&self) -> impl Iterator<Item = &RetiredSearchRun> { self.retired.values() }

    pub fn settled_at(&self, id: &[u8; 32]) -> Option<i64> {
        let retired = self.retired.get(id).filter(|retired| retired.abandoned() && retired.released())?;
        retired.settled_at_replica_msg_id
    }

    pub fn term_directory(&self, id: &ArtefactId, version: i64) -> Option<&TermDirectoryRoot> {
        self.term_directories.get(&(id.clone(), version))
    }

    pub fn term_directories(&self) -> impl Iterator<Item = &TermDirectoryRoot> { self.term_directories.values() }

    pub fn retired_term_directories(&self) -> impl Iterator<Item = &RetiredTermDirectory> { self.retired_term_directories.iter() }

    #[cfg(test)]
    /// A recorded root that no longer matches its generation is retired at `loaded_at`, so the collector still
    /// releases its pages; the next table block records that time.
    pub fn load_term_directories(&mut self, roots: &[TermDirectoryRoot], retired: &[RetiredTermDirectory], loaded_at: Timestamp) -> Result<()> {
        if retired.iter().any(|root| root.superseded_at.is_none()) {
            return Err(invalid("Retired term directory has no recorded supersession time"));
        }
        self.retired_term_directories = retired.iter()
            .filter(|retired| retired.root.as_ref().is_some_and(|root| root.page_root().is_ok_and(|pages| pages.is_some())))
            .cloned().collect();
        let mut seen = BTreeSet::new();
        for root in roots {
            let key = (root.artefact_id(), root.definition_version());
            if !seen.insert(key.clone()) {
                if let Some(first) = self.term_directories.remove(&key) { self.retire_term_directory(first, loaded_at); }
                self.retire_term_directory(root.clone(), loaded_at);
            } else if root.page_root().is_ok() && self.generation(&key).count() as i64 == root.runs() {
                self.term_directories.insert(key, root.clone());
            } else {
                self.retire_term_directory(root.clone(), loaded_at);
            }
        }
        Ok(())
    }

    /// Records a replaced root whose pages the collector must release; a root without pages needs no record.
    fn retire_term_directory(&mut self, root: TermDirectoryRoot, as_of: Timestamp) {
        if !root.page_root().is_ok_and(|pages| pages.is_some())
            || self.term_directories.values().any(|active| active.root == root.root)
            || self.retired_term_directories.iter().any(|retired| retired.root.as_ref() == Some(&root)) {
            return;
        }
        self.retired_term_directories.push(RetiredTermDirectory { root: Some(root), superseded_at: Some(as_of.0) });
    }

    /// Forgets a retired directory once the collector has released its pages.
    pub fn forget_term_directory(&mut self, released: &RetiredTermDirectory) {
        self.retired_term_directories.retain(|retired| retired.root != released.root);
    }

    fn generation<'a>(&'a self, key: &'a (ArtefactId, i64)) -> impl Iterator<Item = [u8; 32]> + 'a {
        self.active().filter(move |run| run.names(&key.0) && run.definition_version() == key.1)
            .filter_map(|run| run.identity().ok())
    }

    fn accepts_term_directory(&self, change: &SearchRunChange, run: &SearchRun, key: &(ArtefactId, i64), already_active: bool) -> bool {
        let Some(root) = &change.term_directory else { return change.replaces_directory.is_none(); };
        if change.retire_only() || change.abandon() || !term_directory::valid_change(run, root, change.replaces_directory.as_deref()) {
            return false;
        }
        let current = self.term_directories.get(key);
        if already_active && current == Some(root) { return true; }
        if already_active && !change.replaces.is_empty() { return false; }
        let count = self.generation(key).count() as i64 + (!already_active) as i64 - change.replaces.len() as i64;
        root.runs() == count && change.replaces_directory() == term_directory::publication_basis(current, self.generation(key)).as_slice()
    }

    pub fn forget(&mut self, run: &SearchRun, prune_settled_at: Option<i64>, position: Option<ReplicaPosition>) {
        let Ok(id) = run.identity() else { return; };
        let Some(retired) = self.retired.get_mut(&id).filter(|retired| retired.run.as_ref() == Some(run)) else { return; };
        if let Some(expected) = prune_settled_at {
            if retired.abandoned() && retired.released() && retired.settled_at_replica_msg_id == Some(expected) {
                self.retired.remove(&id);
            }
        } else if retired.abandoned() {
            if !retired.released() && let Some(position) = position.filter(|position| position.0 >= 0) {
                retired.released = Some(true);
                retired.settled_at_replica_msg_id = Some(position.0);
            }
        } else {
            self.retired.remove(&id);
        }
    }

    /// A retired table's active runs serve no later reader; collection releases them as it does superseded ones.
    pub fn retire_all(&mut self, as_of: Timestamp) {
        for (id, run) in std::mem::take(&mut self.active) {
            self.retired.insert(id, RetiredSearchRun { run: Some(run), superseded_at: Some(as_of.0), ..Default::default() });
        }
    }

    /// Installs a run a live published trie's descriptor holds as active.
    /// The bounded catalog decides which runs are live, so no replacement or extent check applies, and two runs over one
    /// trie, told apart by their digests, are both active.
    pub fn install_published(&mut self, run: SearchRun) {
        let Ok(id) = run.identity() else { return; };
        self.active.insert(id, run);
    }

    /// Installs, per generation, the published term directory that covers the generation's active runs, and retires the rest.
    /// Each run's file carries the directory as of its own publication, so which one is current is known only once every
    /// published run is installed, whatever order the files arrive in.
    /// Where none covers the active runs, the generation is still building and the last one given stands.
    pub fn install_published_directories(&mut self, roots: Vec<TermDirectoryRoot>, as_of: Timestamp) {
        let mut generations: BTreeMap<(ArtefactId, i64), Vec<TermDirectoryRoot>> = BTreeMap::new();
        for root in roots {
            generations.entry((root.artefact_id(), root.definition_version())).or_default().push(root);
        }
        for (key, mut candidates) in generations {
            let chosen = candidates.iter().rposition(|root| root.covers(self.generation(&key))).unwrap_or(candidates.len() - 1);
            let root = candidates.swap_remove(chosen);
            if let Some(replaced) = self.term_directories.insert(key, root.clone()).filter(|replaced| *replaced != root) {
                self.retire_term_directory(replaced, as_of);
            }
            for other in candidates { self.retire_term_directory(other, as_of); }
        }
    }

    pub fn apply_uploaded(&mut self, change: SearchRunChange, as_of: Timestamp) {
        let uploaded = if change.retire_only() { None } else { change.run.clone() };
        if self.publish(change, as_of) { return; }
        if let Some(run) = uploaded && run.validate().is_ok()
            && let Ok(id) = run.identity() && !self.active.contains_key(&id) {
            self.retired.entry(id).or_insert(RetiredSearchRun { run: Some(run), superseded_at: Some(as_of.0), ..Default::default() });
        }
    }

    pub fn publish(&mut self, change: SearchRunChange, as_of: Timestamp) -> bool {
        if change.prune_settled_at.is_some() { return false; }
        let Some(run) = change.run.as_ref() else { return false; };
        if run.validate().is_err() { return false; }
        let Ok(id) = run.identity() else { return false; };
        let generation = (run.artefact_id(), run.definition_version());
        let already_active = self.active.get(&id) == Some(run);
        if !self.accepts_term_directory(&change, run, &generation, already_active) { return false; }
        let before: BTreeSet<_> = self.generation(&generation).collect();
        let root = change.term_directory.clone();
        let published = self.publish_receipt(change, as_of);
        if !published { return false; }
        let after: BTreeSet<_> = self.generation(&generation).collect();
        let replaced = if before != after {
            match &root {
                Some(root) if after.contains(&id) => self.term_directories.insert(generation, root.clone()),
                _ => self.term_directories.remove(&generation),
            }
        } else if already_active && let Some(root) = &root {
            self.term_directories.insert(generation, root.clone())
        } else {
            None
        };
        if let Some(replaced) = replaced.filter(|replaced| Some(replaced) != root.as_ref()) {
            self.retire_term_directory(replaced, as_of);
        }
        true
    }

    fn publish_receipt(&mut self, change: SearchRunChange, as_of: Timestamp) -> bool {
        let retire_only = change.retire_only();
        let abandon = change.abandon();
        let Some(run) = change.run else { return false; };
        if run.validate().is_err() { return false; }
        let Ok(id) = run.identity() else { return false; };
        if abandon {
            if !retire_only || !change.replaces.is_empty() || run.allocation.is_none() || self.active.contains_key(&id) { return false; }
            self.retired.entry(id).or_insert(RetiredSearchRun {
                run: Some(run), superseded_at: Some(as_of.0), abandoned: Some(true), ..Default::default()
            });
            return true;
        }
        if retire_only {
            if self.active.get(&id) != Some(&run) { return false; }
            self.active.remove(&id);
            self.retired.insert(id, RetiredSearchRun { run: Some(run), superseded_at: Some(as_of.0), ..Default::default() });
            return true;
        }
        if self.active.get(&id) == Some(&run) { return true; }
        if self.retired.contains_key(&id) { return false; }
        let owns = |other: &SearchRun| other.definition_ordinal == run.definition_ordinal && other.encoding == run.encoding && other.definition_version == run.definition_version;
        let Some(replaces) = change.replaces.iter().map(|id| <[u8; 32]>::try_from(id.as_slice()).ok()).collect::<Option<BTreeSet<_>>>() else {
            return false;
        };
        if replaces.len() != change.replaces.len() || replaces.contains(&id) { return false; }
        let mut covered = BTreeSet::new();
        let mut source_rows = 0i64;
        let mut has_erases = false;
        for key in &replaces {
            let Some(input) = self.active.get(key).filter(|input| owns(input)) else { return false; };
            if let Some(previous) = &input.source_receipt {
                match &run.source_receipt {
                    Some(receipt) if receipt.extends(previous) => (),
                    _ => return false,
                }
            }
            covered.extend(input.blocks.iter().copied());
            let Some(rows) = source_rows.checked_add(input.source_rows()) else { return false; };
            source_rows = rows;
            has_erases |= input.has_erases();
        }
        if !replaces.is_empty() && (source_rows != run.source_rows() || has_erases != run.has_erases()
            || !covered.iter().copied().eq(run.blocks.iter().copied())) { return false; }
        if self.active.iter().filter(|(key, other)| !replaces.contains(*key) && owns(other)).any(|(_, other)| {
            other.blocks.iter().any(|block| run.blocks.binary_search(block).is_ok())
        }) { return false; }
        for key in replaces {
            let input = self.active.remove(&key).expect("replacement inputs were checked");
            self.retired.insert(key, RetiredSearchRun { run: Some(input), superseded_at: Some(as_of.0), ..Default::default() });
        }
        self.active.insert(id, run);
        true
    }
}

#[cfg(test)]
fn invalid(reason: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb.index/search-manifest", reason) }

#[cfg(test)]
mod tests {
    use super::*;

    fn run(id: u8, blocks: &[i64]) -> SearchRun {
        SearchRun { definition_ordinal: Some(16_390), encoding: Some("searchf16".into()), definition_version: Some(20),
            blocks: blocks.to_vec(), digest: Some(vec![id; 32]), file_size: Some(100), locator: Some(vec![1]),
            source_rows: Some(blocks.len() as i64), ..Default::default() }
    }

    #[test]
    fn replacement_requires_the_exact_coverage_of_still_active_inputs() {
        let mut search = SearchManifest::default();
        let a = run(1, &[0]);
        let b = run(2, &[3]);
        let publish = |search: &mut SearchManifest, run: SearchRun, replaces: &[u8]| {
            search.publish(SearchRunChange { run: Some(run), replaces: replaces.iter().map(|&id| vec![id; 32]).collect(),
                ..Default::default() }, Timestamp(42))
        };
        assert!(publish(&mut search, a.clone(), &[]));
        assert!(publish(&mut search, b.clone(), &[]));
        assert!(!publish(&mut search, run(3, &[0, 3]), &[]));
        assert!(!publish(&mut search, run(3, &[0, 1, 3]), &[1, 2]));
        let retained = search.clone();
        let merged = run(3, &[0, 3]);
        assert!(publish(&mut search, merged.clone(), &[1, 2]));
        assert!(!publish(&mut search, run(4, &[0, 3]), &[1, 2]));
        assert_eq!(retained.active().cloned().collect::<Vec<_>>(), [a.clone(), b]);
        assert_eq!(search.active().cloned().collect::<Vec<_>>(), [merged.clone()]);
        let retired: Vec<_> = search.retired().cloned().collect();
        assert_eq!(retired.len(), 2);
        assert!(retired.iter().all(|receipt| receipt.superseded_at() == 42));
        let mut recovered = SearchManifest::load(&[merged], &retired).unwrap();
        recovered.forget(&a, None, None);
        assert_eq!(recovered.retired().count(), 1);
    }

    #[test]
    fn published_runs_keep_the_directory_covering_them_whatever_order_their_files_arrive_in() {
        let definition = ArtefactId::new(16_390, "searchf16");
        let directory = |runs: &[u8]| TermDirectoryRoot { definition_ordinal: Some(16_390), encoding: Some("searchf16".into()), definition_version: Some(20),
            root: Some(Vec::new()), runs: Some(runs.len() as i64),
            run_set: Some(term_directory::run_set(runs.iter().map(|&id| [id; 32])).to_vec()) };
        for later_first in [false, true] {
            let mut search = SearchManifest::default();
            search.install_published(run(1, &[0]));
            search.install_published(run(2, &[1]));
            let (stale, current) = (directory(&[1]), directory(&[1, 2]));
            let roots = if later_first { vec![current.clone(), stale] } else { vec![stale, current.clone()] };
            search.install_published_directories(roots, Timestamp(1));
            assert_eq!(search.active().count(), 2);
            assert_eq!(search.term_directory(&definition, 20), Some(&current));
        }
    }

    #[test]
    fn directory_publication_compares_the_root_and_active_inputs_and_survives_checkpoint_recovery() {
        let definition = ArtefactId::new(16_390, "searchf16");
        let empty_root = |runs| TermDirectoryRoot { definition_ordinal: Some(16_390), encoding: Some("searchf16".into()), definition_version: Some(20),
            root: Some(Vec::new()), runs: Some(runs), run_set: None };
        let update = |run: SearchRun, replaces, root, basis: [u8; 32]| SearchRunChange {
            run: Some(run), replaces, term_directory: Some(root), replaces_directory: Some(basis.to_vec()), ..Default::default()
        };
        let mut search = SearchManifest::default();
        let a = run(1, &[0]);
        let b = run(2, &[1]);
        let merged = run(3, &[0, 1]);
        let empty = term_directory::publication_basis(None, []);
        assert!(search.publish(update(a.clone(), vec![], empty_root(1), empty), Timestamp(1)));
        let first = term_directory::publication_basis(Some(&empty_root(1)), [[1; 32]]);
        assert!(search.publish(update(b.clone(), vec![], empty_root(2), first), Timestamp(2)));
        let before_merge = search.clone();
        let replacement = |expected| update(merged.clone(), vec![vec![1; 32], vec![2; 32]], empty_root(1), expected);
        assert!(!search.publish(replacement(first), Timestamp(3)));
        assert_eq!(search.active().collect::<Vec<_>>(), [&a, &b]);
        assert_eq!(search.term_directory(&definition, 20), Some(&empty_root(2)));
        let second = term_directory::publication_basis(Some(&empty_root(2)), [[2; 32], [1; 32]]);
        let rebuilt_page = rtdb_format::cow_tree::RootRef::legacy(
            rtdb_format::cow_tree::PageDigest([42; 32]),
            4096,
            0,
            1.0f64.to_be_bytes().to_vec(),
        );
        let rebuilt = TermDirectoryRoot { root: Some(rebuilt_page.encode()), ..empty_root(2) };
        assert!(search.publish(update(a, vec![], rebuilt.clone(), second), Timestamp(3)));
        assert!(!search.publish(replacement(second), Timestamp(4)));
        let repaired = term_directory::publication_basis(Some(&rebuilt), [[1; 32], [2; 32]]);
        assert!(search.publish(replacement(repaired), Timestamp(4)));
        assert!(search.publish(replacement(repaired), Timestamp(4)));
        assert_eq!(search.active().collect::<Vec<_>>(), [&merged]);
        assert_eq!(before_merge.term_directory(&definition, 20), Some(&empty_root(2)));
        let retired: Vec<_> = search.retired().cloned().collect();
        let mut reopened = SearchManifest::load(&[merged], &retired).unwrap();
        reopened.load_term_directories(&[empty_root(1)], &[], Timestamp(5)).unwrap();
        assert_eq!(reopened.term_directory(&definition, 20), Some(&empty_root(1)));
        assert!(reopened.publish(SearchRunChange { run: Some(run(4, &[2])), ..Default::default() }, Timestamp(5)));
        assert!(reopened.term_directory(&definition, 20).is_none());
    }

    #[test]
    fn a_replaced_term_directory_with_pages_is_retired_at_the_replacing_time_until_released() {
        let definition = ArtefactId::new(16_390, "searchf16");
        let paged = |digest: u8, runs| TermDirectoryRoot { definition_ordinal: Some(16_390), encoding: Some("searchf16".into()), definition_version: Some(20),
            root: Some(rtdb_format::cow_tree::RootRef::legacy(
                rtdb_format::cow_tree::PageDigest([digest; 32]), 4096, 0, 1.0f64.to_be_bytes().to_vec(),
            ).encode()), runs: Some(runs), run_set: None };
        let update = |run: SearchRun, root, basis: [u8; 32]| SearchRunChange {
            run: Some(run), term_directory: Some(root), replaces_directory: Some(basis.to_vec()), ..Default::default()
        };
        let mut search = SearchManifest::default();
        let a = run(1, &[0]);
        assert!(search.publish(update(a.clone(), paged(7, 1), term_directory::publication_basis(None, [])), Timestamp(10)));
        assert_eq!(search.retired_term_directories().count(), 0);
        let basis = term_directory::publication_basis(Some(&paged(7, 1)), [[1; 32]]);
        assert!(search.publish(update(run(2, &[1]), paged(8, 2), basis), Timestamp(20)));
        let retired: Vec<_> = search.retired_term_directories().cloned().collect();
        assert_eq!(retired, [RetiredTermDirectory { root: Some(paged(7, 1)), superseded_at: Some(20) }]);

        let mut reopened = SearchManifest::load(&search.active().cloned().collect::<Vec<_>>(), &[]).unwrap();
        let missing_time = RetiredTermDirectory { superseded_at: None, ..retired[0].clone() };
        assert!(reopened.load_term_directories(&[paged(8, 2)], &[missing_time], Timestamp(30)).is_err());
        reopened.load_term_directories(&[paged(8, 2)], &retired, Timestamp(30)).unwrap();
        assert_eq!(reopened.retired_term_directories().cloned().collect::<Vec<_>>(), retired);
        reopened.forget_term_directory(&retired[0]);
        assert_eq!(reopened.retired_term_directories().count(), 0);

        let mut stale = SearchManifest::load(&[a], &[]).unwrap();
        stale.load_term_directories(&[paged(8, 2)], &[], Timestamp(30)).unwrap();
        assert!(stale.term_directory(&definition, 20).is_none());
        assert_eq!(stale.retired_term_directories().cloned().collect::<Vec<_>>(),
            [RetiredTermDirectory { root: Some(paged(8, 2)), superseded_at: Some(30) }]);
    }

    #[test]
    fn replacement_receipts_bind_lineage_table_frontier_and_extents() {
        use rtdb_format::{log::proto::SourceReceipt, search_manifest::FULL_SHARD_RANGE};

        let mut active = run(1, &[0]);
        active.source_receipt = Some(SourceReceipt {
            lineage: Some("installation".into()), checkpoint_boundary: Some(-1), suffix_through: Some(7),
            table: Some("public/docs".into()), shard_range: Some(FULL_SHARD_RANGE.to_vec()), source_rows: Some(1),
            erase_frontier_digest: Some(vec![4; 32]), blocks: vec![0], checkpoint_catalog_sha256: None,
        });
        let mut search = SearchManifest::default();
        assert!(search.publish(SearchRunChange { run: Some(active.clone()), ..Default::default() }, Timestamp(1)));
        let replacement = |mutate: fn(&mut SourceReceipt)| {
            let mut rebuilt = run(2, &[0]);
            rebuilt.rebuild = Some(1);
            let mut receipt = active.source_receipt.clone().unwrap();
            mutate(&mut receipt);
            rebuilt.source_receipt = Some(receipt);
            SearchRunChange { run: Some(rebuilt), replaces: vec![active.digest().to_vec()], ..Default::default() }
        };
        assert!(!search.publish(replacement(|receipt| receipt.lineage = Some("other".into())), Timestamp(2)));
        assert!(!search.publish(replacement(|receipt| receipt.table = Some("public/other".into())), Timestamp(2)));
        assert!(!search.publish(replacement(|receipt| receipt.erase_frontier_digest = Some(vec![7; 32])), Timestamp(2)));
        assert!(!search.publish(replacement(|receipt| receipt.blocks = vec![1]), Timestamp(2)));
        assert!(search.publish(replacement(|_| {}), Timestamp(2)));
    }

    #[test]
    fn a_released_orphan_cannot_be_adopted_after_recovery() {
        let mut orphan = run(3, &[0]);
        orphan.allocation = Some(vec![17; 16]);
        let change = SearchRunChange { run: Some(orphan.clone()), ..Default::default() };
        let abandon = SearchRunChange { run: Some(orphan.clone()), abandon: Some(true), retire_only: Some(true), ..Default::default() };
        let mut manifest = SearchManifest::default();
        assert!(manifest.publish(abandon.clone(), Timestamp(42)));
        assert!(!manifest.publish(change.clone(), Timestamp(43)));
        manifest.forget(&orphan, None, None);
        assert!(!manifest.retired().next().unwrap().released());
        manifest.forget(&orphan, None, Some(ReplicaPosition(5)));
        manifest.forget(&orphan, None, Some(ReplicaPosition(6)));
        let retired = manifest.retired().cloned().collect::<Vec<_>>();
        assert!(retired[0].released());
        assert_eq!(retired[0].settled_at_replica_msg_id, Some(5));
        let mut reopened = SearchManifest::load(&[], &retired).unwrap();
        assert!(!reopened.publish(change.clone(), Timestamp(44)));
        reopened.forget(&orphan, Some(6), Some(ReplicaPosition(7)));
        assert_eq!(reopened.retired().count(), 1);
        reopened.forget(&orphan, Some(5), Some(ReplicaPosition(8)));
        assert_eq!(reopened.retired().count(), 0);

        let missing_position = RetiredSearchRun { settled_at_replica_msg_id: None, ..retired[0].clone() };
        assert!(SearchManifest::load(&[], &[missing_position]).is_err());

        let mut published = SearchManifest::default();
        assert!(published.publish(change, Timestamp(41)));
        assert!(!published.publish(abandon, Timestamp(42)));
        assert_eq!(published.active().collect::<Vec<_>>(), [&orphan]);
    }

    #[test]
    fn a_retired_search_run_is_collected_after_the_horizon_whatever_a_reader_holds() {
        use rtdb_types::object_keys::TrieKey;
        use rtdb_types::{kernel::Pos, TableRef};

        let state = crate::PartitionState::empty(rtdb_trie::TrieConfig::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TrieKey::l0(Pos(0)).unwrap();
        let source = crate::CatalogTrie::notification(key.clone(), 1024, None).unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![source])]), Timestamp(1)).unwrap();
        let notify = |run, replaces| SearchRunChange { run: Some(run), replaces, ..Default::default() }.to_artefact().unwrap();
        state.add_artefacts_at(&table, vec![(key.clone(), notify(run(1, &[0]), Vec::new()))], Timestamp(2));
        let reader = state.snapshot();
        state.add_artefacts_at(&table, vec![(key, notify(run(2, &[0]), vec![vec![1; 32]]))], Timestamp(3));
        assert_eq!(reader.trie_catalog().search_runs(&table).next(), Some(&run(1, &[0])));
        assert_eq!(state.trie_collection().eligible_search_runs(&table, Timestamp(2)).count(), 0,
            "a run superseded after the garbage-as-of horizon is kept");
        assert_eq!(state.trie_collection().eligible_search_runs(&table, Timestamp(4)).count(), 1,
            "an open reader of the older catalog does not hold the run past the horizon");
        drop(reader);
    }
}
