use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_format::{keys::{ArtefactId, ArtefactOwner, ArtefactPack, TableSlug, TrieKey}, log::proto::{ArtefactRecord, ArtefactScope, SearchRun}};
use rtdb_storage::{ObjectKey, cache::BufferPool};
use rtdb_types::{Anomaly, Iid, MemoryBudget, Result, StorageEpoch, StorageVersion, TableRef, Timestamp};
use tokio_util::sync::CancellationToken;

use crate::{PartitionState, PartitionValue, TrieCatalog, TrieState};

pub trait SnapshotSource: Send + Sync {
    fn snapshot(&self) -> Arc<PartitionValue>;
}

impl SnapshotSource for PartitionState {
    fn snapshot(&self) -> Arc<PartitionValue> { self.value() }
}

/// One version of one definition of an artefact kind over one table.
/// Its version is the id of the transaction that made it, so a snapshot knows every version up to its basis.
/// One that is not `historical` covers the current side alone.
/// With `group_bytes`, a partition group whose members' data files hold at most that many bytes together takes one artefact over all of them, rather than one per member.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArtefactDefinition { pub table: TableRef, pub kind: String, pub id: ArtefactId, pub version: i64, pub historical: bool, pub group_bytes: Option<i64>, pub packed: bool }

/// One artefact to build: over one trie's data file, or over every member's of a partition group.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArtefactJob { pub definition: ArtefactDefinition, pub owner: ArtefactOwner }

impl ArtefactJob {
    /// The tries whose catalog entries record the built artefact, in bucket order.
    pub fn tries(&self) -> Vec<TrieKey> { self.owner.tries() }
    /// The scope the artefact's records carry.
    pub fn scope(&self) -> ArtefactScope { match self.owner { ArtefactOwner::Trie(_) => ArtefactScope::Trie, ArtefactOwner::Group(_) => ArtefactScope::PartGroup, ArtefactOwner::Pack(_) => ArtefactScope::Pack } }
    pub fn first_trie(&self) -> TrieKey { self.tries().swap_remove(0) }
}

/// Where an artefact is built from: its trie's data file already on this node's disk, as compaction has just written it, or the stored object, which the builder fetches.
#[derive(Clone, Copy)]
pub enum ArtefactSource<'a> { Local { data: &'a std::path::Path, size: u64 }, Stored }

impl<'a> ArtefactSource<'a> {
    pub fn local_input(self) -> Option<(u64, impl FnOnce() -> std::io::Result<std::fs::File> + 'a)> {
        match self {
            Self::Local { data, size } => Some((size, move || std::fs::File::open(data))),
            Self::Stored => None,
        }
    }
}

#[cfg(test)]
mod source_tests {
    use super::ArtefactSource;
    use std::{io::Read, path::Path};

    #[test]
    fn a_local_source_supplies_its_recorded_size_and_reader() -> std::io::Result<()> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let source = ArtefactSource::Local { data: &path, size: 37 };
        let (size, open) = source.local_input().unwrap();
        let mut bytes = Vec::new();
        open()?.read_to_end(&mut bytes)?;
        assert_eq!(size, 37);
        assert_eq!(bytes, std::fs::read(path)?);
        assert!(ArtefactSource::Stored.local_input().is_none());
        Ok(())
    }
}

#[async_trait]
pub trait ArtefactBuilder: Send + Sync {
    fn builds_live_pages(&self) -> bool { false }

    fn prepares_serving_search(&self) -> bool { false }

    async fn prepare_serving_search(&self, _read: crate::read::Read, _cancellation: &CancellationToken) -> Result<Option<crate::ServingSearch>> { Ok(None) }

    fn logs_search_deltas(&self) -> bool { false }

    async fn prepare_search_delta(&self, _read: crate::read::Read, _write: std::sync::Arc<crate::StagedWrite>,
        _cancellation: &CancellationToken) -> Result<Option<crate::PreparedSearchDelta>> { Ok(None) }

    async fn install_search_delta(&self, read: crate::read::Read, _write: &crate::StagedWrite, _delta: Option<crate::SearchDelta>,
        cancellation: &CancellationToken) -> Result<Option<crate::ServingSearch>> {
        self.prepare_serving_search(read, cancellation).await
    }

    fn retire_with_owner(&self, _record: &ArtefactRecord) -> bool { false }

    async fn build_live_pages(&self, _snapshot: &Arc<PartitionValue>, _cancellation: &CancellationToken) -> Result<()> { Ok(()) }

    async fn maintain_independent(&self, _snapshots: &dyn SnapshotSource, _publisher: &dyn ArtefactPublisher,
        _storage: (StorageVersion, StorageEpoch), _cancellation: &CancellationToken) -> Result<()> { Ok(()) }

    /// The definitions in force as of the snapshot; jobs are a function of these and the snapshot's catalog.
    async fn definitions(&self, snapshot: &Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<Vec<ArtefactDefinition>>;
    /// Includes compatible formats that remain readable while only the active format receives new build jobs.
    fn retained_definitions(&self, definitions: &[ArtefactDefinition]) -> Vec<ArtefactDefinition> { definitions.to_vec() }
    /// Builds `job` over tries published with object names, stores the file under a fresh object, and records it on its
    /// tries through `publisher` as a derived publication planned against the catalog at `base`.
    async fn build_derived(&self, _job: &ArtefactJob, _source: ArtefactSource<'_>, _snapshot: &Arc<PartitionValue>, _base: rtdb_types::kernel::Pos,
        _publisher: &dyn crate::DerivedPublisher, _cancellation: &CancellationToken) -> Result<crate::catalog::Decision> {
        Err(Anomaly::unsupported("rtdb.maintenance/derived-build", "This artefact kind builds no derived file over a published trie"))
    }
    /// Jobs for artefacts already recorded whose files need building again, taken ahead of the snapshot's ordinary jobs.
    async fn repairs(&self, _snapshot: &Arc<PartitionValue>, _cancellation: &CancellationToken) -> Result<Vec<ArtefactJob>> { Ok(Vec::new()) }
    /// Completes when the builder has work the lane would otherwise wait for a block to find.
    async fn wait_for_work(&self) { std::future::pending::<()>().await }
}

/// Process-wide counts of artefact builds a kind refused, which `CollectionMetrics` exports.
pub mod refusals {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Ordered-index rebuilds refused because the table's live data exceeds the rebuild budget; the table is read
    /// without the index meanwhile.
    pub const ORDERED_INDEX_REBUILD_REFUSED_TOTAL: &str = "rtdb_ordered_index_rebuild_refused_total";

    static ORDERED_INDEX_REBUILD_REFUSED: AtomicU64 = AtomicU64::new(0);

    pub fn ordered_index_rebuild_refused() -> u64 { ORDERED_INDEX_REBUILD_REFUSED.load(Ordering::Relaxed) }
    pub fn record_ordered_index_rebuild_refused() { ORDERED_INDEX_REBUILD_REFUSED.fetch_add(1, Ordering::Relaxed); }
}

/// What a kind of artefact is handed to build one database's artefacts.
pub struct ArtefactDatabase {
    pub name: String,
    pub store: Arc<dyn rtdb_storage::ObjectStore>,
    pub storage: Arc<rtdb_storage::cache::BufferPool>,
    pub memory: Arc<rtdb_columnar::MemoryBudget>,
    pub history: Option<Arc<dyn crate::table_history::TableHistorySource>>,
    pub clock: Arc<dyn Fn() -> rtdb_types::Timestamp + Send + Sync>,
}

/// A kind of artefact a node can build, such as search files; it opens one builder per database.
pub trait ArtefactKind: Send + Sync {
    fn name(&self) -> &str;
    fn enables_event_history(&self) -> bool { false }
    fn builder(&self, database: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder>>;
}

/// Content inspection of persisted search files during erasure.
#[async_trait]
pub trait SearchAudit: Send + Sync {
    fn record_reveals_values(&self, record: &ArtefactRecord) -> bool;

    /// Visits every version in the run and returns the number of document pages read.
    async fn visit_run_versions(
        &self, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, slug: &TableSlug, run: &SearchRun,
        visit: &mut (dyn FnMut(Iid, Timestamp, u64) -> Result<()> + Send),
    ) -> Result<usize>;
}

/// Where the lane records the files it builds: every derived publication goes through the writer's catalog.
pub trait ArtefactPublisher: crate::DerivedPublisher {}
impl<T: crate::DerivedPublisher + ?Sized> ArtefactPublisher for T {}

/// Whether a definition wants an artefact on a trie: above level 0, other than a level-1 current trie below the file size target, which is rewritten within a block or two, and historical only for a historical definition.
pub fn wants(definition: &ArtefactDefinition, trie: &TrieKey, size: i64, file_size_target: i64) -> bool {
    (definition.historical || trie.recency().is_none()) && (definition.packed
        || (trie.level() > 0 && !(trie.level() == 1 && trie.recency().is_none() && size < file_size_target)))
}

/// Live tries above level 0 that lack an artefact for a definition, current side first, then higher levels first; historical tries only for a historical definition.
/// A level-1 current trie below the file size target is rewritten within a block or two, so it is left to the scan.
/// For a definition with `group_bytes`, a partition group every member of which is live and lacks the artefact, within that many bytes, is one job; a group that is not becomes a job per member that lacks it.
pub fn available_artefact_jobs(catalog: &TrieCatalog, definitions: &[ArtefactDefinition]) -> Vec<ArtefactJob> {
    let mut jobs = Vec::new();
    for definition in definitions {
        if definition.packed {
            jobs.extend(packed_jobs(catalog, definition));
            continue;
        }
        let lacking = |trie: &crate::CatalogTrie| trie.state == TrieState::Live && trie.artefact(&definition.kind, &definition.id, definition.version).is_none();
        let mut grouped = BTreeSet::new();
        for trie in catalog.current_tries(&definition.table).into_iter()
            .filter(|trie| wants(definition, &trie.key, trie.data_file_size, catalog.file_size_target()))
            .filter(|trie| lacking(trie)) {
            if let (Some(limit), Some(group)) = (definition.group_bytes, trie.key.part_group()) {
                if grouped.contains(&group) { continue; }
                let members = catalog.group_members(&definition.table, &group);
                let size = members.iter().fold(0i64, |total, member| total.saturating_add(member.data_file_size));
                if members.len() == group.members().len() && members.iter().all(|member| lacking(member)) && size <= limit {
                    grouped.insert(group.clone());
                    jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Group(group) });
                    continue;
                }
            }
            jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Trie(trie.key.clone()) });
        }
    }
    jobs.sort_by_cached_key(|job| { let trie = job.first_trie(); (trie.recency().is_some(), std::cmp::Reverse(trie.level()), trie, job.definition.clone()) });
    jobs
}

fn packed_jobs(catalog: &TrieCatalog, definition: &ArtefactDefinition) -> Vec<ArtefactJob> {
    let mut groups = Vec::<(Vec<&crate::CatalogTrie>, i64)>::new();
    let mut jobs = Vec::new();
    let record = |trie: &crate::CatalogTrie| trie.artefact(&definition.kind, &definition.id, definition.version).map(ArtefactRecord::scope);
    let limit = definition.group_bytes.unwrap_or(0);
    for trie in catalog.current_tries(&definition.table).into_iter()
        .filter(|trie| wants(definition, &trie.key, trie.data_file_size, catalog.file_size_target())) {
        let scope = record(trie);
        if scope.is_some_and(|scope| scope != ArtefactScope::Trie) { continue; }
        if trie.key.level() == 0 || trie.key.part().is_empty() || trie.data_file_size > limit {
            if scope.is_none() { jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Trie(trie.key.clone()) }); }
            continue;
        }
        if let Some((members, bytes)) = groups.iter_mut().find(|(members, bytes)| {
            members.len() < ArtefactPack::MAX_MEMBERS && bytes.saturating_add(trie.data_file_size) <= limit
                && members.iter().all(|member| member.key.recency() == trie.key.recency()
                    && !trie.key.part().starts_with(member.key.part()) && !member.key.part().starts_with(trie.key.part()))
        }) {
            members.push(trie);
            *bytes += trie.data_file_size;
        } else {
            groups.push((vec![trie], trie.data_file_size));
        }
    }
    for (members, _) in groups {
        let keys = members.iter().map(|member| member.key.clone()).collect();
        if let Ok(pack) = ArtefactPack::new(keys) {
            jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Pack(pack) });
        } else {
            jobs.extend(members.into_iter().filter(|member| record(member).is_none()).map(|member| ArtefactJob {
                definition: definition.clone(), owner: ArtefactOwner::Trie(member.key.clone()),
            }));
        }
    }
    jobs
}

/// A definition version no job will build again: neither in force, nor newer than the snapshot's basis and so perhaps in force beyond it.
fn retired(definitions: &[ArtefactDefinition], table: &TableRef, kind: &str, id: &ArtefactId, version: i64, basis: i64) -> bool {
    version <= basis && !definitions.iter().any(|definition| &definition.table == table && definition.kind == kind && definition.id == *id && definition.version == version)
}

/// A trie that is not live is left to the collector.
pub fn retired_artefacts(catalog: &TrieCatalog, table: &TableRef, kind: &str, definitions: &[ArtefactDefinition], basis: i64) -> Vec<(TrieKey, ArtefactRecord)> {
    catalog.iter_tries(table).filter(|trie| trie.state == TrieState::Live).flat_map(|trie| trie.artefacts.iter()
        .filter(|record| record.kind() == kind && retired(definitions, table, kind, &record.artefact_id(), record.definition_version(), basis))
        .map(|record| (trie.key.clone(), record.clone()))).collect()
}

/// Objects of `kind`, for a retired definition, under a live trie or a partition group with a live member, that no live trie they cover records: a builder uploaded each and failed before publishing it.
pub fn stray_artefacts<'a>(catalog: &TrieCatalog, table: &TableRef, slug: &TableSlug, kind: &str, definitions: &[ArtefactDefinition], basis: i64, listed: impl IntoIterator<Item = &'a ObjectKey>) -> Vec<ObjectKey> {
    listed.into_iter().filter(|object| {
        let Some((owner, found, id, version)) = slug.parse_artefact_key(object.as_str()) else { return false };
        let live: Vec<_> = owner.tries().iter().filter_map(|key| catalog.trie(table, key)).filter(|trie| trie.state == TrieState::Live).collect();
        found == kind && retired(definitions, table, kind, &id, version, basis) && !live.is_empty() && live.iter().all(|trie| trie.artefact(kind, &id, version).is_none())
    }).cloned().collect()
}
