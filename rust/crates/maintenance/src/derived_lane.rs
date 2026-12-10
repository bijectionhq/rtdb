//! The database's intrinsic entity-history build lane.
//!
//! The active lane observes snapshot advances and explicit drain requests.
//! It keeps one build per live trie and publishes only against the same owner view.

use rtdb_unit_store::unit_store::UnitStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Write as _,
    sync::Arc,
};

use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::table_keys::{ArtefactOwner, BUILT_IN_ARTEFACT_ORDINAL, TrieKey};
use rtdb_fold_persisted::{
    PartitionValue,
    derived::{
        DerivedBuilder, DerivedPublisher, DerivedStager, OwnerEvents, StagedDerived,
        StagedObject,
        entity_history::{DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR, EntityHistoryBuilder},
    },
    catalog::TrieState,
    io::{TriePublication, publish_derived_file, read_page, retire_derived},
    catalog::Decision,
};
use rtdb_format::{
    derived::{BuildId, DerivedOrigin, KindId, OwnerView, ReadPattern},
    entity_history as history_format,
};
use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_fold_persisted::catalog::Retirement;
use rtdb_scratch::ScratchRegion;
use rtdb_unit_store::{HeldView, ReadContext};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::TableRef,
};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    CompactionFailure, CompactionObserver, LoggingCompactionObserver, SnapshotSource,
    driver::Completion,
    merge::{PrimaryData, primary_data_budget},
};

/// One intrinsic entity-history build for a live trie under its admitted owner view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedJob {
    pub table: TableRef,
    pub trie: TrieKey,
    pub owner_view: OwnerView,
}

impl DerivedJob {
    fn key(&self) -> (TableRef, TrieKey) {
        (self.table.clone(), self.trie.clone())
    }
}

/// Passive handle to one database's [`DerivedLane`].
#[derive(Clone)]
pub struct DerivedLaneHandle {
    signals: mpsc::Sender<()>,
    requests: mpsc::Sender<Completion>,
    capacity: Arc<Semaphore>,
}

impl DerivedLaneHandle {
    pub fn signal_snapshot(&self) {
        let _ = self.signals.try_send(());
    }

    /// Returns once every available derived job and retirement has completed, or with the first failure.
    pub async fn build_all(&self) -> Result<()> {
        let permit = Arc::clone(&self.capacity).acquire_owned().await.map_err(|_| crate::closed())?;
        let (send, receive) = oneshot::channel();
        self.requests.send(Completion { reply: send, _permit: permit }).await.map_err(|_| crate::closed())?;
        receive.await.map_err(|_| crate::closed())?
    }
}

/// One Active Object per database driving intrinsic entity-history builds.
pub struct DerivedLane {
    database: String,
    snapshots: Arc<dyn SnapshotSource>,
    publisher: Arc<dyn DerivedPublisher>,
    store: Arc<UnitStore>,
    memory: Arc<MemoryBudget>,
    observer: Arc<dyn CompactionObserver>,
    parallelism: usize,
    automatic: bool,
    signals: mpsc::Receiver<()>,
    requests: mpsc::Receiver<Completion>,
}

impl DerivedLane {
    /// Creates one database's intrinsic history build lane.
    #[expect(clippy::too_many_arguments, reason = "explicit dependency injection for one database's lane")]
    pub fn new(
        database: impl Into<String>,
        snapshots: Arc<dyn SnapshotSource>,
        publisher: Arc<dyn DerivedPublisher>,
            store: Arc<UnitStore>,
        memory: Arc<MemoryBudget>,
        parallelism: usize,
        request_capacity: usize,
        automatic: bool,
    ) -> Result<(Self, DerivedLaneHandle)> {
        if parallelism == 0 || request_capacity == 0 {
            return Err(crate::invalid("Derived lane concurrency and request capacity must be positive"));
        }
        let (signals, signal_receiver) = mpsc::channel(1);
        let (requests, request_receiver) = mpsc::channel(request_capacity);
        let lane = Self {
            database: database.into(),
            snapshots,
            publisher,
            store,
            memory,
            observer: Arc::new(LoggingCompactionObserver),
            parallelism,
            automatic,
            signals: signal_receiver,
            requests: request_receiver,
        };
        let handle = DerivedLaneHandle {
            signals,
            requests,
            capacity: Arc::new(Semaphore::new(request_capacity)),
        };
        Ok((lane, handle))
    }

    pub fn with_observer(mut self, observer: Arc<dyn CompactionObserver>) -> Self {
        self.observer = observer;
        self
    }

    fn report_failure(&self, job: &DerivedJob, error: &Anomaly) {
        if error.category() == AnomalyCategory::Interrupted {
            return;
        }
        self.observer.failed(&CompactionFailure::new(&job.table, &job.trie, error));
    }

    async fn retire_uncovered(&self, snapshot: &PartitionValue) -> Result<()> {
        let base = snapshot.head()?.catalog().at();
        let retirements = uncovered_records(snapshot);
        for (table, list) in retirements {
            if list.is_empty() {
                continue;
            }
            let Some(entry) = snapshot.table_catalog().entry(&table) else { continue };
            match retire_derived(self.publisher.as_ref(), entry, base, list).await? {
                Decision::Applied | Decision::AlreadyApplied | Decision::TableRetired => {}
                refused => {
                    return Err(Anomaly::from_code(
                        crate::errors::DERIVED_REFUSED,
                        format!("The catalog refused a derived retirement: {refused:?}"),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Runs the lane's single select loop until `cancellation` fires.
    pub async fn run(mut self, cancellation: CancellationToken) -> Result<()> {
        let workers = cancellation.child_token();
        let mut running: FuturesUnordered<BoxFuture<'static, (DerivedJob, Result<()>)>> = FuturesUnordered::new();
        let mut active: BTreeSet<(TableRef, TrieKey)> = BTreeSet::new();
        let mut pending: Option<Completion> = None;
        let mut first_error: Option<Anomaly> = None;
        let mut plan_again = self.automatic;

        loop {
            if plan_again && running.len() < self.parallelism {
                plan_again = false;
                let snapshot = self.snapshots.snapshot();
                if running.is_empty()
                    && let Err(error) = self.retire_uncovered(&snapshot).await
                {
                    if pending.is_some() && first_error.is_none() {
                        first_error = Some(error);
                    } else if pending.is_none() {
                        tracing::warn!(database = %self.database, error = %error, "Derived lane retirement failed");
                    }
                }
                let planned = plan_derived_jobs(&snapshot);
                for job in planned {
                    if running.len() >= self.parallelism {
                        break;
                    }
                    let key = job.key();
                    if !active.insert(key) {
                        continue;
                    }
                    let snapshots = Arc::clone(&self.snapshots);
                    let publisher = Arc::clone(&self.publisher);
                    let store = Arc::clone(&self.store);
                    let memory = Arc::clone(&self.memory);
                    let token = workers.clone();
                    running.push(async move {
                        let outcome = build_derived_job(&job, snapshots.as_ref(), publisher.as_ref(), store, memory, &token)
                            .await
                            .and_then(|decision| match decision {
                                None
                                | Some(Decision::Applied
                                | Decision::AlreadyApplied
                                | Decision::InputNotLive(_)
                                | Decision::TableRetired
                                | Decision::ErasedSincePlan(_)
                                | Decision::TaintedInput { .. }) => Ok(()),
                                Some(refused) => Err(Anomaly::from_code(
                                    crate::errors::DERIVED_REFUSED,
                                    format!("The catalog refused a derived publication: {refused:?}"),
                                )),
                            });
                        (job, outcome)
                    }.boxed());
                }
            }

            if running.is_empty()
                && let Some(completion) = pending.take()
            {
                let outcome = match first_error.take() {
                    Some(error) => Err(error),
                    None => Ok(()),
                };
                let _ = completion.reply.send(outcome);
            }

            tokio::select! {
                () = cancellation.cancelled() => {
                    workers.cancel();
                    while running.next().await.is_some() {}
                    if let Some(completion) = pending.take() {
                        let _ = completion.reply.send(Err(crate::closed()));
                    }
                    return Ok(());
                }
                Some((job, outcome)) = running.next(), if !running.is_empty() => {
                    active.remove(&job.key());
                    match outcome {
                        Ok(()) => {
                            plan_again = self.automatic || pending.is_some();
                        }
                        Err(error) => {
                            self.report_failure(&job, &error);
                            if pending.is_some() && first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                    }
                }
                Some(()) = self.signals.recv(), if self.automatic => {
                    plan_again = true;
                }
                Some(completion) = self.requests.recv(), if pending.is_none() => {
                    pending = Some(completion);
                    first_error = None;
                    plan_again = true;
                }
            }
        }
    }
}

/// Plans one intrinsic entity-history build for each live trie without a covering record.
pub fn plan_derived_jobs(snapshot: &PartitionValue) -> Vec<DerivedJob> {
    let catalog = snapshot.trie_catalog();
    snapshot.table_catalog().entries().flat_map(|entry| {
        catalog.current_tries(&entry.table).into_iter()
            .filter(|trie| trie.state == TrieState::Live
                && !trie.covers_derived(ENTITY_HISTORY_DESCRIPTOR.id, DerivedOrigin::Intrinsic, ENTITY_HISTORY_DESCRIPTOR.format))
            .map(|trie| DerivedJob { table: entry.table.clone(), trie: trie.key.clone(), owner_view: trie.owner_view() })
    }).collect()
}

/// Retires superseded intrinsic records and the retired SQL pack kinds.
pub fn uncovered_records(snapshot: &PartitionValue) -> BTreeMap<TableRef, Vec<Retirement>> {
    let mut retirements: BTreeMap<TableRef, BTreeSet<Retirement>> = BTreeMap::new();
    for entry in snapshot.table_catalog().entries() {
        for trie in snapshot.trie_catalog().iter_tries(&entry.table).filter(|trie| trie.state == TrieState::Live) {
            let resolved_view = trie.owner_view();
            let published_by_record = trie.derived_files();
            for record in &trie.artefacts {
                let Ok(kind) = record.kind().parse::<KindId>() else { continue };
                if kind == ENTITY_HISTORY_DESCRIPTOR.id {
                    if record.typed_format_generation() == Some(ENTITY_HISTORY_DESCRIPTOR.format)
                        && record.typed_owner_view() == resolved_view
                        && record.definition_ordinal() == BUILT_IN_ARTEFACT_ORDINAL
                    {
                        continue;
                    }
                } else if !rtdb_fold_persisted::index::sql::maintained_kind(&kind) {
                    continue;
                }
                let retirement = published_by_record.iter()
                    .find(|(held, _)| held == record)
                    .map(|(_, object)| Retirement::File(object.name))
                    .or_else(|| Retirement::of(record));
                if let Some(retirement) = retirement {
                    retirements.entry(entry.table.clone()).or_default().insert(retirement);
                }
            }
        }
    }
    retirements.into_iter().map(|(table, set)| (table, set.into_iter().collect())).collect()
}

struct TempDirStager {
    dir: tempfile::TempDir,
}

impl TempDirStager {
    fn new() -> Result<Self> {
        Ok(Self { dir: tempfile::tempdir().map_err(crate::invalid)? })
    }
}

impl DerivedStager for TempDirStager {
    fn stage_bytes(&self, bytes: &[u8]) -> Result<StagedObject> {
        let path = self.dir.path().join(format!("{}.bin", BuildId::fresh()));
        let mut file = File::create(&path).map_err(crate::invalid)?;
        file.write_all(bytes).map_err(crate::invalid)?;
        file.flush().map_err(crate::invalid)?;
        let sha256: [u8; 32] = Sha256::digest(bytes).into();
        let length = u64::try_from(bytes.len()).map_err(crate::invalid)?;
        Ok(StagedObject { path, sha256, length })
    }
}

async fn read_owner_events(
    job: &DerivedJob,
    snapshot: &PartitionValue,
    store: &Arc<UnitStore>,
    memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> Result<OwnerEvents> {
    let entry = snapshot.table_catalog().require_entry(&job.table)?;
    let trie_key = &job.trie;
    let owner_digest = history_format::owner(&entry.slug, trie_key);
    let catalog_entry = snapshot.trie_catalog().trie(&job.table, trie_key)
        .ok_or_else(|| crate::invalid("The intrinsic history job's trie is absent from its capture"))?;
    let key = catalog_entry.data_key(&entry.slug)?;
    let expected = catalog_entry.data_object();
    if let Some(expected) = &expected {
        store.prefetch_sealed(&key, expected).await?;
    }
    let size = match expected.and_then(|expected| expected.length) {
        Some(length) => length,
        None => store.head(&key).await?.size,
    };
    let temp = tempfile::tempdir().map_err(crate::invalid)?;
    let spill = ScratchRegion::in_directory(temp.path(), u64::MAX).map_err(crate::invalid)?;
    let input = PrimaryData::stored(
        store.as_ref(), &key, expected.as_ref(), &spill, size,
        memory, &primary_data_budget(memory), cancellation,
    ).await?;
    let mem = Arc::clone(memory);
    let token = cancellation.clone();
    let pages = tokio::task::spawn_blocking(move || {
        input.read(&mem, &token, |mut input| {
            let mut batches = Vec::with_capacity(input.reader.page_count());
            for page in 0..input.reader.page_count() {
                if token.is_cancelled() {
                    return Err(crate::closed());
                }
                let batch = read_page(&mut input.reader, page, &mem)?;
                batches.push((u32::try_from(page).map_err(crate::invalid)?, batch));
            }
            Ok(batches)
        })
    }).await.map_err(crate::invalid)??;
    Ok(OwnerEvents {
        table: job.table.clone(),
        owner: ArtefactOwner::Trie(job.trie.clone()),
        owner_digest,
        pages,
        memory: Arc::clone(memory),
    })
}

/// Builds intrinsic history and publishes through the same pinned owner view.
///
/// Publishes only while `over` still matches the database's resolved view of the owner (X8''', X8''''); a build whose
/// view was superseded meanwhile publishes nothing and answers `None`. The catalog's decision on the publication is
/// returned, so the caller decides which outcomes it accepts.
pub async fn build_derived_job(
    job: &DerivedJob,
    snapshots: &dyn SnapshotSource,
    publisher: &dyn DerivedPublisher,
    store: Arc<UnitStore>,
    memory: Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> Result<Option<Decision>> {
    let snapshot = snapshots.snapshot();
    let base = snapshot.head()?.catalog().at();
    let entry = snapshot.table_catalog().require_entry(&job.table)?.clone();
    let view = HeldView::new(snapshot.clone());
    let read_ctx = ReadContext::foreground().with_held_view(view);
    let store = Arc::new(store.with_read_context(&read_ctx));
    let owner_events = read_owner_events(job, &snapshot, &store, &memory, cancellation).await?;
    let stager = TempDirStager::new()?;
    let built = DerivedBuilder::build(&EntityHistoryBuilder, None, &owner_events, &stager, cancellation).await?;

    // Publish only while `over` still matches this database's resolved view of the owner (X8''', X8'''').
    let current = snapshots.snapshot();
    let still_matches_view = current.trie_catalog().trie(&job.table, &job.trie)
        .is_some_and(|trie| trie.state == TrieState::Live && trie.owner_view() == job.owner_view);
    if !still_matches_view {
        return Ok(None);
    }

    let descriptor = ENTITY_HISTORY_DESCRIPTOR;
    let build_id = BuildId::fresh();
    let read_pattern = match built.read {
        ReadPattern::Whole => 0u32,
        ReadPattern::Ranged => 1u32,
    };
    let record = ArtefactRecord {
        kind: Some(descriptor.id.to_string()),
        definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
        encoding: Some(descriptor.format.to_string()),
        definition_version: Some(i64::from(descriptor.format.get())),
        stats: Some(built.receipt),
        file_size: Some(i64::try_from(built.object.length).map_err(crate::invalid)?),
        build_id: Some(build_id.as_bytes().to_vec()),
        owner_view: job.owner_view.as_wire().map(str::to_owned),
        format_generation: Some(descriptor.format.get()),
        read_pattern: Some(read_pattern),
        ..Default::default()
    };
    publish_derived_file(
        store.as_ref(),
        publisher,
        &TriePublication(snapshot.trie_catalog().as_ref()),
        &entry,
        base,
        std::slice::from_ref(&job.trie),
        StagedDerived {
            file: &built.object.path,
            sha256: built.object.sha256,
            length: built.object.length,
            record,
        },
    ).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::catalog::{CatalogTrie, TableCatalog, TrieCatalog};
    use rtdb_format::{derived::IndexDeclaration, trie::TrieConfig};
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn maintenance_keeps_intrinsic_history_and_retires_pack_of_still_active_sql_index() {
        let table = TableRef::new("public", "docs");
        let kind = KindId::literal("search");
        let tables = TableCatalog::default()
            .with_seeded_table(table.clone(), Vec::new()).unwrap()
            .with_index_declaration(IndexDeclaration {
                table: table.clone(), name: "body".into(), kind: kind.clone(),
                columns: vec!["body".into()], partition_columns: Vec::new(), generation: 5, spec: Vec::new(),
            }).unwrap();
        let covered: TrieKey = "l01-rc-b00".parse().unwrap();
        let uncovered: TrieKey = "l01-rc-b01".parse().unwrap();
        let live = |key| CatalogTrie::notification(key, 100, None).unwrap();
        let intrinsic = ArtefactRecord {
            kind: Some(ENTITY_HISTORY_DESCRIPTOR.id.to_string()),
            definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
            encoding: Some(ENTITY_HISTORY_DESCRIPTOR.format.to_string()),
            definition_version: Some(i64::from(ENTITY_HISTORY_DESCRIPTOR.format.get())),
            format_generation: Some(ENTITY_HISTORY_DESCRIPTOR.format.get()),
            ..Default::default()
        };
        let pack = ArtefactRecord {
            kind: Some(kind.to_string()), definition_ordinal: Some(5), encoding: Some("17".into()),
            definition_version: Some(5), format_generation: Some(17), ..Default::default()
        };
        let stale_intrinsic = ArtefactRecord { owner_view: Some("previous-view".into()), ..intrinsic.clone() };
        let mut covered_trie = live(covered.clone());
        covered_trie.state = TrieState::Live;
        let mut uncovered_trie = live(uncovered.clone());
        uncovered_trie.state = TrieState::Live;
        let catalog = TrieCatalog::new(100).unwrap()
            .with_tries(table.clone(), [covered_trie, uncovered_trie], Timestamp(10)).unwrap()
            .with_artefacts(&table, [(covered, intrinsic), (uncovered.clone(), pack.clone()), (uncovered.clone(), stale_intrinsic.clone())]);
        let value = PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        let jobs = plan_derived_jobs(&value);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].trie, uncovered);
        let retirements = uncovered_records(&value);
        assert_eq!(retirements[&table].iter().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([Retirement::of(&pack).unwrap(), Retirement::of(&stale_intrinsic).unwrap()]));
    }
}
