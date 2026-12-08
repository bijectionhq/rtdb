//! One generic derived-artefact build lane per placed database (Pass K §2, K-20, K-21, X8''', X8'''').
//!
//! [`DerivedLane`] is an Active Object selecting over snapshot advances, per-database repair requests,
//! explicit drain requests, and cancellation. It plans `declarations × coverage` across every registered
//! plug-in kind plus the unconditional intrinsic entity-history kind under one concurrency budget with
//! per-kind round-robin fairness, retires records whose `OwnerView`, format, or declaration has been
//! superseded, mints a fresh [`BuildId`] per build attempt, calls the passive [`DerivedBuilder`] port,
//! and publishes only while the database's resolved view of the owner still matches `over`.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::File,
    io::Write as _,
    sync::Arc,
};

use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::object_keys::{ArtefactOwner, BUILT_IN_ARTEFACT_ORDINAL, TrieKey};
use rtdb_fold_persisted::{
    PartitionValue,
    derived::{
        DerivedBuilder, DerivedPublisher, DerivedStager, OwnerEvents, StagedDerived, StagedObject,
        entity_history::{DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR, EntityHistoryBuilder},
    },
    catalog::{CatalogTrie, TrieState},
    io::{DerivedOutput, TriePublication, publish_derived_file, read_page, retire_derived},
    catalog::Decision,
};
use rtdb_format::{
    Retirement,
    derived::{BuildId, DerivedOrigin, IndexDeclaration, KindId, OwnerView, ReadPattern},
    entity_history as history_format,
    log::proto::ArtefactRecord,
};
use rtdb_scratch::ScratchRegion;
use rtdb_unit_store::{HeldView, ObjectStore, ReadContext};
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

/// Why a reader requested repair of a derived artefact (K-18, K-20).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RepairCause {
    Missing,
    Corrupt,
}

/// Per-database lane mailbox message posted by the host decline policy on `Decline::Damaged(_)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RepairRequest {
    pub database: String,
    pub kind: KindId,
    pub table: TableRef,
    pub owner: ArtefactOwner,
    pub cause: RepairCause,
}

/// One planned unit of derived-artefact work for a single owner under one resolved [`OwnerView`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedJob {
    pub table: TableRef,
    pub kind: KindId,
    pub origin: DerivedOrigin,
    pub declaration: Option<IndexDeclaration>,
    pub owner: ArtefactOwner,
    pub owner_view: OwnerView,
    pub tries: Vec<TrieKey>,
    pub repair: bool,
}

impl DerivedJob {
    pub fn first_trie(&self) -> TrieKey {
        self.tries.first().cloned().unwrap_or_else(|| self.owner.tries().into_iter().next().expect("non-empty owner"))
    }

    fn key(&self) -> (KindId, TableRef, DerivedOrigin, ArtefactOwner) {
        (self.kind.clone(), self.table.clone(), self.origin, self.owner.clone())
    }
}

/// Passive handle to one database's [`DerivedLane`].
#[derive(Clone)]
pub struct DerivedLaneHandle {
    signals: mpsc::Sender<()>,
    repairs: mpsc::Sender<RepairRequest>,
    requests: mpsc::Sender<Completion>,
    capacity: Arc<Semaphore>,
}

impl DerivedLaneHandle {
    pub fn signal_snapshot(&self) {
        let _ = self.signals.try_send(());
    }

    /// Posts a repair request to this database's lane mailbox without blocking the reader.
    pub fn request_repair(&self, request: RepairRequest) -> bool {
        self.repairs.try_send(request).is_ok()
    }

    /// Returns once every available derived job and retirement has completed, or with the first failure.
    pub async fn build_all(&self) -> Result<()> {
        let permit = Arc::clone(&self.capacity).acquire_owned().await.map_err(|_| crate::closed())?;
        let (send, receive) = oneshot::channel();
        self.requests.send(Completion { reply: send, _permit: permit }).await.map_err(|_| crate::closed())?;
        receive.await.map_err(|_| crate::closed())?
    }
}

/// One Active Object per placed database driving all derived builds (intrinsic entity history plus registered plug-ins).
pub struct DerivedLane {
    database: String,
    snapshots: Arc<dyn SnapshotSource>,
    builders: BTreeMap<KindId, Arc<dyn DerivedBuilder>>,
    publisher: Arc<dyn DerivedPublisher>,
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
    observer: Arc<dyn CompactionObserver>,
    parallelism: usize,
    automatic: bool,
    signals: mpsc::Receiver<()>,
    repairs: mpsc::Receiver<RepairRequest>,
    requests: mpsc::Receiver<Completion>,
    pending_repairs: BTreeSet<(KindId, TableRef, ArtefactOwner)>,
    round_robin_cursor: usize,
}

impl DerivedLane {
    /// Creates one database's [`DerivedLane`] with the unconditional intrinsic [`EntityHistoryBuilder`]
    /// and any registered side-index plug-in builders.
    #[expect(clippy::too_many_arguments, reason = "explicit dependency injection for one database's lane")]
    pub fn new(
        database: impl Into<String>,
        snapshots: Arc<dyn SnapshotSource>,
        plugins: impl IntoIterator<Item = Arc<dyn DerivedBuilder>>,
        publisher: Arc<dyn DerivedPublisher>,
        store: Arc<dyn ObjectStore>,
        memory: Arc<MemoryBudget>,
        parallelism: usize,
        request_capacity: usize,
        automatic: bool,
    ) -> Result<(Self, DerivedLaneHandle)> {
        if parallelism == 0 || request_capacity == 0 {
            return Err(crate::invalid("Derived lane concurrency and request capacity must be positive"));
        }
        let mut builders: BTreeMap<KindId, Arc<dyn DerivedBuilder>> = BTreeMap::new();
        builders.insert(ENTITY_HISTORY_DESCRIPTOR.id, Arc::new(EntityHistoryBuilder));
        for builder in plugins {
            let id = builder.descriptor().id;
            if id == ENTITY_HISTORY_DESCRIPTOR.id {
                return Err(crate::invalid("Entity history is intrinsic and cannot be registered as a plug-in"));
            }
            if builders.insert(id.clone(), builder).is_some() {
                return Err(crate::invalid(format!("Duplicate derived builder registered for kind {id}")));
            }
        }
        let (signals, signal_receiver) = mpsc::channel(1);
        let (repairs, repair_receiver) = mpsc::channel(request_capacity.max(64));
        let (requests, request_receiver) = mpsc::channel(request_capacity);
        let lane = Self {
            database: database.into(),
            snapshots,
            builders,
            publisher,
            store,
            memory,
            observer: Arc::new(LoggingCompactionObserver),
            parallelism,
            automatic,
            signals: signal_receiver,
            repairs: repair_receiver,
            requests: request_receiver,
            pending_repairs: BTreeSet::new(),
            round_robin_cursor: 0,
        };
        let handle = DerivedLaneHandle {
            signals,
            repairs,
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
        if error.code == "rtdb.maintenance/closed" || error.category() == AnomalyCategory::Interrupted {
            return;
        }
        self.observer.failed(&CompactionFailure::new(&job.table, &job.first_trie(), error));
    }

    async fn retire_uncovered(&self, snapshot: &PartitionValue) -> Result<()> {
        let base = snapshot.head()?.catalog().at();
        let retirements = uncovered_records(snapshot, &self.builders);
        for (table, list) in retirements {
            if list.is_empty() {
                continue;
            }
            let Some(entry) = snapshot.table_catalog().entry(&table) else { continue };
            match retire_derived(self.publisher.as_ref(), entry, base, list).await? {
                Decision::Applied | Decision::AlreadyApplied | Decision::TableRetired => {}
                refused => {
                    return Err(Anomaly::fault(
                        "rtdb.maintenance/derived-refused",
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
        let mut active: BTreeSet<(KindId, TableRef, DerivedOrigin, ArtefactOwner)> = BTreeSet::new();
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
                let planned = plan_derived_jobs(&snapshot, &self.builders, &self.pending_repairs, &mut self.round_robin_cursor);
                for job in planned {
                    if running.len() >= self.parallelism {
                        break;
                    }
                    let key = job.key();
                    if !active.insert(key) {
                        continue;
                    }
                    let Some(builder) = self.builders.get(&job.kind).cloned() else {
                        active.remove(&job.key());
                        continue;
                    };
                    let snapshots = Arc::clone(&self.snapshots);
                    let publisher = Arc::clone(&self.publisher);
                    let store = Arc::clone(&self.store);
                    let memory = Arc::clone(&self.memory);
                    let token = workers.clone();
                    running.push(async move {
                        let outcome = build_derived_job(&job, builder.as_ref(), snapshots.as_ref(), publisher.as_ref(), store, memory, &token)
                            .await
                            .and_then(|decision| match decision {
                                None
                                | Some(Decision::Applied
                                | Decision::AlreadyApplied
                                | Decision::InputNotLive(_)
                                | Decision::TableRetired
                                | Decision::ErasedSincePlan(_)
                                | Decision::TaintedInput { .. }) => Ok(()),
                                Some(refused) => Err(Anomaly::fault(
                                    "rtdb.maintenance/derived-refused",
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
                    if job.repair {
                        self.pending_repairs.remove(&(job.kind.clone(), job.table.clone(), job.owner.clone()));
                    }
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
                Some(repair) = self.repairs.recv() => {
                    if repair.database == self.database && self.builders.contains_key(&repair.kind) {
                        self.pending_repairs.insert((repair.kind, repair.table, repair.owner));
                        plan_again = true;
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

/// Plans `declarations × coverage` across every registered kind plus the unconditional intrinsic entity-history
/// kind, interleaving jobs round-robin across kinds under one budget (K-20, K-23r, X8''').
pub fn plan_derived_jobs(
    snapshot: &PartitionValue,
    builders: &BTreeMap<KindId, Arc<dyn DerivedBuilder>>,
    pending_repairs: &BTreeSet<(KindId, TableRef, ArtefactOwner)>,
    round_robin_cursor: &mut usize,
) -> Vec<DerivedJob> {
    let catalog = snapshot.trie_catalog();
    let tables = snapshot.table_catalog();
    let mut by_kind: BTreeMap<KindId, VecDeque<DerivedJob>> = BTreeMap::new();

    // 1. Unconditional intrinsic entity history for every table in the snapshot (K-23r, X8''').
    if let Some(history_builder) = builders.get(&ENTITY_HISTORY_DESCRIPTOR.id) {
        let descriptor = history_builder.descriptor();
        let queue = by_kind.entry(descriptor.id.clone()).or_default();
        let mut repairs = Vec::new();
        let mut ordinary = Vec::new();
        for entry in tables.entries() {
            for trie in catalog.current_tries(&entry.table) {
                if trie.state != TrieState::Live {
                    continue;
                }
                let owner = ArtefactOwner::Trie(trie.key.clone());
                let is_repair = pending_repairs.contains(&(descriptor.id.clone(), entry.table.clone(), owner.clone()));
                if is_repair || !trie.covers_derived(descriptor.id.clone(), DerivedOrigin::Intrinsic, descriptor.format) {
                    let job = DerivedJob {
                        table: entry.table.clone(),
                        kind: descriptor.id.clone(),
                        origin: DerivedOrigin::Intrinsic,
                        declaration: None,
                        owner,
                        owner_view: trie.owner_view(),
                        tries: vec![trie.key.clone()],
                        repair: is_repair,
                    };
                    if is_repair { repairs.push(job); } else { ordinary.push(job); }
                }
            }
        }
        queue.extend(repairs);
        queue.extend(ordinary);
    }

    // 2. Declared side indexes (`declarations × coverage`) for every registered plug-in kind.
    for declaration in tables.index_declarations() {
        let Some(builder) = builders.get(&declaration.kind) else { continue };
        let descriptor = builder.descriptor();
        let origin = DerivedOrigin::Declared { generation: declaration.generation };
        let queue = by_kind.entry(descriptor.id.clone()).or_default();
        let mut repairs = Vec::new();
        let mut ordinary = Vec::new();
        for trie in catalog.current_tries(&declaration.table) {
            if trie.state != TrieState::Live {
                continue;
            }
            let owner = ArtefactOwner::Trie(trie.key.clone());
            let is_repair = pending_repairs.contains(&(descriptor.id.clone(), declaration.table.clone(), owner.clone()));
            if is_repair || !trie.covers_derived(descriptor.id.clone(), origin, descriptor.format) {
                let job = DerivedJob {
                    table: declaration.table.clone(),
                    kind: descriptor.id.clone(),
                    origin,
                    declaration: Some(declaration.clone()),
                    owner,
                    owner_view: trie.owner_view(),
                    tries: vec![trie.key.clone()],
                    repair: is_repair,
                };
                if is_repair { repairs.push(job); } else { ordinary.push(job); }
            }
        }
        queue.extend(repairs);
        queue.extend(ordinary);
    }

    // 3. Round-robin interleave across kinds for fairness under one concurrency budget (K-20).
    let kinds: Vec<KindId> = by_kind.iter().filter(|(_, q)| !q.is_empty()).map(|(k, _)| k.clone()).collect();
    if kinds.is_empty() {
        return Vec::new();
    }
    let start = *round_robin_cursor % kinds.len();
    let mut result = Vec::new();
    let mut progress = true;
    while progress {
        progress = false;
        for offset in 0..kinds.len() {
            let kind = &kinds[(start + offset) % kinds.len()];
            if let Some(job) = by_kind.get_mut(kind).and_then(VecDeque::pop_front) {
                result.push(job);
                progress = true;
            }
        }
    }
    *round_robin_cursor = (*round_robin_cursor).wrapping_add(1);
    result
}

/// Collects retirements for records on live tries whose `OwnerView`, format generation, or declaration has
/// been superseded in this database's catalog (K-06, K-28, X8''', X8'''').
pub fn uncovered_records(
    snapshot: &PartitionValue,
    builders: &BTreeMap<KindId, Arc<dyn DerivedBuilder>>,
) -> BTreeMap<TableRef, Vec<Retirement>> {
    let catalog = snapshot.trie_catalog();
    let tables = snapshot.table_catalog();
    let mut retirements: BTreeMap<TableRef, BTreeSet<Retirement>> = BTreeMap::new();

    for entry in tables.entries() {
        let active_declarations: BTreeSet<(KindId, u64)> = tables
            .table_index_declarations(&entry.table)
            .map(|declaration| (declaration.kind.clone(), declaration.generation))
            .collect();
        for trie in catalog.iter_tries(&entry.table).filter(|trie| trie.state == TrieState::Live) {
            let resolved_view = trie.owner_view();
            let published_by_record = trie.derived_files();
            for record in &trie.artefacts {
                let Ok(kind) = record.kind().parse::<KindId>() else { continue };
                let Some(builder) = builders.get(&kind) else { continue };
                let descriptor = builder.descriptor();
                let format_ok = record.typed_format_generation() == Some(descriptor.format);
                let view_ok = record.typed_owner_view() == resolved_view;
                let origin_ok = if kind == ENTITY_HISTORY_DESCRIPTOR.id {
                    record.definition_ordinal() == BUILT_IN_ARTEFACT_ORDINAL
                } else {
                    u64::try_from(record.definition_version())
                        .is_ok_and(|generation| active_declarations.contains(&(kind.clone(), generation)))
                };
                if format_ok && view_ok && origin_ok {
                    continue;
                }
                let retirement = published_by_record
                    .iter()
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
    store: &Arc<dyn ObjectStore>,
    memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> Result<OwnerEvents> {
    let entry = snapshot.table_catalog().require_entry(&job.table)?;
    let first = job.first_trie();
    let owner_digest = history_format::owner(&entry.slug, &first);
    let mut pages = Vec::new();
    for trie_key in &job.tries {
        let catalogued = snapshot.trie_catalog().trie(&job.table, trie_key);
        let key = match catalogued {
            Some(catalogued) => catalogued.data_key(&entry.slug)?,
            None => ObjectKey::new(entry.slug.data_key(trie_key))?,
        };
        let expected = catalogued.and_then(CatalogTrie::data_object);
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
        let mut trie_pages = tokio::task::spawn_blocking(move || {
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
        pages.append(&mut trie_pages);
    }
    Ok(OwnerEvents {
        table: job.table.clone(),
        owner: job.owner.clone(),
        owner_digest,
        pages,
        memory: Arc::clone(memory),
    })
}

/// Builds one planned derived job through its passive builder port and publishes the record through `publisher`, the
/// one build path of every derived kind: a database's [`DerivedLane`] runs it on its own task, and a domain worker runs
/// it against the fixed root a job request names (K-20, K-21).
///
/// Publishes only while `over` still matches the database's resolved view of the owner (X8''', X8''''); a build whose
/// view was superseded meanwhile publishes nothing and answers `None`. The catalog's decision on the publication is
/// returned, so the caller decides which outcomes it accepts.
pub async fn build_derived_job(
    job: &DerivedJob,
    builder: &dyn DerivedBuilder,
    snapshots: &dyn SnapshotSource,
    publisher: &dyn DerivedPublisher,
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> Result<Option<Decision>> {
    let snapshot = snapshots.snapshot();
    let base = snapshot.head()?.catalog().at();
    let entry = snapshot.table_catalog().require_entry(&job.table)?.clone();
    let view = HeldView::new(snapshot.clone());
    let read_ctx = ReadContext::foreground().with_held_view(view);
    let store = rtdb_unit_store::with_read_context(&store, &read_ctx);
    let owner_events = read_owner_events(job, &snapshot, &store, &memory, cancellation).await?;
    let stager = TempDirStager::new()?;
    let built = builder.build(job.declaration.as_ref(), &owner_events, &stager, cancellation).await?;

    // Publish only while `over` still matches this database's resolved view of the owner (X8''', X8'''').
    let current = snapshots.snapshot();
    let still_matches_view = job.tries.iter().all(|trie_key| {
        current.trie_catalog().trie(&job.table, trie_key)
            .is_some_and(|trie| trie.state == TrieState::Live && trie.owner_view() == job.owner_view)
    });
    if !still_matches_view {
        return Ok(None);
    }

    let descriptor = builder.descriptor();
    let build_id = BuildId::fresh();
    let (definition_ordinal, definition_version) = match job.origin {
        DerivedOrigin::Intrinsic => (BUILT_IN_ARTEFACT_ORDINAL, i64::from(descriptor.format.get())),
        DerivedOrigin::Declared { generation } => (generation as u32, generation as i64),
    };
    let read_pattern = match built.read {
        ReadPattern::Whole => 0u32,
        ReadPattern::Ranged => 1u32,
    };
    let record = ArtefactRecord {
        kind: Some(descriptor.id.to_string()),
        definition_ordinal: Some(definition_ordinal),
        encoding: Some(descriptor.format.to_string()),
        definition_version: Some(definition_version),
        stats: Some(built.receipt),
        file_size: Some(i64::try_from(built.object.length).map_err(crate::invalid)?),
        build_id: Some(build_id.as_bytes().to_vec()),
        owner_view: job.owner_view.as_wire().map(str::to_owned),
        format_generation: Some(descriptor.format.get()),
        read_pattern: Some(read_pattern),
        ..Default::default()
    };
    publish_derived_file(
        DerivedOutput::Unit(store.as_ref()),
        publisher,
        &TriePublication(snapshot.trie_catalog().as_ref()),
        &entry,
        base,
        &job.tries,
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
    use async_trait::async_trait;
    use rtdb_fold_persisted::{
        derived::{BuiltDerived, KindDescriptor, OwnerPolicy},
        catalog::TrieCatalog,
        catalog::TableCatalog,
    };
    use rtdb_format::{derived::FormatGeneration, trie::TrieConfig};
    use rtdb_value::timestamp::Timestamp;

    struct DummyBuilder(KindDescriptor);

    #[async_trait]
    impl DerivedBuilder for DummyBuilder {
        fn descriptor(&self) -> KindDescriptor { self.0.clone() }
        async fn build(&self, _: Option<&IndexDeclaration>, _: &OwnerEvents, stager: &dyn DerivedStager, _: &dyn rtdb_fold_persisted::derived::CancelCheck) -> Result<BuiltDerived> {
            let object = stager.stage_bytes(b"ok")?;
            Ok(BuiltDerived { object, read: ReadPattern::Whole, receipt: vec![1] })
        }
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    fn live_trie(key: &str) -> CatalogTrie {
        let mut trie = CatalogTrie::notification(key.parse().unwrap(), 100, None).unwrap();
        trie.state = TrieState::Live;
        trie
    }

    #[test]
    fn planner_interleaves_kinds_round_robin_and_puts_repairs_first() {
        let search_kind = KindId::literal("search");
        let declaration = IndexDeclaration {
            table: docs(),
            name: "body".into(),
            kind: search_kind.clone(),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation: 5,
            spec: Vec::new(),
        };
        let tables = TableCatalog::default()
            .with_seeded_table(docs(), Vec::new()).unwrap()
            .with_index_declaration(declaration).unwrap();
        let catalog = TrieCatalog::new(100).unwrap()
            .with_tries(docs(), [live_trie("l01-rc-b00"), live_trie("l01-rc-b01")], Timestamp(10)).unwrap();
        let value = PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        let mut builders: BTreeMap<KindId, Arc<dyn DerivedBuilder>> = BTreeMap::new();
        builders.insert(ENTITY_HISTORY_DESCRIPTOR.id, Arc::new(EntityHistoryBuilder));
        builders.insert(search_kind.clone(), Arc::new(DummyBuilder(KindDescriptor {
            id: search_kind.clone(),
            format: FormatGeneration::new(17).unwrap(),
            owner: OwnerPolicy::Trie,
        })));

        let repair_owner = ArtefactOwner::Trie("l01-rc-b01".parse().unwrap());
        let repairs = BTreeSet::from([(search_kind.clone(), docs(), repair_owner.clone())]);
        let mut cursor = 0usize;
        let jobs = plan_derived_jobs(&value, &builders, &repairs, &mut cursor);
        assert_eq!(jobs.len(), 4);
        assert_eq!(jobs[0].kind, ENTITY_HISTORY_DESCRIPTOR.id);
        assert_eq!(jobs[1].kind, search_kind);
        assert_eq!(jobs[1].owner, repair_owner);
        assert!(jobs[1].repair);
        assert_eq!(jobs[2].kind, ENTITY_HISTORY_DESCRIPTOR.id);
        assert_eq!(jobs[3].kind, search_kind);
        assert_eq!(cursor, 1);

        let rotated = plan_derived_jobs(&value, &builders, &BTreeSet::new(), &mut cursor);
        assert_eq!(rotated[0].kind, search_kind, "round-robin cursor rotates starting kind");
    }

    #[test]
    fn uncovered_records_retires_superseded_owner_view_format_and_dropped_declarations() {
        let search_kind = KindId::literal("search");
        let tables = TableCatalog::default().with_seeded_table(docs(), Vec::new()).unwrap();
        let key: TrieKey = "l01-rc-b00".parse().unwrap();
        let stale_view = ArtefactRecord {
            kind: Some(ENTITY_HISTORY_DESCRIPTOR.id.to_string()),
            definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
            encoding: Some("2".into()),
            definition_version: Some(2),
            format_generation: Some(ENTITY_HISTORY_DESCRIPTOR.format.get()),
            owner_view: Some("patched-other".into()),
            ..Default::default()
        };
        let dropped_search = ArtefactRecord {
            kind: Some(search_kind.to_string()),
            definition_ordinal: Some(5),
            encoding: Some("17".into()),
            definition_version: Some(5),
            format_generation: Some(17),
            ..Default::default()
        };
        let catalog = TrieCatalog::new(100).unwrap()
            .with_tries(docs(), [live_trie("l01-rc-b00")], Timestamp(10)).unwrap()
            .with_artefacts(&docs(), [(key.clone(), stale_view), (key, dropped_search)]);
        let value = PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        let mut builders: BTreeMap<KindId, Arc<dyn DerivedBuilder>> = BTreeMap::new();
        builders.insert(ENTITY_HISTORY_DESCRIPTOR.id, Arc::new(EntityHistoryBuilder));
        builders.insert(search_kind.clone(), Arc::new(DummyBuilder(KindDescriptor {
            id: search_kind,
            format: FormatGeneration::new(17).unwrap(),
            owner: OwnerPolicy::Trie,
        })));
        let retired = uncovered_records(&value, &builders);
        assert_eq!(retired.get(&docs()).map(Vec::len), Some(2));
    }
}
