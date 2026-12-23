//! The database's intrinsic entity-history build lane.
//!
//! The active lane observes snapshot advances and explicit drain requests.
//! It keeps one build per live trie and publishes only against the same owner view.

use rtdb_unit_store::unit_store::UnitStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::table_keys::{BUILT_IN_ARTEFACT_ORDINAL, TrieKey};
use rtdb_fold_persisted::PartitionValue;
use rtdb_catalog::{
    Decision, Retirement,
    derived::{
        DerivedPublisher, StagedDerived,
        entity_history::{DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR, EntityHistoryBuilder},
    },
    io::{publish_derived_file, read_event_page, retire_derived},
};
use rtdb_format::{
    derived::{BuildId, DerivedOrigin, KindId, OwnerView},
    entity_history as history_format,
};
use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_scratch::{ScratchFile, ScratchRegion};
use rtdb_unit_store::{HeldView, ReadContext, damaged::StoredKind};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::TableRef,
};
use tokio::sync::{Semaphore, mpsc, oneshot};
use logkeeper_contract::effects::{Monotonic, run_offloaded};
use tokio_util::sync::CancellationToken;

use crate::{
    CompactionFailure, CompactionObserver, LoggingCompactionObserver, SnapshotSource,
    driver::Completion,
    merge::{PrimaryData, RETAINED_INPUT_METADATA_BYTES, open_metadata, primary_data_budget},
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
    monotonic: Arc<dyn Monotonic>,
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
        monotonic: Arc<dyn Monotonic>,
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
            monotonic,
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
                        tracing::warn!(database = %self.database, code = %error.code.name, "Derived lane retirement failed");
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
                    let monotonic = Arc::clone(&self.monotonic);
                    let token = workers.clone();
                    running.push(async move {
                        let outcome = build_derived_job(&job, snapshots.as_ref(), publisher.as_ref(), store, memory, &monotonic, &token)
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
                biased;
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
            .filter(|trie| !trie.covers_derived(ENTITY_HISTORY_DESCRIPTOR.id, DerivedOrigin::Intrinsic, ENTITY_HISTORY_DESCRIPTOR.format))
            .map(|trie| DerivedJob { table: entry.table.clone(), trie: trie.key.clone(), owner_view: trie.owner_view() })
    }).collect()
}

/// Retires superseded intrinsic records and the retired SQL pack kinds.
pub fn uncovered_records(snapshot: &PartitionValue) -> BTreeMap<TableRef, Vec<Retirement>> {
    let mut retirements: BTreeMap<TableRef, BTreeSet<Retirement>> = BTreeMap::new();
    for entry in snapshot.table_catalog().entries() {
        for trie in snapshot.trie_catalog().iter_tries(&entry.table) {
            let resolved_view = trie.owner_view();
            for (record, object) in trie.derived_files() {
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
                retirements.entry(entry.table.clone()).or_default().insert(Retirement::File(object.name));
            }
        }
    }
    retirements.into_iter().map(|(table, set)| (table, set.into_iter().collect())).collect()
}

async fn stage_owner_history(
    job: &DerivedJob,
    snapshot: &PartitionValue,
    store: &Arc<UnitStore>,
    memory: &Arc<MemoryBudget>,
    monotonic: &Arc<dyn Monotonic>,
    cancellation: &CancellationToken,
) -> Result<(ScratchFile, Vec<u8>)> {
    let entry = snapshot.table_catalog().require_entry(&job.table)?;
    let trie_key = &job.trie;
    let owner_digest = history_format::owner(&entry.slug, trie_key);
    let catalog_entry = snapshot.trie_catalog().trie(&job.table, trie_key)
        .ok_or_else(|| crate::invalid("The intrinsic history job's trie is absent from its capture"))?;
    let key = catalog_entry.data_key();
    let of_data = |error| store.damaged_objects().found(&key, StoredKind::DataFile, error);
    let expected = catalog_entry.data_object();
    if let Some(expected) = &expected {
        store.prefetch_sealed(&key, expected).await.map_err(|error| of_data(error.into()))?;
    }
    let size = match expected.and_then(|expected| expected.length) {
        Some(length) => length,
        None => store.head(&key).await?.size,
    };
    let metadata_key = catalog_entry.metadata_key();
    let metadata_size = match catalog_entry.metadata_file_size {
        Some(length) => length,
        None => store.head(&metadata_key).await?.size,
    };
    // There is at most one plaintext copy of each input. Leave room for scratch sealing and its block framing.
    let scratch_limit = size.saturating_add(metadata_size).saturating_mul(2).saturating_add(1 << 20);
    let spill = ScratchRegion::in_directory(&std::env::temp_dir(), scratch_limit).map_err(crate::invalid)?;
    let metadata_object = catalog_entry.metadata_object()
        .ok_or_else(|| crate::invalid("The intrinsic history job's metadata object records no digest"))?;
    let metadata = open_metadata(
        store, &metadata_key, &metadata_object, &spill, metadata_size, memory,
        &memory.scope_with_limit(RETAINED_INPUT_METADATA_BYTES.min(memory.limit_bytes() / 8)), cancellation, None,
    ).await.map_err(|error| store.damaged_objects().found(&metadata_key, StoredKind::Metadata, error))?;
    let input = PrimaryData::cached(
        store, &key, expected.as_ref(), &spill, size,
        memory, &primary_data_budget(memory), cancellation, monotonic,
    ).await.map_err(of_data)?;
    let mem = Arc::clone(memory);
    let token = cancellation.clone();
    let work = move || {
        input.read(&mem, &token, |mut input| {
            input.hold_to(&metadata, &mem)?;
            let pages = (0..input.reader.page_count()).map(|page| {
                if token.is_cancelled() { return Err(crate::closed()); }
                Ok((u32::try_from(page).map_err(crate::invalid)?, read_event_page(&mut input.reader, page, &mem)?))
            });
            let output = ScratchRegion::new(u64::MAX).and_then(|region| region.create()).map_err(crate::invalid)?;
            let (output, receipt) = EntityHistoryBuilder.build(output, owner_digest, pages, &mem)?;
            let file = output.finish().map_err(crate::invalid)?;
            if token.is_cancelled() { return Err(crate::closed()); }
            Ok((file, receipt.encode()))
        })
    };
    // All that the build reads is the data file.
    run_offloaded(monotonic.as_ref(), work).await.map_err(of_data)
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
    monotonic: &Arc<dyn Monotonic>,
    cancellation: &CancellationToken,
) -> Result<Option<Decision>> {
    let snapshot = snapshots.snapshot();
    let base = snapshot.head()?.catalog().at();
    let entry = snapshot.table_catalog().require_entry(&job.table)?.clone();
    let view = HeldView::new(snapshot.clone());
    let read_ctx = ReadContext::foreground().with_held_view(view);
    let store = Arc::new(store.with_read_context(&read_ctx));
    let (file, receipt) = stage_owner_history(job, &snapshot, &store, &memory, monotonic, cancellation).await?;
    if rtdb_effects::buggify!("maintenance.derived.yield_before_publish", 150_000) {
        monotonic.yield_now().await;
    }

    // Publish only while `over` still matches this database's resolved view of the owner (X8''', X8'''').
    let current = snapshots.snapshot();
    let still_matches_view = current.trie_catalog().trie(&job.table, &job.trie)
        .is_some_and(|trie| trie.owner_view() == job.owner_view);
    if !still_matches_view {
        return Ok(None);
    }

    let descriptor = ENTITY_HISTORY_DESCRIPTOR;
    let build_id = BuildId::from_bytes(rtdb_effects::entropy::random_uuid_bytes());
    let record = ArtefactRecord {
        kind: Some(descriptor.id.to_string()),
        definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
        encoding: Some(descriptor.format.to_string()),
        definition_version: Some(i64::from(descriptor.format.get())),
        stats: Some(receipt),
        file_size: Some(i64::try_from(file.len()).map_err(crate::invalid)?),
        build_id: Some(build_id.as_bytes().to_vec()),
        owner_view: job.owner_view.as_wire().map(str::to_owned),
        format_generation: Some(descriptor.format.get()),
        read_pattern: Some(1),
        ..Default::default()
    };
    publish_derived_file(
        store.as_ref(),
        publisher,
        snapshot.trie_catalog().as_ref(),
        &entry,
        base,
        &job.trie,
        StagedDerived { file, record },
    ).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_catalog::{CatalogTrie, TableCatalog, TrieCatalog};
    use rtdb_format::{derived::IndexDeclaration, trie::TrieConfig};
    use rtdb_catalog::proto::publication;
    use rtdb_value::object::PhysicalObjectName;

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
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let name = |sequence| PhysicalObjectName { sequence, ..producer }.history_name();
        let object = |sequence| Some(publication::PhysicalObject {
            name: Some(name(sequence).into()), length: Some(100), ..Default::default()
        });
        let live = |key: &TrieKey, sequence, artefacts| CatalogTrie::published(&publication::File {
            data: object(sequence), metadata: object(sequence + 1), trie_key: Some(key.to_string()),
            artefacts, ..Default::default()
        }).unwrap();
        let derived = |sequence, record| publication::DerivedFile {
            object: object(sequence), metadata: Some(record), planned: None,
        };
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
        let covered_trie = live(&covered, 1, vec![derived(3, intrinsic)]);
        let uncovered_trie = live(&uncovered, 4, vec![derived(6, pack.clone()), derived(7, stale_intrinsic), derived(8, pack)]);
        let catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), [covered_trie, uncovered_trie]).unwrap();
        let value = PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        let jobs = plan_derived_jobs(&value);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].trie, uncovered);
        let retirements = uncovered_records(&value);
        assert_eq!(retirements[&table].iter().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([Retirement::File(name(6)), Retirement::File(name(7)), Retirement::File(name(8))]));
    }
}
