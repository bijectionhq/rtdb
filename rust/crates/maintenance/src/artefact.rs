mod planning;

pub use planning::{available_artefact_jobs, retired_artefacts, stray_artefacts};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rtdb_format::log::proto::ArtefactRecord;
use rtdb_columnar::object_keys::{ArtefactId, TrieKey};
use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::derived::{ArtefactBuilder, ArtefactPublisher, SnapshotSource};
use rtdb_fold_persisted::derived::{ArtefactDefinition, ArtefactJob, ArtefactSource};
use rtdb_unit_store::{HeldView, IoRegion, ObjectStore};
use rtdb_store::key::ObjectKey;
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef}, rtdb_budget::position::{StorageEpoch, StorageVersion}};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{CompactionFailure, CompactionObserver, LoggingCompactionObserver};
use crate::driver::Completion;

/// Drops every derived file of the definition versions `records` were built for, which have left force, from the table's live tries.
async fn retire_derived(publisher: &dyn ArtefactPublisher, entry: &rtdb_format::catalog::entry::TableEntry, base: rtdb_value::coord::Version, records: &[(TrieKey, ArtefactRecord)]) -> Result<()> {
    let table = &entry.table;
    let retirements = records.iter().map(|(_, record)| rtdb_format::Retirement::of(record).ok_or_else(|| Anomaly::fault(
        "rtdb.maintenance/derived-version-invalid", format!("A derived file of {table} names a negative definition version"))))
        .collect::<Result<BTreeSet<_>>>()?;
    match rtdb_fold_persisted::io::retire_derived(publisher, entry, base, retirements.into_iter().collect()).await? {
        Decision::Applied | Decision::AlreadyApplied | Decision::TableRetired => Ok(()),
        refused => Err(Anomaly::fault("rtdb.maintenance/derived-refused", format!("The catalog refused a derived retirement: {refused:?}"))),
    }
}

/// Builds `job` over the snapshot's published tries and records it as a derived publication.
/// A job whose input was superseded meanwhile is no longer wanted: the next look plans it on the trie that replaced it.
/// Nor is one over data an erase has since tainted: the next look plans it on the erasure rewrite's output.
async fn build_published(job: &ArtefactJob, builder: &dyn ArtefactBuilder<PartitionValue>,
    snapshots: &dyn SnapshotSource<PartitionValue>, publisher: &dyn rtdb_fold_persisted::derived::DerivedPublisher, cancellation: &CancellationToken,
) -> Result<()> {
    let snapshot = snapshots.snapshot();
    let base = snapshot.head()?.catalog.at();
    let view = HeldView::new(snapshot.clone());
    let decision = IoRegion::reading(view, builder.build_derived(job, ArtefactSource::Stored, &snapshot, base, publisher, cancellation)).await?;
    match decision {
        Decision::Applied | Decision::AlreadyApplied | Decision::InputNotLive(_) | Decision::TableRetired
            | Decision::ErasedSincePlan(_) | Decision::TaintedInput { .. } => Ok(()),
        refused => Err(Anomaly::fault("rtdb.maintenance/derived-refused", format!("The catalog refused a derived publication: {refused:?}"))),
    }
}

#[derive(Clone)]
pub struct ArtefactHandle { signals: mpsc::Sender<()>, requests: mpsc::Sender<Completion>, capacity: Arc<Semaphore> }

impl ArtefactHandle {
    pub fn signal_block(&self) { let _ = self.signals.try_send(()); }
    /// Returns once every available job has been built and published, or with the first failure.
    pub async fn build_all(&self) -> Result<()> {
        let permit = Arc::clone(&self.capacity).acquire_owned().await.map_err(|_| crate::closed())?;
        let (send, receive) = oneshot::channel();
        self.requests.send(Completion { reply: send, _permit: permit }).await.map_err(|_| crate::closed())?;
        receive.await.map_err(|_| crate::closed())?
    }
}

pub struct ArtefactDriver {
    snapshots: Arc<dyn SnapshotSource<PartitionValue>>,
    builder: Arc<dyn ArtefactBuilder<PartitionValue>>,
    publisher: Arc<dyn ArtefactPublisher>,
    observer: Arc<dyn CompactionObserver>,
    storage: (StorageVersion, StorageEpoch),
    parallelism: usize,
    automatic: bool,
    signals: mpsc::Receiver<()>,
    requests: mpsc::Receiver<Completion>,
    retirement: Retirement,
}

/// How the lane retires its kind's artefacts; `looked` is `None` until its first look, which covers every table.
struct Retirement { kind: String, store: Arc<dyn ObjectStore>, publisher: Arc<dyn ArtefactPublisher>, looked: Option<BTreeMap<TableRef, BTreeSet<(ArtefactId, i64)>>>, again: BTreeSet<TableRef> }

impl Retirement {
    /// Retires the artefacts of every table whose definitions changed since the last look or that is to be looked at again, or of every table on the first look.
    async fn retire(&mut self, snapshot: &PartitionValue, definitions: &[ArtefactDefinition], builder: &dyn ArtefactBuilder<PartitionValue>) -> Result<()> {
        let mut current: BTreeMap<TableRef, BTreeSet<(ArtefactId, i64)>> = BTreeMap::new();
        for definition in definitions { current.entry(definition.table.clone()).or_default().insert((definition.id.clone(), definition.version)); }
        let base = snapshot.head()?.catalog.at();
        let snapshot = snapshot.snapshot();
        let tables: BTreeSet<TableRef> = match &self.looked {
            None => snapshot.tables(),
            Some(looked) => looked.keys().chain(current.keys()).filter(|table| looked.get(*table) != current.get(*table)).chain(&self.again).cloned().collect(),
        };
        self.again.clear();
        let basis = snapshot.tx_basis().map_or(i64::MIN, |basis| basis.tx_id.0);
        let mut looked = self.looked.take().unwrap_or_default();
        let mut first_error = None;
        for table in tables {
            let Some(entry) = snapshot.table_entry(&table) else { continue };
            let outcome: Result<()> = async {
                let mut records = retired_artefacts(snapshot.trie_catalog(), &table, &self.kind, definitions, basis);
                records.retain(|(_, record)| !builder.retire_with_owner(record));
                if !records.is_empty() { retire_derived(self.publisher.as_ref(), entry, base, &records).await?; }
                let prefix = ObjectKey::new(entry.slug.artefacts_prefix()).map_err(crate::invalid)?;
                let listed = self.store.list(Some(&prefix)).await.map_err(crate::invalid)?;
                for key in stray_artefacts(snapshot.trie_catalog(), &table, &entry.slug, &self.kind, definitions, basis, listed.iter().map(|object| &object.key)) {
                    self.store.delete(&key).await.map_err(crate::invalid)?;
                }
                Ok(())
            }.await;
            if let Err(error) = outcome {
                self.again.insert(table.clone());
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            match current.get(&table) { Some(definitions) => { looked.insert(table, definitions.clone()); } None => { looked.remove(&table); } }
        }
        self.looked = Some(looked);
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl ArtefactDriver {
    /// `kind` names the builder's artefacts under `store`, where the lane deletes those whose definitions are retired.
    pub fn new(snapshots: Arc<dyn SnapshotSource<PartitionValue>>, builder: Arc<dyn ArtefactBuilder<PartitionValue>>, publisher: Arc<dyn ArtefactPublisher>, storage: (StorageVersion, StorageEpoch),
        kind: &str, store: Arc<dyn ObjectStore>, parallelism: usize, request_capacity: usize, automatic: bool) -> Result<(Self, ArtefactHandle)> {
        if parallelism == 0 || request_capacity == 0 { return Err(crate::invalid("Artefact lane concurrency and request capacity must be positive")); }
        let (signals, signal_receiver) = mpsc::channel(1);
        let (requests, request_receiver) = mpsc::channel(request_capacity);
        let retirement = Retirement { kind: kind.to_string(), store, publisher: Arc::clone(&publisher), looked: None, again: BTreeSet::new() };
        Ok((Self { snapshots, builder, publisher, observer: Arc::new(LoggingCompactionObserver), storage, parallelism, automatic, signals: signal_receiver, requests: request_receiver, retirement },
            ArtefactHandle { signals, requests, capacity: Arc::new(Semaphore::new(request_capacity)) }))
    }

    pub fn with_observer(mut self, observer: Arc<dyn CompactionObserver>) -> Self { self.observer = observer; self }

    fn report_failure(&self, job: &ArtefactJob, error: &Anomaly) {
        if error.code == "rtdb.maintenance/closed" || error.category == AnomalyCategory::Interrupted { return; }
        self.observer.failed(&CompactionFailure::new(&job.definition.table, &job.first_trie(), error));
    }

    /// Artefacts are retired only while no job runs, since a running job may be uploading an object its definition no longer wants.
    async fn available(&mut self, cancellation: &CancellationToken, idle: bool) -> Result<Vec<ArtefactJob>> {
        if idle { self.builder.maintain_independent(self.snapshots.as_ref(), self.publisher.as_ref(), self.storage, cancellation).await?; }
        let snapshot = self.snapshots.snapshot();
        let mut jobs = self.builder.repairs(&snapshot, cancellation).await?;
        let definitions = self.builder.definitions(&snapshot, cancellation).await?;
        if idle { self.retirement.retire(&snapshot, &self.builder.retained_definitions(&definitions), self.builder.as_ref()).await?; }
        jobs.extend(available_artefact_jobs(snapshot.trie_catalog(), &definitions));
        Ok(jobs)
    }

    /// The owner must cancel and join this run before releasing its storage or publication capabilities.
    pub async fn run(mut self, cancellation: CancellationToken) -> Result<()> {
        let workers = cancellation.child_token();
        let mut running: FuturesUnordered<BoxFuture<'static, (ArtefactJob, Result<()>)>> = FuturesUnordered::new();
        let mut active = BTreeSet::new();
        let mut failed: BTreeMap<ArtefactJob, Anomaly> = BTreeMap::new();
        let mut pending: Vec<Completion> = Vec::new();
        let builder = Arc::clone(&self.builder);
        let outcome = loop {
            if cancellation.is_cancelled() { break Ok(()); }
            let jobs = if self.automatic || !pending.is_empty() {
                match self.available(&cancellation, running.is_empty()).await {
                    Ok(jobs) => jobs,
                    Err(error) => {
                        for request in pending.drain(..) { let _ = request.send(Err(error.clone())); }
                        Vec::new()
                    }
                }
            } else { Vec::new() };
            for job in jobs {
                if running.len() == self.parallelism { break; }
                if active.contains(&job) || failed.contains_key(&job) { continue; }
                active.insert(job.clone());
                let (builder, publisher, snapshots, token) = (Arc::clone(&self.builder), Arc::clone(&self.publisher), Arc::clone(&self.snapshots), workers.clone());
                running.push(async move {
                    let result = tokio::select! {
                        biased;
                        _ = token.cancelled() => Err(crate::closed()),
                        result = build_published(&job, builder.as_ref(), snapshots.as_ref(), publisher.as_ref(), &token) => result,
                    };
                    (job, result)
                }.boxed());
            }
            if running.is_empty() {
                let result = failed.values().next().cloned().map_or(Ok(()), Err);
                for request in pending.drain(..) { let _ = request.send(result.clone()); }
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break Ok(()),
                Some((job, result)) = running.next(), if !running.is_empty() => {
                    active.remove(&job);
                    // A job that failed after uploading leaves an object only another look at its table finds.
                    if let Err(error) = result { self.report_failure(&job, &error); self.retirement.again.insert(job.definition.table.clone()); failed.insert(job, error); }
                }
                Some(request) = self.requests.recv() => pending.push(request),
                // A new block may have healed whatever failed, so failed jobs become eligible again.
                Some(()) = self.signals.recv() => failed.clear(),
                () = builder.wait_for_work(), if self.automatic => (),
                else => break Ok(()),
            }
        };
        self.requests.close();
        self.signals.close();
        workers.cancel();
        while let Some((job, result)) = running.next().await {
            if let Err(error) = result { self.report_failure(&job, &error); }
        }
        while let Ok(request) = self.requests.try_recv() { pending.push(request); }
        let error = outcome.as_ref().err().cloned().unwrap_or_else(crate::closed);
        for request in pending { let _ = request.send(Err(error.clone())); }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rtdb_fold_persisted::derived::DerivedPublisher;
    use rtdb_format::PublishRecord;
    use rtdb_value::coord::Version;

    struct NoopPublisher;

    #[async_trait]
    impl ArtefactPublisher for NoopPublisher {
        async fn publish_derived(&self, _: PublishRecord) -> Result<Decision> { Ok(Decision::Applied) }
    }

    struct NoopBuilder;

    #[async_trait]
    impl ArtefactBuilder<PartitionValue> for NoopBuilder {
        async fn definitions(&self, _: &Arc<PartitionValue>, _: &CancellationToken) -> Result<Vec<ArtefactDefinition>> { Ok(Vec::new()) }
        async fn build_derived(&self, _: &ArtefactJob, _: ArtefactSource<'_>, _: &Arc<PartitionValue>, _: Version, _: &dyn DerivedPublisher, _: &CancellationToken) -> Result<Decision> {
            Ok(Decision::Applied)
        }
    }

    #[tokio::test]
    async fn artefact_retirement_propagates_missing_head_errors() {
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let mut retirement = Retirement {
            kind: "search".into(),
            store,
            publisher: Arc::new(NoopPublisher),
            looked: None,
            again: BTreeSet::new(),
        };
        let unheaded = PartitionValue::empty(rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys());
        assert!(retirement.retire(&unheaded, &[], &NoopBuilder).await.is_err());
    }
}
