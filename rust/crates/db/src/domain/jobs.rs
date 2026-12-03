//! A domain worker's side of the job protocol (`rtdb_maintenance::jobs`), and the holder's planning and acceptance.
//!
//! A worker installs the root a request names from the store, read-only: it needs no log, since a job reads only the
//! files a root names. It plans the job again there and builds it with the compactor, or the artefact builder of the
//! domain's registered kinds, that a holder would run.
//!
//! For as long as it reads the root, the job holds a ledger session lease on the root and the key generations it
//! names, renewed before it expires. A lease it cannot renew abandons the job, whose outputs no root then reaches.

use std::sync::{Arc, Mutex};

use rtdb_format::{PublishRecord, keys::CURRENT_STORAGE_VERSION};
use rtdb_index::{
    LiveIndex, PartitionValue, catalog::{BoundedCatalog, Decision, root_name},
    head::HeadState,
};
use rtdb_maintenance::{
    ArtefactBuilder, ArtefactDatabase, ArtefactSource, CompactionExecutor, MergeConfig, SegmentCompactor, SnapshotSource,
    available_artefact_jobs, available_jobs_erasing, retired_artefacts, rewrite,
    jobs::{JobBuilder, JobKind, JobReply, JobRequest, JobRoot, offered_compaction},
};
use rtdb_storage::{HeldView, IoRegion, reclaim::key_ledger::{LeasedRoot, SessionLease}};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, StorageEpoch, Timestamp, TransactionKey, TxId, kernel::{Incarnation, KeyName, ObjectName, ObjectRef, Pos},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DomainStorage, disposed, registered_root};
use crate::MultiDatabase;

/// How long one grant of a job's lease lasts; the job renews it every third of that.
pub(super) const LEASE_MICROS: i64 = 60_000_000;

/// A fixed partition: the files of the root a job was planned at.
struct AtRoot(Arc<PartitionValue>);
impl SnapshotSource for AtRoot {
    fn snapshot(&self) -> Arc<PartitionValue> { Arc::clone(&self.0) }
}

/// Takes a builder's first publication as the job's result instead of appending it, and stops the build there: the
/// holder decides it, and whatever the builder would have published next depends on that decision.
struct Captured { record: Mutex<Option<PublishRecord>>, stop: CancellationToken }

#[async_trait::async_trait]
impl rtdb_index::DerivedPublisher for Captured {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
        let mut captured = self.record.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if captured.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Interrupted, "rtdb.jobs/captured", "The job has its publication"));
        }
        *captured = Some(record);
        self.stop.cancel();
        Ok(Decision::Applied)
    }
}

impl Captured {
    fn new(cancellation: &CancellationToken) -> Self { Self { record: Mutex::new(None), stop: cancellation.child_token() } }

    /// The captured publication, whatever the builder made of its interruption after it.
    fn take(self, built: Result<()>) -> Result<Option<PublishRecord>> {
        match (self.record.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner), built) {
            (Some(record), _) => Ok(Some(record)),
            (None, Ok(())) => Ok(None),
            (None, Err(error)) => Err(error),
        }
    }
}

impl DomainStorage {
    /// The catalog `root` of `inc` names, or `None` once collection has removed it.
    async fn root_catalog(&self, inc: Uuid, root: JobRoot) -> Result<Option<Arc<BoundedCatalog>>> {
        if disposed(self.store.as_ref(), inc).await? { return Ok(None); }
        let name = root_name(crate::head::incarnation(inc), Pos(root.through));
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, &self.store, cache).await {
            Ok(catalog) => Ok(Some(Arc::new(catalog))),
            Err(error) if error.category == AnomalyCategory::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The compactions `root` of `inc` offers, as requests a worker can build.
    pub async fn compaction_requests(&self, inc: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(Vec::new()); };
        let erasures = Arc::new(self.erasures(inc, &catalog)?) as Arc<dyn rtdb_maintenance::ErasedSource>;
        Ok(available_jobs_erasing(&catalog, &erasures, root.compaction_horizon()).await?.iter()
            .map(|job| JobRequest::compaction(*inc.as_bytes(), root, job)).collect())
    }

    /// The rewrites `root` of `inc` offers while its files are sealed under a generation other than the root's, the
    /// lowest first, a bounded batch per table.
    pub async fn rewrite_requests(&self, inc: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(Vec::new()); };
        let current = KeyName { domain: crate::head::incarnation(inc), generation: root.generation };
        Ok(rewrite::available_rewrites(&catalog, current).await?.into_iter().map(|(table, files)| JobRequest {
            incarnation: *inc.as_bytes(), root,
            job: JobKind::Rewrite { table, files: files.into_iter().map(|name| (name.incarnation.0, name.seq)).collect() },
        }).collect())
    }

    async fn build_rewrite(
        &self, inc: Uuid, root: JobRoot, table: &rtdb_types::TableRef, files: &[([u8; 32], u64)], cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        let files: Vec<ObjectName> = files.iter().map(|(incarnation, seq)| ObjectName { incarnation: Incarnation(*incarnation), seq: *seq }).collect();
        rewrite::rewrite(&catalog, &self.sealing(inc, root), table, &files, Pos(root.through), cancellation).await
    }

    /// The partition `root` of `inc` names, with `tables` resident, or `None` once collection has removed the root.
    async fn root_partition(&self, inc: Uuid, root: JobRoot, tables: Option<&[rtdb_types::TableRef]>) -> Result<Option<Arc<PartitionValue>>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        let meta = catalog.fold_meta()?
            .ok_or_else(|| Anomaly::fault("rtdb.jobs/root-meta", "The job's root records no fold metadata"))?;
        let all = catalog.tables().cloned().collect::<Vec<_>>();
        let head = HeadState::from_parts(catalog.as_ref().clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()))?
            .make_resident(tables.unwrap_or(&all)).await?;
        let flushed = TransactionKey {
            tx_id: TxId(i64::try_from(root.through).map_err(|_| Anomaly::incorrect("rtdb.jobs/root", "The root position overflows"))?),
            system_time: head.cut().system_time,
        };
        Ok(Some(Arc::new(PartitionValue::loaded(head.snapshot.trie_catalog().clone(), head.snapshot.table_catalog().clone(),
            Some(flushed), TrieConfig::default()))))
    }

    async fn build_compaction(
        &self, inc: Uuid, root: JobRoot, table: &rtdb_types::TableRef, output: &str, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        let erasures = Arc::new(self.erasures(inc, &catalog)?) as Arc<dyn rtdb_maintenance::ErasedSource>;
        let Some(job) = offered_compaction(&catalog, &erasures, table, output, root.compaction_horizon()).await? else { return Ok(None); };
        let Some(value) = self.root_partition(inc, root, Some(std::slice::from_ref(table))).await? else { return Ok(None); };
        let compactor = SegmentCompactor::new(self.sealing(inc, root), Arc::new(AtRoot(value)),
            Arc::clone(&self.options.memory), CURRENT_STORAGE_VERSION, StorageEpoch(0), MergeConfig::default())?;
        compactor.execute(&job, cancellation).await.map(Some)
    }

    /// The erases `inc`'s erasure rewrites of `catalog` mask, from its notices and those of the ancestors it records.
    pub(crate) fn erasures(&self, inc: Uuid, catalog: &BoundedCatalog) -> Result<crate::multi::notices::NoticeErasures> {
        let ancestors = catalog.fold_meta()?.map(|meta| meta.ancestors().to_vec()).unwrap_or_default();
        Ok(crate::multi::notices::NoticeErasures { store: Arc::clone(&self.store), domain: self.domain.as_str().to_owned(), inc, ancestors })
    }

    /// The store a job of `inc` planned at `root` seals its outputs through.
    fn sealing(&self, inc: Uuid, root: JobRoot) -> Arc<dyn rtdb_storage::ObjectStore> {
        let tag = super::tags::TenureTag::new(Arc::clone(&self.store), inc, Some(root.epoch));
        self.units.sealing(KeyName { domain: crate::head::incarnation(inc), generation: root.generation }, tag)
    }

    /// One builder of each artefact kind the domain registers, for database `inc`, sealing what it builds as a job
    /// planned at `root` does.
    fn artefact_builders(&self, inc: Uuid, root: JobRoot) -> Result<Vec<(String, Arc<dyn ArtefactBuilder>)>> {
        self.options.artefact_kinds.iter().map(|kind| {
            let builder = kind.builder(ArtefactDatabase {
                name: inc.to_string(), store: self.sealing(inc, root), storage: Arc::clone(&self.buffers),
                memory: Arc::clone(&self.options.memory), history: None, clock: Arc::clone(&self.options.clock),
            })?;
            Ok((kind.name().to_owned(), builder))
        }).collect()
    }

    /// The artefact builds and passes `root` of `inc` offers, as requests a worker can build.
    pub async fn artefact_requests(&self, inc: Uuid, root: JobRoot, cancellation: &CancellationToken) -> Result<Vec<JobRequest>> {
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(Vec::new()); };
        let mut requests = Vec::new();
        for (kind, builder) in self.artefact_builders(inc, root)? {
            let mut jobs = builder.repairs(&value, cancellation).await?;
            jobs.extend(available_artefact_jobs(value.trie_catalog(), &builder.definitions(&value, cancellation).await?));
            requests.extend(jobs.iter().map(|job| JobRequest::artefact(*inc.as_bytes(), root, job)));
            requests.push(JobRequest { incarnation: *inc.as_bytes(), root, job: JobKind::Pass { kind } });
        }
        Ok(requests)
    }

    /// Retires, through `publisher`, every derived file whose definition version has left force at `root` of `inc`.
    /// A retirement builds nothing, so the holder publishes it itself.
    pub async fn retire_artefacts(&self, inc: Uuid, root: JobRoot, publisher: &dyn rtdb_index::DerivedPublisher,
        cancellation: &CancellationToken) -> Result<()>
    {
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(()); };
        let base = value.head()?.catalog.at();
        let basis = value.snapshot().tx_basis().map_or(i64::MIN, |basis| basis.tx_id.0);
        for (kind, builder) in self.artefact_builders(inc, root)? {
            let definitions = builder.retained_definitions(&builder.definitions(&value, cancellation).await?);
            for table in value.snapshot().tables() {
                let mut records = retired_artefacts(value.trie_catalog(), &table, &kind, &definitions, basis);
                records.retain(|(_, record)| !builder.retire_with_owner(record));
                let retirements = records.iter().filter_map(|(_, record)| rtdb_format::Retirement::of(record))
                    .collect::<std::collections::BTreeSet<_>>();
                if !retirements.is_empty() {
                    rtdb_index::retire_derived(publisher, &table, base, retirements.into_iter().collect()).await?;
                }
            }
        }
        Ok(())
    }

    async fn build_artefact(&self, inc: Uuid, root: JobRoot, job: &JobKind, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        let JobKind::Artefact { table, kind, .. } = job else { return Ok(None); };
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(None); };
        let Some((_, builder)) = self.artefact_builders(inc, root)?.into_iter().find(|(name, _)| name == kind) else {
            return Err(unregistered(kind));
        };
        let mut jobs = builder.repairs(&value, cancellation).await?;
        jobs.extend(available_artefact_jobs(value.trie_catalog(), &builder.definitions(&value, cancellation).await?));
        let Some(artefact) = jobs.into_iter().find(|offered| &offered.definition.table == table && job.names_artefact(offered)) else {
            return Ok(None);
        };
        let base = value.head()?.catalog.at();
        let captured = Captured::new(cancellation);
        let view = HeldView::catalog(self.store.as_ref(), Arc::clone(&value), value.snapshot().catalog_cut()).await?;
        let built = IoRegion::reading(view, builder.build_derived(&artefact, ArtefactSource::Stored, &value, base, &captured, &captured.stop)).await;
        captured.take(built.map(drop))
    }

    async fn build_pass(&self, inc: Uuid, root: JobRoot, kind: &str, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(None); };
        let Some((_, builder)) = self.artefact_builders(inc, root)?.into_iter().find(|(name, _)| name == kind) else {
            return Err(unregistered(kind));
        };
        let captured = Captured::new(cancellation);
        let built = builder.maintain_independent(&AtRoot(value), &captured, (CURRENT_STORAGE_VERSION, StorageEpoch(0)), &captured.stop).await;
        captured.take(built)
    }
}

fn unregistered(kind: &str) -> Anomaly {
    Anomaly::unsupported("rtdb.jobs/kind-unregistered", format!("This domain registers no {kind} artefact builder"))
}

/// The domain's worker: builds every request against the root it names.
pub(crate) struct DomainJobs<'a>(pub(crate) &'a DomainStorage);

#[async_trait::async_trait]
impl JobBuilder for DomainJobs<'_> {
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        let inc = Uuid::from_bytes(request.incarnation);
        let storage = self.0;
        let root = request.root;
        let Some(keys) = registered_root(storage.store.as_ref(), inc, root.through, root.digest).await? else { return Ok(None) };
        let session = *Uuid::new_v4().as_bytes();
        storage.lease_session(inc, session, storage.job_lease(inc, root, &keys)).await?;
        // A root unregistered before the lease landed may already be collected.
        let built = if registered_root(storage.store.as_ref(), inc, root.through, root.digest).await?.is_none() {
            Ok(None)
        } else {
            let renewed = async {
                loop {
                    tokio::time::sleep(std::time::Duration::from_micros((LEASE_MICROS / 3) as u64)).await;
                    if let Err(error) = storage.lease_session(inc, session, storage.job_lease(inc, root, &keys)).await {
                        return error;
                    }
                }
            };
            tokio::select! {
                built = storage.build_job(inc, root, &request.job, cancellation) => built,
                error = renewed => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.jobs/lease-lost",
                    format!("The job's lease on its root could not be renewed: {}", error.message.as_deref().unwrap_or(&error.code)))),
            }
        };
        if let Err(error) = storage.end_session(inc, session).await {
            tracing::warn!(code = %error.code, "A job's lease could not be ended; it lapses at its expiry");
        }
        built
    }
}

impl DomainStorage {
    async fn build_job(&self, inc: Uuid, root: JobRoot, job: &JobKind, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        match job {
            JobKind::Compaction { table, output } => self.build_compaction(inc, root, table, output, cancellation).await,
            JobKind::Artefact { .. } => self.build_artefact(inc, root, job, cancellation).await,
            JobKind::Pass { kind } => self.build_pass(inc, root, kind, cancellation).await,
            JobKind::Rewrite { table, files } => self.build_rewrite(inc, root, table, files, cancellation).await,
        }
    }

    fn job_lease(&self, inc: Uuid, root: JobRoot, keys: &[KeyName]) -> SessionLease {
        SessionLease {
            expires: Timestamp((self.options.clock)().0.saturating_add(LEASE_MICROS)),
            roots: [LeasedRoot { inc, through: root.through, digest: root.digest }].into(),
            keys: keys.iter().copied().collect(),
        }
    }
}

impl MultiDatabase {
    /// The root a holder plans jobs at: its newest announced one.
    pub fn job_root(&self) -> Option<JobRoot> {
        let tenure = self.tenure?;
        self.state().newest_root()
            .map(|root| JobRoot {
                through: root.announce.through.0, digest: root.announce.root, generation: self.state().generation,
                horizon: self.state().compaction_horizon(), epoch: tenure.epoch.0,
            })
    }

    /// Decides a worker's reply and appends it through the write pipeline when the catalog applies it.
    /// A stale job's decision (`AlreadyApplied`, `InputNotLive`) is its outcome; a job no longer offered has none.
    pub async fn accept_job(&mut self, reply: JobReply) -> Result<Option<Decision>> {
        match reply {
            JobReply::Built(record) => {
                let decision = self.publish_derived(record).await?;
                // A compaction that rewrote a fork ancestor's last capped file drops its caps; a failure here
                // leaves that to the next job or reclaim pass, and does not undo the publication.
                if decision == Decision::Applied
                    && let Err(error) = self.settle_fork_caps().await
                {
                    tracing::warn!(code = %error.code, "A fork's materialization could not be recorded");
                }
                Ok(Some(decision))
            }
            JobReply::NotOffered => Ok(None),
        }
    }
}
