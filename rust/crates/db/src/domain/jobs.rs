//! A domain worker's side of the job protocol (`rtdb_maintenance::jobs`), and the writer's planning and acceptance.
//!
//! A worker installs the root a request names from the store, read-only: it needs no log, since a job reads only the
//! files a root names. It plans the job again there and builds it with the compactor, or the artefact builder of the
//! domain's registered kinds, that a writer would run.
//!
//! A job whose root is collected while it reads fails on the missing file, and the writer plans it again at a newer
//! root; outputs it uploaded are reached by no root, and collection takes them once their tenure ends.
//!
//! Each job's output is a publication of its own, sealed under a new keyring of the root's fork family; the worker
//! records the output's object names in that keyring before it hands the `Publish` to the writer.

use std::sync::{Arc, Mutex};

use rtdb_format::{PublishRecord, keys::CURRENT_STORAGE_VERSION};
use rtdb_index::{
    LiveIndex, PartitionValue, catalog::{BoundedCatalog, Decision, root_name},
    head::HeadState,
};
use rtdb_maintenance::{
    ArtefactBuilder, ArtefactDatabase, ArtefactSource, CompactionExecutor, MergeConfig, ScopedErase, SegmentCompactor, SnapshotSource,
    available_artefact_jobs, available_jobs_erasing, retired_artefacts,
    jobs::{JobBuilder, JobKind, JobReply, JobRequest, JobRoot, LedgerMark, offered_compaction},
};
use rtdb_storage::{HeldView, IoRegion, ObjectStore, sealing::keyrings::PublicationKeys};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, StorageEpoch, Timestamp, TransactionKey, TxId, kernel::{LineageId, ObjectRef, Pos},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DomainStorage, disposed, registered_root};
use crate::MultiDatabase;

/// One job output's publication: its keyring, and the store that seals the output under it, tagged with the tenure the
/// job was planned under.
struct JobPublication {
    keys: Arc<PublicationKeys>,
    store: Arc<dyn ObjectStore>,
}

/// A fixed partition: the files of the root a job was planned at.
pub(super) struct AtRoot(pub(super) Arc<PartitionValue>);
impl SnapshotSource for AtRoot {
    fn snapshot(&self) -> Arc<PartitionValue> { Arc::clone(&self.0) }
}

/// Takes a builder's first publication as the job's result instead of appending it, and stops the build there: the
/// writer decides it, and whatever the builder would have published next depends on that decision.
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
        let names = self.object_names(inc).await?;
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, &self.store, names, cache).await {
            Ok(catalog) => Ok(Some(Arc::new(catalog))),
            Err(error) if error.category == AnomalyCategory::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The compactions `root` of `inc` offers, as requests a worker can build, each recording the erase ledgers of
    /// `inc`'s lineage chain as they stand now.
    pub async fn compaction_requests(&self, inc: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(Vec::new()); };
        let ledger = self.ledger_mark(inc, &catalog).await?;
        let erasures = Arc::new(self.erasures(inc, &catalog)?) as Arc<dyn rtdb_maintenance::ErasedSource>;
        Ok(available_jobs_erasing(&catalog, &erasures, root.compaction_horizon()).await?.iter()
            .map(|job| JobRequest::compaction(*inc.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// `inc` and every database whose erase reaches it, from the ancestors `catalog`'s fold records and the declared
    /// losses: each ancestor's ledger is read whole, its entries after the fork included, since they still cover `inc`.
    pub(crate) async fn lineage_chain(&self, inc: Uuid, catalog: &BoundedCatalog) -> Result<Vec<Uuid>> {
        let ancestors = catalog.fold_meta()?.map(|meta| meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.incarnation)).collect()).unwrap_or_default();
        self.chain_of(inc, ancestors).await
    }

    /// `inc` followed by its lineage chain through `ancestors`, nearest first, losses included.
    pub(crate) async fn chain_of(&self, inc: Uuid, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> {
        let lost = super::loss_links(self.store.as_ref(), std::iter::once(inc).chain(ancestors.iter().copied())).await?;
        Ok(std::iter::once(inc).chain(super::erasure::through_losses(inc, ancestors, &lost)).collect())
    }

    /// The erase ledgers of `inc`'s lineage chain as they stand now.
    async fn ledger_mark(&self, inc: Uuid, catalog: &BoundedCatalog) -> Result<LedgerMark> {
        super::erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &self.lineage_chain(inc, catalog).await?).await
    }

    /// Whether some erase ledger of `inc`'s lineage chain holds an entry newer than `request` was planned with, so that
    /// its result may carry versions that entry erases into a new object.
    pub(crate) async fn ledger_overtook(&self, request: &JobRequest) -> Result<bool> {
        let inc = Uuid::from_bytes(request.incarnation);
        let Some(catalog) = self.root_catalog(inc, request.root).await? else { return Ok(false) };
        let chain = self.lineage_chain(inc, &catalog).await?;
        super::erase_ledger::overtaken(self.store.as_ref(), self.domain.as_str(), &chain, &request.ledger).await
    }

    /// Every erase of `inc`'s lineage chain through `ledger`, as the scoped erases of each table a merge drops by
    /// system time.
    async fn scoped_erases(&self, inc: Uuid, catalog: &BoundedCatalog, ledger: &LedgerMark, table: &rtdb_types::TableRef)
        -> Result<Vec<ScopedErase>>
    {
        let chain = self.lineage_chain(inc, catalog).await?;
        let erased = super::erase_ledger::chain_erasures(self.store.as_ref(), self.domain.as_str(), &chain, ledger, self.options.erase_ledger_bytes).await?;
        Ok(erased.by_t_e(table).into_iter().map(|(t_e, iids)| ScopedErase { t_e, iids: Arc::new(iids) }).collect())
    }

    /// The fork family `root` of `inc` belongs to, or `None` once collection has removed the root.
    async fn root_lineage(&self, inc: Uuid, root: JobRoot) -> Result<Option<LineageId>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        let meta = catalog.fold_meta()?
            .ok_or_else(|| Anomaly::fault("rtdb.jobs/root-meta", "The job's root records no fold metadata"))?;
        Ok(Some(meta.lineage()))
    }

    /// The partition `root` of `inc` names, with `tables` resident, or `None` once collection has removed the root.
    async fn root_partition(&self, inc: Uuid, root: JobRoot, tables: Option<&[rtdb_types::TableRef]>) -> Result<Option<Arc<PartitionValue>>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        partition_of(&catalog, root.through, tables, self.lineage_keys(inc).await?).await.map(Some)
    }
}

/// The partition `catalog`, exact at `through`, holds, with `tables` resident, or every table where `None`.
pub(super) async fn partition_of(
    catalog: &BoundedCatalog, through: u64, tables: Option<&[rtdb_types::TableRef]>, lineage_keys: rtdb_types::LineageKeys,
) -> Result<Arc<PartitionValue>> {
    {
        let meta = catalog.fold_meta()?
            .ok_or_else(|| Anomaly::fault("rtdb.jobs/root-meta", "The job's root records no fold metadata"))?;
        let all = catalog.tables().cloned().collect::<Vec<_>>();
        let head = HeadState::from_parts(catalog.clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()), lineage_keys.clone())?
            .make_resident(tables.unwrap_or(&all)).await?;
        let flushed = TransactionKey {
            tx_id: TxId(i64::try_from(through).map_err(|_| Anomaly::incorrect("rtdb.jobs/root", "The root position overflows"))?),
            system_time: head.cut().system_time,
        };
        Ok(Arc::new(PartitionValue::loaded(head.snapshot.trie_catalog().clone(), head.snapshot.table_catalog().clone(),
            Some(flushed), TrieConfig::default(), lineage_keys)))
    }
}

impl DomainStorage {

    async fn build_compaction(
        &self, inc: Uuid, root: JobRoot, ledger: &LedgerMark, table: &rtdb_types::TableRef, output: &str,
        store: &Arc<dyn ObjectStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        let erasures = Arc::new(self.erasures(inc, &catalog)?) as Arc<dyn rtdb_maintenance::ErasedSource>;
        let Some(job) = offered_compaction(&catalog, &erasures, table, output, root.compaction_horizon()).await? else { return Ok(None); };
        let job = job.with_scoped_erases(self.scoped_erases(inc, &catalog, ledger, table).await?);
        let Some(value) = self.root_partition(inc, root, Some(std::slice::from_ref(table))).await? else { return Ok(None); };
        let compactor = SegmentCompactor::new(Arc::clone(store), Arc::new(AtRoot(value)),
            Arc::clone(&self.options.memory), CURRENT_STORAGE_VERSION, StorageEpoch(0), MergeConfig::default())?;
        compactor.execute(&job, cancellation).await.map(Some)
    }

    /// The erases `inc`'s erasure rewrites of `catalog` mask, from its erase ledger and those of the ancestors it records.
    pub(crate) fn erasures(&self, inc: Uuid, catalog: &BoundedCatalog) -> Result<super::erase_ledger::LedgerErasures> {
        let ancestors = catalog.fold_meta()?.map(|meta| meta.ancestors().to_vec()).unwrap_or_default();
        Ok(super::erase_ledger::LedgerErasures { store: Arc::clone(&self.store), domain: self.domain.as_str().to_owned(), database: inc, ancestors })
    }

    /// A new publication for one output of a job of `inc` planned at `root`, in the fork family `lineage`.
    fn publication(&self, inc: Uuid, root: JobRoot, lineage: LineageId) -> JobPublication {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
        let tag = super::tags::TenureTag::new(Arc::clone(&self.store), inc, Some(root.epoch));
        JobPublication { store: self.units.sealing(Arc::clone(&keys), tag), keys }
    }

    /// One builder of each artefact kind the domain registers, for database `inc`, sealing what it builds through
    /// `store`.
    fn artefact_builders(&self, inc: Uuid, store: &Arc<dyn ObjectStore>) -> Result<Vec<(String, Arc<dyn ArtefactBuilder>)>> {
        self.options.artefact_kinds.iter().map(|kind| {
            let builder = kind.builder(ArtefactDatabase {
                name: inc.to_string(), store: Arc::clone(store), storage: Arc::clone(&self.buffers),
                memory: Arc::clone(&self.options.memory), history: None, clock: Arc::clone(&self.options.clock),
            })?;
            Ok((kind.name().to_owned(), builder))
        }).collect()
    }

    /// The artefact builds and passes `root` of `inc` offers, as requests a worker can build.
    pub async fn artefact_requests(&self, inc: Uuid, root: JobRoot, cancellation: &CancellationToken) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(Vec::new()); };
        let ledger = self.ledger_mark(inc, &catalog).await?;
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(Vec::new()); };
        let publication = self.publication(inc, root, value.head()?.meta.lineage());
        let mut requests = Vec::new();
        for (kind, builder) in self.artefact_builders(inc, &publication.store)? {
            let mut jobs = builder.repairs(&value, cancellation).await?;
            jobs.extend(available_artefact_jobs(value.trie_catalog(), &builder.definitions(&value, cancellation).await?));
            requests.extend(jobs.iter().map(|job| JobRequest::artefact(*inc.as_bytes(), root, ledger.clone(), job)));
            requests.push(JobRequest { incarnation: *inc.as_bytes(), root, ledger: ledger.clone(), job: JobKind::Pass { kind } });
        }
        Ok(requests)
    }

    /// Retires, through `publisher`, every derived file whose definition version has left force at `root` of `inc`.
    /// A retirement builds nothing, so the writer publishes it itself.
    pub async fn retire_artefacts(&self, inc: Uuid, root: JobRoot, publisher: &dyn rtdb_index::DerivedPublisher,
        cancellation: &CancellationToken) -> Result<()>
    {
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(()); };
        let head = value.head()?;
        let base = head.catalog.at();
        let basis = value.snapshot().tx_basis().map_or(i64::MIN, |basis| basis.tx_id.0);
        let publication = self.publication(inc, root, head.meta.lineage());
        for (kind, builder) in self.artefact_builders(inc, &publication.store)? {
            let definitions = builder.retained_definitions(&builder.definitions(&value, cancellation).await?);
            for table in value.snapshot().tables() {
                let mut records = retired_artefacts(value.trie_catalog(), &table, &kind, &definitions, basis);
                records.retain(|(_, record)| !builder.retire_with_owner(record));
                let retirements = records.iter().filter_map(|(_, record)| rtdb_format::Retirement::of(record))
                    .collect::<std::collections::BTreeSet<_>>();
                if !retirements.is_empty() {
                    let entry = value.table_catalog().require_entry(&table)?;
                    rtdb_index::retire_derived(publisher, entry, base, retirements.into_iter().collect()).await?;
                }
            }
        }
        Ok(())
    }

    async fn build_artefact(
        &self, inc: Uuid, root: JobRoot, job: &JobKind, store: &Arc<dyn ObjectStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let JobKind::Artefact { table, kind, .. } = job else { return Ok(None); };
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(None); };
        let Some((_, builder)) = self.artefact_builders(inc, store)?.into_iter().find(|(name, _)| name == kind) else {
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

    async fn build_pass(
        &self, inc: Uuid, root: JobRoot, kind: &str, store: &Arc<dyn ObjectStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(value) = self.root_partition(inc, root, None).await? else { return Ok(None); };
        let Some((_, builder)) = self.artefact_builders(inc, store)?.into_iter().find(|(name, _)| name == kind) else {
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
        if !registered_root(storage.store.as_ref(), inc, root.through, root.digest).await? {
            return Ok(None);
        }
        // A job whose root is collected under it fails on the missing file, and the planner offers it again at a newer root.
        storage.build_job(inc, root, &request.ledger, &request.job, cancellation).await
    }
}

impl DomainStorage {
    /// Builds `job` as one publication of its own, and records its objects' names in the publication's keyring before
    /// returning the `Publish` the writer appends.
    async fn build_job(&self, inc: Uuid, root: JobRoot, ledger: &LedgerMark, job: &JobKind, cancellation: &CancellationToken)
        -> Result<Option<PublishRecord>>
    {
        let Some(lineage) = self.root_lineage(inc, root).await? else { return Ok(None) };
        let publication = self.publication(inc, root, lineage);
        let store = &publication.store;
        let built = match job {
            JobKind::Compaction { table, output } => self.build_compaction(inc, root, ledger, table, output, store, cancellation).await?,
            JobKind::Artefact { .. } => self.build_artefact(inc, root, job, store, cancellation).await?,
            JobKind::Pass { kind } => self.build_pass(inc, root, kind, store, cancellation).await?,
        };
        if built.is_some() {
            publication.keys.publish().await?;
        }
        Ok(built)
    }
}

impl MultiDatabase {
    /// The root a writer plans jobs at: its newest published one.
    pub fn job_root(&self) -> Option<JobRoot> {
        let tenure = self.tenure?;
        self.state().newest_root()
            .map(|root| JobRoot {
                through: root.root_publish.through.0, digest: root.root_publish.root,
                horizon: self.state().compaction_horizon(), epoch: tenure.epoch.0,
            })
    }

    /// Decides a worker's reply to `request` and appends it through the write pipeline when the catalog applies it.
    /// A stale job's decision (`AlreadyApplied`, `InputNotLive`) is its outcome; a job no longer offered has none, and
    /// neither has one planned before an entry some erase ledger of the lineage chain now holds, which is planned again.
    pub async fn accept_job(&mut self, request: &JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        match reply {
            JobReply::Built(_) if self.options.domain_storage.ledger_overtook(request).await? => Ok(None),
            JobReply::Built(record) => {
                let decision = self.publish_derived(record).await?;
                if decision == Decision::Applied {
                    self.masked_under(&request.ledger);
                }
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
