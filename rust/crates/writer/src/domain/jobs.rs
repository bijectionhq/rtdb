//! A domain worker's side of the job protocol (`rtdb_maintenance::jobs`), and the writer's planning and acceptance.
//!
//! A worker installs the root a request names from the store, read-only: it needs no log, since a job reads only the
//! files a root names. It plans the job again there and builds it with the compactor, or with the derived lane's one
//! build path over the builder port of the domain's registered kinds (`rtdb_maintenance::build_derived_job`).
//!
//! A job whose root is collected while it reads fails on the missing file, and the writer plans it again at a newer
//! root; outputs it uploaded are reached by no root, and collection takes them once their writer epoch ends.
//!
//! Each job's output is a publication of its own, sealed under a new keyring of the root's fork family; the worker
//! records the output's object names in that keyring before it hands the `Publish` to the writer.

use std::sync::{Arc, Mutex};

use rtdb_format::PublishRecord;
use rtdb_fold_persisted::{PartitionValue, head::HeadState};
use rtdb_fold_persisted::catalog::{BoundedCatalog, root_name};
use rtdb_fold_persisted::live::LiveIndex;
use rtdb_fold_persisted::catalog::Decision;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_maintenance::{CompactionExecutor, MergeConfig, SegmentCompactor, available_jobs_erasing, jobs::{JobBuilder, JobKind, JobRequest, JobRoot, offered_compaction}};
use rtdb_fold_persisted::derived::DerivedBuilder;
use rtdb_format::derived::KindId;
use rtdb_maintenance::{SnapshotSource, build_derived_job, plan_derived_jobs, uncovered_records};
use rtdb_fold_persisted::derived::entity_history::DESCRIPTOR as ENTITY_HISTORY;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::keyrings::PublicationKeys;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::{TransactionKey, TxId}},
    rtdb_budget::kernel::{LineageId, ObjectRef},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_unit_store::collection::CollectionRecords;
use super::DomainStorage;

/// One job output's publication: its keyring, and the store that seals the output under it, tagged with the writer epoch the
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
impl rtdb_fold_persisted::derived::DerivedPublisher for Captured {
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
    /// The catalog `root` of `db_id` names, reading its files through the successors `db_id` follows, as its writer's
    /// head does, or `None` once collection has removed it.
    async fn root_catalog(&self, db_id: Uuid, root: JobRoot) -> Result<Option<Arc<BoundedCatalog>>> {
        if CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await? { return Ok(None); }
        let name = root_name(rtdb_fold_persisted::catalog::database_id(db_id), rtdb_value::coord::Lsn(root.through));
        let names = self.object_names(db_id).await?;
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, self.store.clone(), names, Arc::clone(self.page_cache())).await {
            Ok(catalog) => {
                let (store, units) = (Arc::clone(&self.store), self.units.clone());
                let successors = match catalog.fold_meta::<rtdb_fold_persisted::history::DbHead>()? {
                    Some(meta) => self.collection.followed_successors(store, units, db_id).of(&meta),
                    None => self.collection.successors_through(store, units, db_id, &[]),
                };
                Ok(Some(Arc::new(catalog.with_successors(successors))))
            }
            Err(error) if error.category() == AnomalyCategory::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The compactions `root` of `db_id` offers, as requests a worker can build, each recording the erase ledgers of
    /// `db_id`'s lineage chain as they stand now.
    pub async fn compaction_requests(&self, db_id: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.lineage_chain(db_id, &catalog).await?;
        let ledger = rtdb_fold_persisted::ledger::erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let erased = Arc::new(rtdb_fold_persisted::ledger::erase_ledger::chain_erasures(
            self.store.as_ref(), self.domain.as_str(), &chain, &ledger, self.options.erase_ledger_bytes,
        ).await?);
        Ok(available_jobs_erasing(&catalog, Some(erased), root.compaction_horizon()).await?.iter()
            .map(|job| JobRequest::compaction(*db_id.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// `db_id` and every database whose erase reaches it, from the ancestors `catalog`'s fold records and the declared
    /// losses: each ancestor's ledger is read whole, its entries after the fork included, since they still cover `db_id`.
    pub(crate) async fn lineage_chain(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Vec<Uuid>> {
        let ancestors = catalog.fold_meta::<rtdb_fold_persisted::history::DbHead>()?.map(|meta| meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        self.chain_of(db_id, ancestors).await
    }

    /// `db_id` followed by its lineage chain through `ancestors`, nearest first, losses included.
    pub(crate) async fn chain_of(&self, db_id: Uuid, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> {
        let lost = rtdb_unit_store::crypt::lineage::loss_links(self.store.as_ref(), std::iter::once(db_id).chain(ancestors.iter().copied())).await?;
        Ok(std::iter::once(db_id).chain(rtdb_unit_store::crypt::lineage::through_losses(db_id, ancestors, &lost)).collect())
    }

    /// Whether some erase ledger of `db_id`'s lineage chain through `ancestors` holds an entry newer than `planned`, so
    /// that a job planned against `planned` may carry versions that entry erases into a new object.
    pub(crate) async fn ledger_overtaken(&self, db_id: Uuid, ancestors: Vec<Uuid>, planned: &LedgerMark) -> Result<bool> {
        let chain = self.chain_of(db_id, ancestors).await?;
        rtdb_fold_persisted::ledger::erase_ledger::overtaken(self.store.as_ref(), self.domain.as_str(), &chain, planned).await
    }

    /// The fork family `root` of `db_id` belongs to, or `None` once collection has removed the root.
    async fn root_lineage(&self, db_id: Uuid, root: JobRoot) -> Result<Option<LineageId>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let meta = catalog.fold_meta::<rtdb_fold_persisted::history::DbHead>()?
            .ok_or_else(|| Anomaly::fault("rtdb.jobs/root-meta", "The job's root records no fold metadata"))?;
        Ok(Some(meta.lineage_id()))
    }

    /// The partition `root` of `db_id` names, with `tables` resident, or `None` once collection has removed the root.
    pub(crate) async fn root_partition(&self, db_id: Uuid, root: JobRoot, tables: Option<&[rtdb_value::id::TableRef]>) -> Result<Option<Arc<PartitionValue>>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let erased = self.chain_erasures_now(db_id, &catalog).await?;
        partition_of(&catalog, root.frontier(), tables, self.lineage_keys(db_id).await?, erased).await.map(Some)
    }

    /// Every erase of `db_id`'s lineage chain as the ledgers stand now: what a job's reads of `catalog` filter by.
    pub(crate) async fn chain_erasures_now(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Arc<rtdb_fold_core::erasure::LineageErasures>> {
        let chain = self.lineage_chain(db_id, catalog).await?;
        let mark = rtdb_fold_persisted::ledger::erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let erased = rtdb_fold_persisted::ledger::erase_ledger::chain_erasures(self.store.as_ref(), self.domain.as_str(), &chain, &mark, self.options.erase_ledger_bytes).await?;
        Ok(Arc::new(erased))
    }
}

/// The partition `catalog`, exact at the version `frontier` its root covers, holds, with `tables` resident, or every
/// table where `None`. The partition's flushed transaction is named by that version (engine audit A22), never by the
/// root's log position.
pub(super) async fn partition_of(
    catalog: &BoundedCatalog, frontier: u64, tables: Option<&[rtdb_value::id::TableRef]>, lineage_keys: rtdb_keys::lineage::LineageKeys,
    erased: Arc<rtdb_fold_core::erasure::LineageErasures>,
) -> Result<Arc<PartitionValue>> {
    {
        let meta = catalog.fold_meta::<rtdb_fold_persisted::history::DbHead>()?
            .ok_or_else(|| Anomaly::fault("rtdb.jobs/root-meta", "The job's root records no fold metadata"))?;
        let all = catalog.tables().cloned().collect::<Vec<_>>();
        let head = HeadState::from_parts(catalog.clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()), lineage_keys)?
            .make_resident(tables.unwrap_or(&all)).await?
            .with_lineage_erasures(erased);
        let flushed = TransactionKey {
            tx_id: TxId(i64::try_from(frontier).map_err(|_| Anomaly::incorrect("rtdb.jobs/root", "The root's frontier overflows"))?),
            system_time: head.cut().system_time,
        };
        Ok(Arc::new(PartitionValue::at_head(&head, Some(flushed), TrieConfig::default())))
    }
}

impl DomainStorage {

    #[expect(clippy::too_many_arguments, reason = "the job's coordinates, each from a different source at the one caller")]
    async fn build_compaction(
        &self, db_id: Uuid, root: JobRoot, ledger: &LedgerMark, table: &rtdb_value::id::TableRef, output: &str,
        store: &Arc<dyn ObjectStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let chain = self.lineage_chain(db_id, &catalog).await?;
        let erased = Arc::new(rtdb_fold_persisted::ledger::erase_ledger::chain_erasures(
            self.store.as_ref(), self.domain.as_str(), &chain, ledger, self.options.erase_ledger_bytes,
        ).await?);
        let Some(job) = offered_compaction(&catalog, Some(erased), table, output, root.compaction_horizon()).await? else { return Ok(None); };
        let Some(value) = self.root_partition(db_id, root, Some(std::slice::from_ref(table))).await? else { return Ok(None); };
        let compactor = SegmentCompactor::new(Arc::clone(store), Arc::new(AtRoot(value)),
            Arc::clone(&self.options.memory), MergeConfig::default())?;
        compactor.execute(&job, cancellation).await.map(Some)
    }

    /// A new publication for one output of a job of `db_id` planned at `root`, in the fork family `lineage`.
    fn publication(&self, db_id: Uuid, root: JobRoot, lineage: LineageId) -> JobPublication {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
        let tag = rtdb_unit_store::publication::UploadTag::writer(Arc::clone(&self.store), db_id, rtdb_unit_store::publication::WriterEpoch::new(root.epoch));
        JobPublication { store: self.units.sealing(Arc::clone(&keys), tag), keys }
    }

    /// The intrinsic history builder and each registered plug-in builder, by kind: the builders a database's derived
    /// lane runs (K-20, K-21).
    fn derived_builders(&self) -> std::collections::BTreeMap<KindId, Arc<dyn DerivedBuilder>> {
        let kinds = &self.options.derived_kinds;
        kinds.plugins().map(|builder| (builder.descriptor().id, builder))
            .chain(std::iter::once((ENTITY_HISTORY.id, Arc::new(kinds.entity_history()) as Arc<dyn DerivedBuilder>)))
            .collect()
    }

    /// The derived builds `root` of `db_id` offers, planned as its derived lane plans them, as requests a worker can
    /// build.
    pub async fn artefact_requests(&self, db_id: Uuid, root: JobRoot, _cancellation: &CancellationToken) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.lineage_chain(db_id, &catalog).await?;
        let ledger = rtdb_fold_persisted::ledger::erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(Vec::new()); };
        let jobs = plan_derived_jobs(&value, &self.derived_builders(), &std::collections::BTreeSet::new(), &mut 0);
        Ok(jobs.iter().map(|job| JobRequest::derived(*db_id.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// Retires, through `db_writer`, every derived record `root` of `db_id` no longer covers: over a superseded owner
    /// view, of a superseded format, or of a declaration that left the snapshot (K-06, K-28). A retirement builds
    /// nothing, so the writer publishes it itself, planned against the chain's ledgers as they stand now like any job.
    pub async fn retire_artefacts(&self, db_id: Uuid, root: JobRoot, db_writer: &crate::WriterHandle,
        _cancellation: &CancellationToken) -> Result<()>
    {
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(()); };
        let head = value.head()?;
        let base = head.catalog().at();
        let chain = self.lineage_chain(db_id, head.catalog()).await?;
        let ledger = rtdb_fold_persisted::ledger::erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let publisher = &db_writer.planned(ledger);
        for (table, retirements) in uncovered_records(&value, &self.derived_builders()) {
            if retirements.is_empty() { continue; }
            let entry = value.table_catalog().require_entry(&table)?;
            rtdb_fold_persisted::io::retire_derived(publisher, entry, base, retirements).await?;
        }
        Ok(())
    }

    async fn build_artefact(
        &self, db_id: Uuid, root: JobRoot, job: &JobKind, store: &Arc<dyn ObjectStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let JobKind::Artefact { kind, .. } = job else { return Ok(None); };
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(None); };
        let builders = self.derived_builders();
        let Some(builder) = builders.iter().find(|(id, _)| id.as_str() == kind).map(|(_, builder)| Arc::clone(builder)) else {
            return Err(unregistered(kind));
        };
        let Some(derived) = plan_derived_jobs(&value, &builders, &std::collections::BTreeSet::new(), &mut 0)
            .into_iter().find(|offered| job.names_derived(offered)) else {
            return Ok(None);
        };
        let captured = Captured::new(cancellation);
        let built = build_derived_job(&derived, builder.as_ref(), &AtRoot(value), &captured, Arc::clone(store),
            Arc::clone(&self.options.memory), &captured.stop).await;
        captured.take(built.map(drop))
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
        let db_id = Uuid::from_bytes(request.database_id);
        let storage = self.0;
        let root = request.root;
        if !CollectionRecords::new(storage.store.as_ref()).registered_root(db_id, root.through, root.digest).await? {
            return Ok(None);
        }
        // A job whose root is collected under it fails on the missing file, and the planner offers it again at a newer root.
        storage.build_job(db_id, root, &request.ledger, &request.job, cancellation).await
    }
}

impl DomainStorage {
    /// Builds `job` as one publication of its own, and records its objects' names in the publication's keyring before
    /// returning the `Publish` the writer appends.
    async fn build_job(&self, db_id: Uuid, root: JobRoot, ledger: &LedgerMark, job: &JobKind, cancellation: &CancellationToken)
        -> Result<Option<PublishRecord>>
    {
        let Some(lineage) = self.root_lineage(db_id, root).await? else { return Ok(None) };
        let publication = self.publication(db_id, root, lineage);
        let store = &publication.store;
        let built = match job {
            JobKind::Compaction { table, output } => self.build_compaction(db_id, root, ledger, table, output, store, cancellation).await?,
            JobKind::Artefact { .. } => self.build_artefact(db_id, root, job, store, cancellation).await?,
        };
        if built.is_some() {
            publication.keys.publish().await?;
        }
        Ok(built)
    }
}
