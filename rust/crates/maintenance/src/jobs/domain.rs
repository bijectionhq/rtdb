//! A domain worker's side of the job protocol, and the planning a writer's job loop asks of it.
//!
//! A worker installs the root a request names from the store, read-only: it needs no log, since a job reads only the
//! files a root names. It plans the job again there and builds it with the compactor, or with the derived lane's one
//! build path over the builder port of the domain's registered kinds (`crate::build_derived_job`).
//!
//! A job whose root is collected while it reads fails on the missing file, and the writer plans it again at a newer
//! root; outputs it uploaded are reached by no root, and collection takes them once their writer epoch ends.
//!
//! Each job's output is a publication of its own, sealed under a new keyring of the root's fork family; the worker
//! records the output's object names in that keyring before it hands the `Publish` to the writer.

use std::sync::{Arc, Mutex};

use {rtdb_budget::kernel::ObjectRef, rtdb_keys::names::LineageId, rtdb_budget::memory::MemoryBudget};
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
use rtdb_fold_persisted::catalog::{BoundedCatalog, Decision, PageCache, Successors, root_name, roots::FollowedSuccessors};
use rtdb_fold_persisted::derived::{DerivedBuilder, DerivedKinds, DerivedPublisher, entity_history::DESCRIPTOR as ENTITY_HISTORY};
use rtdb_fold_persisted::ledger::erase_ledger;
use rtdb_fold_persisted::live::LiveIndex;
use rtdb_fold_persisted::{PartitionValue, head::HeadState};
use rtdb_format::{derived::KindId, trie::TrieConfig};
use rtdb_fold_persisted::catalog::{PublishRecord, proto::publication};
use rtdb_fold_persisted::index::{Repair, derive_section, unsectioned};
use rtdb_budget::kernel::ObjectName;
use rtdb_unit_store::cache::BufferPool;
use crate::{allocation::FreshNames, key_tables::put_section};
use rtdb_keys::lineage::{LineageKeys, LineageSecrets, ObjectNameKey};
use rtdb_unit_store::reclaim_ledger::CollectionRecords;
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_unit_store::keyrings::PublicationKeys;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, position::{TransactionKey, TxId}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{JobBuilder, JobKind, JobRequest, JobRoot, offered_compaction};
use crate::{CompactionExecutor, MergeConfig, SegmentCompactor, SnapshotSource, available_jobs_erasing, build_derived_job,
    plan_derived_jobs, uncovered_records};

/// The successors a database's files are read through, as its erase jobs recorded them: the port the domain's
/// collection serves and a job's reads of a root follow, as that database's writer's head does.
pub trait SuccessorSource: Send + Sync {
    /// The successors `database`'s heads read its files through, whichever fold metadata they are at.
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors>;

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors>;
}

/// The writer of one database, as its job loop reaches it: the root it plans at, and the publication of each result.
#[async_trait::async_trait]
pub trait JobWriter: Send + Sync {
    /// The newest root the writer published, which a pass plans at; `None` before its first.
    async fn job_root(&self) -> Option<JobRoot>;

    /// Publishes a job's output, planned against the chain's ledgers as `planned` records them, ordered between writes.
    async fn publish_job(&self, record: PublishRecord, planned: LedgerMark) -> Result<Decision>;

    /// Advances a place's ordered router lifecycle from a fresh cut after section publications.
    async fn maintain_routers(&self, cancellation: &CancellationToken) -> Result<()>;
}

/// `db_id` followed by its lineage chain through `ancestors`, nearest first, declared losses included, from the birth
/// records `store` holds.
pub async fn lineage_chain(store: &UnitStore, db_id: Uuid, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> {
    let lost = rtdb_unit_store::crypt::lineage::loss_links(store, std::iter::once(db_id).chain(ancestors.iter().copied())).await?;
    Ok(std::iter::once(db_id).chain(rtdb_unit_store::crypt::lineage::through_losses(db_id, ancestors, &lost)).collect())
}

/// Passive: one storage domain's job planning and building, over the domain's units read as stored.
pub struct DomainJobs {
    domain: StorageDomain,
    units: UnitStore,
    store: Arc<UnitStore>,
    page_cache: Arc<PageCache>,
    lineage_secrets: Arc<dyn LineageSecrets>,
    successors: Arc<dyn SuccessorSource>,
    derived_kinds: DerivedKinds,
    memory: Arc<MemoryBudget>,
    erase_ledger_bytes: u64,
}

/// One job output's publication: its keyring, and the store that seals the output under it, tagged with the writer epoch the
/// job was planned under.
struct JobPublication {
    keys: Arc<PublicationKeys>,
    store: Arc<UnitStore>,
}

/// A fixed partition: the files of the root a job was planned at.
struct AtRoot(Arc<PartitionValue>);
impl SnapshotSource for AtRoot {
    fn snapshot(&self) -> Arc<PartitionValue> { Arc::clone(&self.0) }
}

/// Takes a builder's first publication as the job's result instead of appending it, and stops the build there: the
/// writer decides it, and whatever the builder would have published next depends on that decision.
struct Captured { record: Mutex<Option<PublishRecord>>, stop: CancellationToken }

#[async_trait::async_trait]
impl DerivedPublisher for Captured {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
        let mut captured = self.record.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if captured.is_some() {
            return Err(Anomaly::from_code(crate::errors::CAPTURED, "The job has its publication"));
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

/// Passive: a retirement's publication through a job's writer, planned against the erase ledgers as `planned`
/// records them, so the writer refuses one an erase overtook while it was planned.
struct Planned<'a> {
    writer: &'a dyn JobWriter,
    planned: LedgerMark,
}

#[async_trait::async_trait]
impl DerivedPublisher for Planned<'_> {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
        self.writer.publish_job(record, self.planned.clone()).await
    }
}

impl DomainJobs {
    /// The jobs of `domain`, over `units` as stored (the read cache applied, unconfined, so every fork family's files
    /// are read), installing roots through `page_cache` under each database's lineage secret from `lineage_secrets`,
    /// reading each database's files through the successors `successors` serves, and building the derived artefacts of
    /// `derived_kinds` within `memory`. `erase_ledger_bytes` bounds what one job reads of a chain's ledgers.
    #[expect(clippy::too_many_arguments, reason = "each is a separate port the host assembles; no bundle type carries them")]
    pub fn new(
        domain: StorageDomain, units: UnitStore, page_cache: Arc<PageCache>, lineage_secrets: Arc<dyn LineageSecrets>,
        successors: Arc<dyn SuccessorSource>, derived_kinds: DerivedKinds, memory: Arc<MemoryBudget>, erase_ledger_bytes: u64,
    ) -> Self {
        let store: Arc<UnitStore> = Arc::new(units.clone());
        Self { domain, units, store, page_cache, lineage_secrets, successors, derived_kinds, memory, erase_ledger_bytes }
    }

    /// The storage domain the jobs are for.
    pub fn domain(&self) -> &StorageDomain { &self.domain }

    /// The key every iid of `db_id` is derived under, from its lineage secret.
    async fn lineage_keys(&self, db_id: Uuid) -> Result<LineageKeys> {
        LineageKeys::of(&*self.lineage_secrets.of(*db_id.as_bytes())).await
    }

    /// The key `db_id`'s catalog top pages are named under, from its lineage secret.
    async fn object_names(&self, db_id: Uuid) -> Result<ObjectNameKey> {
        Ok(self.lineage_keys(db_id).await?.object_names().clone())
    }

    /// The catalog `root` of `db_id` names, reading its files through the successors `db_id` follows, as its writer's
    /// head does, or `None` once collection has removed it.
    async fn root_catalog(&self, db_id: Uuid, root: JobRoot) -> Result<Option<Arc<BoundedCatalog>>> {
        if CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await? { return Ok(None); }
        let name = root_name(rtdb_fold_persisted::catalog::database_id(db_id), rtdb_value::coord::Lsn(root.through));
        let names = self.object_names(db_id).await?;
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, Arc::clone(&self.store), names, Arc::clone(&self.page_cache)).await {
            Ok(catalog) => {
                let (store, units) = (Arc::clone(&self.store), self.units.clone());
                let successors = match catalog.head_image()? {
                    Some(meta) => self.successors.followed_successors(store, units, db_id).of(&meta),
                    None => self.successors.successors_through(store, units, db_id, &[]),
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
        self.plan_compactions(db_id, root, |_| true).await
    }

    pub async fn pruning_requests(&self, db_id: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        self.plan_compactions(db_id, root, |job| job.certifies_pruning).await
    }

    async fn plan_compactions(
        &self, db_id: Uuid, root: JobRoot, includes: impl Fn(&crate::job::CompactionJob) -> bool + Send,
    ) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let erased = Arc::new(erase_ledger::chain_erasures(
            self.store.as_ref(), self.domain.as_str(), &chain, &ledger, self.erase_ledger_bytes,
        ).await?);
        Ok(available_jobs_erasing(&catalog, Some(erased), root.compaction_horizon()).await?.iter().filter(|job| includes(job))
            .map(|job| JobRequest::compaction(*db_id.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// `db_id` and every database whose erase reaches it, from the ancestors `catalog`'s fold records and the declared
    /// losses: each ancestor's ledger is read whole, its entries after the fork included, since they still cover `db_id`.
    async fn catalog_chain(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Vec<Uuid>> {
        let ancestors = catalog.head_image()?.map(|meta| meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        lineage_chain(self.store.as_ref(), db_id, ancestors).await
    }

    /// The fork family `root` of `db_id` belongs to, or `None` once collection has removed the root.
    async fn root_lineage(&self, db_id: Uuid, root: JobRoot) -> Result<Option<LineageId>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let meta = catalog.head_image()?
            .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_META, "The job's root records no fold metadata"))?;
        Ok(Some(meta.lineage_id()))
    }

    /// The partition `root` of `db_id` names, with `tables` resident, or `None` once collection has removed the root.
    pub async fn root_partition(&self, db_id: Uuid, root: JobRoot, tables: Option<&[TableRef]>) -> Result<Option<Arc<PartitionValue>>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let erased = self.chain_erasures_now(db_id, &catalog).await?;
        partition_of(&catalog, root.frontier(), tables, self.lineage_keys(db_id).await?, erased).await.map(Some)
    }

    /// Every erase of `db_id`'s lineage chain as the ledgers stand now: what a job's reads of `catalog` filter by.
    async fn chain_erasures_now(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Arc<LineageErasures>> {
        let chain = self.catalog_chain(db_id, catalog).await?;
        let mark = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let erased = erase_ledger::chain_erasures(self.store.as_ref(), self.domain.as_str(), &chain, &mark, self.erase_ledger_bytes).await?;
        Ok(Arc::new(erased))
    }

    #[expect(clippy::too_many_arguments, reason = "the job's coordinates, each from a different source at the one caller")]
    async fn build_compaction(
        &self, db_id: Uuid, root: JobRoot, ledger: &LedgerMark, table: &TableRef, output: &str,
        store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let erased = Arc::new(erase_ledger::chain_erasures(
            self.store.as_ref(), self.domain.as_str(), &chain, ledger, self.erase_ledger_bytes,
        ).await?);
        let Some(job) = offered_compaction(&catalog, Some(erased), table, output, root.compaction_horizon()).await? else { return Ok(None); };
        let Some(value) = self.root_partition(db_id, root, Some(std::slice::from_ref(table))).await? else { return Ok(None); };
        let compactor = SegmentCompactor::new(Arc::clone(store), Arc::new(AtRoot(value)),
            Arc::clone(&self.memory), MergeConfig::default())?;
        let compactor = if job.horizon().is_some() {
            let head = self.root_head(db_id, &catalog).await?;
            let projections = self.derived_kinds.sections().maintained(&head, &self.section_storage()).await?;
            compactor.with_retained_projections(projections)
        } else {
            compactor
        };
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
        let kinds = &self.derived_kinds;
        kinds.plugins().map(|builder| (builder.descriptor().id, builder))
            .chain(std::iter::once((ENTITY_HISTORY.id, Arc::new(kinds.entity_history()) as Arc<dyn DerivedBuilder>)))
            .collect()
    }

    /// The head `catalog`'s root holds for `db_id`, every table resident, under its chain's erasures as they stand now.
    async fn root_head(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<HeadState> {
        let erased = self.chain_erasures_now(db_id, catalog).await?;
        head_of(catalog, None, self.lineage_keys(db_id).await?, erased).await
    }

    /// A buffer pool over the domain's units for one section job's reads.
    fn section_storage(&self) -> Arc<BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store), SECTION_POOL_BYTES, rtdb_effects::system::monotonic()))
    }

    /// The index sections `root` of `db_id` offers to materialize (wave 46 I1, I5; `dev/architecture/index.md`): one
    /// request per table a live file of which lacks the section of an index the database maintains at the root (a
    /// staged generation's backfill, or a section a merge could not carry).
    pub async fn section_requests(&self, db_id: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let head = self.root_head(db_id, &catalog).await?;
        let maintained = self.derived_kinds.sections().maintained(&head, &self.section_storage()).await?;
        let tables: std::collections::BTreeSet<TableRef> = maintained.keys.iter()
            .filter(|key| !unsectioned(head.snapshot(), key).is_empty())
            .map(|key| key.table.clone())
            .collect();
        Ok(tables.into_iter().map(|table| JobRequest::sections(*db_id.as_bytes(), root, ledger.clone(), table)).collect())
    }

    /// Derives every section of an index the database maintains at `root` that a live file of `table` lacks, from the
    /// file's rows and their histories, and publishes the copies of those files carrying them beside their own
    /// ([`crate::rewrite::rewrite`]). `None` where no file lacks one, or where one is tainted by an erase (the erasure
    /// rewrite runs first, and the next plan offers the job again).
    async fn build_sections(
        &self, db_id: Uuid, root: JobRoot, table: &TableRef, store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let head = self.root_head(db_id, &catalog).await?;
        let storage = self.section_storage();
        let maintained = self.derived_kinds.sections().maintained(&head, &storage).await?;
        let tries = catalog.tries(table).await?;
        let named: std::collections::BTreeMap<String, ObjectName> = tries.files().iter().zip(tries.descriptors())
            .filter_map(|(file, descriptor)| descriptor.trie_key.clone().map(|key| (key, file.object.name)))
            .collect();
        let snapshot = head.snapshot();
        let mut names = FreshNames::new();
        let mut added: std::collections::BTreeMap<ObjectName, Vec<publication::IndexSection>> = std::collections::BTreeMap::new();
        for key in maintained.keys.iter().filter(|key| key.table == *table) {
            for trie in unsectioned(snapshot, key) {
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                let Some(name) = named.get(&trie.key.to_string()) else { continue };
                let repair = Repair { memory: &self.memory, derivation: maintained.derivation.as_ref() };
                let section = derive_section(snapshot, &storage, repair, trie, key).await?;
                added.entry(*name).or_default().push(put_section(store, &mut names, key, &section).await?);
            }
        }
        if added.is_empty() { return Ok(None); }
        let files: Vec<ObjectName> = added.keys().copied().collect();
        crate::rewrite::rewrite(&catalog, store, table, &files, catalog.at(), &added, cancellation).await
    }

    /// The derived builds `root` of `db_id` offers, planned as its derived lane plans them, as requests a worker can
    /// build. A covered owner whose artefact a reader reported damaged is offered as a repair, and the report is
    /// settled once offered; a repair that fails leaves the artefact damaged, so the next read reports it again.
    pub async fn artefact_requests(&self, db_id: Uuid, root: JobRoot, _cancellation: &CancellationToken) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(Vec::new()); };
        let repairs = self.derived_kinds.repairs();
        let jobs = plan_derived_jobs(&value, &self.derived_builders(), &|artefact| repairs.is_pending(artefact), &mut 0);
        for artefact in jobs.iter().filter_map(|job| job.repair.as_ref()) {
            repairs.settle(artefact);
        }
        Ok(jobs.iter().map(|job| JobRequest::derived(*db_id.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// Retires, through `db_writer`, every derived record `root` of `db_id` no longer covers: over a superseded owner
    /// view, of a superseded format, or of a declaration that left the snapshot (K-06, K-28). A retirement builds
    /// nothing, so the writer publishes it itself, planned against the chain's ledgers as they stand now like any job.
    pub async fn retire_artefacts(&self, db_id: Uuid, root: JobRoot, db_writer: &dyn JobWriter,
        _cancellation: &CancellationToken) -> Result<()>
    {
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(()); };
        let head = value.head()?;
        let base = head.catalog().at();
        let chain = self.catalog_chain(db_id, head.catalog()).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let publisher = &Planned { writer: db_writer, planned: ledger };
        for (table, retirements) in uncovered_records(&value, &self.derived_builders()) {
            if retirements.is_empty() { continue; }
            let entry = value.table_catalog().require_entry(&table)?;
            rtdb_fold_persisted::io::retire_derived(publisher, entry, base, retirements).await?;
        }
        Ok(())
    }

    async fn build_artefact(
        &self, db_id: Uuid, root: JobRoot, job: &JobKind, store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let JobKind::Artefact { kind, repair, .. } = job else { return Ok(None); };
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(None); };
        let builders = self.derived_builders();
        let Some(builder) = builders.iter().find(|(id, _)| id.as_str() == kind).map(|(_, builder)| Arc::clone(builder)) else {
            return Err(unregistered(kind));
        };
        // A repair names a covered owner; the worker plans every covered owner as one and takes the named job.
        let Some(derived) = plan_derived_jobs(&value, &builders, &|_| *repair, &mut 0)
            .into_iter().find(|offered| job.names_derived(offered)) else {
            return Ok(None);
        };
        let captured = Captured::new(cancellation);
        let built = build_derived_job(&derived, builder.as_ref(), &AtRoot(value), &captured, Arc::clone(store),
            Arc::clone(&self.memory), &captured.stop).await;
        captured.take(built.map(drop))
    }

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
            JobKind::Sections { table } => self.build_sections(db_id, root, table, store, cancellation).await?,
        };
        if built.is_some() {
            publication.keys.publish().await?;
        }
        Ok(built)
    }
}

/// The partition `catalog`, exact at the version `frontier` its root covers, holds, with `tables` resident, or every
/// table where `None`. The partition's flushed transaction is named by that version (engine audit A22), never by the
/// root's log position.
async fn partition_of(
    catalog: &BoundedCatalog, frontier: u64, tables: Option<&[TableRef]>, lineage_keys: LineageKeys,
    erased: Arc<LineageErasures>,
) -> Result<Arc<PartitionValue>> {
    let head = head_of(catalog, tables, lineage_keys, erased).await?;
    let flushed = TransactionKey {
        tx_id: TxId(i64::try_from(frontier).map_err(|_| Anomaly::from_code(crate::errors::ROOT, "The root's frontier overflows"))?),
        system_time: head.cut().system_time,
    };
    Ok(Arc::new(PartitionValue::at_head(&head, Some(flushed), TrieConfig::default())))
}

/// The head `catalog`'s root holds, with `tables` resident, or every table where `None`, under the lineage's erasures.
async fn head_of(
    catalog: &BoundedCatalog, tables: Option<&[TableRef]>, lineage_keys: LineageKeys, erased: Arc<LineageErasures>,
) -> Result<HeadState> {
    let meta = catalog.head_image()?
        .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_META, "The job's root records no fold metadata"))?;
    let all = catalog.tables().cloned().collect::<Vec<_>>();
    Ok(HeadState::from_parts(catalog.clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()), lineage_keys)?
        .make_resident(tables.unwrap_or(&all)).await?
        .with_lineage_erasures(erased))
}

/// The bytes the files a section job reads may hold in its buffer pool.
const SECTION_POOL_BYTES: usize = 64 << 20;

fn unregistered(kind: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::KIND_UNREGISTERED, format!("This domain registers no {kind} artefact builder"))
}

/// The domain's worker: builds every request against the root it names.
#[async_trait::async_trait]
impl JobBuilder for DomainJobs {
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        let db_id = Uuid::from_bytes(request.database_id);
        let root = request.root;
        if !CollectionRecords::new(self.store.as_ref()).registered_root(db_id, root.through, root.digest).await? {
            return Ok(None);
        }
        // A job whose root is collected under it fails on the missing file, and the planner offers it again at a newer root.
        self.build_job(db_id, root, &request.ledger, &request.job, cancellation).await
    }
}
