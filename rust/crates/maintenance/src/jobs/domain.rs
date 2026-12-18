//! A domain worker's side of the job protocol, and the planning a writer's job loop asks of it.
//!
//! A worker installs the root a request names from the store, read-only: it needs no log, since a job reads only the
//! files a root names. It plans the job again there and builds the compaction, signed section or intrinsic history.
//!
//! A job whose root is collected while it reads fails on the missing file, and the writer plans it again at a newer
//! root; outputs it uploaded are reached by no root, and collection takes them once their writer epoch ends.
//!
//! Each job's output is a publication of its own, sealed under a new keyring of the root's fork family; the worker
//! records the output's object names in that keyring before it hands the `Publish` to the writer.

use std::sync::{Arc, Mutex};

use futures::TryStreamExt;
use rtdb_effects::Monotonic;
use {rtdb_value::object::ObjectRef, rtdb_keys::names::LineageId, rtdb_budget::memory::MemoryBudget};
use rtdb_fold_core::erasure::{ErasurePolicy, LedgerMark, LineageErasures};
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache, roots::FollowedSuccessors};
use rtdb_catalog::{Decision, ErasureBehind, ErasureBehindRegistry, ErasureStep, Successors};
use rtdb_fold_persisted::derived_kinds::DerivedKinds;
use rtdb_catalog::derived::DerivedPublisher;
use rtdb_erase_ledger::erase_ledger;
use rtdb_fold_persisted::live::LiveIndex;
use rtdb_fold_persisted::{PartitionValue, head::HeadState};
use rtdb_format::trie::TrieConfig;
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_fold_persisted::index::{Repair, derive_section_runs, unsectioned};
use rtdb_index::section::{Section, SectionKey};
use rtdb_unit_store::cache::BufferPool;
use crate::{allocation::FreshNames, key_tables::put_section_object};
use rtdb_keys::lineage::{LineageKeys, LineageSecrets, ObjectNameKey};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_keys::StorageDomain;
use rtdb_unit_store::keyrings::PublicationKeys;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, position::{TransactionKey, TxId}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{JobBuilder, JobKind, JobRequest, JobRoot, offered_compaction};

mod index_planning;
use crate::unit_purge::{UnitHits, UnitPurge};
use crate::{MergeConfig, SegmentCompactor, SnapshotSource, available_jobs_purging, build_derived_job,
    plan_derived_jobs, uncovered_records};

/// The successors a database's files are read through, as its erase jobs recorded them: the port the domain's
/// collection serves and a job's reads of a root follow, as that database's writer's head does.
pub trait SuccessorSource: Send + Sync {
    /// The successors `database`'s heads read its files through, whichever fold metadata they are at.
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors>;

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors>;
}

/// The writer of one database, as its job loop reaches it: the roots it plans at, and the publication of each result.
#[async_trait::async_trait]
pub trait JobWriter: Send + Sync {
    /// The newest Home root the writer published, which a pass plans at.
    async fn job_root(&self) -> Result<Option<JobRoot>>;

    /// The available Home catalog for retirement.
    async fn retirement_owners(&self) -> Result<Vec<super::RetirementOwner>>;

    /// Publishes a job's output over the planned root and ledger mark, in Home write order.
    async fn publish_job(&self, root: &JobRoot, record: PublishRecord, planned: LedgerMark) -> Result<Decision>;

    /// Advances the ordered router lifecycle and reports whether it made progress or is still waiting on work.
    async fn maintain_routers(&self, cancellation: &CancellationToken) -> Result<bool>;
}

/// Section jobs whose table evidence opened, with the tables whose evidence still needs a retry.
#[derive(Default)]
pub struct SectionPlan {
    pub requests: Vec<JobRequest>,
    pub unreadable: Vec<(TableRef, Anomaly)>,
}

impl SectionPlan {
    pub fn complete(self) -> Result<Vec<JobRequest>> {
        match self.unreadable.into_iter().next() {
            Some((_, error)) => Err(error),
            None => Ok(self.requests),
        }
    }
}


/// `db_id` followed by its lineage chain through `ancestors`, nearest first, declared losses included, from the birth
/// records `store` holds.
pub async fn lineage_chain(store: &UnitStore, db_id: Uuid, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> {
    let lost = rtdb_lineage::lineage::loss_links(store, std::iter::once(db_id).chain(ancestors.iter().copied())).await?;
    Ok(std::iter::once(db_id).chain(rtdb_lineage::lineage::through_losses(db_id, ancestors, &lost)).collect())
}

/// Passive: one storage domain's job planning and building, over the domain's units read as stored.
pub struct DomainJobs {
    domain: StorageDomain,
    head_codec: &'static dyn rtdb_fold_persisted::HeadExtension,
    units: UnitStore,
    store: Arc<UnitStore>,
    page_cache: Arc<PageCache>,
    lineage_secrets: Arc<dyn LineageSecrets>,
    successors: Arc<dyn SuccessorSource>,
    derived_kinds: DerivedKinds,
    memory: Arc<MemoryBudget>,
    merge_config: MergeConfig,
    erase_ledger_bytes: u64,
    monotonic: Arc<dyn Monotonic>,
    removal: Removal,
}

/// The time the physical removal is judged on (SHARD-v2 §5.1 K11, X20): the keepers' witness through the effects port, the same
/// rule as lease lapse and the R1 deadlines. The removal job's window and its projection read no wall clock; a node whose
/// keepers witness nothing judges nothing this pass.
#[async_trait::async_trait]
pub trait ErasureTime: Send + Sync {
    /// A keeper-witnessed lower bound on now, for the database `db`, or `None` where none could be witnessed.
    async fn witnessed_lower(&self, db: Uuid) -> Option<rtdb_value::timestamp::Timestamp>;
}

/// One evaluation of `behind` against the deadlines `hits` owe, judged at `witnessed`, the keeper-witnessed time of the planning
/// (SHARD-v2 §5.1 K11, X20): the projection starts from it and every window is the one it falls in, and nothing here reads a
/// clock. With nothing witnessed nothing is judged and the standing holds, so the pass removes every closed unit as due, which
/// is early and never late.
fn judge_standing(
    behind: &ErasureBehind, hits: &UnitHits, witnessed: Option<rtdb_value::timestamp::Timestamp>, policy: &ErasurePolicy,
) -> Option<ErasureStep> {
    witnessed.map(|now| behind.evaluate(hits.finish_within(now, policy)))
}

/// The physical removal of closed units (SHARD-v2 §5.1 K11) as one domain's jobs plan it.
struct Removal {
    /// The pass that finds the files holding a closed unit; a worker that only builds a job runs it too, to plan the job again.
    purge: UnitPurge,
    /// Where a node that plans jobs for its databases' writers keeps each database's standing against its deadlines, and the
    /// keeper-witnessed time it judges the windows and its projection by; `None` for a node that only builds.
    standing: Option<(Arc<ErasureBehindRegistry>, Arc<dyn ErasureTime>)>,
}

fn section_failure_is_permanent(cancelled: bool, category: AnomalyCategory) -> bool {
    !cancelled && matches!(category, AnomalyCategory::Incorrect | AnomalyCategory::Unsupported)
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
    root: JobRoot,
    planned: LedgerMark,
}

#[async_trait::async_trait]
impl DerivedPublisher for Planned<'_> {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
        self.writer.publish_job(&self.root, record, self.planned.clone()).await
    }
}

impl DomainJobs {
    pub fn with_head_codec(mut self, codec: &'static dyn rtdb_fold_persisted::HeadExtension) -> Self {
        self.head_codec = codec;
        self
    }

    pub fn with_merge_config(mut self, config: MergeConfig) -> Self {
        self.merge_config = config;
        self
    }

    fn open_head(&self, catalog: &BoundedCatalog) -> Result<Option<rtdb_fold_persisted::history::DbHead>> {
        catalog.head_image_with(self.head_codec, &self.head_codec.inventory()?)
    }

    /// These jobs under the erasure `policy` of the deployment (its legal bound, rewrite bound, window and throughput are stated
    /// settings, never constants), planning the physical removal of closed units for the writers of its databases: once per
    /// window of `policy` it resolves the due units through its segment index, rewrites the files that truly hold one ahead of every
    /// other job, earliest deadline first, and keeps each database's standing against its deadlines in `behind`, judged on
    /// `time`, the keeper-witnessed time its windows and projection are judged on and never a wall clock, which that
    /// database's writer throttles its writes by.
    pub fn with_removal(mut self, policy: ErasurePolicy, behind: Arc<ErasureBehindRegistry>, time: Arc<dyn ErasureTime>) -> Self {
        self.removal = Removal { purge: UnitPurge::new(policy), standing: Some((behind, time)) };
        self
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

    /// The catalog `root` of `db_id` names, home's or the shard's own catalog it lies in ([`JobRoot::top_page`]), reading its files
    /// through the successors `db_id` follows, as its writer's head does, or `None` once collection has removed it.
    async fn root_catalog(&self, db_id: Uuid, root: JobRoot) -> Result<Option<Arc<BoundedCatalog>>> {
        if CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await? { return Ok(None); }
        let name = root.top_page(db_id);
        let names = self.object_names(db_id).await?;
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, Arc::clone(&self.store), names, Arc::clone(&self.page_cache), self.head_codec).await {
            Ok(catalog) => {
                let (store, units) = (Arc::clone(&self.store), self.units.clone());
                let successors = match self.open_head(&catalog)? {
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
        self.plan_compactions(db_id, root, |_| true, true).await
    }

    pub async fn pruning_requests(&self, db_id: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        self.plan_compactions(db_id, root, |job| job.certifies_pruning, false).await
    }

    /// Earliest bounded retry horizon in `rtdb$receipts` that `root`'s folded `witnessed_lo` has not yet reached.
    /// Returns `None` when `rtdb$receipts` has no bounded files or `witnessed_lo` already covers the earliest one.
    pub async fn pending_receipt_witness(
        &self, db_id: Uuid, root: JobRoot,
    ) -> Result<Option<rtdb_value::timestamp::Timestamp>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        if catalog.table_catalog().entry(&receipts).is_none() { return Ok(None); }
        let meta = self.open_head(&catalog)?;
        let witnessed_lo = meta.as_ref().and_then(|head| head.witnessed_lo());
        let tries = catalog.tries(&receipts).await?;
        let earliest = tries.files().iter()
            .filter_map(|file| file.descriptor.summary.as_ref().and_then(|summary| summary.earliest_retry_horizon))
            .map(rtdb_value::timestamp::Timestamp)
            .min();
        Ok(earliest.filter(|horizon| witnessed_lo.is_none_or(|lo| lo < *horizon)))
    }

    /// The keeper-witnessed lower bound folded into `root`'s metadata, if any.
    pub async fn witnessed_lo(
        &self, db_id: Uuid, root: JobRoot,
    ) -> Result<Option<rtdb_value::timestamp::Timestamp>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        Ok(self.open_head(&catalog)?.and_then(|head| head.witnessed_lo()))
    }

    /// Evaluates the catalog owner's physical removal standing against the keeper witness.
    async fn removal_standing(
        &self, db_id: Uuid, catalog: &BoundedCatalog, erased: &LineageErasures, evaluate: bool,
    ) -> Result<(UnitHits, bool)> {
        let Some((registry, time)) = &self.removal.standing else { return Ok((UnitHits::none(), false)) };
        let database = db_id;
        let behind = registry.of(database);
        let witnessed = time.witnessed_lower(database).await;
        let hits = self.removal.purge.scan(catalog, erased, &self.store, &self.memory, witnessed).await?;
        if evaluate && let Some(step) = judge_standing(&behind, &hits, witnessed, self.removal.purge.policy()) {
            match step {
                ErasureStep::Alerted => tracing::error!(metric = "rtdb_erasure_behind_total", database = %database, files = hits.len(),
                    "erasure-behind: the physical removal is projected past a deadline; its rewrites now run first, earliest deadline first"),
                ErasureStep::Throttled => tracing::error!(metric = "rtdb_erasure_throttle_total", database = %database, files = hits.len(),
                    "erasure-behind: reprioritizing did not bring the removal inside its deadlines; the database's writes are refused"),
                ErasureStep::Recovered => tracing::info!(database = %database, "The physical removal is inside its deadlines again"),
                ErasureStep::Held(_) => {}
            }
        }
        Ok((hits, behind.reprioritized()))
    }

    async fn plan_compactions(
        &self, db_id: Uuid, root: JobRoot, includes: impl Fn(&crate::job::CompactionJob) -> bool + Send, evaluate: bool,
    ) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let erased = Arc::new(erase_ledger::chain_erasures(
            self.store.as_ref(), self.domain.as_str(), &chain, &ledger, self.erase_ledger_bytes,
        ).await?);
        let (hits, exclusive) = self.removal_standing(db_id, &catalog, &erased, evaluate).await?;
        Ok(available_jobs_purging(&catalog, self.head_codec, Some(erased), root.compaction_horizon(), &hits, exclusive).await?
            .iter()
            .filter(|job| includes(job))
            .map(|job| JobRequest::compaction(*db_id.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// `db_id` and every database whose erase reaches it, from the ancestors `catalog`'s fold records and the declared
    /// losses: each ancestor's ledger is read whole, its entries after the fork included, since they still cover `db_id`.
    async fn catalog_chain(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Vec<Uuid>> {
        let ancestors = self.open_head(catalog)?.map(|meta| meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        lineage_chain(self.store.as_ref(), db_id, ancestors).await
    }

    /// The partition `root` of `db_id` names, with `tables` resident, or `None` once collection has removed the root.
    pub async fn root_partition(&self, db_id: Uuid, root: JobRoot, tables: Option<&[TableRef]>) -> Result<Option<Arc<PartitionValue>>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let erased = self.chain_erasures_now(db_id, &catalog).await?;
        partition_of(&catalog, self.head_codec, root.frontier(), tables, self.lineage_keys(db_id).await?, erased).await.map(Some)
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
        &self, root: JobRoot, head: &HeadState, erased: Arc<LineageErasures>, table: &TableRef, output: &str,
        store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let hits = self.removal.purge.scan_table(catalog, table, &erased, &self.store, &self.memory).await?;
        let Some(job) = offered_compaction(catalog, self.head_codec, Some(erased), table, output, root.compaction_horizon(), &hits).await?
            else { return Ok(None); };
        let value = partition_at(head, root.frontier())?;
        let storage = self.section_storage();
        let projections = self.maintained(head, &storage, table).await?;
        let compactor = SegmentCompactor::new(Arc::clone(store), Arc::new(AtRoot(value)),
            Arc::clone(&self.memory), self.merge_config.clone())?
            .with_projections(projections, storage);
        compactor.execute(&job, cancellation).await.map(Some)
    }

    /// A new publication for one output of a job of `db_id` planned at `root`, in the fork family `lineage`.
    fn publication(&self, db_id: Uuid, root: JobRoot, lineage: LineageId) -> JobPublication {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
        let tag = rtdb_unit_store::publication::UploadTag::writer_leased(
            Arc::clone(&self.store),
            db_id,
            rtdb_unit_store::publication::WriterEpoch::new(root.epoch),
            root.upload_expires,
        ).projected_at(root.frontier());
        JobPublication { store: self.units.sealing(Arc::clone(&keys), tag), keys }
    }

    /// The head `catalog`'s root holds for `db_id`, under its chain's erasures as they stand now.
    async fn root_head(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<HeadState> {
        let erased = self.chain_erasures_now(db_id, catalog).await?;
        head_of(catalog, self.head_codec, Some(&[]), self.lineage_keys(db_id).await?, erased).await
    }

    /// A buffer pool over the domain's units for one section job's reads.
    fn section_storage(&self) -> Arc<BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store), SECTION_POOL_BYTES, Arc::clone(&self.monotonic)))
    }

    /// Builds all runs of one file's section. The writer attaches them to its descriptor in one publication.
    async fn build_sections(
        &self, head: &HeadState, key: &SectionKey, trie: &str, store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let storage = self.section_storage();
        let maintained = self.maintained(head, &storage, &key.table).await?;
        if !maintained.keys.contains(key) { return Ok(None); }
        let snapshot = head.snapshot();
        let Some(input) = unsectioned(snapshot, key).into_iter().find(|input| input.key.to_string() == trie)
            else { return Ok(None) };
        let tries = catalog.tries(&key.table).await?;
        let file = tries.files().iter().find(|file| file.descriptor.trie_key.as_deref() == Some(trie))
            .ok_or_else(|| Anomaly::from_code(crate::errors::SECTION_FILE_NOT_NAMED,
                format!("Live trie {trie} of {} has no file in the catalog", key.table)))?;
        if file.tainted { return Ok(None); }
        let repair = Repair { memory: &self.memory, derivation: maintained.derivation.as_ref() };
        let mut names = FreshNames::new();
        let derived: Result<Vec<Section>> = async {
            let runs = derive_section_runs(snapshot, &storage, repair, input, key, cancellation);
            futures::pin_mut!(runs);
            let mut sections = Vec::new();
            while let Some(section) = runs.try_next().await? {
                if section.is_empty() { continue; }
                sections.push(section);
            }
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            Ok(sections)
        }.await;
        use publication::index_backfill::Outcome;
        let outcome = match derived {
            Ok(sections) => {
                let mut objects = Vec::new();
                for section in &sections {
                    objects.push(put_section_object(store, &mut names, section).await?);
                }
                if objects.is_empty() {
                    objects.push(put_section_object(store, &mut names, &Section::default()).await?);
                }
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                Outcome::Runs(publication::IndexRuns { objects })
            }
            Err(error) if !section_failure_is_permanent(cancellation.is_cancelled(), error.category()) => return Err(error),
            Err(error) => {
                tracing::warn!(table = %key.table, %trie, projection = ?key.identity, code = %error.code.name,
                    "Building an index section failed");
                if input.index_sections().failure(key).is_some() { return Ok(None); }
                let marker = put_section_object(store, &mut names, &Section::default()).await?;
                Outcome::Failure(publication::IndexBuildFailure { marker: Some(marker), error_code: Some(error.code.name.to_owned()) })
            }
        };
        let oid = catalog.table_catalog().require_entry(&key.table)?.oid;
        rtdb_catalog::index_backfill(oid, catalog.at(), file.meta.object.name, key.identity, key.generation, outcome).map(Some)
    }

    /// The intrinsic entity-history jobs offered by the pinned root.
    pub async fn artefact_requests(&self, db_id: Uuid, root: JobRoot, _cancellation: &CancellationToken) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(Vec::new()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(Vec::new()); };
        let jobs = plan_derived_jobs(&value);
        Ok(jobs.iter().map(|job| JobRequest::derived(*db_id.as_bytes(), root, ledger.clone(), job)).collect())
    }

    /// Retires, through `db_writer`, every derived record `root` of `db_id` no longer covers: over a superseded owner
    /// view, of a superseded format, of a retired SQL pack kind, or of a dropped ordered index. A retirement builds
    /// nothing, so the writer publishes it itself, planned against the chain's ledgers as they stand now like any job.
    pub async fn retire_artefacts(&self, db_id: Uuid, root: JobRoot, db_writer: &dyn JobWriter,
        cancellation: &CancellationToken) -> Result<bool>
    {
        let Some(value) = self.root_partition(db_id, root, None).await? else { return Ok(false); };
        let head = value.head()?;
        let base = head.catalog().at();
        let chain = self.catalog_chain(db_id, head.catalog()).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let publisher = &Planned { writer: db_writer, root, planned: ledger };
        let mut retirements = uncovered_records(&value);
        for table in head.catalog().tables() {
            if cancellation.is_cancelled() { return Ok(true); }
            let detached = rtdb_fold_persisted::index::sql::detached_ordered(&head.meta, table, head.cut())?;
            if detached.is_empty() { continue; }
            let tries = head.catalog().tries(table).await?;
            let sections = tries.files().iter().flat_map(|file| file.descriptor.index_objects())
                .filter_map(|(identity, name)| detached.contains(&identity).then_some(rtdb_catalog::Retirement::File(name)));
            let names = retirements.entry(table.clone()).or_default();
            names.extend(sections);
            names.sort_unstable();
            names.dedup();
        }
        let mut replan = false;
        for (table, retirements) in retirements {
            if cancellation.is_cancelled() { return Ok(true); }
            if retirements.is_empty() { continue; }
            replan = true;
            let entry = value.table_catalog().require_entry(&table)?;
            rtdb_catalog::io::retire_derived(publisher, entry, base, retirements).await?;
        }
        Ok(replan)
    }

    async fn build_artefact(
        &self, value: Arc<PartitionValue>, job: &JobKind, store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let Some(derived) = plan_derived_jobs(&value)
            .into_iter().find(|offered| job.names_derived(offered)) else {
            return Ok(None);
        };
        let captured = Captured::new(cancellation);
        let built = build_derived_job(&derived, &AtRoot(value), &captured, Arc::clone(store),
            Arc::clone(&self.memory), &captured.stop).await;
        captured.take(built.map(drop))
    }

    /// Builds `job` as one publication of its own, and records its objects' names in the publication's keyring before
    /// returning the `Publish` the writer appends.
    async fn build_job(&self, db_id: Uuid, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        let root = request.root;
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let job = &request.job;
        if catalog.table_catalog().entry(job.table()).is_none() { return Ok(None); }
        let meta = self.open_head(&catalog)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_META, "The job's root records no fold metadata"))?;
        let ancestors = meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = lineage_chain(self.store.as_ref(), db_id, ancestors).await?;
        let erased = Arc::new(erase_ledger::chain_erasures(
            self.store.as_ref(), self.domain.as_str(), &chain, &request.ledger, self.erase_ledger_bytes,
        ).await?);
        let publication = self.publication(db_id, root, meta.lineage_id());
        let head = HeadState::from_parts((*catalog).clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()), self.lineage_keys(db_id).await?)?
            .make_resident(std::slice::from_ref(job.table())).await?
            .with_lineage_erasures(Arc::clone(&erased));
        let store = &publication.store;
        let built = match job {
            JobKind::Compaction { table, output } => self.build_compaction(root, &head, erased, table, output, store, cancellation).await?,
            JobKind::Artefact { .. } => self.build_artefact(partition_at(&head, root.frontier())?, job, store, cancellation).await?,
            JobKind::Sections { key, trie } => self.build_sections(&head, key, trie, store, cancellation).await?,
        };
        if cancellation.is_cancelled() { return Err(crate::closed()); }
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
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension, frontier: u64, tables: Option<&[TableRef]>, lineage_keys: LineageKeys,
    erased: Arc<LineageErasures>,
) -> Result<Arc<PartitionValue>> {
    let head = head_of(catalog, codec, tables, lineage_keys, erased).await?;
    partition_at(&head, frontier)
}

fn partition_at(head: &HeadState, frontier: u64) -> Result<Arc<PartitionValue>> {
    let flushed = TransactionKey {
        tx_id: TxId(i64::try_from(frontier).map_err(|_| Anomaly::from_code(crate::errors::ROOT, "The root's frontier overflows"))?),
        system_time: head.cut().system_time,
    };
    Ok(Arc::new(PartitionValue::at_head(head, Some(flushed), TrieConfig::default())))
}

/// The head `catalog`'s root holds, with `tables` resident, or every table where `None`, under the lineage's erasures.
async fn head_of(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension, tables: Option<&[TableRef]>, lineage_keys: LineageKeys, erased: Arc<LineageErasures>,
) -> Result<HeadState> {
    let meta = catalog.head_image_with(codec, &codec.inventory()?)?
        .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_META, "The job's root records no fold metadata"))?;
    let all;
    let tables = match tables {
        Some(tables) => tables,
        None => {
            all = catalog.tables().cloned().collect::<Vec<_>>();
            &all
        }
    };
    Ok(HeadState::from_parts(catalog.clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()), lineage_keys)?
        .make_resident(tables).await?
        .with_lineage_erasures(erased))
}

/// The bytes the files a section job reads may hold in its buffer pool.
const SECTION_POOL_BYTES: usize = 64 << 20;


/// The domain's worker: builds every request against the root it names.
#[async_trait::async_trait]
impl JobBuilder for DomainJobs {
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        let db_id = Uuid::from_bytes(request.database_id);
        let root = request.root;
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if !CollectionRecords::new(self.store.as_ref()).registered_root(db_id, root.through, root.digest).await? {
            return Ok(None);
        }
        // A job whose root is collected under it fails on the missing file, and the planner offers it again at a newer root.
        self.build_job(db_id, request, cancellation).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_catalog::ErasureStage;
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::unit_purge::Hit;

    const DAY: i64 = 86_400_000_000;

    #[test]
    fn only_durable_section_build_errors_can_install_a_failure_marker() {
        for category in [
            AnomalyCategory::Interrupted,
            AnomalyCategory::Unavailable,
            AnomalyCategory::Busy,
            AnomalyCategory::NotFound,
            AnomalyCategory::Forbidden,
            AnomalyCategory::Fault,
            AnomalyCategory::Conflict,
        ] {
            assert!(!section_failure_is_permanent(false, category));
        }
        assert!(!section_failure_is_permanent(true, AnomalyCategory::Incorrect));
        assert!(section_failure_is_permanent(false, AnomalyCategory::Incorrect));
        assert!(section_failure_is_permanent(false, AnomalyCategory::Unsupported));
    }

    /// A fixed answer for the keepers' witness, as the effects port gives it, and a count of the questions asked.
    struct Witness(Option<Timestamp>, std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl ErasureTime for Witness {
        async fn witnessed_lower(&self, _db: Uuid) -> Option<Timestamp> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.0
        }
    }

    fn policy() -> ErasurePolicy {
        ErasurePolicy::new(EraseInflight::DEFAULT)
            .with_bounds(Duration::from_secs(10 * 86_400), Duration::from_secs(5 * 86_400), Duration::from_secs(86_400), 1_000_000).unwrap()
    }

    /// One file of 1 MB/s times five days that must be rewritten by day ten (GUESSED FIXTURE, unrun: the byte count stands for
    /// five days of rewriting at the policy's throughput).
    fn owed() -> UnitHits {
        UnitHits::of([(1, Hit { rewrite_deadline: Timestamp(5 * DAY), erase_by: Timestamp(10 * DAY), bytes: 1_000_000 * 86_400 * 5 })])
    }

    #[tokio::test]
    async fn a_legacy_redaction_is_rewritten_without_throttling_the_database() -> Result<()> {
        check_legacy_erasure_rewrite(false).await
    }

    #[tokio::test]
    async fn a_mixed_layout_erasure_rewrite_publishes_and_the_database_stays_on_track() -> Result<()> {
        check_legacy_erasure_rewrite(true).await
    }

    async fn check_legacy_erasure_rewrite(mixed: bool) -> Result<()> {
        use rtdb_blob::key::ObjectKey;
        use rtdb_fold_persisted::PartitionState;
        use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication};
        use rtdb_format::{
            batch::{EventBatch, build_event_batch},
            event::{EventPositionLayout, StoredEvent, StoredOperation},
            ipc::{ArrowFile, pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            table_keys::TrieKey,
        };
        use rtdb_unit_store::{StoredUnit, unit_name::UnitName};
        use rtdb_value::{
            coord::{Lsn, SpaceId, Version}, id::Iid,
            object::{ObjectName, PhysicalObjectName, published_object_key}, ordered::StructFields,
            position::TxId, time::{EventOrigin, EventPosition, Interval}, unit_digest::{UNITS, UnitDigest}, value::Value,
        };
        use sha2::{Digest, Sha256};

        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(64 << 20);
        let seed = rtdb_keys::memory::stats_seed();
        let database = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
        let table = TableRef::new("public", "docs");
        let unrelated = TableRef::new("public", "unrelated");
        let tables = TableCatalog::default().with_entries_for([table.clone(), unrelated.clone()])?;
        let entry = tables.entry(&table).unwrap().clone();
        let state = Arc::new(PartitionState::new(PartitionValue::loaded(Default::default(), tables.clone(), None,
            TrieConfig::default(), rtdb_keys::memory::lineage_keys())));
        let catalog = BoundedCatalog::empty(SpaceId([1; 32]), tables, Arc::clone(&store),
            rtdb_keys::memory::object_name_key(), PageCache::new(Arc::clone(&memory)));
        let units = Value::list(vec![Value::Binary(b"closed".to_vec())]);
        let fields = StructFields::from([(UNITS.into(), units.logical_type())]);
        let valid_time = Interval::new(Timestamp(20), Timestamp::MAX)?;
        let row = |iid| StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: Iid([iid; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time, recency: None,
            operation: StoredOperation::Put(StructFields::from([(UNITS.into(), units.clone())])),
        };
        let open = |iid| StoredEvent {
            operation: StoredOperation::Put(StructFields::from([(UNITS.into(), Value::list(vec![Value::Binary(b"open".to_vec())]))])),
            ..row(iid)
        };
        let mut right_rows = vec![row(64), row(65)];
        if mixed { right_rows.push(open(66)); }
        let pages = [build_event_batch(&[row(1)], Some(fields.clone()), None)?,
            build_event_batch(&right_rows, Some(fields.clone()), None)?];
        let mut metadata = MetadataBuilder::new(false, true, seed);
        let left = metadata.write_leaf(&pages[0])?;
        let right = metadata.write_leaf(&pages[1])?;
        metadata.write_iid_branch([Some(left), Some(right), None, None])?;
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
        let name = |sequence| PhysicalObjectName { database_id: database, sequence }.history_name();
        let unit = |name| -> Result<_> { Ok(UnitName::new(ObjectKey::new(published_object_key(name)?)?)?) };
        let object = |name: ObjectName, stored: StoredUnit| publication::PhysicalObject {
            name: Some(name.into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), ..Default::default()
        };
        let flush = async |catalog: BoundedCatalog, sequence: u64, tail: (Version, Version),
            pages: &[arrow_array::RecordBatch], metadata: Vec<u8>| -> Result<(BoundedCatalog, [u8; 32])> {
            let data = store.put_unit(&unit(name(sequence))?, &ARROW_FILE, write_file(pages[0].schema_ref(), pages)?.into()).await?;
            let meta = store.put_unit(&unit(name(sequence + 1))?, &rtdb_layout::FIXED, metadata.into()).await?;
            let file = publication::File {
                data: Some(object(name(sequence), data)), metadata: Some(object(name(sequence + 1), meta)),
                trie_key: Some(TrieKey::l0(tail.1)?.to_string()), ..Default::default()
            };
            let record = PublishRecord::new(&Publication {
                table_oid: entry.oid, base: Lsn(tail.1.0), inputs: Vec::new(), tail: Some(tail),
                outputs: vec![ObjectRef::try_from(&file)?], drop_markers_below: None, absorbs_erase: None, horizon: None,
            }, vec![file])?;
            Ok((catalog.step(Version(tail.1.0 + 1), &CatalogEvent::Publish(record)).unwrap(), data.sha256))
        };
        let (mut catalog, legacy_digest) = flush(catalog, 1, (Version(0), Version(1)), &pages, metadata.write()?).await?;
        let positioned = [
            StoredEvent { position: Some(EventPosition { transaction: TxId(3), ordinal: 7 }), ..row(2) },
            StoredEvent { position: Some(EventPosition { transaction: TxId(3), ordinal: 8 }),
                origin: Some(EventOrigin([42; 32])), ..open(3) },
        ];
        let mut inputs = vec![name(1)];
        if mixed {
            let pages = [build_event_batch(&positioned, Some(fields), None)?];
            let mut metadata = MetadataBuilder::new(false, true, seed);
            metadata.write_leaf(&pages[0])?;
            let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            (catalog, _) = flush(catalog, 3, (Version(1), Version(3)), &pages, metadata.write()?).await?;
            inputs.push(name(3));
        }
        let purge = UnitPurge::new(policy());
        let witnessed = Some(Timestamp(4 * DAY));
        let closed = UnitDigest::of(b"closed");
        let mut erased = LineageErasures::default();
        erased.close_units([closed.0], Timestamp(10 * DAY));
        erased.due_units([closed.0], Timestamp(10 * DAY));
        let erased = Arc::new(erased);
        let hits = purge.scan(&catalog, &erased, &store, &memory, witnessed).await?;
        assert_eq!(hits.len(), inputs.len());
        assert_eq!(purge.scan_table(&catalog, &table, &erased, &store, &memory).await?, hits);
        assert!(purge.scan_table(&catalog, &unrelated, &erased, &store, &memory).await?.is_empty());
        let behind = ErasureBehindRegistry::default().of(database);
        for _ in 0..2 {
            assert_eq!(judge_standing(&behind, &hits, witnessed, purge.policy()), Some(ErasureStep::Held(ErasureStage::OnTrack)));
            assert!(!behind.throttled());
        }
        let mut jobs = available_jobs_purging(&catalog, &rtdb_fold_persisted::BaseHead, Some(Arc::clone(&erased)),
            None, &hits, behind.reprioritized()).await?;
        assert_eq!(jobs.len(), 1);
        let job = jobs.pop().unwrap();
        assert!(job.purge_deadline().is_some());
        let compactor = SegmentCompactor::new(Arc::clone(&store), state, Arc::clone(&memory), MergeConfig::default())?;
        let rewrite = compactor.execute(&job, &CancellationToken::new()).await?;
        assert_eq!(rewrite.publication().inputs, inputs);
        let catalog = catalog.step(Version(catalog.at().0 + 1), &CatalogEvent::Publish(rewrite)).unwrap();
        let hits = purge.scan(&catalog, &erased, &store, &memory, witnessed).await?;
        assert!(hits.is_empty());
        assert_eq!(judge_standing(&behind, &hits, witnessed, purge.policy()), Some(ErasureStep::Held(ErasureStage::OnTrack)));
        assert!(!behind.throttled());
        let tries = catalog.tries(&table).await?;
        let [output] = tries.files() else { panic!("expected one live replacement") };
        let key = rtdb_catalog::CatalogTrie::published(&output.descriptor)?.data_key();
        let bytes = store.read_object(&key, rtdb_store::ObjectRead::Whole).await?;
        let mut file = ArrowFile::open(bytes.to_vec().into(), None)?;
        assert_eq!(EventPositionLayout::from_schema(&file.schema()),
            if mixed { EventPositionLayout::Mixed } else { EventPositionLayout::Unpositioned });
        let mut events = Vec::new();
        for page in 0..file.page_count() {
            let events_on_page = EventBatch::new(file.read_page(page)?)?;
            for row in 0..events_on_page.len() {
                events.push(events_on_page.read_event(row)?);
            }
        }
        let origin = |page: u64, index: u64| Some(EventOrigin(Sha256::digest([
            b"rtdb/legacy-redaction-origin/v1".as_slice(), &legacy_digest, &page.to_be_bytes(), &index.to_be_bytes(),
        ].concat()).into()));
        let mut expected = Vec::from([(1, 0, 0), (64, 1, 0), (65, 1, 1)].map(|(iid, page, index)| StoredEvent {
            origin: origin(page, index),
            operation: StoredOperation::Redacted,
            ..row(iid)
        }));
        if mixed {
            expected.extend([
                StoredEvent { operation: StoredOperation::Redacted, ..positioned[0].clone() },
                positioned[1].clone(),
                StoredEvent { origin: origin(1, 2), ..open(66) },
            ]);
            expected.sort_by_key(|event| event.iid);
        }
        assert_eq!(events, expected);
        Ok(())
    }

    /// SHARD-v2 §5.1 K11, X20: the removal pass resolves a due unit through its segment index to exactly the files whose sets
    /// hold it, judges a file whose set it cannot read by its Bloom filter, and prunes the files a purge rewrite replaced.
    #[tokio::test]
    async fn the_removal_pass_resolves_a_due_unit_to_exactly_the_files_whose_sets_hold_it() -> Result<()> {
        use rtdb_blob::key::ObjectKey;
        use rtdb_fold_persisted::PartitionState;
        use rtdb_catalog::{CatalogEvent, SegmentUnits, TableCatalog, publish::Publication, put_unit_set};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder, table_keys::TrieKey};
        use rtdb_unit_store::{StoredUnit, unit_name::UnitName};
        use rtdb_value::{coord::{Lsn, SpaceId, Version}, id::Iid, object::{ObjectName, PhysicalObjectName, published_object_key},
            ordered::StructFields, time::Interval, unit_digest::{UNITS, UnitDigest}, value::Value};

        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(64 << 20);
        let seed = rtdb_keys::memory::stats_seed();
        let database = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0002);
        let table = TableRef::new("public", "docs");
        let tables = TableCatalog::default().with_entries_for([table.clone()])?;
        let entry = tables.entry(&table).unwrap().clone();
        let state = Arc::new(PartitionState::new(PartitionValue::loaded(Default::default(), tables.clone(), None,
            TrieConfig::default(), rtdb_keys::memory::lineage_keys())));
        let mut catalog = BoundedCatalog::empty(SpaceId([2; 32]), tables, Arc::clone(&store),
            rtdb_keys::memory::object_name_key(), PageCache::new(Arc::clone(&memory)));
        let probe = Value::list(vec![Value::Binary(b"x".to_vec())]);
        let fields = StructFields::from([(UNITS.into(), probe.logical_type())]);
        let valid_time = Interval::new(Timestamp(20), Timestamp::MAX)?;
        let row = |iid: u8, units: &[&[u8]]| StoredEvent {
            admission: None, position: None, origin: None, entity_key: None, iid: Iid([iid; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time, recency: None,
            operation: StoredOperation::Put(StructFields::from([(UNITS.into(),
                Value::list(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect()))])),
        };
        let name = |sequence| PhysicalObjectName { database_id: database, sequence };
        let unit = |name: PhysicalObjectName| -> Result<_> { Ok(UnitName::new(ObjectKey::new(published_object_key(name.history_name())?)?)?) };
        let object = |name: PhysicalObjectName, stored: StoredUnit| publication::PhysicalObject {
            name: Some(name.history_name().into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), ..Default::default()
        };
        // Each file: one page of rows, its filter and, unless `lost`, its exact set; a lost set names an object never written.
        let files: [(u64, &[(u8, &[&[u8]])], bool); 6] = [
            (1, &[(1, &[b"closed"]), (2, &[b"open"])], false),
            (2, &[(3, &[b"open"])], false),
            (3, &[(4, &[b"other"]), (5, &[])], false),
            (4, &[(6, &[b"open", b"closed"])], false),
            (5, &[(7, &[b"closed"])], true),
            (6, &[(8, &[b"other"])], true),
        ];
        for &(n, rows, lost) in &files {
            let events: Vec<StoredEvent> = rows.iter().map(|(iid, units)| row(*iid, units)).collect();
            let page = build_event_batch(&events, Some(fields.clone()), None)?;
            let mut evidence = SegmentUnits::for_table(&table);
            evidence.observe_page(&page, &memory)?;
            let evidence = evidence.finish()?;
            let mut metadata = MetadataBuilder::new(false, true, seed);
            metadata.write_leaf(&page)?;
            let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            let sequence = n * 10;
            let data = store.put_unit(&unit(name(sequence))?, &ARROW_FILE, write_file(page.schema_ref(), &[page.clone()])?.into()).await?;
            let meta = store.put_unit(&unit(name(sequence + 1))?, &rtdb_layout::FIXED, metadata.write()?.into()).await?;
            let unit_set = if lost {
                Some(publication::PhysicalObject { name: Some(name(sequence + 2).history_name().into()), sha256: Some(vec![7; 32]),
                    length: Some(9), ..Default::default() })
            } else {
                put_unit_set(&store, name(sequence + 2), &evidence.set).await?
            };
            let file = publication::File {
                data: Some(object(name(sequence), data)), metadata: Some(object(name(sequence + 1), meta)),
                trie_key: Some(TrieKey::l0(Version(n))?.to_string()), unit_filter: Some(evidence.filter),
                unit_count: unit_set.as_ref().map(|_| evidence.set.len() as u64), unit_set, ..Default::default()
            };
            let record = PublishRecord::new(&Publication {
                table_oid: entry.oid, base: Lsn(n), inputs: Vec::new(), tail: Some((Version(n - 1), Version(n))),
                outputs: vec![ObjectRef::try_from(&file)?], drop_markers_below: None, absorbs_erase: None, horizon: None,
            }, vec![file])?;
            catalog = catalog.step(Version(n + 1), &CatalogEvent::Publish(record)).unwrap();
        }

        let purge = UnitPurge::new(policy());
        let witnessed = Some(Timestamp(4 * DAY));
        let mut erased = LineageErasures::default();
        erased.close_units([UnitDigest::of(b"closed").0], Timestamp(10 * DAY));
        erased.due_units([UnitDigest::of(b"closed").0], Timestamp(10 * DAY));
        let erased = Arc::new(erased);
        let file_of = |n: u64| name(n * 10).history_name();
        let hit_files = |hits: &UnitHits| hits.iter().map(|(file, _)| *file).collect::<Vec<ObjectName>>();

        assert_eq!(purge.registered(&catalog, &table), (0, 0), "no erase is due before the first window, and nothing is indexed");
        let hits = purge.scan(&catalog, &erased, &store, &memory, witnessed).await?;
        assert_eq!(hit_files(&hits), [1, 4, 5].map(file_of), "the files whose sets hold the unit, and the unreadable set's filter hit");
        assert_eq!(purge.registered(&catalog, &table), (4, 2), "four exact sets indexed, two judged by their filters");
        assert!(hits.iter().all(|(_, hit)| hit.erase_by == Timestamp(10 * DAY) && hit.bytes > 0));
        assert_eq!(purge.scan(&catalog, &erased, &store, &memory, witnessed).await?, hits, "a held index answers the next window alike");
        assert_eq!(purge.scan_table(&catalog, &table, &erased, &store, &memory).await?, hits);

        let behind = ErasureBehindRegistry::default().of(database);
        let jobs = available_jobs_purging(&catalog, &rtdb_fold_persisted::BaseHead, Some(Arc::clone(&erased)),
            None, &hits, behind.reprioritized()).await?;
        let compactor = SegmentCompactor::new(Arc::clone(&store), state, Arc::clone(&memory), MergeConfig::default())?;
        let mut rewritten = Vec::new();
        for job in jobs.into_iter().filter(|job| job.purge_deadline().is_some()) {
            let rewrite = compactor.execute(&job, &CancellationToken::new()).await?;
            rewritten.extend(rewrite.publication().inputs.iter().copied());
            catalog = catalog.step(Version(catalog.at().0 + 1), &CatalogEvent::Publish(rewrite)).unwrap();
        }
        assert!([1, 4, 5].map(file_of).iter().all(|file| rewritten.contains(file)), "every file holding the unit is rewritten");
        assert!(purge.scan(&catalog, &erased, &store, &memory, witnessed).await?.is_empty(), "the outputs hold no closed unit");
        let live = catalog.tries(&table).await?.files().len();
        let (indexed, unindexed) = purge.registered(&catalog, &table);
        assert_eq!((indexed + unindexed, unindexed), (live, 0), "the rewritten inputs are pruned and the outputs indexed by their sets");

        let mut cleared = LineageErasures::default();
        cleared.close_units([], Timestamp(10 * DAY));
        assert!(purge.scan(&catalog, &cleared, &store, &memory, witnessed).await?.is_empty());
        assert_eq!(purge.registered(&catalog, &table), (0, 0), "with no closed unit left the index is dropped");
        Ok(())
    }

    /// SHARD-v2 §5.1 K11, X20: the same owed rewrite is on track or behind according to the keeper-witnessed time the port gives,
    /// and with none witnessed nothing is judged and the standing holds. The throttle follows the witnessed time, never a clock.
    #[tokio::test]
    async fn the_deadline_is_judged_on_the_time_the_keepers_witnessed() {
        let (db, hits, policy) = (Uuid::from_u128(7), owed(), policy());
        let behind = ErasureBehind::default();

        let early = Witness(Some(Timestamp(0)), Default::default());
        let witnessed = early.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, witnessed, &policy), Some(ErasureStep::Held(ErasureStage::OnTrack)), "five days of work by day ten, from day zero");

        let late = Witness(Some(Timestamp(7 * DAY)), Default::default());
        let witnessed = late.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, witnessed, &policy), Some(ErasureStep::Alerted), "from day seven the same work finishes on day twelve");
        assert_eq!(judge_standing(&behind, &hits, witnessed, &policy), Some(ErasureStep::Throttled), "a second evaluation still behind throttles");

        let unwitnessed = Witness(None, Default::default());
        let witnessed = unwitnessed.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, witnessed, &policy), None, "with no witness nothing is judged");
        assert_eq!(behind.stage(), ErasureStage::Throttled, "and the standing holds as it was");
        assert_eq!(unwitnessed.1.load(std::sync::atomic::Ordering::SeqCst), 1, "the port was asked once, for this database");

        let back = Witness(Some(Timestamp(0)), Default::default());
        let witnessed = back.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, witnessed, &policy), Some(ErasureStep::Recovered), "witnessed time inside the deadlines ends the throttle");
    }
}
