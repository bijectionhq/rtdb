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

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};

use futures::TryStreamExt;
use bijection_effects::{Monotonic, Tick};
use {rtdb_storage_encoding::object::{ObjectName, ObjectRef}, rtdb_keys::names::LineageId, rtdb_budget::memory::MemoryBudget};
use rtdb_fold_core::erasure::{ErasurePolicy, LedgerMark, LineageErasures};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogFile, PageCache, roots::SuccessorSource};
use rtdb_erase_ledger::coverage::ErasureCoverage;
use rtdb_catalog::{Decision, ErasureBehind, ErasureBehindRegistry, ErasureStage, ErasureStep};
use crate::derived_kinds::DerivedKinds;
use rtdb_catalog::derived::DerivedPublisher;
use rtdb_erase_ledger::erase_ledger;
use rtdb_fold_persisted::live::LiveIndex;
use rtdb_fold_persisted::{PartitionValue, head::HeadState};
use rtdb_format::trie::TrieConfig;
use rtdb_catalog::{ColdPlan, PublishRecord, proto::publication};
use rtdb_fold_persisted::index::{FileSection, Repair, SectionDerivation, file_section, unsectioned};
use rtdb_fold_persisted::persisted::{SectionRows, cold_run_trie, file_row_groups};
use rtdb_index::section::{Section, SectionKey};
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::allocation::ObjectAllocator;
use crate::key_tables::{SectionRuns, put_section_object, store_past_limit};
use rtdb_keys::lineage::{LineageKeys, LineageSecrets, ObjectNameKey};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::keyrings::PublicationKeys;
use rtdb_unit_store::publication::lease::UploadLease;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::{coord::DatabaseId, id::Iid, position::{TransactionKey, TxId}};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_storage_encoding::id::TableRef};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::section_step::{Step, Verdict, verdict};
use super::{ColdOffloadRecord, JobBuilder, JobKind, JobReply, JobRequest, JobRoot, offered_compaction_with_cold};

mod cold_erasure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_w29_step;
mod index_planning;
use domain_step::{
    ColdOffloadGate, ExecuteFinalize, RefusalAction, RemovalReportKind,
    RemovalStageKind, capture_first, captured_result, classify_job_refusal, classify_removal_report,
    cold_offload_gate, cold_offload_oldest_admitted, cold_offload_table_within_limit,
    finalize_job_execution, lost_work, measured_rate_is_slow, offload_run_masked, owed_read_within_budget,
    pick_cold_offload_stop, reported_state, root_is_registered, root_missing_is_collected,
    section_failure_already_recorded, should_read_owed_before_judging,
};
use domain_w29_step::{Marker, failure_marker, is_settled_history, judges_rate};
use crate::compact::cold_tier::{
    ColdTierPolicy, publish_cold_manifest_offload, select_offloadable_cold_runs, table_cold_profile,
};
use crate::compact::offload_step::{Run, answers_for, may_leave};
#[cfg(test)]
use crate::job::available_jobs_purging;
use crate::failure::{JobRefusal, RemovalBehind, RemovalState};
use crate::unit_purge::{Scan, UnitHits, UnitPurge};
use crate::walk::{Answers, each, unless_failed};
use crate::{MergeConfig, SegmentCompactor, SnapshotSource, build_derived_job,
    plan_derived_jobs, uncovered_records};

/// The writer of one database, as its job loop reaches it: the roots it plans at, and the publication of each result.
#[async_trait::async_trait]
pub trait JobWriter: Send + Sync {
    /// The newest Home root the writer published, which a pass plans at.
    async fn job_root(&self) -> Result<Option<JobRoot>>;

    /// When the claims end of the uploads of a job that starts now.
    async fn upload_deadline(&self) -> Result<u64>;

    /// A later end for the claims of a running job's uploads, which `root` holds to its present end. Refused where that
    /// end is too near, where an erase was committed after the job was `planned`, and under another writer epoch.
    async fn renew_uploads(&self, root: &JobRoot, planned: &LedgerMark) -> Result<u64>;

    /// Whether claims that end at `expires` still leave the margin that a publication needs.
    async fn uploads_held(&self, expires: u64) -> Result<bool>;

    /// The available Home catalog for retirement.
    async fn retirement_owners(&self) -> Result<Vec<super::RetirementOwner>>;

    /// Publishes a job's output over the planned root and ledger mark, in Home write order.
    async fn publish_job(&self, root: &JobRoot, record: PublishRecord, planned: LedgerMark) -> Result<Decision>;

    /// Atomically commits a cold-manifest offload over the planned root and ledger mark,
    /// retiring the offloaded hot runs from `BoundedCatalog` and recording the `ColdManifestSummary`
    /// in `DbHead` / `HeadState`'s `ColdArchiveRoot`.
    async fn publish_cold_offload(
        &self,
        root: &JobRoot,
        offload: ColdOffloadRecord,
        planned: LedgerMark,
    ) -> Result<Decision>;

    /// Advances the ordered router lifecycle and reports whether it made progress or is still waiting on work.
    async fn maintain_routers(&self, cancellation: &CancellationToken) -> Result<bool>;
}

/// The jobs of one kind that a root offers, with the tables that could not be planned. Those do not hold back the others, and
/// a later pass plans them again.
#[derive(Default)]
pub struct JobPlan {
    pub requests: Vec<JobRequest>,
    pub unreadable: Vec<(TableRef, Anomaly)>,
}

impl JobPlan {
    /// The jobs, for a caller that needs every table planned.
    pub fn complete(self) -> Result<Vec<JobRequest>> { unless_failed(self.requests, self.unreadable) }

    /// Takes the jobs of `table`, or the reason why it could not be planned.
    fn add(&mut self, table: &TableRef, requests: Result<Vec<JobRequest>>) {
        match requests {
            Ok(requests) => self.requests.extend(requests),
            Err(error) => self.unreadable.push((table.clone(), error)),
        }
    }

    fn of<R: IntoIterator<Item = JobRequest>>(walk: Answers<&TableRef, R, Anomaly>) -> Self {
        Self {
            requests: walk.done.into_iter().flat_map(|(_, requests)| requests).collect(),
            unreadable: walk.failed.into_iter().map(|(table, error)| (table.clone(), error)).collect(),
        }
    }
}

/// `db_id` followed by its lineage chain through the ancestors of `descent`, nearest first, declared losses included,
/// from the birth records `store` holds. Refused where a record that must be there is not: a shorter chain would serve
/// erased rows. [`descent`](rtdb_fold_persisted::history::DbHead::descent) gives what `db_id`'s own fold says.
pub async fn lineage_chain(store: &UnitStore, db_id: Uuid, descent: rtdb_unit_store::lineage::Descent) -> Result<Vec<Uuid>> {
    rtdb_unit_store::lineage::chain_of(store, db_id, descent).await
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
    masking_marks: Option<erase_ledger::MaskingMarks>,
    monotonic: Arc<dyn Monotonic>,
    removal: Removal,
    /// The erase job's evidence a cold manifest's erase settlement waits on.
    coverage: Arc<dyn ErasureCoverage>,
    observer: Arc<dyn crate::CompactionObserver>,
    refusals: super::refusals::Refusals,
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
/// is early and never late. The tables of `unread` may owe more than `hits` say, so with one of them the database is not said to be on
/// track again. A throttle still ends for the other tables ([`ErasureBehind::evaluate`]).
fn judge_standing(
    behind: &ErasureBehind, hits: &UnitHits, unread: &BTreeSet<TableRef>, witnessed: Option<rtdb_value::timestamp::Timestamp>, policy: &ErasurePolicy,
) -> Option<ErasureStep> {
    let in_time = hits.finish_within(witnessed?, policy);
    Some(behind.evaluate(in_time, unread))
}

/// The physical removal of closed units (SHARD-v2 §5.1 K11) as one domain's jobs plan it.
struct Removal {
    /// The pass that finds the files holding a closed unit; a worker that only builds a job runs it too, to plan the job again.
    purge: UnitPurge,
    /// Where a node that plans jobs for its databases' writers keeps each database's standing against its deadlines, and the
    /// keeper-witnessed time it judges the windows and its projection by; `None` for a node that only builds.
    standing: Option<(Arc<ErasureBehindRegistry>, Arc<dyn ErasureTime>)>,
    paces: super::removal_pace::RemovalPaces,
}

/// The first row of `rows` whose entries alone cannot be made, with its refusal. `None` where the derivation fails without a row
/// too, so no row is to blame.
fn failing_row(derivation: &dyn SectionDerivation, key: &SectionKey, rows: &SectionRows) -> Option<(Iid, Anomaly)> {
    derivation.derive(key, &[], &BTreeMap::new()).ok()?;
    rows.events.chunk_by(|event, next| event.iid == next.iid)
        .find_map(|row| Some((row.first()?.iid, derivation.derive(key, row, &rows.histories).err()?)))
}

/// What ended a derivation early: the step that failed, the one row to blame if there is one, and the reason.
type SectionFault = (Step, Option<Iid>, Anomaly);

/// The next rows of a run, `None` behind the last. A read that `cancelled` ended early is a fault too.
fn read_step(read: Result<Option<SectionRows>>, cancelled: bool) -> std::result::Result<Option<SectionRows>, SectionFault> {
    match read {
        Ok(None) if cancelled => Err((Step::Reading, None, crate::closed())),
        read => read.map_err(|error| (Step::Reading, None, error)),
    }
}

/// The fault of a derivation that refused `rows` with `error`.
fn row_fault(derivation: &dyn SectionDerivation, key: &SectionKey, rows: &SectionRows, error: Anomaly) -> SectionFault {
    match failing_row(derivation, key, rows) {
        Some((row, error)) => (Step::Row, Some(row), error),
        None => (Step::Rows, None, error),
    }
}

/// Derives `key`'s entries of the rows of `input` into `runs`, and answers what ended that early. A run is stored as soon as the
/// held entries pass their limit.
#[expect(clippy::too_many_arguments, reason = "the read's snapshot, storage and repair, the run and key, and the output store")]
async fn derive_section(
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot, storage: &Arc<BufferPool>, repair: Repair<'_>,
    input: &rtdb_catalog::CatalogTrie, key: &SectionKey, store: &Arc<UnitStore>, runs: &mut SectionRuns,
    cancellation: &CancellationToken,
) -> Result<Option<SectionFault>> {
    let groups = file_row_groups(snapshot, storage, repair.memory, &key.table, input, cancellation);
    futures::pin_mut!(groups);
    loop {
        let rows = match read_step(groups.try_next().await, cancellation.is_cancelled()) {
            Ok(Some(rows)) => rows,
            Ok(None) => return Ok(None),
            Err(fault) => return Ok(Some(fault)),
        };
        match repair.derivation.derive(key, &rows.events, &rows.histories) {
            Ok(section) => runs.extend(key.clone(), section)?,
            Err(error) => return Ok(Some(row_fault(repair.derivation, key, &rows, error))),
        }
        drop(rows);
        store_past_limit(&mut [&mut *runs], repair.memory, store).await?;
    }
}

/// The failure marker that `fault` leaves on `input`, or `None` where the run already records the failure, or a final one.
/// A failure that leaves no marker is given back as the error.
async fn section_failure(
    input: &rtdb_catalog::CatalogTrie, key: &SectionKey, store: &Arc<UnitStore>, names: &ObjectAllocator,
    cold: bool, stopped: bool, fault: SectionFault,
) -> Result<Option<publication::index_backfill::Outcome>> {
    let (step, row, error) = fault;
    let found = verdict(stopped, step, error.category());
    let row = match failure_marker(found == Verdict::Final, found == Verdict::Waits, cold) {
        Marker::Row => row,
        Marker::Reason => None,
        Marker::Nothing => return Err(error),
    };
    tracing::warn!(table = %key.table, trie = %input.key, projection = ?key.identity, code = error.code.name, row = ?row,
        "Building an index section failed");
    if is_recorded(input, key, row) { return Ok(None); }
    store_failure(store, names, error, row).await.map(Some)
}

/// Whether `input` already records a failure of `key` that says as much as one of `row`.
fn is_recorded(input: &rtdb_catalog::CatalogTrie, key: &SectionKey, row: Option<Iid>) -> bool {
    let held = input.index_sections().failure(key);
    section_failure_already_recorded(held.is_some(), held.is_some_and(|h| h.row.is_some()), row.is_some())
}

/// Stores the marker of the failure `error`. Where that fails too, `error` is the answer.
async fn store_failure(
    store: &Arc<UnitStore>, names: &ObjectAllocator, error: Anomaly, row: Option<Iid>,
) -> Result<publication::index_backfill::Outcome> {
    let Ok(marker) = put_section_object(store, names, Section::default()).await else { return Err(error) };
    Ok(publication::index_backfill::Outcome::Failure(publication::IndexBuildFailure {
        marker: Some(marker), error_code: Some(error.code.name.to_owned()), row: row.map(|row| row.0.to_vec()),
    }))
}

/// The outcome of deriving `key`'s section of one run, hot or cold (`input`, as every reader views it): its stored runs,
/// or a failure marker ([`super::section_step`]), which names the row that no derivation takes or else says why the section waits.
/// A coverage answer tells of the marker of a hot run only, so with `cold` a failure that can pass is given back as the error.
/// `None` where the run already records the failure, or a final one, so nothing new is published. A run is stored as soon as the
/// held entries pass their limit. Those of a derivation that then fails are named by nothing, and collection takes them.
#[expect(clippy::too_many_arguments, reason = "the read's snapshot, storage and repair, the run and key, and the output store")]
async fn section_outcome(
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot, storage: &Arc<BufferPool>, repair: Repair<'_>,
    input: &rtdb_catalog::CatalogTrie, key: &SectionKey, store: &Arc<UnitStore>, names: &ObjectAllocator,
    cold: bool, cancellation: &CancellationToken,
) -> Result<Option<publication::index_backfill::Outcome>> {
    let mut runs = SectionRuns::derived(repair.memory);
    runs.extend(key.clone(), Section::default())?;
    if let Some(fault) = derive_section(snapshot, storage, repair, input, key, store, &mut runs, cancellation).await? {
        return section_failure(input, key, store, names, cold, cancellation.is_cancelled(), fault).await;
    }
    let objects = runs.finish(store, names).await?.into_iter().filter_map(|run| run.object).collect();
    crate::unless_closed(cancellation)?;
    Ok(Some(publication::index_backfill::Outcome::Runs(publication::IndexRuns { objects })))
}

type SectionBackfill = (rtdb_format_keys::table_keys::TrieKey, publication::IndexBackfill, rtdb_unit_contract::key::ObjectKey);

fn owes_section(trie: &rtdb_catalog::CatalogTrie, key: &SectionKey) -> bool {
    matches!(file_section(trie, key), FileSection::Missing)
}

/// `key`'s section of each run of `manifest` that owes it. A run that already records its failure is left out.
#[expect(clippy::too_many_arguments, reason = "the read's snapshot, storage and repair, the manifest and key, and the output store")]
async fn cold_backfills(
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot, storage: &Arc<BufferPool>, repair: Repair<'_>,
    manifest: &rtdb_catalog::ColdManifest, key: &SectionKey, planned: publication::PlannedMark, store: &Arc<UnitStore>,
    names: &ObjectAllocator, cancellation: &CancellationToken,
) -> Result<Vec<SectionBackfill>> {
    let mut runs = Vec::new();
    for run in &manifest.entries {
        let trie = cold_run_trie(snapshot, &key.table, run).await?;
        if !owes_section(&trie, key) { continue; }
        let Some(outcome) = section_outcome(snapshot, storage, repair, &trie, key, store, names, true, cancellation).await?
            else { continue };
        runs.push((run.trie_key.clone(), publication::IndexBackfill {
            identity: Some(key.identity.to_vec()), generation: Some(key.generation), outcome: Some(outcome),
            planned: Some(planned.clone()),
        }, trie.metadata_key()));
    }
    Ok(runs)
}

/// `ledger` as a publication records it.
fn planned_mark(ledger: &LedgerMark) -> publication::PlannedMark {
    publication::PlannedMark {
        ledgers: ledger.0.iter().map(|(issuer, newest)| publication::PlannedLedger {
            issuer: Some(issuer.to_vec()), newest: *newest,
        }).collect(),
    }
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
        if !capture_first(&mut captured, record) {
            return Err(Anomaly::from_code(crate::errors::CAPTURED, "The job has its publication"));
        }
        self.stop.cancel();
        Ok(Decision::Applied)
    }
}

impl Captured {
    fn new(cancellation: &CancellationToken) -> Self { Self { record: Mutex::new(None), stop: cancellation.child_token() } }

    /// The captured publication, whatever the builder made of its interruption after it.
    fn take(self, built: Result<()>) -> Result<Option<PublishRecord>> {
        let record = self.record.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
        captured_result(record, built)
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

/// Runs that leave for the archive together.
#[derive(Default)]
struct Picked {
    runs: Vec<rtdb_catalog::ColdRunEntry>,
    inputs: Vec<rtdb_storage_encoding::object::ObjectName>,
    /// The admission of the oldest input that predates the table's latest erase.
    oldest: Option<rtdb_storage_encoding::coord::Version>,
    /// The proof that every erase since `oldest` was asked about the inputs.
    asked: Option<rtdb_catalog::ColdEraseSettlement>,
}

impl Picked {
    fn take(&mut self, file: &CatalogFile, run: rtdb_catalog::ColdRunEntry) {
        self.oldest = cold_offload_oldest_admitted(self.oldest.is_some(), self.oldest.map_or(0, |v| v.0), file.admitted.0, file.tainted)
            .map(rtdb_storage_encoding::coord::Version);
        self.inputs.push(file.meta.object.name);
        self.runs.push(run);
    }

    /// The picked runs, or `None` where nothing leaves. A failure counts only then.
    fn finish(self, failed: Option<Anomaly>) -> Result<Option<Self>> {
        if self.runs.is_empty() { return failed.map_or(Ok(None), Err); }
        Ok(Some(self))
    }
}

/// What decides for each file of one table whether it may leave for the archive.
struct OffloadView<'a> {
    head: &'a HeadState,
    table: &'a TableRef,
    hits: &'a UnitHits,
    answered: Option<(rtdb_storage_encoding::coord::Version, rtdb_storage_encoding::coord::Version)>,
    erase_settled_through: rtdb_storage_encoding::coord::Version,
    hidden: Option<rtdb_storage_encoding::coord::Version>,
    /// The time below which the database was told to keep no history.
    raised: Option<rtdb_value::timestamp::Timestamp>,
    /// The runs that still owe a section.
    owing: BTreeSet<String>,
}

impl<'a> OffloadView<'a> {
    fn of(
        head: &'a HeadState, table: &'a TableRef, hits: &'a UnitHits,
        answered: Option<(rtdb_storage_encoding::coord::Version, rtdb_storage_encoding::coord::Version)>,
        last_erase: Option<rtdb_storage_encoding::coord::Version>, owing: BTreeSet<String>,
    ) -> Self {
        let erase_settled_through = last_erase.unwrap_or(rtdb_storage_encoding::coord::Version(0));
        // No rewrite reaches an archived run, so a file with rows that a drop hides, or will hide, stays where one does.
        let hidden = head.meta.dead_below(table, rtdb_value::timestamp::Timestamp::MAX);
        // An archived run keeps the versions that ended before a raised floor, and then the raise is never certified.
        let raised = head.meta.raised_floor().map(|raised| raised.time);
        Self { head, table, hits, answered, erase_settled_through, hidden, raised, owing }
    }

    /// Whether every erase of the table since `file` was admitted was asked about it.
    fn is_asked(&self, file: &CatalogFile) -> bool {
        self.answered.is_some_and(|(after, through)| {
            answers_for(file.admitted.0, after.0, through.0, self.erase_settled_through.0)
        })
    }

    /// Whether `file` can hold a version that ended before the raised floor.
    fn is_below_floor(&self, file: &CatalogFile) -> bool {
        let starts = file.descriptor.summary.as_ref().and_then(|summary| summary.metadata.as_ref())
            .and_then(|metadata| metadata.temporal_metadata.as_ref()).and_then(|temporal| temporal.min_system_from);
        self.raised.is_some_and(|raised| !starts.is_some_and(|start| rtdb_catalog::holds_none_below(start, raised.0)))
    }

    fn run(&self, file: &CatalogFile) -> Run {
        let hidden = self.hidden;
        Run {
            historical: is_settled_history(file.meta.class == rtdb_format::trie::FileClass::Historical, file.meta.level),
            // Warm Arrow IPC outputs keep their run index until they graduate.
            warm: file.descriptor.run_index.is_some(),
            tainted: file.tainted,
            patched: file.is_patched(),
            asked: self.is_asked(file),
            closed_unit: self.hits.get(&file.meta.object.name).is_some(),
            dropped: hidden.is_some_and(|below| file.first < below),
            masked: offload_run_masked(
                self.head.meta.inherited_file_cap(self.table, file.capped_at).is_some(),
                self.head.meta.fork_edge().is_some(),
                file.admitted.0,
            ),
            below_floor: self.is_below_floor(file),
            lapsing: crate::job::file_horizon(file).is_some(),
            owes_section: file.descriptor.trie_key.as_deref().is_some_and(|trie| self.owing.contains(trie)),
        }
    }
}

/// What the runs of one manifest are chosen by, and the room that is left in it.
struct ColdPacking {
    policy: ColdTierPolicy,
    now: rtdb_value::timestamp::Timestamp,
    erase_settled_through: rtdb_storage_encoding::coord::Version,
    units: BTreeMap<rtdb_format_keys::table_keys::TrieKey, rtdb_storage_encoding::key_id::KeyId>,
    room: rtdb_storage_encoding::budget::ByteBudget,
}

/// The file of a section job, for its report. Other jobs name none.
fn section_file_of(job: &JobKind) -> Option<&str> {
    match job {
        JobKind::Sections { trie: file, .. } | JobKind::ColdSections { manifest: file, .. } => Some(file.as_str()),
        JobKind::Compaction { .. } | JobKind::Artefact { .. } | JobKind::ColdOffload { .. } | JobKind::ColdErasure { .. } => None,
    }
}

fn refusal_action(job: &JobKind, error: &Anomaly) -> RefusalAction {
    classify_job_refusal(
        matches!(job, JobKind::Compaction { .. }),
        error.code == crate::errors::UNUSABLE_REPLY,
        error.is_memory_exhausted(),
        error.code == crate::errors::JOB_LATE,
        section_file_of(job).is_some(),
        error.category() == AnomalyCategory::Interrupted,
        crate::RefusedGraduation::refused_by(error),
    )
}

/// Tells the log that the removal of `database` got better.
fn log_removal_step(database: Uuid, step: Option<ErasureStep>) {
    match step {
        Some(ErasureStep::Recovered) => tracing::info!(database = %database, "The physical removal is inside its deadlines again"),
        Some(ErasureStep::Eased) => tracing::info!(database = %database,
            "What could be read of the physical removal is inside its deadlines again, so only unread tables refuse writes"),
        Some(ErasureStep::Held(_) | ErasureStep::Alerted | ErasureStep::Throttled) | None => {}
    }
}

/// A file that owes a removal, by the deadline and the bytes of its rewrite.
type OwedFile = (rtdb_value::timestamp::Timestamp, u64, TableRef, ObjectName);

/// The files of `owed` among `unread`, the most urgent first, as many as one pass reads.
async fn owed_files(catalog: &BoundedCatalog, owed: &UnitHits, unread: &BTreeSet<ObjectName>) -> Vec<OwedFile> {
    let mut files = Vec::new();
    for table in catalog.tables() {
        // The scan tells of a table whose files cannot be listed.
        let Ok(listed) = catalog.tries(table).await else { continue };
        files.extend(listed.files().iter().map(|file| file.meta.object.name).filter(|name| unread.contains(name))
            .filter_map(|name| owed.get(&name).map(|hit| (hit.erase_by, hit.bytes, table.clone(), name))));
    }
    most_urgent(files)
}

/// The most urgent of `files` first, as many as one pass reads.
fn most_urgent(mut files: Vec<OwedFile>) -> Vec<OwedFile> {
    files.sort();
    let mut bytes = 0u64;
    let within = files.iter().take_while(|(_, size, ..)| {
        let (keep, next) = owed_read_within_budget(bytes, *size, OWED_READ_BYTES);
        bytes = next;
        keep
    }).count();
    files.truncate(within);
    files
}

fn removal_stage_kind(stage: ErasureStage) -> RemovalStageKind {
    match stage {
        ErasureStage::OnTrack => RemovalStageKind::OnTrack,
        ErasureStage::Reprioritized => RemovalStageKind::Reprioritized,
        ErasureStage::Throttled => RemovalStageKind::Throttled,
    }
}

fn removal_state(kind: RemovalReportKind, measured: Option<u64>) -> Option<RemovalState> {
    reported_state(kind, RemovalState::WritesRefused, RemovalState::TablesRefused, RemovalState::Unread, RemovalState::Late,
        measured.map(|measured| RemovalState::Slow { measured }))
}

fn names_file(files: &[OwedFile], name: ObjectName) -> bool { files.iter().any(|(_, _, _, file)| *file == name) }

/// The version of the latest erase of `table`, or 0.
fn latest_erase(head: &HeadState, table: &TableRef) -> rtdb_storage_encoding::coord::Version {
    head.catalog().last_erase(table).unwrap_or(rtdb_storage_encoding::coord::Version(0))
}

/// The requests for `jobs` under what their plan `held`, with the tables of those that cannot be asked for.
fn compactions_of<'a>(
    db_id: Uuid, root: JobRoot, ledger: &LedgerMark, held: &crate::job::HeldFiles, jobs: impl Iterator<Item = &'a crate::job::CompactionJob>,
) -> JobPlan {
    let mut plan = JobPlan::default();
    for job in jobs {
        let request = JobRequest::compaction(*db_id.as_bytes(), root, ledger.clone(), job);
        plan.add(job.table(), request.around(held, job).map(|request| vec![request]));
    }
    plan
}

/// A new name of `names` as the key of an object.
fn fresh_key(names: &ObjectAllocator) -> Result<rtdb_unit_contract::key::ObjectKey> {
    rtdb_unit_contract::key::ObjectKey::new(names.allocate()?.to_string()).map_err(crate::invalid)
}

/// The live run `trie` that owes `key`'s section, with the name of its file. `None` where there is no such run, or its file is
/// tainted.
async fn owing_run<'a>(head: &'a HeadState, key: &SectionKey, trie: &str) -> Result<Option<(&'a rtdb_catalog::CatalogTrie, ObjectName)>> {
    let Some(input) = unsectioned(head.snapshot(), key).into_iter().find(|input| input.key.to_string() == trie)
        else { return Ok(None) };
    let tries = head.catalog().tries(&key.table).await?;
    let file = tries.files().iter().find(|file| file.descriptor.trie_key.as_deref() == Some(trie))
        .ok_or_else(|| Anomaly::from_code(crate::errors::SECTION_FILE_NOT_NAMED,
            format!("Live trie {trie} of {} has no file in the catalog", key.table)))?;
    Ok((!file.tainted).then_some((input, file.meta.object.name)))
}

/// Publishes the keys of an offered job's output. Without an offer, or after a cancellation, they are published by nobody.
async fn settle_execution(publication: &JobPublication, built: Option<JobReply>, cancelled: bool) -> Result<JobReply> {
    match finalize_job_execution(cancelled, built.is_some()) {
        ExecuteFinalize::Cancelled => return Err(crate::closed()),
        ExecuteFinalize::Publish => publication.keys.publish().await?,
        ExecuteFinalize::Skip => {}
    }
    Ok(built.unwrap_or(JobReply::NotOffered))
}

impl DomainJobs {
    pub fn with_head_codec(mut self, codec: &'static dyn rtdb_fold_persisted::HeadExtension) -> Self {
        self.head_codec = codec;
        self
    }

    /// What a job of `chain` planned now applies of its ledgers: the erases that reads apply, no more.
    async fn counted_erases(&self, chain: &[Uuid]) -> Result<LedgerMark> {
        erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), self.masking_marks.as_ref(), chain).await
    }

    /// Reports this node's failed jobs and refused files to `observer`, which by default logs them.
    pub fn with_observer(mut self, observer: Arc<dyn crate::CompactionObserver>) -> Self {
        self.observer = observer;
        self
    }

    pub(super) fn monotonic(&self) -> Arc<dyn Monotonic> { Arc::clone(&self.monotonic) }

    pub(super) fn observer(&self) -> &dyn crate::CompactionObserver { self.observer.as_ref() }

    /// Reports the files `error` refuses of `request`'s table and plans the table around them. A job that is no compaction
    /// and got no usable reply waits itself. A run that the cold form cannot hold stays warm. After a
    /// refusal for memory, or of a job that ended too late to be published, the jobs of the kind and table wait. An index
    /// section that stays without a build is reported once that has lasted. Any other error does nothing.
    /// Every caller that asks for a job to be built hands its error here.
    pub fn note_refusal(&self, request: &JobRequest, error: &Anomaly) {
        let database = Uuid::from_bytes(request.database_id);
        let action = refusal_action(&request.job, error);
        if let Some(why) = lost_work(action, JobRefusal::Unusable, JobRefusal::Memory, JobRefusal::Late) { self.note_lost(database, &request.job, why); }
        match action {
            RefusalAction::NoteUnbuilt => self.note_unbuilt(database, request.job.table(), section_file_of(&request.job), error.code.name),
            RefusalAction::NoteWarm => self.note_warm_files(database, request),
            RefusalAction::NoteFiles => self.note_refused_files(database, request, error),
            RefusalAction::NoteJob | RefusalAction::NoteStarved | RefusalAction::NoteLate | RefusalAction::IgnoreInterrupted => {}
        }
    }

    /// Remembers that the work of `job` came to nothing, and reports it.
    fn note_lost(&self, database: Uuid, job: &JobKind, why: JobRefusal) {
        let now = self.monotonic.now();
        self.observer.refused(&match why {
            JobRefusal::Unusable => self.refusals.note_job(database, job, now),
            JobRefusal::Memory => self.refusals.note_starved(database, job, now),
            JobRefusal::Late => self.refusals.note_late(database, job, now),
        });
    }

    /// The runs that `request` takes stay warm, since the cold form cannot hold them.
    fn note_warm_files(&self, database: Uuid, request: &JobRequest) {
        for file in &request.held.taken {
            let Ok(name) = file.name() else { continue };
            let refused = crate::RefusedGraduation {
                database, table: request.job.table().clone(), file: file.file.clone(), trie: file.trie.clone(),
            };
            self.observer.refused(&self.refusals.note_warm(name, refused, self.monotonic.now()));
        }
    }

    fn note_refused_files(&self, database: Uuid, request: &JobRequest, error: &Anomaly) {
        let files = request.refused(error).into_iter().filter_map(|file| {
            Some((file.name().ok()?, crate::RefusedFile { database, table: request.job.table().clone(), file }))
        }).collect();
        for refused in self.refusals.note(database, request.root.through, files, self.monotonic.now()) { self.observer.refused(&refused); }
    }

    /// Remembers that index sections of `table` could not be built or planned, for the reason `code`, and reports it once that has
    /// lasted.
    pub(super) fn note_unbuilt(&self, database: Uuid, table: &TableRef, file: Option<&str>, code: &str) {
        if let Some(refused) = self.refusals.note_unbuilt(database, table, file, code, self.monotonic.now()) { self.observer.refused(&refused); }
    }

    /// `requests` without the jobs that wait, since no worker gave a usable reply to them, or one had no memory or
    /// ended late.
    /// Reports again those that are due.
    pub(super) fn askable(&self, mut requests: Vec<JobRequest>) -> Vec<JobRequest> {
        let now = self.monotonic.now();
        requests.retain(|request| {
            let (waits, report) = self.refusals.waits(Uuid::from_bytes(request.database_id), &request.job, now);
            if let Some(refused) = report { self.observer.refused(&refused); }
            !waits
        });
        requests
    }

    /// Whether a refused file or table of `db_id` waits for its next attempt or report, so that an idle database is planned again.
    pub(super) fn refuses(&self, db_id: Uuid) -> bool { !self.refusals.tables(db_id).is_empty() }

    /// The refused files of `catalog` as a plan treats them now, with the tables whose files could not be read. No job of those is
    /// planned, since their refusals cannot be reviewed. Reports again the refusals that are due and forgets those that are gone.
    async fn held_files(&self, db_id: Uuid, catalog: &BoundedCatalog) -> (crate::job::HeldFiles, Vec<(TableRef, Anomaly)>) {
        let tables = self.refusals.tables(db_id);
        let walk = each(tables.iter().filter(|table| catalog.table_catalog().entry(table).is_some()), move |table| async move {
            Ok(catalog.tries(table).await?.files().iter().map(|file| file.meta.object.name).collect::<BTreeSet<_>>())
        }).await;
        let live = walk.done.into_iter().map(|(table, files)| (table.clone(), Some(files)))
            .chain(walk.failed.iter().map(|(table, _)| ((*table).clone(), None))).collect::<BTreeMap<_, _>>();
        let review = self.refusals.review(db_id, &live, self.monotonic.now());
        for refused in &review.reports { self.observer.refused(refused); }
        (review.held, walk.failed.into_iter().map(|(table, error)| (table.clone(), error)).collect())
    }

    /// Configures the live cold-tier Parquet promotion and manifest offload policy (`None` disables both).
    pub fn with_cold_tier_policy(mut self, policy: Option<ColdTierPolicy>) -> Self {
        self.merge_config.cold_tier = policy;
        self
    }

    /// The configured cold-tier Parquet promotion and manifest offload policy, if enabled.
    pub fn cold_tier_policy(&self) -> Option<ColdTierPolicy> {
        self.merge_config.cold_tier
    }

    /// Keeper-witnessed reference timestamp used for cold-tier eligibility at `meta`.
    /// Never reads a wall clock: prefers an explicit `merge_config.cold_promotion_now` override
    /// when configured, otherwise `DbHead::witnessed_lo()`.
    fn cold_promotion_now(
        &self,
        meta: Option<&rtdb_fold_persisted::history::DbHead>,
    ) -> Option<rtdb_value::timestamp::Timestamp> {
        self.merge_config
            .cold_promotion_now
            .or_else(|| meta.and_then(rtdb_fold_persisted::history::DbHead::witnessed_lo))
    }

    /// Builds the per-table [`MergeConfig`] for live compaction against `meta`, selecting
    /// `ColdTableProfile::Indexed` (`16,384` rows) vs `ColdTableProfile::Archive` (`65,536` rows)
    /// and populating keeper-witnessed `cold_promotion_now`.
    pub(crate) fn merge_config_for(
        &self,
        meta: &rtdb_fold_persisted::history::DbHead,
        table: &TableRef,
    ) -> MergeConfig {
        let mut config = self.merge_config.clone();
        config.cold_table_profile = table_cold_profile(meta, table);
        if config.cold_promotion_now.is_none() {
            config.cold_promotion_now = meta.witnessed_lo();
        }
        config
    }

    fn open_head(&self, catalog: &BoundedCatalog) -> Result<Option<rtdb_fold_persisted::history::DbHead>> {
        catalog.head_image_with(self.head_codec, &self.head_codec.inventory()?)
    }

    /// These jobs planning the physical removal of closed units for the writers of its databases, under the erasure policy
    /// they were made with: once per window of that policy it resolves the due units through its segment index, rewrites the
    /// files that truly hold one ahead of every other job, earliest deadline first, and keeps each database's standing
    /// against its deadlines in `behind`, judged on `time`, the keeper-witnessed time its windows and projection are judged
    /// on and never a wall clock, which that database's writer throttles its writes by.
    pub fn with_removal_standing(mut self, behind: Arc<ErasureBehindRegistry>, time: Arc<dyn ErasureTime>) -> Self {
        self.removal.standing = Some((behind, time));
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
    /// through the successors `db_id` follows, as its writer's head does, or `None` once collection has removed it. A root
    /// that the register still names and whose object is missing is a fault: answering `None` would offer no work, and an
    /// owed erase or rewrite would look finished.
    async fn root_catalog(&self, db_id: Uuid, root: JobRoot) -> Result<Option<Arc<BoundedCatalog>>> {
        if !self.root_registered(db_id, root).await? { return Ok(None); }
        let name = root.top_page(db_id);
        let names = self.object_names(db_id).await?;
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, Arc::clone(&self.store), names, Arc::clone(&self.page_cache), self.head_codec).await {
            Ok(catalog) => Ok(Some(Arc::new(self.followed(db_id, &catalog)?))),
            Err(error) => self.check_collected(db_id, root, error).await.map(|()| None),
        }
    }

    /// `catalog`, reading its files through the successors that `db_id` follows.
    fn followed(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<BoundedCatalog> {
        let (store, units) = (Arc::clone(&self.store), self.units.clone());
        let successors = match self.open_head(catalog)? {
            Some(meta) => self.successors.followed_successors(store, units, db_id).of(&meta),
            None => self.successors.successors_through(store, units, db_id, &[]),
        };
        Ok(catalog.with_successors(successors))
    }

    /// Passes where `error` says that collection took `root`, and gives `error` back for any other reason. Collection withdraws a
    /// root from the register before it takes an object of the root.
    async fn check_collected(&self, db_id: Uuid, root: JobRoot, error: Anomaly) -> Result<()> {
        let is_not_found = error.category() == AnomalyCategory::NotFound;
        let still_registered = if is_not_found { self.root_registered(db_id, root).await? } else { true };
        if root_missing_is_collected(is_not_found, still_registered) { Ok(()) } else { Err(error) }
    }

    async fn root_registered(&self, db_id: Uuid, root: JobRoot) -> Result<bool> {
        let records = CollectionRecords::new(self.store.as_ref());
        let disposed = records.is_disposed(db_id).await?;
        let named = if disposed {
            false
        } else {
            records.read_root_register(db_id).await?
                .is_some_and(|cut| cut.root_published().any(|id| id == (root.through, root.digest)))
        };
        Ok(root_is_registered(disposed, named))
    }

    /// The compactions `root` of `db_id` offers, as requests a worker can build, each recording the erase ledgers of
    /// `db_id`'s lineage chain as they stand now.
    pub async fn compaction_requests(&self, db_id: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        self.compaction_plan(db_id, root).await?.complete()
    }

    /// [`DomainJobs::compaction_requests`] of the tables that can be planned, with those that cannot.
    pub async fn compaction_plan(&self, db_id: Uuid, root: JobRoot) -> Result<JobPlan> {
        self.plan_compactions(db_id, root, |_| true, true).await
    }

    pub async fn pruning_plan(&self, db_id: Uuid, root: JobRoot) -> Result<JobPlan> {
        self.plan_compactions(db_id, root, |job| job.certifies_pruning, false).await
    }

    /// None means the named planning root was unavailable. Only a loaded
    /// catalog can establish that no bounded file remains.
    pub async fn receipt_work(&self, db_id: Uuid, root: JobRoot) -> Result<Option<super::ReceiptWork>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        if catalog.table_catalog().entry(&receipts).is_none() {
            return Ok(Some(super::ReceiptWork::default()));
        }
        let floor = self.open_head(&catalog)?.and_then(|head| head.witnessed_lo());
        let tries = catalog.tries(&receipts).await?;
        Ok(Some(super::ReceiptWork::from_files(&tries, floor)))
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
        &self, db_id: Uuid, catalog: &BoundedCatalog, erased: &Arc<LineageErasures>, evaluate: bool,
    ) -> (UnitHits, bool) {
        let Some((registry, time)) = &self.removal.standing else { return (UnitHits::none(), false) };
        let database = db_id;
        let behind = registry.of(database);
        let witnessed = time.witnessed_lower(database).await;
        let scan = self.removal.purge.scan(catalog, erased, &self.store, &self.memory, witnessed).await;
        let owed = self.owed_hits(database, catalog, erased, &scan.hits, witnessed, evaluate).await;
        let unread: BTreeSet<TableRef> = scan.unread.iter().map(|(table, _)| table.clone()).collect();
        if evaluate {
            log_removal_step(database, judge_standing(&behind, &owed, &unread, witnessed, self.removal.purge.policy()));
            self.report_removal(database, &behind, &owed, &scan, witnessed);
        }
        (scan.hits, behind.reprioritized())
    }

    /// The files of `hits` that the deadline is judged by. A file that is set aside stays owed and is told by name. It is still
    /// planned for its trials, and holds up nothing else.
    async fn owed_hits(
        &self, database: Uuid, catalog: &BoundedCatalog, erased: &Arc<LineageErasures>, hits: &UnitHits,
        witnessed: Option<rtdb_value::timestamp::Timestamp>, evaluate: bool,
    ) -> UnitHits {
        let owed = hits.without(&self.refusals.aside(database));
        let finishes = witnessed.is_some_and(|now| owed.finish_within(now, self.removal.purge.policy()));
        if !should_read_owed_before_judging(evaluate, witnessed.is_some(), finishes) { return owed; }
        // Without an answer the files count as before, so the deadline is never judged too kindly.
        if let Err(error) = self.read_owed(database, catalog, erased, &owed).await {
            tracing::warn!(database = %database, code = error.code.name, "The files that owe a removal could not be read before their deadline is judged");
        }
        hits.without(&self.refusals.aside(database))
    }

    /// Reads the files of `owed` that this process knows nothing of, the most urgent first, and refuses those that no merge
    /// takes, as the merge would. A pass that has read [`OWED_READ_BYTES`] leaves the others to the next one.
    async fn read_owed(&self, database: Uuid, catalog: &BoundedCatalog, erased: &Arc<LineageErasures>, owed: &UnitHits) -> Result<()> {
        let names: BTreeSet<ObjectName> = owed.iter().map(|(name, _)| *name).collect();
        let unread = self.refusals.unread(database, &names);
        if unread.is_empty() { return Ok(()); }
        let files = owed_files(catalog, owed, &unread).await;
        let tables: Vec<_> = files.iter().map(|(_, _, table, _)| table.clone()).collect::<BTreeSet<_>>().into_iter().collect();
        let head = head_of(catalog, self.head_codec, Some(&tables), self.lineage_keys(database).await?, Arc::clone(erased)).await?;
        let storage = self.section_storage();
        for table in &tables { self.read_owed_table(database, &head, &storage, table, erased, &files).await?; }
        Ok(())
    }

    /// Reads the files of `table` among `files`, and refuses each that no merge takes.
    async fn read_owed_table(
        &self, database: Uuid, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef, erased: &Arc<LineageErasures>,
        files: &[OwedFile],
    ) -> Result<()> {
        let Some(entry) = head.snapshot().table_entry(table) else { return Ok(()) };
        let indexed = !self.maintained(head, storage, table).await?.keys.is_empty();
        // The latest that any merge of the table takes.
        let dropped_below = head.meta.dead_below(table, rtdb_value::timestamp::Timestamp::MAX);
        for trie in head.snapshot().trie_entries(table)? {
            if !names_file(files, trie.data.name) { continue; }
            let read = rtdb_fold_persisted::persisted::first_refused_row(
                storage, &self.memory, &entry.slug, trie, table, erased, indexed, dropped_below,
            ).await;
            self.note_owed_read(database, head.catalog().at().0, table, trie, read);
        }
        Ok(())
    }

    /// Remembers what the read of an owed file found: the first row that no merge takes, none, or nothing that can be told.
    fn note_owed_read(
        &self, database: Uuid, root: u64, table: &TableRef, trie: &rtdb_catalog::CatalogTrie,
        read: Result<Option<(usize, Iid, Option<String>)>>,
    ) {
        let name = trie.data.name;
        match read {
            Ok(Some((page, iid, column))) => {
                let row = crate::failure::UnjudgedRow::new(page, iid, column);
                let refusal = crate::UnaccountedFile::unjudged(name, &trie.key, None, row);
                self.note_owed_refusal(database, root, table, name, &refusal);
            }
            Ok(None) => self.refusals.note_sound(database, name),
            Err(error) => {
                tracing::warn!(database = %database, file = ?name, code = error.code.name, "A file that owes a removal could not be read");
            }
        }
    }

    fn note_owed_refusal(&self, database: Uuid, root: u64, table: &TableRef, name: ObjectName, refusal: &Anomaly) {
        for file in crate::UnaccountedFile::refused_by(refusal) {
            let refused = crate::RefusedFile { database, table: table.clone(), file };
            for refused in self.refusals.note(database, root, vec![(name, refused)], self.monotonic.now()) {
                self.observer.refused(&refused);
            }
        }
    }

    /// The rate that was measured, where the removal is late at it and in time at the configured one.
    fn slow_rate(
        &self, database: Uuid, hits: &UnitHits, scan: &Scan, witnessed: Option<rtdb_value::timestamp::Timestamp>, now: Tick,
    ) -> Option<u64> {
        if !judges_rate(witnessed.is_some(), scan.unread.len()) { return None; }
        let (time, policy) = (witnessed?, self.removal.purge.policy());
        self.removal.paces.note(database, hits, now).filter(|rate| {
            let finishes = hits.finish_within(time, &ErasurePolicy { rewrite_throughput: *rate, ..*policy });
            measured_rate_is_slow(*rate, policy.rewrite_throughput, finishes)
        })
    }

    /// Tells the operator of a removal that is behind, by its standing, of one that is behind only at the measured rate, and of
    /// the tables that `scan` could not read.
    fn report_removal(
        &self, database: Uuid, behind: &ErasureBehind, hits: &UnitHits, scan: &Scan, witnessed: Option<rtdb_value::timestamp::Timestamp>,
    ) {
        let now = self.monotonic.now();
        let measured = self.slow_rate(database, hits, scan, witnessed, now);
        let refusing = behind.refused_alone();
        let finishes = witnessed.is_some_and(|time| hits.finish_within(time, self.removal.purge.policy()));
        let state = removal_state(classify_removal_report(
            removal_stage_kind(behind.stage()), !refusing.is_empty(), !scan.unread.is_empty(), finishes, measured.is_some(),
        ), measured);
        if !self.removal.paces.tells(database, state, now) { return; }
        let Some(state) = state else { return };
        self.observer.removal_behind(&RemovalBehind {
            database, state, files: hits.len(), bytes: hits.iter().map(|(_, hit)| hit.bytes).sum(),
            // No order of the rewrites helps a file that no build of this node can rewrite, so the operator is told its name.
            refused: self.refusals.owing(database, |file| hits.get(file).is_some()),
            unread: scan.unread.iter().map(|(table, _)| table.schema_and_table()).collect(),
            refusing: refusing.iter().map(TableRef::schema_and_table).collect(),
            erase_by: scan.erase_by,
        });
    }

    async fn plan_compactions(
        &self, db_id: Uuid, root: JobRoot, includes: impl Fn(&crate::job::CompactionJob) -> bool + Send, evaluate: bool,
    ) -> Result<JobPlan> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(JobPlan::default()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = self.counted_erases(&chain).await?;
        let erasures = self.chain_erasures(&chain, &ledger).await?;
        let erased = Arc::clone(&erasures.value);
        let (hits, exclusive) = self.removal_standing(db_id, &catalog, &erased, evaluate).await;
        let cold = self.merge_config.cold_tier.map(|policy| (policy, self.merge_config.cold_promotion_now));
        let (held, mut unreadable) = self.held_files(db_id, &catalog).await;
        let unread: BTreeSet<TableRef> = unreadable.iter().map(|(table, _)| table.clone()).collect();
        let planned = crate::job::plan_catalog_tables(
            &catalog, self.head_codec, Some(erased), root.compaction_horizon(), &hits, exclusive,
            cold, &held, root.turn, catalog.tables().filter(|table| !unread.contains(*table)),
        ).await?;
        let plan = compactions_of(db_id, root, &ledger, &held, planned.jobs.iter().filter(|job| includes(job)));
        unreadable.extend(planned.unreadable);
        unreadable.extend(plan.unreadable);
        Ok(JobPlan { requests: plan.requests, unreadable })
    }

    /// Cold-manifest offload requests offered at `root` of `db_id`: one request per table holding
    /// aged compacted cold Parquet runs ready to leave the hot `CatalogTrie` for an immutable
    /// [`rtdb_catalog::ColdManifest`]. Withheld when cold tiering is disabled, when no keeper-witnessed
    /// time is folded yet, or while closed-unit physical removal is reprioritized.
    pub async fn cold_offload_requests(&self, db_id: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        self.cold_offload_plan(db_id, root).await?.complete()
    }

    /// [`DomainJobs::cold_offload_requests`] of the tables that can be planned, with those that cannot.
    pub async fn cold_offload_plan(&self, db_id: Uuid, root: JobRoot) -> Result<JobPlan> {
        let Some(policy) = self.offload_policy(db_id).await else { return Ok(JobPlan::default()); };
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(JobPlan::default()); };
        let meta = self.open_head(&catalog)?;
        let Some(now) = self.cold_promotion_now(meta.as_ref()) else { return Ok(JobPlan::default()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = self.counted_erases(&chain).await?;
        let erasures = self.chain_erasures(&chain, &ledger).await?;
        let erased = Arc::clone(&erasures.value);
        let head = head_of(&catalog, self.head_codec, Some(&[]), self.lineage_keys(db_id).await?, Arc::clone(&erased)).await?;
        let (head, ledger, erased) = (&head, &ledger, &erased);
        Ok(JobPlan::of(each(catalog.tables(), move |table| self.offload_request(db_id, root, (policy, now), head, ledger, erased, table)).await))
    }

    /// The offload policy, where the tier is on and no removal of `db_id` runs ahead of its other jobs.
    async fn offload_policy(&self, db_id: Uuid) -> Option<ColdTierPolicy> {
        let policy = self.merge_config.cold_tier?;
        if rtdb_buggify::buggify!("maintenance.cold.yield_before_offload_scan", 150_000) {
            self.monotonic.yield_now().await;
        }
        (!self.removal_runs_first(db_id)).then_some(policy)
    }

    /// The offload of `table`, where runs of it are ready to leave. The worker selects over every closed unit, whether or not it is
    /// due. So does this plan, or it offers a job that the worker finds nothing for, at each pass.
    #[expect(clippy::too_many_arguments, reason = "the job's coordinates, and the head, ledgers and erases that every table shares")]
    async fn offload_request(
        &self, db_id: Uuid, root: JobRoot, (policy, now): (ColdTierPolicy, rtdb_value::timestamp::Timestamp), head: &HeadState,
        ledger: &LedgerMark, erased: &Arc<LineageErasures>, table: &TableRef,
    ) -> Result<Option<JobRequest>> {
        if !cold_offload_table_within_limit(table.schema.len(), table.table.len(), ledger.0.len()) { return Ok(None); }
        let hits = self.removal.purge.scan_table(head.catalog(), table, erased, &self.store, &self.memory).await.whole()?;
        // The sections that a run still owes are known only of a resident table.
        let resident = head.make_resident(std::slice::from_ref(table)).await?;
        let selected = self.select_table_cold_offload(db_id, &resident, table, policy, now, &hits, root.turn).await?;
        Ok(selected.map(|_| JobRequest::cold_offload(*db_id.as_bytes(), root, ledger.clone(), table.clone())))
    }

    /// Whether the removal of closed units of `db_id` runs ahead of its other jobs.
    fn removal_runs_first(&self, db_id: Uuid) -> bool {
        self.removal.standing.as_ref().is_some_and(|(registry, _)| registry.of(db_id).reprioritized())
    }

    /// The runs of `table` that leave for the archive ([`Self::pick_cold_offload`]), and the proof of the erases for the ones
    /// that were admitted before the table's latest. The archive counts its runs as settled through that erase from the start, so
    /// each erase since the admission of a file must have been asked about it. While one was not, or its answer cannot be read,
    /// the older files stay and the others leave.
    #[expect(clippy::too_many_arguments, reason = "the job's coordinates")]
    async fn select_table_cold_offload(
        &self, db_id: Uuid, head: &HeadState, table: &TableRef, policy: ColdTierPolicy, now: rtdb_value::timestamp::Timestamp,
        hits: &UnitHits, turn: u64,
    ) -> Result<Option<Picked>> {
        let last = latest_erase(head, table);
        let supposed = Some((rtdb_storage_encoding::coord::Version(0), last));
        let Some(mut picked) = self.pick_cold_offload(head, table, policy, now, hits, turn, supposed).await? else { return Ok(None) };
        let Some(oldest) = picked.oldest else { return Ok(Some(picked)) };
        picked.asked = self.asked_since(db_id, table, oldest, last).await;
        if picked.asked.is_some() { return Ok(Some(picked)); }
        self.pick_cold_offload(head, table, policy, now, hits, turn, None).await
    }

    /// The proof that each erase of `table` after `oldest` and through `last` was asked about every file, where there is one.
    async fn asked_since(
        &self, db_id: Uuid, table: &TableRef, oldest: rtdb_storage_encoding::coord::Version, last: rtdb_storage_encoding::coord::Version,
    ) -> Option<rtdb_catalog::ColdEraseSettlement> {
        let lines = self.coverage.lines(self.store.as_ref(), self.domain.as_str(), db_id, table, oldest, last).await;
        match lines.and_then(|lines| rtdb_catalog::ColdEraseSettlement::settle(last, lines)) {
            Ok(asked) => asked,
            Err(error) => {
                tracing::warn!(database = %db_id, %table, code = error.code.name,
                    "The erases that older files wait for could not be read, so those files stay in the hot catalog");
                None
            }
        }
    }

    /// The runs of `table` that still owe a maintained key's section.
    async fn runs_owing_sections(&self, head: &HeadState, table: &TableRef) -> Result<BTreeSet<String>> {
        let storage = self.section_storage();
        let keys = self.maintained(head, &storage, table).await?.keys;
        Ok(keys.iter().filter(|key| key.table == *table)
            .flat_map(|key| unsectioned(head.snapshot(), key)).map(|trie| trie.key.to_string()).collect())
    }

    /// The unit that owns `file` alone, whose published seal must be the one that its data object carries.
    async fn sealed_unit(
        &self, trie: &rtdb_catalog::CatalogTrie, file: &CatalogFile,
    ) -> Result<Option<rtdb_storage_encoding::key_id::KeyId>> {
        let Some(unit) = file.descriptor.cold_compartment()? else { return Ok(None) };
        let actual = self.store.seal_of(&trie.data_key()).await?;
        if file.descriptor.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|s| s.seal()) != Some(actual) {
            return Err(crate::invalid("Cold data header disagrees with published seal"));
        }
        Ok(Some(unit))
    }

    /// The archive's entry for `file`, or `None` where it stays for now.
    async fn cold_entry(
        &self, head: &HeadState, file: &CatalogFile, packing: &mut ColdPacking,
    ) -> Result<Option<rtdb_catalog::ColdRunEntry>> {
        let trie = rtdb_catalog::CatalogTrie::published(&file.descriptor)?
            .with_first(file.first);
        if head.offload_awaits_settlement(trie.key.through()) { return Ok(None); }
        let unit = self.sealed_unit(&trie, file).await?;
        packing.units.extend(unit.map(|unit| (trie.key.clone(), unit)));
        let Some(mut run) = select_offloadable_cold_runs(
            &[&trie], &packing.policy, packing.now, &packing.units, packing.erase_settled_through,
        )?.pop() else { return Ok(None) };
        run.source = Some(rtdb_catalog::ColdSource {
            descriptor: file.descriptor.descriptor_body(),
            source_catalog: file.source_catalog,
            producer: file.producer,
            admitted: file.admitted,
            sections_view: None,
        });
        Ok(run.fits_offload(&mut packing.room)?.then_some(run))
    }

    /// Selects aged compacted cold Parquet runs of `table` in `head` ready to offload out of the hot
    /// `CatalogTrie` into an immutable [`rtdb_catalog::ColdManifest`], returning the cold run entries
    /// and the exact catalog input object names retired from `BoundedCatalog`. Each erase in `answered`, after the first
    /// version and through the second, counts as asked about every file.
    #[expect(clippy::too_many_arguments, reason = "the job's coordinates and what the erases answered")]
    async fn pick_cold_offload(
        &self,
        head: &HeadState,
        table: &TableRef,
        policy: ColdTierPolicy,
        now: rtdb_value::timestamp::Timestamp,
        hits: &UnitHits, turn: u64, answered: Option<(rtdb_storage_encoding::coord::Version, rtdb_storage_encoding::coord::Version)>,
    ) -> Result<Option<Picked>> {
        let catalog = head.catalog();
        // A run carries its sections into the archive on its descriptor, where every section read finds them (S1 in
        // `spec/index.allium`). A run that still owes a maintained key's section stays hot until its backfill lands, so
        // offload never turns a hot backfill into a cold one.
        let owing = self.runs_owing_sections(head, table).await?;
        let tries = catalog.tries(table).await?;
        let view = OffloadView::of(head, table, hits, answered, tries.last_erase(), owing);
        let mut packing = ColdPacking {
            policy, now, erase_settled_through: view.erase_settled_through, units: BTreeMap::new(),
            room: rtdb_storage_encoding::budget::ByteBudget::new(512 * 1024),
        };
        self.pack(&view, tries.files(), &mut packing, turn).await
    }

    /// Packs the runs of `files` that may leave, in the order of `turn`, until the manifest is full.
    async fn pack(&self, view: &OffloadView<'_>, files: &[CatalogFile], packing: &mut ColdPacking, turn: u64) -> Result<Option<Picked>> {
        let (mut picked, mut failed) = (Picked::default(), None);
        for file in crate::job::planning_order(files, turn / 2) {
            let run = view.run(file);
            if !may_leave(run) { continue; }
            let Some(run) = self.entry_or_failure(view, file, packing, &mut failed).await else { continue };
            picked.take(file, run);
            // Alternate packing with a single-run attempt so a bad companion cannot
            // make a healthy run depend on the same failed group on every retry.
            if pick_cold_offload_stop(turn, picked.runs.len(), rtdb_catalog::MAX_COLD_MANIFEST_RUNS) { break; }
        }
        picked.finish(failed)
    }

    /// The archive's entry for `file`. A file that cannot be read stays, and the others leave without it: the first failure of a pass
    /// is kept in `failed`.
    async fn entry_or_failure(
        &self, view: &OffloadView<'_>, file: &CatalogFile, packing: &mut ColdPacking, failed: &mut Option<Anomaly>,
    ) -> Option<rtdb_catalog::ColdRunEntry> {
        match self.cold_entry(view.head, file, packing).await {
            Ok(run) => run,
            Err(error) => {
                tracing::warn!(table = %view.table, file = ?file.meta.object.name, code = error.code.name, "A file cannot leave for the cold archive");
                failed.get_or_insert(error);
                None
            }
        }
    }

    /// `db_id` and every database whose erase reaches it, from the ancestors `catalog`'s fold records and the declared
    /// losses: each ancestor's ledger is read whole, its entries after the fork included, since they still cover `db_id`.
    async fn catalog_chain(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Vec<Uuid>> {
        let descent = self.open_head(catalog)?
            .map_or_else(|| rtdb_unit_store::lineage::Descent::unfolded(Vec::new()), |meta| meta.descent());
        lineage_chain(self.store.as_ref(), db_id, descent).await
    }

    /// The partition `root` of `db_id` names, with `tables` resident, or `None` once collection has removed the root.
    pub async fn root_partition(&self, db_id: Uuid, root: JobRoot, tables: Option<&[TableRef]>) -> Result<Option<Charged<Arc<PartitionValue>>>> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(None); };
        let Charged { value: erased, charge } = self.chain_erasures_now(db_id, &catalog).await?;
        let value = partition_of(&catalog, self.head_codec, root.frontier(), tables, self.lineage_keys(db_id).await?, erased).await?;
        Ok(Some(Charged { value, charge }))
    }

    /// Every erase of `db_id`'s lineage chain as the ledgers stand now: what a job's reads of `catalog` filter by.
    async fn chain_erasures_now(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Charged<Arc<LineageErasures>>> {
        let chain = self.catalog_chain(db_id, catalog).await?;
        let mark = self.counted_erases(&chain).await?;
        self.chain_erasures(&chain, &mark).await
    }

    /// The erases of `chain` through `mark`, charged to the node's memory. A job cannot run without a mask, and an erase waits
    /// for its jobs, so a node without room runs the job all the same and leaves the ledgers uncharged.
    async fn chain_erasures(&self, chain: &[Uuid], mark: &LedgerMark) -> Result<Charged<Arc<LineageErasures>>> {
        let erased = erase_ledger::chain_erasures(self.store.as_ref(), self.domain.as_str(), chain, mark).await?;
        let charge = self.memory.try_reserve(erased.subjects().saturating_mul(erase_ledger::SUBJECT_BYTES as usize));
        Ok(Charged { value: Arc::new(erased), charge })
    }

    #[expect(clippy::too_many_arguments, reason = "the job's coordinates, each from a different source at the one caller")]
    async fn build_compaction(
        &self, request: &JobRequest, head: &HeadState, erased: Arc<LineageErasures>, table: &TableRef, output: &str,
        held: &crate::job::HeldFiles, store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let (root, catalog) = (request.root, head.catalog());
        let scan = self.removal.purge.scan_table(catalog, table, &erased, &self.store, &self.memory).await;
        let cold = self.merge_config.cold_tier.map(|policy| (policy, self.merge_config.cold_promotion_now));
        let Some(job) = offered_compaction_with_cold(
            catalog, self.head_codec, Some(erased), table, output, root.compaction_horizon(), &scan.hits, cold, held, root.turn,
        // Without the hits of an unread file the job can be missing here though it is owed.
        ).await? else { return unless_failed(None, scan.unread); };
        let value = partition_at(head, root.frontier())?;
        let storage = self.section_storage();
        let projections = self.maintained(head, &storage, table).await?;
        let merge_config = self.merge_config_for(&head.meta, table);
        let compactor = SegmentCompactor::new(DatabaseId(request.database_id), Arc::clone(store), Arc::new(AtRoot(value)),
            Arc::clone(&self.memory), merge_config, Arc::clone(&self.monotonic))?
            .with_projections(projections, storage).with_observer(Arc::clone(&self.observer));
        compactor.execute(&job, cancellation).await.map(Some)
    }

    /// The policy and the witnessed time that an offload at `head` goes by, or `None` where the tier is off or no time is witnessed.
    fn cold_offload_terms(
        &self, head: &HeadState, cancelled: bool,
    ) -> Result<Option<(ColdTierPolicy, rtdb_value::timestamp::Timestamp)>> {
        let policy = self.merge_config.cold_tier;
        let now = self.cold_promotion_now(Some(&head.meta));
        match cold_offload_gate(cancelled, policy.is_some(), now.is_some()) {
            ColdOffloadGate::Cancelled => Err(crate::closed()),
            ColdOffloadGate::Disabled => Ok(None),
            ColdOffloadGate::Proceed => Ok(policy.zip(now)),
        }
    }

    /// Builds an immutable sealed `ColdManifest` for aged cold runs of `table`, stores it in `store`
    /// via [`publish_cold_manifest_offload`], and binds the canonical result to the retiring publication.
    async fn build_cold_offload(
        &self,
        head: &HeadState,
        erased: Arc<LineageErasures>,
        request: &JobRequest,
        store: &Arc<UnitStore>,
        cancellation: &CancellationToken,
    ) -> Result<Option<ColdOffloadRecord>> {
        let table = request.job.table();
        let Some((policy, now)) = self.cold_offload_terms(head, cancellation.is_cancelled())? else { return Ok(None); };
        let catalog = head.catalog();
        let Some(entry) = catalog.table_catalog().entry(table) else { return Ok(None); };
        let hits = self.removal.purge.scan_table(catalog, table, &erased, &self.store, &self.memory).await.whole()?;
        let database = Uuid::from_bytes(request.database_id);
        let Some(Picked { runs, inputs, asked, .. }) = self.select_table_cold_offload(database, head, table, policy, now, &hits, request.root.turn).await? else {
            return Ok(None);
        };
        crate::unless_closed(cancellation)?;
        let manifest_key = fresh_key(&store.object_allocator()?)?;
        let outcome = publish_cold_manifest_offload(store.as_ref(), head.snapshot().trie_catalog(), table, runs, manifest_key).await?;
        crate::unless_closed(cancellation)?;
        let publication = PublishRecord::offload(entry.oid, rtdb_storage_encoding::coord::Lsn(catalog.at().0), &inputs, ColdPlan {
            database: request.database_id, table, root: request.root.planned(),
            manifest_key: &outcome.summary.manifest_key, manifest: &outcome.manifest,
        }, planned_mark(&request.ledger), asked.as_ref())?;
        Ok(Some(ColdOffloadRecord { publication }))
    }

    /// A new publication for one output of a job of `db_id` planned at `root`, in the fork family `lineage`.
    fn publication(&self, db_id: Uuid, root: JobRoot, lineage: LineageId, uploads: &UploadLease) -> JobPublication {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), lineage));
        let tag = rtdb_unit_store::publication::UploadTag::writer_leased(
            Arc::clone(&self.store),
            db_id,
            rtdb_storage_encoding::coord::WriterEpoch(root.epoch),
            root.upload_expires,
        ).projected_at(rtdb_storage_encoding::coord::Version(root.frontier())).under(uploads);
        JobPublication { store: self.units.sealing(Arc::clone(&keys), tag), keys }
    }

    /// The head `catalog`'s root holds for `db_id`, under its chain's erasures as they stand now.
    async fn root_head(&self, db_id: Uuid, catalog: &BoundedCatalog) -> Result<Charged<HeadState>> {
        let Charged { value: erased, charge } = self.chain_erasures_now(db_id, catalog).await?;
        let value = head_of(catalog, self.head_codec, Some(&[]), self.lineage_keys(db_id).await?, erased).await?;
        Ok(Charged { value, charge })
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
        let Some((input, file)) = owing_run(head, key, trie).await? else { return Ok(None) };
        let repair = Repair { memory: &self.memory, derivation: maintained.derivation.as_ref() };
        let names = store.object_allocator()?;
        let Some(outcome) = section_outcome(head.snapshot(), &storage, repair, input, key, store, &names, false, cancellation).await?
            else { return Ok(None) };
        let oid = catalog.table_catalog().require_entry(&key.table)?.oid;
        rtdb_catalog::index_backfill(oid, catalog.at(), file, key.identity, key.generation, outcome).map(Some)
    }

    async fn cold_predecessor(&self, summary: &rtdb_catalog::ColdManifestSummary) -> Result<rtdb_catalog::ColdManifest> {
        let loaded = rtdb_catalog::read_cold_manifest(self.store.as_ref(), &summary.manifest_key, &self.memory).await?;
        if loaded.summary(summary.manifest_key.clone())? != *summary {
            return Err(Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST, "A cold manifest differs from its root's archive"));
        }
        Ok(loaded)
    }

    /// Store the exact object named by the validated publication before handing it to the writer.
    async fn stage_cold_successor(
        store: &UnitStore, record: PublishRecord, cancellation: &CancellationToken,
    ) -> Result<PublishRecord> {
        let cold = record.cold_successor()
            .ok_or_else(|| crate::invalid("A cold manifest's publication names no successor"))?;
        rtdb_catalog::put_cold_manifest(store, cold.successor_summary.manifest_key.clone(), &cold.successor).await?;
        crate::unless_closed(cancellation)?;
        Ok(record)
    }

    /// The cold manifest `manifest` of `key`'s table, while it owes `key`'s section.
    fn owing_manifest<'a>(
        head: &'a HeadState, key: &SectionKey, manifest: &str,
    ) -> Option<&'a rtdb_catalog::ColdManifestSummary> {
        let (archive, last_erase) = Self::cold_section_archive(head, &key.table)?;
        archive.manifests.iter().find(|summary| summary.manifest_key.as_str() == manifest)
            .filter(|summary| Self::owes_cold_section(summary, key, last_erase))
    }

    /// Builds the successor of `key`'s table's cold manifest `manifest`: each of its runs that owes `key`'s section gets
    /// it, derived by the same [`section_outcome`] a hot file's backfill is, from the run as every reader views it and its
    /// rows' retained history, hot and cold. The successor manifest is stored before the publication that names it, so
    /// its backfills carry the job's planning mark already. Nothing is built for a manifest whose erasure settlement lags
    /// the table's latest erase: the next pass plans it again once settlement catches up.
    #[expect(clippy::too_many_arguments, reason = "the job's coordinates and its publication store, as `execute_job` holds them")]
    pub(in crate::jobs) async fn build_cold_sections(
        &self, db_id: Uuid, root: JobRoot, ledger: &LedgerMark, head: &HeadState, key: &SectionKey, manifest: &str,
        store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let storage = self.section_storage();
        let maintained = self.maintained(head, &storage, &key.table).await?;
        if !maintained.keys.contains(key) { return Ok(None); }
        let Some(summary) = Self::owing_manifest(head, key, manifest) else { return Ok(None) };
        let loaded = self.cold_predecessor(summary).await?;
        let repair = Repair { memory: &self.memory, derivation: maintained.derivation.as_ref() };
        let names = store.object_allocator()?;
        let runs = cold_backfills(head.snapshot(), &storage, repair, &loaded, key, planned_mark(ledger), store, &names, cancellation).await?;
        if runs.is_empty() { return Ok(None); }
        let successor_key = fresh_key(&names)?;
        let oid = catalog.table_catalog().require_entry(&key.table)?.oid;
        let record = PublishRecord::cold_sections_of(
            oid, catalog.at(), ColdPlan {
                database: *db_id.as_bytes(), table: &key.table, root: root.planned(), manifest_key: &summary.manifest_key, manifest: &loaded,
            }, &successor_key, runs,
        )?;
        Self::stage_cold_successor(store, record, cancellation).await.map(Some)
    }

    /// The intrinsic entity-history jobs offered by the pinned root.
    pub async fn artefact_requests(&self, db_id: Uuid, root: JobRoot, _cancellation: &CancellationToken) -> Result<Vec<JobRequest>> {
        self.artefact_plan(db_id, root).await?.complete()
    }

    /// [`DomainJobs::artefact_requests`] of the tables that can be planned, with those that cannot.
    pub async fn artefact_plan(&self, db_id: Uuid, root: JobRoot) -> Result<JobPlan> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(JobPlan::default()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = self.counted_erases(&chain).await?;
        let head = self.root_head(db_id, &catalog).await?;
        let (head, ledger) = (&head, &ledger);
        Ok(JobPlan::of(each(catalog.tables(), move |table| async move {
            let resident = head.make_resident(std::slice::from_ref(table)).await?;
            let value = partition_at(&resident, root.frontier())?;
            Ok(plan_derived_jobs(&value).iter().filter(|job| job.table == *table)
                .map(|job| JobRequest::derived(*db_id.as_bytes(), root, ledger.clone(), job)).collect::<Vec<_>>())
        }).await))
    }

    /// Retires, through `db_writer`, every derived record `root` of `db_id` no longer covers: over a superseded owner
    /// view, of a superseded format, of a retired SQL pack kind, or of a dropped ordered index. A retirement builds
    /// nothing, so the writer publishes it itself, planned against the chain's ledgers as they stand now like any job.
    pub async fn retire_artefacts(&self, db_id: Uuid, root: JobRoot, db_writer: &dyn JobWriter,
        cancellation: &CancellationToken) -> Result<bool>
    {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(false); };
        let base = catalog.at();
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = self.counted_erases(&chain).await?;
        let head = self.root_head(db_id, &catalog).await?;
        let publisher = Planned { writer: db_writer, root, planned: ledger };
        let (head, publisher) = (&head, &publisher);
        let walk = each(catalog.tables(), move |table| async move {
            retire_table(head, publisher, table, base, root.frontier(), cancellation).await
        }).await;
        for (table, error) in &walk.failed {
            tracing::warn!(%table, code = error.code.name, "Could not retire the derived files of a table");
        }
        unless_failed(walk.done.iter().any(|(_, more)| *more), walk.failed)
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
            Arc::clone(&self.memory), &self.monotonic, &self.merge_config.temporary_directory, &captured.stop).await;
        captured.take(built.map(drop))
    }

    fn resident_tables(job: &JobKind, catalog: &BoundedCatalog) -> Vec<TableRef> {
        let mut resident_tables = vec![job.table().clone()];
        if let JobKind::Compaction { table, .. } = job
            && let Some((_, indexed)) = rtdb_typed_index::seek::Index::named(table)
        {
            let indexed_ref = indexed.table_ref();
            if catalog.table_catalog().entry(&indexed_ref).is_some() {
                resident_tables.push(indexed_ref);
            }
        }
        resident_tables
    }

    /// Executes `request` as one publication of its own, recording its objects' names in the publication's
    /// keyring before returning the reply the writer commits.
    async fn execute_job(
        &self, db_id: Uuid, request: &JobRequest, uploads: &UploadLease, cancellation: &CancellationToken,
    ) -> Result<JobReply> {
        let root = request.root;
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(JobReply::NotOffered); };
        let job = &request.job;
        if catalog.table_catalog().entry(job.table()).is_none() { return Ok(JobReply::NotOffered); }
        let meta = self.open_head(&catalog)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_META, "The job's root records no fold metadata"))?;
        let chain = lineage_chain(self.store.as_ref(), db_id, meta.descent()).await?;
        let erasures = self.chain_erasures(&chain, &request.ledger).await?;
        let erased = Arc::clone(&erasures.value);
        let publication = self.publication(db_id, root, meta.lineage_id(), uploads);
        let resident_tables = Self::resident_tables(job, &catalog);
        let head = HeadState::from_parts((*catalog).clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()), self.lineage_keys(db_id).await?)?
            .make_resident(&resident_tables).await?
            .with_lineage_erasures(Arc::clone(&erased));
        let built = self.build_offered(db_id, request, &head, erased, &publication.store, cancellation).await?;
        settle_execution(&publication, built, cancellation.is_cancelled()).await
    }

    /// Builds what `request` asks for into `store`. `None` where the root no longer offers it.
    async fn build_offered(
        &self, db_id: Uuid, request: &JobRequest, head: &HeadState, erased: Arc<LineageErasures>, store: &Arc<UnitStore>,
        cancellation: &CancellationToken,
    ) -> Result<Option<JobReply>> {
        Ok(match &request.job {
            JobKind::Compaction { table, output } => self.build_compaction(request, head, erased, table, output, &request.held_files()?, store, cancellation).await?
                .map(JobReply::Built),
            JobKind::Artefact { .. } => self.build_artefact(partition_at(head, request.root.frontier())?, &request.job, store, cancellation).await?
                .map(JobReply::Built),
            JobKind::Sections { key, trie } => self.build_sections(head, key, trie, store, cancellation).await?
                .map(JobReply::Built),
            JobKind::ColdOffload { .. } | JobKind::ColdSections { .. } | JobKind::ColdErasure { .. } =>
                self.build_cold(db_id, request, head, erased, store, cancellation).await?,
        })
    }

    /// Builds what `request` asks for of the cold tier. Any other job is built by [`Self::build_offered`].
    async fn build_cold(
        &self, db_id: Uuid, request: &JobRequest, head: &HeadState, erased: Arc<LineageErasures>, store: &Arc<UnitStore>,
        cancellation: &CancellationToken,
    ) -> Result<Option<JobReply>> {
        let root = request.root;
        Ok(match &request.job {
            JobKind::ColdOffload { .. } => self.build_cold_offload(head, erased, request, store, cancellation).await?
                .map(JobReply::ColdOffloaded),
            JobKind::ColdSections { key, manifest } => self.build_cold_sections(db_id, root, &request.ledger, head, key, manifest, store, cancellation).await?
                .map(JobReply::Built),
            JobKind::ColdErasure { table, manifest } => self.build_cold_erasure(db_id, root, head, table, manifest, store, cancellation).await?
                .map(JobReply::Built),
            JobKind::Compaction { .. } | JobKind::Artefact { .. } | JobKind::Sections { .. } => None,
        })
    }
}

/// A value that holds the erase ledgers of a chain, with what the node's memory pays for them.
pub struct Charged<T> {
    value: T,
    charge: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
}

impl<T> std::ops::Deref for Charged<T> {
    type Target = T;
    fn deref(&self) -> &T { &self.value }
}

/// Retires what `table` of `head` no longer covers, and answers whether it retired something or was `cancelled` before it looked.
async fn retire_table(
    head: &HeadState, publisher: &Planned<'_>, table: &TableRef, base: rtdb_storage_encoding::coord::Version, frontier: u64,
    cancellation: &CancellationToken,
) -> Result<bool> {
    if cancellation.is_cancelled() { return Ok(true); }
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let value = partition_at(&resident, frontier)?;
    let names = outgrown_files(&resident, &value, table).await?;
    if names.is_empty() { return Ok(false); }
    let entry = value.table_catalog().require_entry(table)?;
    rtdb_catalog::io::retire_derived(publisher, entry, base, names).await?;
    Ok(true)
}

/// The derived files of `table` that `value` no longer covers, and the sections of its dropped ordered indexes, each once.
async fn outgrown_files(resident: &HeadState, value: &PartitionValue, table: &TableRef) -> Result<Vec<rtdb_catalog::Retirement>> {
    let mut names: Vec<_> = uncovered_records(value).remove(table).into_iter().flatten().collect();
    let detached = rtdb_fold_persisted::index::sql::detached_ordered(&resident.meta, table, resident.cut())?;
    if !detached.is_empty() {
        let tries = resident.catalog().tries(table).await?;
        names.extend(tries.files().iter().flat_map(|file| file.descriptor.index_objects())
            .filter_map(|(identity, name)| detached.contains(&identity).then_some(rtdb_catalog::Retirement::File(name))));
        names.sort_unstable();
        names.dedup();
    }
    Ok(names)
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

/// How much a planning pass reads of the files that owe a removal, before it judges their deadline.
const OWED_READ_BYTES: u64 = 1 << 30;


/// The domain's worker: builds every request against the root it names.
#[async_trait::async_trait]
impl JobBuilder for DomainJobs {
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        if matches!(request.job, JobKind::ColdOffload { .. }) {
            return Ok(None);
        }
        match self.build_reply(request, cancellation).await? {
            JobReply::Built(record) => Ok(Some(record)),
            JobReply::ColdOffloaded(_) | JobReply::NotOffered => Ok(None),
        }
    }

    async fn build_reply(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<JobReply> {
        self.build_under(request, &UploadLease::until(request.root.upload_expires), cancellation).await
    }

    async fn build_under(&self, request: &JobRequest, uploads: &UploadLease, cancellation: &CancellationToken) -> Result<JobReply> {
        let db_id = Uuid::from_bytes(request.database_id);
        crate::unless_closed(cancellation)?;
        // A job whose root is collected under it fails on the missing file, and the planner offers it again at a newer root.
        self.execute_job(db_id, request, uploads, cancellation).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_catalog::{ErasureStage, Successors};
    use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;
    use rtdb_fold_persisted::durable_roots::publication::{FileRecords, InStore};
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::unit_purge::Hit;

    const DAY: i64 = 86_400_000_000;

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
        use rtdb_unit_contract::key::ObjectKey;
        use rtdb_fold_persisted::PartitionState;
        use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication};
        use rtdb_format::{batch::{EventBatch, build_event_batch}, event::{EventPositionLayout, StoredEvent, StoredOperation}, ipc::{ArrowFile, pages::ARROW_FILE}, metadata::{MetadataBuilder, MetadataFile}, page_directory::PageDirectory};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_unit_store::StoredUnit;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{
            coord::{Lsn, SpaceId, Version},
            id::Iid,
            object::{ObjectName, PhysicalObjectName, published_object_key},
            position::TxId,
            time::{EventOrigin, EventPosition},
            key_id::{UNITS, KeyId},
        };
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};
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
        let metadata = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
        let name = |sequence| PhysicalObjectName { database_id: database, sequence }.history_name();
        let unit = |name| -> Result<_> { Ok(UnitName::new(ObjectKey::new(published_object_key(name)?)?)?) };
        let object = |name: ObjectName, stored: StoredUnit| publication::PhysicalObject {
            name: Some(name.into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), ..Default::default()
        };
        let flush = async |catalog: BoundedCatalog, sequence: u64, tail: (Version, Version),
            pages: &[arrow_array::RecordBatch], (metadata, counts): (MetadataFile, rtdb_format::trie::proto::TrieMetadata)| -> Result<(BoundedCatalog, [u8; 32])> {
            let data = write_file(pages[0].schema_ref(), pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
            let metadata = metadata.with_page_directory(&PageDirectory::capture_bytes(&data, &memory)?)?.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
            let data = store.put_unit(&unit(name(sequence))?, &ARROW_FILE, data.into()).await?;
            let meta = store.put_unit(&unit(name(sequence + 1))?, &rtdb_storage_encoding::page_layout::FIXED, metadata.into()).await?;
            let file = publication::File {
                data: Some(object(name(sequence), data)), metadata: Some(object(name(sequence + 1), meta)),
                trie_key: Some(TrieKey::l0(tail.1)?.to_string()),
                summary: Some(publication::Summary { metadata: Some(counts), ..Default::default() }), ..Default::default()
            };
            let record = PublishRecord::fixture(&Publication {
                table_oid: entry.oid, base: Lsn(tail.1.0), inputs: Vec::new(), tail: Some(tail),
                outputs: vec![ObjectRef::try_from(&file)?], absorbs_erase: None, horizon: None,
            }, vec![file])?;
            Ok((catalog.step(Version(tail.1.0 + 1), &CatalogEvent::Publish(record)).unwrap(), data.sha256))
        };
        let (mut catalog, legacy_digest) = flush(catalog, 1, (Version(0), Version(1)), &pages, metadata).await?;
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
            let metadata = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            (catalog, _) = flush(catalog, 3, (Version(1), Version(3)), &pages, metadata).await?;
            inputs.push(name(3));
        }
        let purge = UnitPurge::new(policy());
        let witnessed = Some(Timestamp(4 * DAY));
        let closed = KeyId::of(b"closed");
        let mut erased = LineageErasures::default();
        erased.close_units([closed.0], Timestamp(10 * DAY));
        erased.due_units([closed.0], Timestamp(10 * DAY));
        let erased = Arc::new(erased);
        let hits = purge.scan(&catalog, &erased, &store, &memory, witnessed).await.whole()?;
        assert_eq!(hits.len(), inputs.len());
        assert_eq!(purge.scan_table(&catalog, &table, &erased, &store, &memory).await.whole()?, hits);
        assert!(purge.scan_table(&catalog, &unrelated, &erased, &store, &memory).await.whole()?.is_empty());
        let behind = ErasureBehindRegistry::default().of(database);
        for _ in 0..2 {
            assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, purge.policy()), Some(ErasureStep::Held(ErasureStage::OnTrack)));
            assert!(!behind.throttled());
        }
        let mut jobs = available_jobs_purging(&catalog, &rtdb_fold_persisted::BaseHead, Some(Arc::clone(&erased)),
            None, &hits, behind.reprioritized()).await?;
        assert_eq!(jobs.len(), 1);
        let job = jobs.pop().unwrap();
        assert!(job.purge_deadline().is_some());
        let compactor = SegmentCompactor::new(database.into(), Arc::clone(&store), state, Arc::clone(&memory), MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic())?;
        let rewrite = compactor.execute(&job, &CancellationToken::new()).await?;
        assert_eq!(rewrite.publication().inputs, inputs);
        let catalog = catalog.step(Version(catalog.at().0 + 1), &CatalogEvent::Publish(rewrite)).unwrap();
        let hits = purge.scan(&catalog, &erased, &store, &memory, witnessed).await.whole()?;
        assert!(hits.is_empty());
        assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, purge.policy()), Some(ErasureStep::Held(ErasureStage::OnTrack)));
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
        use rtdb_unit_contract::key::ObjectKey;
        use rtdb_fold_persisted::PartitionState;
        use rtdb_catalog::{CatalogEvent, SegmentUnits, TableCatalog, publish::Publication, put_unit_set};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_unit_store::StoredUnit;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{
            coord::{Lsn, SpaceId, Version},
            id::Iid,
            object::{ObjectName, PhysicalObjectName, published_object_key},
            key_id::{UNITS, KeyId},
        };
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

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
            position: None, origin: None, entity_key: None, iid: Iid([iid; 16]), system_from: Timestamp(10),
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
            let (metadata, counts) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            let sequence = n * 10;
            let data = write_file(page.schema_ref(), &[page.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
            let metadata = metadata.with_page_directory(&PageDirectory::capture_bytes(&data, &memory)?)?.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
            let data = store.put_unit(&unit(name(sequence))?, &ARROW_FILE, data.into()).await?;
            let meta = store.put_unit(&unit(name(sequence + 1))?, &rtdb_storage_encoding::page_layout::FIXED, metadata.into()).await?;
            let unit_set = if lost {
                Some(publication::PhysicalObject { name: Some(name(sequence + 2).history_name().into()), sha256: Some(vec![7; 32]),
                    length: Some(9), ..Default::default() })
            } else {
                put_unit_set(&store, name(sequence + 2), &evidence.set).await?
            };
            let file = publication::File {
                data: Some(object(name(sequence), data)), metadata: Some(object(name(sequence + 1), meta)),
                trie_key: Some(TrieKey::l0(Version(n))?.to_string()),
                summary: Some(publication::Summary { metadata: Some(counts), ..Default::default() }), unit_filter: Some(evidence.filter),
                unit_count: unit_set.as_ref().map(|_| evidence.set.len() as u64), unit_set, ..Default::default()
            };
            let record = PublishRecord::fixture(&Publication {
                table_oid: entry.oid, base: Lsn(n), inputs: Vec::new(), tail: Some((Version(n - 1), Version(n))),
                outputs: vec![ObjectRef::try_from(&file)?], absorbs_erase: None, horizon: None,
            }, vec![file])?;
            catalog = catalog.step(Version(n + 1), &CatalogEvent::Publish(record)).unwrap();
        }

        let purge = UnitPurge::new(policy());
        let witnessed = Some(Timestamp(4 * DAY));
        let mut erased = LineageErasures::default();
        erased.close_units([KeyId::of(b"closed").0], Timestamp(10 * DAY));
        erased.due_units([KeyId::of(b"closed").0], Timestamp(10 * DAY));
        let erased = Arc::new(erased);
        let file_of = |n: u64| name(n * 10).history_name();
        let hit_files = |hits: &UnitHits| hits.iter().map(|(file, _)| *file).collect::<Vec<ObjectName>>();

        assert_eq!(purge.registered(&catalog, &table), (0, 0), "no erase is due before the first window, and nothing is indexed");
        let hits = purge.scan(&catalog, &erased, &store, &memory, witnessed).await.whole()?;
        assert_eq!(hit_files(&hits), [1, 4, 5].map(file_of), "the files whose sets hold the unit, and the unreadable set's filter hit");
        assert_eq!(purge.registered(&catalog, &table), (4, 2), "four exact sets indexed, two judged by their filters");
        assert!(hits.iter().all(|(_, hit)| hit.erase_by == Timestamp(10 * DAY) && hit.bytes > 0));
        assert_eq!(purge.scan(&catalog, &erased, &store, &memory, witnessed).await.whole()?, hits, "a held index answers the next window alike");
        assert_eq!(purge.scan_table(&catalog, &table, &erased, &store, &memory).await.whole()?, hits);

        let behind = ErasureBehindRegistry::default().of(database);
        let jobs = available_jobs_purging(&catalog, &rtdb_fold_persisted::BaseHead, Some(Arc::clone(&erased)),
            None, &hits, behind.reprioritized()).await?;
        let compactor = SegmentCompactor::new(database.into(), Arc::clone(&store), state, Arc::clone(&memory), MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic())?;
        let prior = catalog.clone();
        let mut rewritten = Vec::new();
        for job in jobs.into_iter().filter(|job| job.purge_deadline().is_some()) {
            let rewrite = compactor.execute(&job, &CancellationToken::new()).await?;
            rewritten.extend(rewrite.publication().inputs.iter().copied());
            catalog = catalog.step(Version(catalog.at().0 + 1), &CatalogEvent::Publish(rewrite)).unwrap();
        }
        assert!([1, 4, 5].map(file_of).iter().all(|file| rewritten.contains(file)), "every file holding the unit is rewritten");
        assert!(purge.scan(&catalog, &erased, &store, &memory, witnessed).await.whole()?.is_empty(), "the outputs hold no closed unit");
        let live = catalog.tries(&table).await?.files().len();
        let (indexed, unindexed) = purge.registered(&catalog, &table);
        assert_eq!((indexed + unindexed, unindexed), (live, 0), "the rewritten inputs are pruned and the outputs indexed by their sets");

        assert_eq!(purge.scan(&prior, &erased, &store, &memory, witnessed).await.whole()?, hits);
        assert_eq!(purge.registered(&catalog, &table), (live, 0));
        assert!(purge.scan(&catalog, &erased, &store, &memory, witnessed).await.whole()?.is_empty());

        let mut cleared = LineageErasures::default();
        cleared.close_units([], Timestamp(10 * DAY));
        assert!(purge.scan(&catalog, &cleared, &store, &memory, witnessed).await.whole()?.is_empty());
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
        assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, &policy), Some(ErasureStep::Held(ErasureStage::OnTrack)), "five days of work by day ten, from day zero");

        let late = Witness(Some(Timestamp(7 * DAY)), Default::default());
        let witnessed = late.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, &policy), Some(ErasureStep::Alerted), "from day seven the same work finishes on day twelve");
        assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, &policy), Some(ErasureStep::Throttled), "a second evaluation still behind throttles");

        let aside = hits.iter().map(|(file, _)| *file).collect();
        assert!(hits.without(&Default::default()) == hits && hits.without(&aside).is_empty());
        let (writes, late) = (ErasureBehind::default(), late.witnessed_lower(db).await);
        assert_eq!(judge_standing(&writes, &hits.without(&aside), &BTreeSet::new(), late, &policy), Some(ErasureStep::Held(ErasureStage::OnTrack)),
            "a file that no rewrite takes holds up no write");

        let unwitnessed = Witness(None, Default::default());
        let witnessed = unwitnessed.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, &policy), None, "with no witness nothing is judged");
        assert_eq!(behind.stage(), ErasureStage::Throttled, "and the standing holds as it was");
        let lost = BTreeSet::from([TableRef { schema: "public".into(), table: "lost".into() }]);
        assert_eq!(judge_standing(&behind, &hits, &lost, Some(Timestamp(7 * DAY)), &policy), Some(ErasureStep::Held(ErasureStage::Throttled)));
        assert_eq!(judge_standing(&behind, &hits, &lost, Some(Timestamp(0)), &policy), Some(ErasureStep::Eased), "what could be read is in time");
        assert_eq!(behind.refused_alone(), lost, "the table that nobody can read refuses its own writes");
        assert_eq!(unwitnessed.1.load(std::sync::atomic::Ordering::SeqCst), 1, "the port was asked once, for this database");

        let back = Witness(Some(Timestamp(0)), Default::default());
        let witnessed = back.witnessed_lower(db).await;
        assert_eq!(judge_standing(&behind, &hits, &BTreeSet::new(), witnessed, &policy), Some(ErasureStep::Recovered), "witnessed time inside the deadlines ends the throttle");
    }

    struct NoSuccessorsFollowed;
    impl FollowedSuccessors for NoSuccessorsFollowed {
        fn of(&self, _meta: &rtdb_fold_persisted::history::DbHead) -> Arc<dyn Successors> {
            Arc::new(rtdb_catalog::NoSuccessors)
        }
    }

    /// An erase job that has settled nothing: every cold erase settlement waits.
    struct ErasureNotCovered;
    #[async_trait::async_trait]
    impl ErasureCoverage for ErasureNotCovered {
        async fn lines(
            &self, _: &UnitStore, _: &str, _: Uuid, _: &TableRef, _: rtdb_storage_encoding::coord::Version, through: rtdb_storage_encoding::coord::Version,
        ) -> Result<Vec<(u64, Option<rtdb_value::timestamp::Timestamp>)>> {
            Ok(vec![(through.0, None)])
        }
    }

    struct NoSuccessorsSource;
    impl SuccessorSource for NoSuccessorsSource {
        fn followed_successors(&self, _: Arc<UnitStore>, _: UnitStore, _: Uuid) -> Arc<dyn FollowedSuccessors> {
            Arc::new(NoSuccessorsFollowed)
        }

        fn successors_through(&self, _: Arc<UnitStore>, _: UnitStore, _: Uuid, _: &[Uuid]) -> Arc<dyn Successors> {
            Arc::new(rtdb_catalog::NoSuccessors)
        }
    }

    #[tokio::test]
    async fn domain_jobs_graduates_aged_warm_runs_to_cold_parquet_and_offloads_cold_manifest() -> Result<()> {
        exercise_cold_ownership(false).await?;
        exercise_cold_ownership(true).await
    }

    async fn exercise_cold_ownership(mixed: bool) -> Result<()> {
        use rtdb_storage_encoding::key_id::{UNITS, KeyId};
        use std::collections::BTreeMap;
        use std::io::BufWriter;
        use rtdb_unit_contract::key::ObjectKey;
        use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication, read_cold_manifest};
        use rtdb_catalog::page_names::database_id;
        use rtdb_fold_persisted::{
            HeadExtension as _,
            catalog::roots::write_root,
            history::DbHead,
            meta::{BranchTable, HistoryAccess, IndexDefinition},
        };
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
        use rtdb_format_keys::{DataFormat, table_keys::TrieKey};
        use rtdb_ipc::write_file;
        use rtdb_store::ObjectRead;
        use rtdb_unit_store::StoredUnit;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{coord::{Lsn, Version}, id::Iid, object::{ObjectName, PhysicalObjectName, published_object_key}};
        use {rtdb_storage_encoding::{
            calendar::CivilDate,
            logical::{LogicalType, RunEndWidth, ScalarType},
            ordered::StructFields,
            value::Value,
}, rtdb_value::time::Interval};

        let database = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0077);
        let store = rtdb_unit_store::memory::publisher(
            &rtdb_unit_store::memory::units(),
            LineageId(*database.as_bytes()),
        );
        let memory = MemoryBudget::new(64 << 20);
        let seed = rtdb_keys::memory::stats_seed();
        let archive_table = TableRef::new("public", "series");
        let indexed_table = TableRef::new("public", "indexed");
        let tables = TableCatalog::default().with_entries_for([archive_table.clone(), indexed_table.clone()])?;
        let oid = tables.entry(&archive_table).unwrap().oid;

        let old_day = CivilDate::from_epoch_day(10)?;
        let old_recency = Timestamp(10 * DAY - 1_000);
        let now = Timestamp(100 * DAY);

        // Build a warm historical r<date> Arrow IPC file with a run_index (simulating an aged warm run).
        let units = |id| Value::list(vec![Value::Binary(vec![id])]);
        let fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            (UNITS.into(), units(1).logical_type()),
        ]);
        let row = |id: u8, unit| StoredEvent {
            position: None, origin: None, entity_key: None,
            iid: Iid([id; 16]), system_from: Timestamp(50), commit_position: 0,
            valid_time: Interval::ALL, recency: Some(old_recency),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))), (UNITS.into(), units(unit)),
            ])),
        };
        let batch = build_event_batch(&[row(9, 1), row(10, if mixed { 2 } else { 1 })], Some(fields), Some(RunEndWidth::I32))?;
        let arrow_bytes = write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
        let dir = PageDirectory::capture(&mut std::io::Cursor::new(&arrow_bytes), &memory)?;
        let mut meta_builder = MetadataBuilder::new(true, true, seed);
        meta_builder.write_leaf(&batch)?;
        let (meta_file, details) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
        let (meta_buf, run_index) = meta_file.write_run_index(&dir, BufWriter::new(Vec::new()), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
        let meta_bytes = meta_buf.into_inner().unwrap();

        let name = |seq| PhysicalObjectName { database_id: database, sequence: seq }.history_name();
        let unit = |name| -> Result<_> { Ok(UnitName::new(ObjectKey::new(published_object_key(name)?)?)?) };
        let object = |name: ObjectName, stored: StoredUnit| publication::PhysicalObject {
            name: Some(name.into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), ..Default::default()
        };
        let stored_data = store.put_unit(&unit(name(1))?, &ARROW_FILE, arrow_bytes.into()).await?;
        let stored_meta = store.put_unit(&unit(name(2))?, &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await?;
        let warm_key = TrieKey::new(1, Some(old_day), Vec::new(), Version(1))?;
        let warm_file = publication::File {
            data: Some(object(name(1), stored_data)),
            metadata: Some(object(name(2), stored_meta)),
            trie_key: Some(warm_key.to_string()),
            summary: Some(publication::Summary { metadata: Some(details), ..Default::default() }),
            run_index: Some(run_index.into()),
            ..Default::default()
        };

        let empty_catalog = BoundedCatalog::empty(
            database_id(database),
            tables,
            Arc::clone(&store),
            rtdb_keys::memory::object_name_key(),
            PageCache::new(Arc::clone(&memory)),
        );
        let flush_pub = PublishRecord::fixture(&Publication {
            table_oid: oid,
            base: Lsn(0),
            inputs: Vec::new(),
            tail: Some((Version(0), Version(1))),
            outputs: vec![ObjectRef::try_from(&warm_file)?],
            absorbs_erase: None,
            horizon: None,
        }, vec![warm_file])?;
        let catalog = empty_catalog.step(Version(2), &CatalogEvent::Publish(flush_pub)).unwrap();

        let idx = IndexDefinition { name: "by_id".into(), column: "_id".into(), additional_columns: Vec::new() };
        let head_meta = DbHead::genesis(*database.as_bytes())
            .define(archive_table.clone(), BranchTable { history: HistoryAccess::Archive, ..BranchTable::default() }, Timestamp::MIN)?
            .define(
                indexed_table.clone(),
                BranchTable { indexes: BTreeMap::from([(idx.name.clone(), idx)]), ..BranchTable::default() },
                Timestamp::MIN,
            )?
            .witnessed(now);
        let inventory = rtdb_fold_persisted::BaseHead.inventory()?;
        let checkpointed = catalog.with_head_image_with(&head_meta, &rtdb_fold_persisted::BaseHead, &inventory)?;
        let (root_ref, sealed1) = write_root(&checkpointed, &empty_catalog, Lsn(2), &store).await?;
        CollectionRecords::new(store.as_ref())
            .write_root_register(database, 1, [(2, root_ref.digest)], [])
            .await?;

        let jobs = DomainJobs::new(
            MergeConfig::new(std::env::temp_dir()),
            StorageDomain::new("cold-test").unwrap(),
            (*store).clone(),
            PageCache::new(Arc::clone(&memory)),
            Arc::new(rtdb_keys::memory::FixedLineageSecret),
            Arc::new(NoSuccessorsSource),
            DerivedKinds::default(),
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(), Arc::new(ErasureNotCovered), policy(), None,
        );
        assert_eq!(jobs.cold_tier_policy(), None, "no caller gets a cold tier that it did not ask for");
        let jobs = jobs.with_cold_tier_policy(Some(ColdTierPolicy::default()));
        let archive_cfg = jobs.merge_config_for(&head_meta, &archive_table);
        assert_eq!(archive_cfg.cold_tier, Some(ColdTierPolicy::default()));
        assert_eq!(archive_cfg.cold_table_profile, crate::compact::cold_tier::ColdTableProfile::Archive);
        assert_eq!(archive_cfg.cold_promotion_now, Some(now));
        let indexed_cfg = jobs.merge_config_for(&head_meta, &indexed_table);
        assert_eq!(indexed_cfg.cold_table_profile, crate::compact::cold_tier::ColdTableProfile::Indexed);

        let root1 = JobRoot::covering(2, 2, root_ref.digest, Timestamp::MIN, 1);
        let records = CollectionRecords::new(store.as_ref());
        records.write_root_register(database, 1, [], [(2, root_ref.digest)]).await?;
        assert!(jobs.root_catalog(database, root1).await?.is_none());
        records.write_root_register(database, 1, [(2, root_ref.digest)], []).await?;
        // Warm Arrow file is offered for cold graduation, not yet for cold-manifest offload.
        assert!(jobs.cold_offload_requests(database, root1).await?.is_empty());
        let compactions = jobs.compaction_requests(database, root1).await?;
        assert_eq!(compactions.len(), 1);
        let cancel = CancellationToken::new();
        let JobReply::Built(graduated) = jobs.build_reply(&compactions[0], &cancel).await? else {
            panic!("expected graduated compaction publish")
        };
        assert_eq!(graduated.wire().outputs.len(), 1);
        let cold_file = &graduated.wire().outputs[0];
        assert!(cold_file.run_index.is_none(), "cold Parquet output clears warm run_index");
        let cold_data_name: ObjectName = cold_file.data.as_ref().unwrap().name.clone().unwrap().try_into()?;
        let cold_data_key = ObjectKey::new(published_object_key(cold_data_name)?)?;
        let owner = (!mixed).then_some(KeyId::of(&[1]));
        assert_eq!(cold_file.cold_compartment()?, owner);
        let mut forged = cold_file.clone();
        forged.cold_unit = Some(KeyId::of(&[2]).0.to_vec());
        assert!(forged.cold_compartment().is_err());
        let cold_bytes = store.read_object(&cold_data_key, ObjectRead::Whole).await?;
        assert_eq!(rtdb_format::detect_format(&cold_bytes), Some(DataFormat::Parquet));

        // Apply the graduated cold Parquet run to the catalog and publish a second root.
        let catalog2 = sealed1.step(Version(3), &CatalogEvent::Publish(graduated)).unwrap();
        let checkpointed2 = catalog2.with_head_image_with(&head_meta, &rtdb_fold_persisted::BaseHead, &inventory)?;
        let (root_ref2, sealed2) = write_root(&checkpointed2, &sealed1, Lsn(3), &store).await?;
        CollectionRecords::new(store.as_ref())
            .write_root_register(database, 1, [(3, root_ref2.digest)], [])
            .await?;
        let root2 = JobRoot::covering(3, 3, root_ref2.digest, Timestamp::MIN, 1);

        // No further compaction/graduation is offered, and cold-manifest offload is now scheduled.
        assert!(jobs.compaction_requests(database, root2).await?.is_empty());
        let offloads = jobs.cold_offload_requests(database, root2).await?;
        assert_eq!(offloads.len(), 1);
        assert_eq!(offloads[0].job, JobKind::ColdOffload { table: archive_table.clone() });

        // Its rows start at 50. It stays hot under a floor above that, and leaves under one that it starts at.
        for (time, leaves) in [(60, false), (51, false), (50, true)] {
            let raise = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryFloorRaised { position: Version(2), time })?;
            let raised_meta = head_meta.fold_control(&raise, 3)?;
            let raised = catalog2.with_head_image_with(&raised_meta, &rtdb_fold_persisted::BaseHead, &inventory)?;
            let raised = jobs.root_head(database, &raised).await?;
            let none = UnitHits::none();
            let offered = jobs.select_table_cold_offload(database, &raised, &archive_table, ColdTierPolicy::default(), now, &none, 0).await?;
            assert_eq!(offered.is_some(), leaves, "a floor raised to {time}");
        }

        let JobReply::ColdOffloaded(offloaded) = jobs.build_reply(&offloads[0], &cancel).await? else {
            panic!("expected cold offload reply")
        };
        let cold = offloaded.publication.cold_replacement().unwrap();
        assert_eq!(cold.table, archive_table);
        assert_eq!(cold.summary.run_count, 1);
        assert_eq!(cold.manifest.entries.len(), 1);
        assert_eq!(offloaded.publication.publication().inputs, vec![cold_data_name]);
        assert!(offloaded.publication.publication().outputs.is_empty());

        // The immutable ColdManifest is stored and decodable from UnitStore.
        let manifest = jobs.cold_predecessor(&cold.summary).await?;
        let mut stale = cold.summary.clone();
        stale.manifest_sha256[0] ^= 1;
        assert_eq!(jobs.cold_predecessor(&stale).await.unwrap_err().code.name, rtdb_catalog::errors::COLD_MANIFEST.name);
        assert_eq!(manifest.entries.len(), 1);
        assert_eq!(manifest.entries[0].data_key, cold_data_key);
        assert_eq!(manifest.entries[0].compartment_unit, owner);

        use rtdb_fold_persisted::sections::CatalogPublish;
        use rtdb_storage_encoding::schema::Schema as _;
        let bytes = CatalogPublish(offloaded.publication.clone()).encode()?;
        let decoded = CatalogPublish::try_decode(&bytes)?.0;
        assert_eq!(decoded, offloaded.publication);
        let mut tampered = bytes.clone();
        *tampered.last_mut().unwrap() ^= 1;
        assert!(CatalogPublish::try_decode(&tampered).is_err());
        assert!(decoded.clone().planned_under(&[(*database.as_bytes(), Some(99))]).is_err());
        let prior = jobs.root_head(database, &checkpointed2).await?;
        let event = CatalogEvent::Publish(decoded.clone());
        let resident = prior.make_event_resident(&event).await?;
        let after = resident.step(Version(4), &event)?;
        assert_eq!(after.snapshot().cold_archive(&archive_table).unwrap().manifests, vec![cold.summary.clone()]);
        assert!(after.step(Version(5), &event).is_err());
        assert!(after.catalog().retired_at(&decoded, Version(4)));
        assert!(!after.catalog().retired_at(&decoded, Version(5)));
        let mut wire = decoded.wire().clone();
        wire.inputs.clear();
        assert!(PublishRecord::try_from(wire).is_err());
        let mut wire = decoded.wire().clone();
        wire.cold_replacement.as_mut().unwrap().planned = None;
        assert!(PublishRecord::try_from(wire).is_err());
        let mut wire = decoded.wire().clone();
        wire.cold_replacement.as_mut().unwrap().table = Some(indexed_table.table.clone());
        assert!(resident.step(Version(4), &CatalogEvent::Publish(PublishRecord::try_from(wire)?)).is_err());
        let mut wire = decoded.wire().clone();
        wire.cold_replacement.as_mut().unwrap().manifest_key = Some(published_object_key(name(999))?);
        assert!(InStore::find(&store, &memory, &PublishRecord::try_from(wire)?).await.is_err(), "no manifest at that name");
        let mut wire = decoded.wire().clone();
        wire.cold_replacement.as_mut().unwrap().manifest.as_mut().unwrap().pop();
        assert!(PublishRecord::try_from(wire).is_err());
        let checkpoint = after.catalog().with_head_image_with(&after.meta, &rtdb_fold_persisted::BaseHead, &inventory)?;
        let (top, _) = write_root(&checkpoint, &sealed2, Lsn(4), &store).await?;
        let opened = BoundedCatalog::install(top, Arc::clone(&store), rtdb_keys::memory::object_name_key(),
            PageCache::new(Arc::clone(&memory)), &rtdb_fold_persisted::BaseHead).await?;
        let reopened = jobs.root_head(database, &opened).await?;
        assert_eq!(reopened.cold_archive(&archive_table), after.cold_archive(&archive_table));
        assert!(reopened.catalog().tries(&archive_table).await?.files().is_empty());
        let custody = reopened.catalog().erasure_tries(&archive_table).await?;
        assert_eq!(custody.files().len(), 1);
        assert_eq!(custody.files()[0].descriptor.cold_compartment()?, owner);

        // An index whose generation the manifest reaches owes the manifest's runs its section; one beyond its newest run
        // does not, and every read of the owed key refuses until the manifest's successor lands.
        let root4 = JobRoot::covering(4, 4, top.digest, Timestamp::MIN, 1);
        let reached = SectionKey { table: archive_table.clone(), identity: [1; 32], generation: 0 };
        let beyond = SectionKey { generation: cold.summary.max_through.0.0 + 1, ..reached.clone() };
        assert!(DomainJobs::owed_cold_sections(&reopened, &beyond, 0).next().is_none());
        assert!(DomainJobs::owed_cold_sections(&reopened, &reached, 0).eq([&cold.summary]));
        assert_eq!(rtdb_fold_persisted::index::cold_unsectioned(reopened.snapshot(), &reached), 1);

        // The successor records the key's section on the run's descriptor where it lies; no run returns to the hot catalog.
        let names = store.object_allocator()?;
        let section = put_section_object(&store, &names, Section::default()).await?;
        let planned_mark = publication::PlannedMark { ledgers: offloads[0].ledger.0.iter().map(|(issuer, newest)|
            publication::PlannedLedger { issuer: Some(issuer.to_vec()), newest: *newest }).collect() };
        let backfill = publication::IndexBackfill {
            identity: Some(reached.identity.to_vec()), generation: Some(reached.generation),
            outcome: Some(publication::index_backfill::Outcome::Runs(publication::IndexRuns { objects: vec![section] })),
            planned: Some(planned_mark),
        };
        let successor_key = ObjectKey::new(names.allocate()?.to_string())?;
        let sectioned = PublishRecord::cold_sections_of(
            oid, Version(4), ColdPlan {
                database: *database.as_bytes(), table: &archive_table, root: root4.planned(),
                manifest_key: &cold.summary.manifest_key, manifest: &manifest,
            }, &successor_key,
            vec![(manifest.entries[0].trie_key.clone(), backfill.clone(), manifest.entries[0].meta_key.clone())],
        )?;
        let successor = sectioned.cold_successor().unwrap();
        assert_eq!(successor.successor_summary.sections, vec![(reached.identity, reached.generation)]);
        assert_eq!(successor.successor.entries.len(), manifest.entries.len());
        assert_eq!((successor.successor.entries[0].first, &successor.successor.entries[0].trie_key),
            (manifest.entries[0].first, &manifest.entries[0].trie_key));
        assert_eq!(successor.successor.entries[0].source.as_ref().unwrap().sections_view.as_ref(), Some(&manifest.entries[0].meta_key));
        assert!(sectioned.clone().planned_under(&offloads[0].ledger.0).is_ok());
        assert!(sectioned.clone().planned_under(&[(*database.as_bytes(), Some(99))]).is_err());
        let request = JobRequest::cold_sections(*database.as_bytes(), root4, offloads[0].ledger.clone(), reached.clone(), cold.summary.manifest_key.to_string());
        JobReply::Built(sectioned.clone()).check_request(&request)?;
        let elsewhere = JobRequest::cold_sections(*database.as_bytes(), root2, offloads[0].ledger.clone(), reached.clone(), cold.summary.manifest_key.to_string());
        assert!(JobReply::Built(sectioned.clone()).check_request(&elsewhere).is_err());
        assert!(JobReply::Built(sectioned.clone()).check_request(&compactions[0]).is_err());

        // The ordered successor survives its section codec and refuses any second catalog change or a section the run holds.
        let bytes = CatalogPublish(sectioned.clone()).encode()?;
        assert_eq!(CatalogPublish::try_decode(&bytes)?.0, sectioned);
        let mut wire = sectioned.wire().clone();
        wire.inputs.push(cold_data_name.into());
        assert!(PublishRecord::try_from(wire).is_err());
        let mut wire = sectioned.wire().clone();
        wire.cold_replacement = decoded.wire().cold_replacement.clone();
        assert!(PublishRecord::try_from(wire).is_err());
        let mut wire = sectioned.wire().clone();
        wire.cold_successor.as_mut().unwrap().manifest = Some(successor.successor.encode()?);
        assert!(PublishRecord::try_from(wire).is_err(), "a run's section is added once");

        let orphan = ObjectKey::new(names.allocate()?.to_string())?;
        let mut wire = sectioned.wire().clone();
        wire.cold_successor.as_mut().unwrap().successor_key = Some(orphan.to_string());
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let error = DomainJobs::stage_cold_successor(&store, PublishRecord::try_from(wire)?, &cancelled).await.unwrap_err();
        assert_eq!(error.code.name, crate::closed().code.name);
        assert_eq!(read_cold_manifest(&store, &orphan, &memory).await?, successor.successor);
        assert!(DomainJobs::owed_cold_sections(&reopened, &reached, 0).eq([&cold.summary]));

        assert!(InStore::find(&store, &memory, &sectioned).await.is_err(), "the successor manifest is not stored yet");
        let event = CatalogEvent::Publish(DomainJobs::stage_cold_successor(&store, sectioned.clone(), &cancel).await?);
        FileRecords::of(vec![(sectioned.clone(), InStore::find(&store, &memory, &sectioned).await?)])?;
        assert_eq!(FileRecords::of(vec![(sectioned.clone(), InStore::default())]).unwrap_err().code,
            rtdb_fold_persisted::errors::RECORD_NAMES_UNSTORED);
        let stepped = reopened.make_event_resident(&event).await?.step(Version(5), &event)?;
        assert_eq!(stepped.cold_archive(&archive_table).unwrap().manifests, vec![successor.successor_summary.clone()]);
        assert!(stepped.holds_cold_successor(successor) && !reopened.holds_cold_successor(successor));
        assert!(stepped.catalog().tries(&archive_table).await?.files().is_empty(), "no run returns to the hot catalog");
        assert_eq!(stepped.catalog().next_page(), reopened.catalog().next_page(), "a successor names no catalog page");
        assert_eq!(rtdb_fold_persisted::index::cold_unsectioned(stepped.snapshot(), &reached), 0);
        assert_eq!(rtdb_fold_persisted::index::cold_sectioned(stepped.snapshot(), &reached), 1);
        assert!(DomainJobs::owed_cold_sections(&stepped, &reached, 0).next().is_none());
        let next = SectionKey { generation: 1, ..reached.clone() };
        assert!(DomainJobs::owed_cold_sections(&stepped, &next, 0).eq([&successor.successor_summary]));
        assert!(!DomainJobs::owes_cold_section(&successor.successor_summary, &next, Version(5)));
        assert!(stepped.step(Version(6), &event).is_err(), "a successor whose predecessor the archive no longer holds is refused");
        let storage = jobs.section_storage();
        let cold_tries = rtdb_fold_persisted::persisted::cold_section_tries(stepped.snapshot(), &storage, &memory, &reached).await?;
        assert_eq!(cold_tries.len(), 1);
        assert!(matches!(rtdb_fold_persisted::index::file_section(&cold_tries[0], &reached),
            rtdb_fold_persisted::index::FileSection::Advertised(_)));

        // Disabling cold tier policy suppresses both graduation and offload planning.
        let disabled = jobs.with_cold_tier_policy(None);
        assert!(disabled.cold_tier_policy().is_none());
        assert!(disabled.compaction_requests(database, root1).await?.is_empty());
        assert!(disabled.cold_offload_requests(database, root2).await?.is_empty());

        // A registered root whose object is missing is a fault, and never a root without work.
        let damaged = Uuid::from_u128(0xda3a6ed);
        records.write_root_register(damaged, 1, [(2, root_ref.digest)], []).await?;
        let refused = disabled.root_catalog(damaged, root1).await.err().expect("the register still names the root");
        assert_eq!(refused.category(), AnomalyCategory::NotFound);
        Ok(())
    }
}
