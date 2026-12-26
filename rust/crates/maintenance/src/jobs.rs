//! The job protocol between a database's writer and a domain's workers.
//!
//! The writer plans a job against a root it published and sends it to a worker. The worker builds the job against
//! that root, read-only, writes its outputs under fresh object names, and answers with the job's `Publish`. The writer
//! decides that record and appends it through its own write pipeline; a worker never writes a log.
//!
//! - A job names its database id, the root it was planned at and its identity at that root, never its inputs:
//!   the worker plans the job again from the root, so a request cannot make it read what the root does not name.
//!   The refused files a request names are only left out of that plan or rewritten alone in it.
//! - Building is idempotent. A job the root no longer offers is `NotOffered`, and the writer's decision on a stale
//!   result (`AlreadyApplied`, `InputNotLive`) is an outcome, not an error.
//! - A worker lost mid-job leaves outputs that no root reaches, and collection removes them.
//!
//! Each frame is a big-endian `u32` length and that many bytes of JSON. A connection carries any number of
//! request/reply pairs, one at a time.
//!
//! While a job runs, its writer can send a later end for the claims of its uploads ([`renewal`]). The worker answers it with
//! `Renewed` once each upload has a claim to that end, and with nothing where it could not. A worker of an older build
//! answers none, and its job is stopped before the first end.

use rtdb_value::coord::HOME_OWNER;
use async_trait::async_trait;
use rtdb_value::schema::Schema;
use rtdb_value::stated::Stated;
use rtdb_catalog::{PlannedRoot, PublishRecord};
use rtdb_index::section::SectionKey;
use rtdb_unit_store::publication::lease::UploadLease;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use crate::CompactionJob;
use rtdb_catalog::derived::entity_history::DESCRIPTOR as ENTITY_HISTORY;

use crate::DerivedJob;
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod jobs_step;

mod dispatch;
mod domain;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt;
mod refusals;
mod renewal;
mod removal_pace;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod standing_step;
mod refusal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_step;
mod untaken;
pub use dispatch::{JobDispatcher, JobWorkers};
pub use domain::{DomainJobs, ErasureCoverage, ErasureTime, JobPlan, JobWriter, SuccessorSource, lineage_chain};
pub use receipt::ReceiptWork;
pub use renewal::Renewals;
pub use untaken::UntakenJobs;

/// The longest frame either side reads. A `Publish` names a few output descriptors.
pub const MAX_FRAME_BYTES: u32 = 16 << 20;

pub(crate) fn file_horizon(file: &rtdb_fold_persisted::catalog::CatalogFile) -> Option<Timestamp> {
    file.descriptor.summary.as_ref().and_then(|summary| summary.earliest_retry_horizon).map(Timestamp)
}

impl ReceiptWork {
    /// With no folded floor this gives the earliest wake for the whole catalog.
    /// Otherwise it separates immediately due files from the next future wake.
    pub fn from_files(tries: &rtdb_fold_persisted::catalog::TableTries, floor: Option<Timestamp>) -> Self {
        receipt::from_summaries(tries.files(), floor, file_horizon)
    }
}

/// Independent planning ordinals within one seat. A skipped stage consumes no turn.
#[derive(Default)]
pub struct PlanningTurns {
    compaction: std::sync::atomic::AtomicU64,
    sections: std::sync::atomic::AtomicU64,
    offload: std::sync::atomic::AtomicU64,
}

impl PlanningTurns {
    pub fn compaction(&self, root: JobRoot) -> JobRoot {
        JobRoot { turn: self.compaction.fetch_add(1, std::sync::atomic::Ordering::Relaxed), ..root }
    }

    pub fn sections(&self, root: JobRoot) -> JobRoot {
        JobRoot { turn: self.sections.fetch_add(1, std::sync::atomic::Ordering::Relaxed), ..root }
    }

    fn offload(&self, root: JobRoot) -> JobRoot {
        JobRoot { turn: self.offload.fetch_add(1, std::sync::atomic::Ordering::Relaxed), ..root }
    }
}

/// The published root a job was planned at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRoot {
    /// Scheduling only. Workers replay this turn over the authenticated catalog.
    turn: u64,
    /// The log position the root covers: its object name.
    pub through: u64,
    pub digest: [u8; 32],
    /// The writer's compaction horizon when it planned the job, which the job drops superseded versions under.
    pub horizon: Timestamp,
    /// The writer's epoch, which tags every object the job uploads.
    pub epoch: u64,
    /// The version the root covers where it differs from `through`, as only a split stream's root can (SHARD-v1 §8):
    /// see [`JobRoot::frontier`]. A request without it, every request of a database of one stream, reads as `None`.
    #[serde(default)]
    pub frontier: Option<u64>,
    /// Preserves the legacy wire field of a Home job.
    #[serde(default, deserialize_with = "home_job_owner")]
    owner: Option<u32>,
    /// Keeper-witnessed microsecond expiry for live-epoch upload claims created while building this job.
    /// Zero means unbounded (reclaimed only once the writer epoch ends).
    #[serde(default)]
    pub upload_expires: u64,
}

fn home_job_owner<'de, D: serde::Deserializer<'de>>(source: D) -> std::result::Result<Option<u32>, D::Error> {
    let owner = Option::<u32>::deserialize(source)?;
    if owner.is_some_and(|owner| owner != HOME_OWNER) {
        return Err(serde::de::Error::custom("The job root must name Home"));
    }
    Ok(owner)
}

impl JobRoot {
    /// The horizon a job planned at this root drops under; `None` while nothing is below the history floor.
    pub fn compaction_horizon(&self) -> Option<Timestamp> {
        jobs_step::compaction_horizon(self.horizon.0, Timestamp::MIN.0).map(Timestamp)
    }

    /// The version the root covers, which the job's reads are exact at.
    pub fn frontier(&self) -> u64 { jobs_step::read_frontier(self.frontier, self.through) }

    /// The root as a change of a cold archive names it.
    pub fn planned(&self) -> PlannedRoot {
        PlannedRoot {
            digest: self.digest, through: rtdb_value::coord::Lsn(self.through), frontier: rtdb_value::coord::Version(self.frontier()),
        }
    }

    /// The job root of a root covering the version `frontier` at the log position `through`.
    pub fn covering(frontier: u64, through: u64, digest: [u8; 32], horizon: Timestamp, epoch: u64) -> Self {
        Self {
            turn: 0, through, digest, horizon, epoch,
            frontier: jobs_step::write_frontier(frontier, through),
            owner: None,
            upload_expires: 0,
        }
    }

    /// Attaches a keeper-witnessed upload-claim expiry to this planned root.
    pub fn with_upload_expires(mut self, upload_expires: u64) -> Self {
        self.upload_expires = upload_expires;
        self
    }

    /// The top page of the database at the job's physical position.
    pub fn top_page(&self, db_id: uuid::Uuid) -> rtdb_value::object::ObjectName {
        rtdb_fold_persisted::catalog::root_name(
            rtdb_fold_persisted::catalog::database_id(db_id), rtdb_value::coord::Lsn(self.through),
        )
    }
}

/// The place that can publish retirement into a catalog currently owned by the database.
#[derive(Clone, Debug)]
pub enum RetirementOwner {
    Local(JobRoot),
    Unavailable(u32),
}

/// A job, by its identity at its root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobKind {
    /// The compaction of `table` whose output trie is `output`.
    Compaction { table: TableRef, output: String },
    /// An intrinsic entity-history job names one trie and has no declaration generation or pack repair.
    Artefact { table: TableRef, kind: String, generation: Option<u64>, tries: Vec<String>, repair: bool },
    /// One live trie's missing section of an index maintained at the root.
    Sections { key: SectionKey, trie: String },
    /// Offload aged compacted cold runs of `table` from the hot catalog into an immutable `ColdManifest`.
    ColdOffload { table: TableRef },
    /// The successor of `key`'s table's cold manifest `manifest` recording `key`'s section on every run of it that owes it:
    /// cold runs are sectioned where they lie.
    ColdSections { key: SectionKey, manifest: String },
    /// The successor of `table`'s cold manifest `manifest` settling every run's erasure through the table's latest erase,
    /// once the erase job's audit settled each erase after the manifest's settlement (`spec/erasure.allium`
    /// `SettleColdErasure`).
    ColdErasure { table: TableRef, manifest: String },
}

impl JobKind {
    pub(crate) fn table(&self) -> &TableRef {
        match self {
            Self::Compaction { table, .. }
            | Self::Artefact { table, .. }
            | Self::ColdOffload { table }
            | Self::ColdErasure { table, .. } => table,
            Self::Sections { key, .. } | Self::ColdSections { key, .. } => &key.table,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRequest {
    pub database_id: [u8; 16],
    pub root: JobRoot,
    pub job: JobKind,
    /// The erase ledgers of the database's lineage chain as the writer read them when it planned the job: the worker
    /// drops every version their erases name, and the writer refuses the result once any of them holds a newer entry.
    pub ledger: LedgerMark,
    /// What the writer's plan did with the files a rewrite could not account for. The worker plans the same way, and so
    /// finds the same job. A writer of a build that holds nothing back names none.
    #[serde(default)]
    pub held: HeldKeys,
}

/// The refused files a compaction was planned around, by store key.
///
/// Nodes and workers of two builds meet during an upgrade. A list that the writer's build does not know is empty, which
/// is how that writer planned, and a worker passes over a list that its own build does not know.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HeldKeys {
    /// The files no job takes.
    pub withheld: Vec<String>,
    /// The files that wait for a trial.
    pub due: Vec<String>,
    /// Whether the files of the job's table are refused together only, so that each is rewritten alone.
    pub apart: bool,
    /// The files that do not graduate.
    pub warm: Vec<String>,
    /// The files this job takes, for the planner that asks. A reply that cannot be used names none, and is a refusal of
    /// them all. A worker finds them by its own plan.
    #[serde(skip)]
    pub taken: Vec<crate::UnaccountedFile>,
}

impl JobRequest {
    /// The request for `job`, planned at `root` of the database `database id`.
    pub fn compaction(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, job: &CompactionJob) -> Self {
        Self { database_id, root, ledger, held: HeldKeys::default(), job: JobKind::Compaction { table: job.table.clone(), output: job.output.to_string() } }
    }

    /// The request for the derived job `job` a database's lane planned at `root`.
    pub fn derived(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, job: &DerivedJob) -> Self {
        Self { database_id, root, ledger, held: HeldKeys::default(), job: JobKind::Artefact {
            table: job.table.clone(), kind: ENTITY_HISTORY.id.to_string(), generation: None,
            tries: vec![job.trie.to_string()], repair: false,
        } }
    }

    /// The request to materialize one live trie's complete sidecar.
    pub fn sections(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, key: SectionKey, trie: String) -> Self {
        Self { database_id, root, ledger, held: HeldKeys::default(), job: JobKind::Sections { key, trie } }
    }

    /// The request to offload aged compacted cold runs of `table` out of the hot catalog into a `ColdManifest`.
    pub fn cold_offload(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, table: TableRef) -> Self {
        Self { database_id, root, ledger, held: HeldKeys::default(), job: JobKind::ColdOffload { table } }
    }

    /// The request to record `key`'s section on the runs of its table's cold manifest `manifest` that owe it.
    pub fn cold_sections(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, key: SectionKey, manifest: String) -> Self {
        Self { database_id, root, ledger, held: HeldKeys::default(), job: JobKind::ColdSections { key, manifest } }
    }

    /// The request to settle the erasure of every run of `table`'s cold manifest `manifest` through the table's latest erase.
    pub fn cold_erasure(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, table: TableRef, manifest: String) -> Self {
        Self { database_id, root, ledger, held: HeldKeys::default(), job: JobKind::ColdErasure { table, manifest } }
    }

    /// This request for `job`, planned around the refused files `held`.
    fn around(mut self, held: &crate::job::HeldFiles, job: &CompactionJob) -> Result<Self> {
        let keys = |names: &std::collections::BTreeSet<_>| names.iter().map(|name| rtdb_value::object::published_object_key(*name)).collect::<Result<_>>();
        self.held = HeldKeys {
            withheld: keys(&held.withheld)?, due: keys(&held.due)?, apart: held.apart.contains(self.job.table()),
            warm: keys(&held.warm)?,
            taken: job.inputs().iter().map(crate::UnaccountedFile::of_input).collect::<Result<_>>()?,
        };
        Ok(self)
    }

    /// The files that the failure of this compaction refuses: those `error` names, and all it takes where the reply was
    /// unusable. None for any other job or error, which a later pass plans again.
    fn refused(&self, error: &Anomaly) -> Vec<crate::UnaccountedFile> {
        if !matches!(self.job, JobKind::Compaction { .. }) { return Vec::new(); }
        let named = crate::UnaccountedFile::refused_by(error);
        if jobs_step::refuse_inputs(named.len(), error.code == crate::errors::UNUSABLE_REPLY) { self.held.taken.clone() } else { named }
    }

    fn held_files(&self) -> Result<crate::job::HeldFiles> {
        let names = |keys: &[String]| keys.iter().map(|key| crate::failure::named(key)).collect::<Result<_>>();
        let apart = self.held.apart.then(|| self.job.table().clone()).into_iter().collect();
        Ok(crate::job::HeldFiles { withheld: names(&self.held.withheld)?, due: names(&self.held.due)?, apart, warm: names(&self.held.warm)? })
    }

    /// What a dispatcher ranks workers by: one table's jobs go to the same worker while it lives.
    pub fn affinity(&self) -> Vec<u8> {
        let mut key = self.database_id.to_vec();
        let table = self.job.table();
        key.extend_from_slice(table.schema.as_bytes());
        key.push(0);
        key.extend_from_slice(table.table.as_bytes());
        key
    }
}

impl JobKind {
    /// Whether `job` is the derived job this names.
    pub fn names_derived(&self, job: &DerivedJob) -> bool {
        matches!(self, Self::Artefact { table, kind, generation: None, tries, repair: false }
            if jobs_step::derived_match(*table == job.table, *kind == ENTITY_HISTORY.id.as_str(),
                tries.as_slice() == [job.trie.to_string()]))
    }
}

/// Only the ordered publication travels between builder and writer.
#[derive(Clone, Debug, PartialEq)]
pub struct ColdOffloadRecord {
    pub publication: PublishRecord,
}

impl ColdOffloadRecord {
    pub fn check_root(&self, root: &JobRoot) -> Result<()> {
        let cold = self.publication.cold_replacement().ok_or_else(|| malformed("Missing cold replacement"))?;
        if cold.root != root.planned() {
            return Err(malformed("Cold replacement names another planning root"));
        }
        Ok(())
    }
}

/// A worker's answer to one request.
#[derive(Debug)]
pub enum JobReply {
    /// The job's `Publish`, its outputs already stored, for the writer to decide.
    Built(PublishRecord),
    /// A cold-manifest offload whose immutable `ColdManifest` is stored in `UnitStore`, ready for the writer
    /// to commit atomically onto `BoundedCatalog` and `DbHead` / `HeadState`.
    ColdOffloaded(ColdOffloadRecord),
    /// The root no longer offers the job, or no longer exists: the writer plans again at its current root.
    NotOffered,
}

impl JobReply {
    /// This reply, where it answers `request`.
    pub(crate) fn answering(self, request: &JobRequest) -> Result<Self> {
        self.check_request(request).map_err(unusable)?;
        Ok(self)
    }

    pub fn check_request(&self, request: &JobRequest) -> Result<()> {
        match (self, &request.job) {
            (Self::NotOffered, _) => Ok(()),
            (Self::ColdOffloaded(offload), JobKind::ColdOffload { table }) => offload.check_scope(request, table),
            (Self::Built(_), JobKind::ColdOffload { .. }) | (Self::ColdOffloaded(_), _) =>
                Err(malformed("Cold offload reply kind does not match request")),
            (Self::Built(record), JobKind::ColdSections { key, manifest }) => {
                request.check_successor(record, manifest, Some(key))
            }
            (Self::Built(record), JobKind::ColdErasure { manifest, .. }) => {
                request.check_successor(record, manifest, None)
            }
            (Self::Built(record), _) => check_ordinary_publication(record),
        }
    }
}

impl ColdOffloadRecord {
    fn check_scope(&self, request: &JobRequest, table: &TableRef) -> Result<()> {
        self.check_root(&request.root)?;
        if !self.publication.cold_replacement().is_some_and(|cold| {
            jobs_step::reply_scope(cold.database == request.database_id, cold.table == *table)
        }) {
            return Err(malformed("Cold replacement names another database or table"));
        }
        self.publication.clone().planned_under(&request.ledger.0)?;
        Ok(())
    }
}

impl JobRequest {
    fn check_successor(&self, record: &PublishRecord, manifest: &str, section: Option<&SectionKey>) -> Result<()> {
        let matches = record.cold_successor().is_some_and(|cold| {
            let scope = jobs_step::reply_scope(cold.database == self.database_id, cold.table == *self.job.table());
            let operation = match section {
                Some(key) => cold.section_key() == Some((key.identity, key.generation)),
                None => cold.erase_settlement().is_some(),
            };
            jobs_step::successor_matches(scope, operation, cold.summary.manifest_key.as_str() == manifest, cold.root == self.root.planned())
        });
        if matches { return Ok(()); }
        match section {
            Some(_) => Err(malformed("A cold manifest's successor names another database, key, manifest or planning root")),
            None => Err(malformed("A cold erase settlement names another database, table, manifest or planning root")),
        }
    }
}

fn check_ordinary_publication(record: &PublishRecord) -> Result<()> {
    if jobs_step::unexpected_cold(record.cold_replacement().is_some(), record.cold_successor().is_some()) {
        return Err(malformed("Unexpected cold replacement or cold manifest successor"));
    }
    // The writer alone froze the log's tail, so it alone can count the tail's rows.
    if record.publication().tail.is_some() {
        return Err(malformed("A worker published a tail of the log"));
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
enum WireReply {
    Built(Vec<u8>),
    ColdOffloaded(Vec<u8>),
    NotOffered,
    Failed(Anomaly),
    /// Not the answer to the job: each of its uploads has a claim that ends no earlier than this.
    Renewed(u64),
}

/// What a writer sends while its job runs: the end that the claims of the job's uploads get.
#[derive(Serialize, Deserialize)]
struct Renewal {
    uploads_expire: u64,
}

/// What a worker builds, against the root a request names.
#[async_trait]
pub trait JobBuilder: Send + Sync {
    /// Builds `request`; `None` when its root does not offer the job.
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>>;

    /// Builds `request`, returning any job reply including cold-manifest offloads.
    async fn build_reply(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<JobReply> {
        Ok(self.build(request, cancellation).await?.map_or(JobReply::NotOffered, JobReply::Built))
    }

    /// [`Self::build_reply`] with every upload claimed under `uploads`, which are renewed meanwhile. A builder that uploads
    /// nothing has nothing to claim.
    async fn build_under(&self, request: &JobRequest, _uploads: &UploadLease, cancellation: &CancellationToken) -> Result<JobReply> {
        self.build_reply(request, cancellation).await
    }
}

/// The compaction `output` of `table` among the jobs `catalog` offers under `horizon` without a cold tier.
pub async fn offered_compaction(
    catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<std::sync::Arc<LineageErasures>>, table: &TableRef, output: &str,
    horizon: Option<Timestamp>, hits: &crate::unit_purge::UnitHits,
) -> Result<Option<CompactionJob>> {
    offered_compaction_with_cold(
        catalog, codec, mask, table, output, horizon, hits, None, &crate::job::HeldFiles::default(), 0,
    ).await
}

#[expect(clippy::too_many_arguments, reason = "exact planning coordinates matching offered_compaction")]
pub(crate) async fn offered_compaction_with_cold(
    catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<std::sync::Arc<LineageErasures>>, table: &TableRef, output: &str,
    horizon: Option<Timestamp>, hits: &crate::unit_purge::UnitHits,
    cold: Option<(crate::compact::cold_tier::ColdTierPolicy, Option<Timestamp>)>,
    held: &crate::job::HeldFiles, turn: u64,
) -> Result<Option<CompactionJob>> {
    Ok(crate::job::plan_catalog_tables(catalog, codec, mask, horizon, hits, false, cold, held, turn, std::iter::once(table)).await?.whole()?
        .into_iter().find(|job| job.output.to_string() == output))
}

/// Serves one worker connection until its peer closes it or `cancellation`.
pub async fn serve_connection<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S, check_live: impl Fn(&mut S) -> Result<()>, builder: &dyn JobBuilder,
    cancellation: &CancellationToken,
) -> Result<()> {
    use tokio::io::{AsyncBufReadExt as _, BufReader};

    let mut stream = BufReader::new(stream);
    loop {
        let request = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(()),
            frame = read_frame(&mut stream) => match frame? {
                // It crossed the reply of the job that it was for.
                Some(bytes) if serde_json::from_slice::<Renewal>(&bytes).is_ok() => continue,
                Some(bytes) => serde_json::from_slice::<JobRequest>(&bytes).map_err(malformed)?,
                None => return Ok(()),
            },
        };
        check_live(&mut **stream.get_mut())?;
        let token = cancellation.child_token();
        let uploads = UploadLease::until(request.root.upload_expires);
        let build = builder.build_under(&request, &uploads, &token);
        tokio::pin!(build);
        let result = loop {
            let sent = tokio::select! {
                biased;
                result = &mut build => break result,
                peek = stream.fill_buf() => matches!(peek, Ok(bytes) if !bytes.is_empty()),
            };
            // A frame that has begun is read and answered whole, also where the build ends meanwhile.
            let renewed = async {
                let frame = if sent { read_frame(&mut stream).await? } else { None };
                let frame = frame.ok_or_else(|| lost("The writer closed the connection of its job"))?;
                let end = serde_json::from_slice::<Renewal>(&frame).map_err(malformed)?.uploads_expire;
                if !renewal::renew(&uploads, end).await { return Ok(()); }
                write_frame(&mut stream, &serde_json::to_vec(&WireReply::Renewed(end)).map_err(malformed)?).await
            };
            tokio::pin!(renewed);
            let (built, renewed) = tokio::select! {
                biased;
                result = &mut build => (Some(result), renewed.await),
                renewed = &mut renewed => (None, renewed),
            };
            match (built, renewed) {
                (Some(result), Ok(())) => break result,
                (None, Ok(())) => {}
                (Some(_), Err(_)) => return Ok(()),
                (None, Err(_)) => {
                    token.cancel();
                    let _ = build.await;
                    return Ok(());
                }
            }
        };
        let reply = match result {
            Ok(JobReply::Built(record)) => WireReply::Built(
                rtdb_fold_persisted::sections::CatalogPublish(record.planned_under(&request.ledger.0)?).encode()?,
            ),
            Ok(JobReply::ColdOffloaded(offload)) => WireReply::ColdOffloaded(
                rtdb_fold_persisted::sections::CatalogPublish(offload.publication.planned_under(&request.ledger.0)?).encode()?,
            ),
            Ok(JobReply::NotOffered) => WireReply::NotOffered,
            Err(error) => WireReply::Failed(error),
        };
        let frame = serde_json::to_vec(&reply).map_err(malformed)?;
        check_live(&mut **stream.get_mut())?;
        write_frame(&mut stream, &frame).await?;
    }
}

/// Sends `request` on a worker connection and reads its reply. Sends `renewals` as they fall due meanwhile.
pub async fn request_job<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S, request: &JobRequest, renewals: &mut Renewals<'_>,
) -> Result<JobReply> {
    write_frame(stream, &serde_json::to_vec(request).map_err(malformed)?).await?;
    let (mut read, mut write) = tokio::io::split(stream);
    let answer = loop {
        let frame = read_frame(&mut read);
        tokio::pin!(frame);
        let bytes = loop {
            let end = tokio::select! {
                biased;
                bytes = &mut frame => break bytes,
                end = renewals.due() => end?,
            };
            write_frame(&mut write, &serde_json::to_vec(&Renewal { uploads_expire: end }).map_err(malformed)?).await?;
        };
        let bytes = bytes.map_err(|error| if error.code == crate::errors::MALFORMED { unusable(error) } else { error })?
            .ok_or_else(|| lost("The worker closed the connection before replying"))?;
        match serde_json::from_slice::<WireReply>(&bytes).map_err(unusable)? {
            WireReply::Renewed(end) => renewals.confirmed(end).await?,
            answer => break answer,
        }
    };
    let reply = match answer {
        WireReply::Built(bytes) => {
            let record = rtdb_fold_persisted::sections::CatalogPublish::try_decode(&bytes).map_err(unusable)?.0;
            Ok(JobReply::Built(record))
        }
        WireReply::ColdOffloaded(bytes) => {
            let publication = rtdb_fold_persisted::sections::CatalogPublish::try_decode(&bytes).map_err(unusable)?.0;
            Ok(JobReply::ColdOffloaded(ColdOffloadRecord { publication }))
        }
        WireReply::NotOffered => Ok(JobReply::NotOffered),
        WireReply::Failed(error) => Err(error),
        WireReply::Renewed(_) => Err(unusable("a renewal answers no job")),
    }?;
    reply.answering(request)
}

async fn read_frame<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Option<Vec<u8>>> {
    let mut length = [0; 4];
    match stream.read_exact(&mut length).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(lost(error)),
    }
    let length = u32::from_be_bytes(length);
    let mut arriving = Stated::new(u64::from(length)).arriving(MAX_FRAME_BYTES as usize)
        .map_err(|_| malformed(format!("A job frame of {length} bytes exceeds {MAX_FRAME_BYTES}")))?;
    let mut bytes = Vec::new();
    while let Some(next) = arriving.step() {
        bytes.resize(next.end, 0);
        stream.read_exact(bytes.split_at_mut(next.start).1).await.map_err(lost)?;
    }
    Ok(Some(bytes))
}

async fn write_frame<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) -> Result<()> {
    let length = jobs_step::frame_length(bytes.len(), MAX_FRAME_BYTES)
        .ok_or_else(|| malformed("A job frame exceeds the frame limit"))?;
    stream.write_all(&length.to_be_bytes()).await.map_err(lost)?;
    stream.write_all(bytes).await.map_err(lost)?;
    stream.flush().await.map_err(lost)
}

fn malformed(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::MALFORMED, message.to_string())
}

fn unusable(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::UNUSABLE_REPLY, format!("A worker's reply cannot be used: {error}"))
}

fn lost(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::CONNECTION_LOST, message.to_string())
}

#[cfg(test)]
mod integration_tests;

#[cfg(test)]
mod tests {
use std::sync::Mutex;

    use super::*;

    struct Scripted(Mutex<Vec<Result<Option<PublishRecord>>>>, Mutex<Vec<JobRequest>>);
    #[async_trait]
    impl JobBuilder for Scripted {
        async fn build(&self, request: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> {
            self.1.lock().unwrap().push(request.clone());
            self.0.lock().unwrap().remove(0)
        }
    }

    #[test]
    fn a_job_root_of_one_stream_names_no_frontier_and_a_split_stream_s_carries_it() {
        let aligned = JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1);
        assert_eq!((aligned.frontier, aligned.frontier()), (None, 9));
        let mut legacy = serde_json::to_value(aligned).unwrap();
        legacy.as_object_mut().unwrap().remove("frontier");
        assert_eq!(serde_json::from_value::<JobRoot>(legacy).unwrap(), aligned, "a request without a frontier reads as one stream's");
        let split = JobRoot::covering(40, 9, [2; 32], Timestamp::MIN, 1);
        assert_eq!((split.through, split.frontier()), (9, 40));
        assert_eq!(serde_json::from_slice::<JobRoot>(&serde_json::to_vec(&split).unwrap()).unwrap(), split);
    }

    #[test]
    fn a_home_job_root_keeps_its_wire_field_and_refuses_another_owner() {
        use rtdb_fold_persisted::catalog::{database_id, root_name};

        let db = uuid::Uuid::from_bytes([5; 16]);
        let home = JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1);
        assert_eq!(home.top_page(db), root_name(database_id(db), rtdb_value::coord::Lsn(9)));
        let mut wire = serde_json::to_value(home).unwrap();
        assert!(wire["owner"].is_null());
        wire.as_object_mut().unwrap().remove("owner");
        assert_eq!(serde_json::from_value::<JobRoot>(wire.clone()).unwrap(), home);
        wire["owner"] = serde_json::json!(2);
        assert!(serde_json::from_value::<JobRoot>(wire).is_err());
    }

    #[test]
    fn a_section_request_crosses_to_a_worker_and_goes_where_its_table_s_compactions_go() {
        let sections = JobRequest::sections([1; 16], JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1), LedgerMark::empty(),
            SectionKey { table: TableRef::new("public", "docs"), identity: [3; 32], generation: 1 }, "l01-rc-b00".into());
        assert_eq!(serde_json::from_slice::<JobRequest>(&serde_json::to_vec(&sections).unwrap()).unwrap(), sections);
        assert_eq!(sections.affinity(), request("a").affinity());
    }

    #[test]
    fn a_worker_reads_the_request_of_a_writer_of_another_build() {
        let mut planned = request("output");
        planned.held.withheld = vec!["held".into()];
        let mut wire = serde_json::to_value(&planned).unwrap();
        wire["held"].as_object_mut().unwrap().remove("warm");
        assert_eq!(serde_json::from_value::<JobRequest>(wire.clone()).unwrap(), planned);
        wire["held"]["later"] = serde_json::json!(["run"]);
        assert_eq!(serde_json::from_value::<JobRequest>(wire.clone()).unwrap(), planned);
        wire.as_object_mut().unwrap().remove("held");
        assert_eq!(serde_json::from_value::<JobRequest>(wire).unwrap(), request("output"));
    }

    #[test]
    fn a_worker_matches_only_the_intrinsic_owner_job() {
        let job = DerivedJob {
            table: TableRef::new("public", "docs"),
            trie: "l01-rc-b00".parse().unwrap(),
            owner_view: rtdb_format::derived::OwnerView::Stored,
        };
        let mut request = JobRequest::derived([1; 16], JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1), LedgerMark::empty(), &job);
        assert!(request.job.names_derived(&job));
        let JobKind::Artefact { repair, .. } = &mut request.job else { unreachable!() };
        *repair = true;
        assert!(!request.job.names_derived(&job));
        let JobKind::Artefact { kind, generation, repair, .. } = &mut request.job else { unreachable!() };
        *repair = false;
        *kind = "search".into();
        *generation = Some(5);
        assert!(!request.job.names_derived(&job));
    }

    #[test]
    fn unrelated_stages_do_not_spend_a_turn_and_workers_receive_the_same_ordinal() {
        let turns = PlanningTurns::default();
        let root = JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1);
        assert_eq!(turns.compaction(root).turn, 0);
        assert_eq!(turns.sections(root).turn, 0);
        assert_eq!(turns.offload(root).turn, 0);
        let mut planned = request("output");
        planned.root = turns.compaction(root);
        let wire = serde_json::to_vec(&planned).unwrap();
        assert_eq!(serde_json::from_slice::<JobRequest>(&wire).unwrap().root.turn, 1);
        assert_eq!(PlanningTurns::default().compaction(root).turn, 0);
    }

    fn unrenewed() -> Renewals<'static> { Renewals::none(rtdb_effects::system::monotonic()) }

    /// Unrun.
    #[tokio::test]
    async fn a_worker_confirms_a_later_end_while_it_builds_and_refuses_an_earlier_one_in_silence() {
        struct Leased(tokio::sync::Notify, std::sync::atomic::AtomicU64);
        #[async_trait]
        impl JobBuilder for Leased {
            async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> { unreachable!() }
            async fn build_under(&self, _: &JobRequest, uploads: &UploadLease, _: &CancellationToken) -> Result<JobReply> {
                self.0.notified().await;
                self.1.store(uploads.expires(), std::sync::atomic::Ordering::SeqCst);
                Ok(JobReply::NotOffered)
            }
        }
        let builder = Leased(tokio::sync::Notify::new(), Default::default());
        let (mut writer, mut worker) = tokio::io::duplex(8192);
        let cancellation = CancellationToken::new();
        let client = async {
            let mut leased = request("long");
            leased.root = leased.root.with_upload_expires(10);
            write_frame(&mut writer, &serde_json::to_vec(&leased).unwrap()).await.unwrap();
            for uploads_expire in [9, 20] {
                write_frame(&mut writer, &serde_json::to_vec(&Renewal { uploads_expire }).unwrap()).await.unwrap();
            }
            let reply = |bytes: Vec<u8>| serde_json::from_slice::<WireReply>(&bytes).unwrap();
            assert!(matches!(reply(read_frame(&mut writer).await.unwrap().unwrap()), WireReply::Renewed(20)));
            builder.0.notify_one();
            assert!(matches!(reply(read_frame(&mut writer).await.unwrap().unwrap()), WireReply::NotOffered));
            write_frame(&mut writer, &serde_json::to_vec(&Renewal { uploads_expire: 30 }).unwrap()).await.unwrap();
            drop(writer);
        };
        let served = serve_connection(&mut worker, |_| Ok(()), &builder, &cancellation);
        logkeeper_contract::effects::join2(served, client).await.0.unwrap();
        assert_eq!(builder.1.load(std::sync::atomic::Ordering::SeqCst), 20, "later uploads get the later end");
    }

    fn request(output: &str) -> JobRequest {
        JobRequest {
            database_id: [1; 16], root: JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1),
            ledger: LedgerMark::empty(), held: HeldKeys::default(), job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: output.into() },
        }
    }

    #[tokio::test]
    async fn a_connection_carries_each_request_to_the_builder_and_each_outcome_back() {
        use rtdb_value::error::{IncorrectKind, Kind};

        let record = rtdb_catalog::derived_publication(1, rtdb_value::coord::Version(9), Vec::new()).unwrap();
        let refused = Kind::Incorrect(IncorrectKind::Invalid).code();
        let builder = Scripted(
            Mutex::new(vec![Ok(Some(record.clone())), Ok(None), Err(Anomaly::from_code(refused.clone(), "refused"))]),
            Mutex::default(),
        );
        let (mut db_writer, mut worker) = tokio::io::duplex(1 << 16);
        let cancellation = CancellationToken::new();
        let served = async {
            serve_connection(&mut worker, |_| Ok(()), &builder, &cancellation).await.unwrap();
        };
        let asked = async {
            let JobReply::Built(built) = request_job(&mut db_writer, &request("a"), &mut unrenewed()).await.unwrap() else { panic!("built") };
            assert_eq!(built, record);
            assert!(matches!(request_job(&mut db_writer, &request("b"), &mut unrenewed()).await.unwrap(), JobReply::NotOffered));
            let error = request_job(&mut db_writer, &request("c"), &mut unrenewed()).await.unwrap_err();
            assert_eq!(error.code, refused);
            assert_eq!(error.message.as_deref(), Some("refused"));
            drop(db_writer);
        };
        logkeeper_contract::effects::join2(served, asked).await;
        let seen = builder.1.lock().unwrap().iter().map(|request| request.job.clone()).collect::<Vec<_>>();
        assert_eq!(seen, ["a", "b", "c"].map(|output| request(output).job));
    }

    #[tokio::test]
    async fn a_reply_that_cannot_be_used_is_a_refusal_of_every_file_of_its_rewrite() {
        let name = |sequence| rtdb_value::object::PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence }.history_name();
        let file = |sequence, read| crate::UnaccountedFile::new(name(sequence), &"l00-rc-b07".parse().unwrap(), Some(5), read).unwrap();
        let mut rewrite = request("output");
        rewrite.held.taken = vec![file(1, None), file(2, None)];
        let reply = |frame: Vec<u8>| {
            let rewrite = rewrite.clone();
            async move {
                let (mut planner, mut worker) = tokio::io::duplex(1 << 16);
                let served = async {
                    let asked = read_frame(&mut worker).await.unwrap().unwrap();
                    write_frame(&mut worker, &frame).await.unwrap();
                    serde_json::from_slice::<JobRequest>(&asked).unwrap()
                };
                logkeeper_contract::effects::join2(request_job(&mut planner, &rewrite, &mut unrenewed()), served).await
            }
        };
        for frame in [serde_json::to_vec(&WireReply::Built(vec![1, 2, 3])).unwrap(), b"another build".to_vec()] {
            let (answer, asked) = reply(frame).await;
            let error = answer.unwrap_err();
            assert_eq!(error.code, crate::errors::UNUSABLE_REPLY);
            assert_eq!(rewrite.refused(&error), rewrite.held.taken);
            assert!(asked.held.taken.is_empty(), "the worker finds the files by its own plan");
        }

        let one = crate::UnaccountedFile::refuse("refused".into(), &[file(2, Some(4))]);
        assert_eq!(rewrite.refused(&one), [file(2, Some(4))], "a refusal that names a file is of that file");
        assert!(rewrite.refused(&crate::closed()).is_empty(), "a worker that went away says nothing of the files");
    }

    #[tokio::test]
    async fn closing_the_writer_connection_cancels_and_joins_its_build() {
        struct Waiting {
            started: tokio::sync::Notify,
            stopped: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl JobBuilder for Waiting {
            async fn build(&self, _: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
                self.started.notify_one();
                cancellation.cancelled().await;
                self.stopped.store(true, std::sync::atomic::Ordering::SeqCst);
                Err(crate::closed())
            }
        }

        let (mut writer, mut worker) = tokio::io::duplex(8192);
        let builder = Waiting { started: Default::default(), stopped: Default::default() };
        let cancellation = CancellationToken::new();
        let server = serve_connection(&mut worker, |_| Ok(()), &builder, &cancellation);
        let client = async {
            write_frame(&mut writer, &serde_json::to_vec(&request("waiting")).unwrap()).await.unwrap();
            builder.started.notified().await;
            drop(writer);
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            logkeeper_contract::effects::join2(server, client).await
        }).await.unwrap();
        result.unwrap();
        assert!(builder.stopped.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn a_worker_publishes_no_tail_of_the_log() {
        use rtdb_catalog::publish::Publication;
        use rtdb_value::coord::{Lsn, Version};
        let record = |tail| PublishRecord::fixture(&Publication {
            table_oid: 1, base: Lsn(9), inputs: Vec::new(), tail, outputs: Vec::new(),
            absorbs_erase: None, horizon: None,
        }, Vec::new()).unwrap();
        let request = request("tail");
        assert!(JobReply::Built(record(None)).check_request(&request).is_ok());
        let refused = JobReply::Built(record(Some((Version(4), Version(9))))).check_request(&request).unwrap_err();
        assert_eq!(refused.code.name, "rtdb.jobs/malformed");
    }

    #[tokio::test]
    async fn an_oversized_frame_is_refused_before_it_is_read() {
        let (mut db_writer, mut worker) = tokio::io::duplex(64);
        db_writer.write_all(&(MAX_FRAME_BYTES + 1).to_be_bytes()).await.unwrap();
        let builder = Scripted(Mutex::default(), Mutex::default());
        let refused = serve_connection(&mut worker, |_| Ok(()), &builder, &CancellationToken::new()).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.jobs/malformed");
    }

    #[tokio::test]
    async fn a_buffered_job_checks_the_channel_before_dispatch_and_again_before_reply() {
        let request = request("buffered");
        for refuse_at in [0, 1] {
            let (mut db_writer, mut worker) = tokio::io::duplex(1 << 16);
            write_frame(&mut db_writer, &serde_json::to_vec(&request).unwrap()).await.unwrap();
            let builder = Scripted(Mutex::new(vec![Ok(None)]), Mutex::default());
            let gates = std::cell::Cell::new(0);
            let refused = serve_connection(&mut worker, |_| {
                let reached = gates.get();
                gates.set(reached + 1);
                if reached == refuse_at { return Err(lost("Worker connection expired")); }
                Ok(())
            }, &builder, &CancellationToken::new()).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::CONNECTION_LOST);
            assert_eq!(builder.1.lock().unwrap().len(), refuse_at);
            drop(worker);
            assert!(read_frame(&mut db_writer).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn a_cold_offload_request_and_reply_round_trip_over_the_job_connection() {
        use rtdb_catalog::{ColdManifest, ColdRunEntry, proto::publication};
        use rtdb_format::table_keys::TrieKey;
        use rtdb_value::{calendar::CivilDate, coord::{Lsn, Version}, object::PhysicalObjectName};

        let table = TableRef::new("public", "docs");
        let cold_req = JobRequest::cold_offload(
            [1; 16],
            JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1),
            LedgerMark(vec![([1; 16], None)]),
            table.clone(),
        );
        assert_eq!(cold_req.affinity(), request("a").affinity());
        assert_eq!(serde_json::from_slice::<JobRequest>(&serde_json::to_vec(&cold_req).unwrap()).unwrap(), cold_req);

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let input_name = PhysicalObjectName { sequence: 1, ..producer }.history_name();
        let trie_key = TrieKey::new(1, Some(CivilDate::from_epoch_day(10).unwrap()), Vec::new(), Version(5)).unwrap();
        let object = |sequence| publication::PhysicalObject {
            name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
            sha256: Some(vec![1; 32]), length: Some(4096), ..Default::default()
        };
        let file = publication::File {
            data: Some(object(1)), metadata: Some(object(2)), trie_key: Some(trie_key.to_string()), ..Default::default()
        };
        let trie = rtdb_catalog::CatalogTrie::published(&file).unwrap().with_first(Version(1));
        let mut run = ColdRunEntry::from_catalog_trie(&trie, Timestamp(0), Timestamp(864_000_000_000),
            Timestamp(0), Timestamp(864_000_000_000), None, Version(0)).unwrap();
        let space = rtdb_fold_persisted::catalog::database_id(uuid::Uuid::from_bytes([1; 16]));
        run.source = Some(rtdb_catalog::ColdSource {
            descriptor: file.descriptor_body(), producer: space, source_catalog: space, admitted: Version(2), sections_view: None,
        });
        let manifest = ColdManifest::new(vec![run]).unwrap();
        let manifest_key = rtdb_blob::key::ObjectKey::new("~objects/00000000000040008000000000000009/00").unwrap();
        let plan = rtdb_catalog::ColdPlan {
            database: [1; 16], table: &table, manifest_key: &manifest_key, manifest: &manifest,
            root: PlannedRoot { digest: [2; 32], through: Lsn(9), frontier: Version(9) },
        };
        let planned = publication::PlannedMark {
            ledgers: vec![publication::PlannedLedger { issuer: Some(vec![1; 16]), newest: None }],
        };
        let expected = ColdOffloadRecord { publication: PublishRecord::offload(1, Lsn(9), &[input_name], plan, planned, None).unwrap() };
        let mut wrong = cold_req.clone();
        wrong.root.digest = [3; 32];
        assert!(JobReply::ColdOffloaded(expected.clone()).check_request(&wrong).is_err());
        assert!(JobReply::Built(expected.publication.clone()).check_request(&cold_req).is_err());

        struct ColdOffloadBuilder(ColdOffloadRecord);
        #[async_trait]
        impl JobBuilder for ColdOffloadBuilder {
            async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> {
                Ok(None)
            }

            async fn build_reply(&self, request: &JobRequest, _: &CancellationToken) -> Result<JobReply> {
                match &request.job {
                    JobKind::ColdOffload { .. } => Ok(JobReply::ColdOffloaded(self.0.clone())),
                    _ => Ok(JobReply::NotOffered),
                }
            }
        }

        let builder = ColdOffloadBuilder(expected.clone());
        let (mut db_writer, mut worker) = tokio::io::duplex(1 << 16);
        let cancellation = CancellationToken::new();
        let served = async {
            serve_connection(&mut worker, |_| Ok(()), &builder, &cancellation).await.unwrap();
        };
        let asked = async {
            let JobReply::ColdOffloaded(actual) = request_job(&mut db_writer, &cold_req, &mut unrenewed()).await.unwrap() else {
                panic!("expected cold-offloaded reply")
            };
            assert_eq!(actual, expected);
            drop(db_writer);
        };
        logkeeper_contract::effects::join2(served, asked).await;
    }
}
