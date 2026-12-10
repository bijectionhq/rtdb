//! A shard's scoped-erase maintenance (SHARD-v2 §5.1 §2, §6, K4, R56): the three jobs that keep the anchor table honest.
//!
//! 1. **The switch-over scan (§6 step 2).** Registration is on before the scan starts (`ScopeSwitch{Registering}`), so every
//!    row written from then on attaches itself (K3). The scan covers the rows written before: the history within retention
//!    and the staged parts the shard's older files and stage hold. For each file it registers every (unit, cell) the rows
//!    attach, at the unit's anchor with the owner's marker, as one [`AnchorCommit::Backfill`]; then it hands the ground the
//!    file's fingerprint-set sidecar ([`rtdb_fold_persisted::catalog::unit_set_sidecar`]), which only a scan that registered the
//!    file's rows may publish, and which the caller that fired the job publishes once the job returned, through the writer's
//!    derived-publication path. After the files, the open staged parts of the owner's staging root
//!    ([`rtdb_writer::publication::Directory::staged_registrations`]) register the same way. It keeps no state of its own and
//!    is restartable at any point: a pair already marked at this owner is left out of its next step, a unit an erase froze
//!    defers the file or part to the next pass, and a run that stopped is run again over the same files and parts. When every
//!    shard's scan is durable, home appends the stage `Scoped`, which is the switch-over's `Migrated`: an erase by unit leaves
//!    the gating list.
//! 2. **The freeze clear (K4).** An erase whose coordinator died before its grant leaves `Erasing{plan}` on its units' anchors.
//!    The anchor's current owner clears each one once `slot_window_max` (X8) passed since the freeze, by
//!    [`AnchorCommit::Clear`] naming the plan: a late grant of that erase then finds no freeze at `v - 1` and refuses (K5). A
//!    freeze younger than the bound is a live coordinator's, and a freeze of another plan is another erase's: neither clears.
//! 3. **The post-purge compaction (§2).** Once a closed unit's purge receipt landed, its anchor is reduced to the tombstone
//!    `{digest, closed, plan history}` by [`AnchorCommit::Compact`] in the live row, and in every retained version of the
//!    anchor table by the shard's retained-version ground; a fork member's inherited reference is compacted the same way, by
//!    the member's own job after its own purge.
//!
//! Every job selects its work from the shard's own anchors and runs only at the anchor's current owner; nothing runs at
//! N = 1, which registers no unit, nor in a database that has not switched.
//!
//! **Scheduling.** No lane keeps a clock for them. Each job is a due of the issuer targeted at its owner
//! ([`rtdb_writer::due::ScopeJobDue`], armed as `AfterErase` is) that the due runner fires at the owner's writer, waking a cold
//! database as every due that reaches a writer does ([`ShardWriter::run_scope_job`]): the scan at the switch-over
//! ([`ShardWriter::switch_scope`] arms every owner's before it appends `Registering`), the freeze clear by the coordinator that
//! froze the anchor, for the instant the bound X8 passes on the keeper-witnessed clock ([`ShardWriter::arm_freeze_clears`]), and
//! the compaction by the writer that ledgers the erase, which waits for the erase's purge receipt. A due the pool paces early
//! finds nothing due: the owner judges its work on its own head's witnessed time, and a job with work left answers `waiting`,
//! which the pool asks again.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_fold_persisted::{catalog::PublishRecord, errors::UNIT_ERASING, history::{UnitAnchor, anchor_cell, registered_place}};
use rtdb_format::log_record::shard::{ScopeStage, ShardId};
use rtdb_tx::{anchors::{AnchorCommit, Attach}, transact::HeadState};
use rtdb_value::{cell::Cell, error::Result, id::Place, timestamp::Timestamp};
use rtdb_writer::{due::{DueReporter, OwedScope, ScopeJobDue}, publication::StagingGround};
use uuid::Uuid;

use super::{SLOT_WINDOW_MAX, ShardWriter};

/// How long a freeze stands before the anchor's owner may clear it (K4, X8): the bound the coordinator waits for its
/// participants by.
pub const FREEZE_CLEAR_AFTER: Duration = SLOT_WINDOW_MAX;

/// The pairs one [`AnchorCommit::Backfill`] registers: its decision reads an anchor path for each.
pub const BACKFILL_BATCH: usize = 256;

/// The staged parts the switch-over scan reads from the staging directory at a time.
pub const STAGED_PAGE: usize = 64;

/// Where a shard writer arms the due of a job an owner owes (SHARD-v2 §5.1 R56): the pool's due reporter, under the database the
/// pool knows the shards by (home's).
#[derive(Clone)]
pub struct ScopeDues {
    reporter: Arc<dyn DueReporter>,
    issuer: Uuid,
}

impl ScopeDues {
    pub fn new(reporter: Arc<dyn DueReporter>, issuer: Uuid) -> Self { Self { reporter, issuer } }
}

/// One older file or staged part as the switch-over scan read it.
#[derive(Clone, Debug, Default)]
pub struct FileScan {
    /// What the file is named by, in the order the ground lists the files: the scan asks for the file after it.
    pub name: String,
    /// Each (digest of a unit, cell) the file's rows attach.
    pub attaches: BTreeSet<([u8; 32], Cell)>,
    /// The derived publication writing the file's fingerprint-set sidecar, `None` for a file that has one or holds no unit.
    pub sidecar: Option<PublishRecord>,
}

/// Where the switch-over scan reads the files of a shard (SHARD-v2 §6 step 2): its history within retention, every live file
/// its head's catalog lists. The node supplies it over the shard's catalog and store; the staged parts are read from the
/// owner's staging root through the writer's staging ground.
#[async_trait]
pub trait BackfillGround: Send + Sync {
    /// The file after `after` (the first for `None`) that this shard's head still lists and the scan has to cover, with what
    /// its rows attach. `None` once there is no later file.
    async fn next(&self, head: &HeadState, after: Option<&str>) -> Result<Option<FileScan>>;

    /// Takes a sidecar the scan built, once its file's pairs are registered. The job runs on the writer, which publishes nothing
    /// for it while it runs: the ground holds the sidecar for the caller that fired the job ([`Self::take_sidecars`]).
    async fn publish_sidecar(&self, record: PublishRecord) -> Result<()>;

    /// The sidecars the scan handed over, in the order it did, each to be published once the job returned, through the
    /// derived-publication path of the catalog its file lies in. Taken once.
    fn take_sidecars(&self) -> Vec<PublishRecord>;

    /// Whether every shard of the database finished its scan: what home waits for before it appends `Scoped`.
    async fn every_shard_scanned(&self) -> Result<bool>;
}

/// Where a closed unit's purge receipt is read (§2).
#[async_trait]
pub trait PurgeReceipts: Send + Sync {
    /// Of `positions`, erase versions of this database's own ledger, those whose purge receipt landed: the erase's evidence
    /// covers every database its entry names and the recovery region holds none of its punctured keys.
    async fn purged(&self, positions: &BTreeSet<u64>) -> Result<BTreeSet<u64>>;
}

/// Where the retained versions of a shard's anchor table, and a fork member's inherited reference of its parent's, are
/// rewritten (§2).
#[async_trait]
pub trait RetainedScopes: Send + Sync {
    /// Rewrites every retained version of the anchor table to the `tombstones` of the purged units
    /// ([`rtdb_fold_persisted::history::ShardPlacement::compact_anchors`]), in the root snapshots this shard retains and in its
    /// inherited reference. Idempotent: a version already rewritten is left as it is.
    async fn compact_retained(&self, tombstones: &BTreeMap<[u8; 32], UnitAnchor>) -> Result<()>;
}

/// What a shard's jobs run over (SHARD-v2 §5.1 R56): where the scan reads its files, where a purge receipt is read and where
/// retained versions are rewritten. The due runner builds it for the job it fires.
#[derive(Clone)]
pub struct ScopeJobs {
    pub backfill: Arc<dyn BackfillGround>,
    pub receipts: Arc<dyn PurgeReceipts>,
    pub retained: Arc<dyn RetainedScopes>,
}

/// What one run of a shard's job did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobsReport {
    pub registered: usize,
    pub files: usize,
    pub deferred: usize,
    pub cleared: usize,
    pub compacted: usize,
    pub switched: bool,
    /// Work is left for a later run, which the pool asks for again: a scan that deferred a file, home waiting on another owner's
    /// scan, or a freeze that stands younger than the bound.
    pub waiting: bool,
    /// The instant on the keeper-witnessed clock the work left comes due, where it has one: the instant the youngest freeze this
    /// shard owns passes the bound.
    pub until: Option<Timestamp>,
    /// The owner's writer runs on another node, which runs its own jobs.
    pub elsewhere: bool,
}

/// Where an operator's switch-over of the database stands (SHARD-v2 §5.1 §6): the stage home folded, and the version of the
/// `ScopeSwitch{Registering}` this call appended, `None` where an earlier call or home's own scan due moved it already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScopeAdvance {
    pub stage: ScopeStage,
    pub switched: Option<rtdb_value::coord::Version>,
}

/// What a scan of this shard did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackfillReport {
    /// The (unit, place) pairs registered.
    pub registered: usize,
    /// The files covered.
    pub files: usize,
    /// The open staged parts covered.
    pub parts: usize,
    /// The files and staged parts left to the next pass, because a unit of theirs stands frozen by an erase, and the staged
    /// parts as a whole where the owner holds some and the scan had no staging ground to read them through.
    pub deferred: usize,
}

impl BackfillReport {
    /// Whether the scan covered every file: this shard's scan is durable.
    pub fn complete(&self) -> bool { self.deferred == 0 }
}

impl ShardWriter {
    /// This writer, arming the dues of the jobs it owes or orders through `dues` (SHARD-v2 §5.1 R56).
    pub(crate) fn with_scope_dues(mut self, dues: Option<ScopeDues>) -> Self {
        self.scope_dues = dues;
        self
    }

    /// The due of `job` at `owner`, as this writer's placement map names the owner now: the database its stream lives in, home's
    /// where it has none, and the map's version. `None` where this writer arms no due.
    fn scope_due(&self, job: OwedScope, owner: ShardId, erase: u64) -> Option<(Uuid, ScopeJobDue)> {
        let dues = self.scope_dues.as_ref()?;
        let placement = self.head().meta.shard_placement();
        let database = placement.stream_of(owner).map_or(dues.issuer, |stream| stream.database());
        Some((dues.issuer, ScopeJobDue { job, owner: rtdb_writer::due::DueTarget::Shard(owner), placed: placement.version(), database, erase }))
    }

    /// Arms `job` at `owner`, no sooner than `at` on the keeper-witnessed clock: idempotent, and a due armed again keeps its
    /// earlier instant.
    async fn arm_scope_job(&self, job: OwedScope, owner: ShardId, at: Timestamp) -> Result<()> {
        let (Some(dues), Some((issuer, due))) = (self.scope_dues.as_ref(), self.scope_due(job, owner, 0)) else { return Ok(()) };
        dues.reporter.arm_scope_job(issuer, due, at.0).await
    }

    /// Arms the switch-over scan of every owner of the database (SHARD-v2 §6 step 2): home before it appends `Registering`, so a
    /// writer that stops in between arms them again, and a scan fired before the stage folded finds it not registering and waits.
    pub(crate) async fn arm_backfills(&self) -> Result<()> {
        let placement = self.head().meta.shard_placement();
        let owners: BTreeSet<ShardId> = placement.shards().filter(|shard| *shard == ShardId::HOME || !placement.ranges_of(*shard).is_empty()).collect();
        for owner in owners {
            self.arm_scope_job(OwedScope::Backfill, owner, Timestamp(0)).await?;
        }
        Ok(())
    }

    /// Arms the clear of the freezes `units` are about to take (K4): at the owner of each anchor, for the instant the bound X8
    /// passes on the keeper-witnessed clock, before the freeze is decided, so a coordinator that dies after it has left the owner
    /// a due that clears it. A freeze that closes or clears first leaves the due nothing to do.
    pub(crate) async fn arm_freeze_clears(&self, units: &[[u8; 32]]) -> Result<()> {
        let placement = self.head().meta.shard_placement();
        let owners: BTreeSet<ShardId> = units.iter().map(|unit| placement.owner(anchor_cell(unit)).shard).collect();
        let bound = i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX);
        let at = Timestamp(self.head().cut().system_time.0.saturating_add(bound));
        for owner in owners {
            self.arm_scope_job(OwedScope::FreezeClear, owner, at).await?;
        }
        Ok(())
    }

    /// Runs `job`, which this shard owes (SHARD-v2 §5.1 R56), over `jobs`: what its due, fired by the due runner, asks. Answers
    /// what it did and whether work is left for a later fire ([`JobsReport::waiting`]).
    ///
    /// - [`OwedScope::Backfill`]: this shard's scan of its files and, through `staging`, its open staged parts, and at home, once
    ///   no other owner's scan is owed, the switch to `Scoped`. A database that does not register units yet waits for its
    ///   `ScopeSwitch{Registering}`.
    /// - [`OwedScope::FreezeClear`]: the clear of every freeze the shard owns that stands since before the bound; one younger
    ///   waits.
    /// - [`OwedScope::Compaction`]: the compaction of the closed anchors whose purge receipt landed, in the live row and in every
    ///   retained version.
    ///
    /// Nothing is owed at N = 1, nor in a database that registers no unit but for a scan, which waits for the switch.
    pub async fn run_scope_job(&mut self, job: OwedScope, jobs: &ScopeJobs, staging: Option<&StagingGround>) -> Result<JobsReport> {
        let mut report = JobsReport::default();
        let registers = self.head().meta.shard_placement().registers_units();
        match job {
            OwedScope::Backfill => {
                if !registers {
                    report.waiting = true;
                    return Ok(report);
                }
                if self.head().meta.shard_placement().unit_scopes().scoped() {
                    return Ok(report);
                }
                let done = self.backfill_scope(jobs.backfill.as_ref(), staging).await?;
                (report.registered, report.files, report.deferred) = (done.registered, done.files + done.parts, done.deferred);
                if !done.complete() {
                    report.waiting = true;
                } else if self.shard == ShardId::HOME {
                    if jobs.backfill.every_shard_scanned().await? {
                        self.migrate_scope().await?;
                        report.switched = true;
                    } else {
                        report.waiting = true;
                    }
                }
            }
            OwedScope::FreezeClear if registers => {
                report.cleared = self.clear_stale_freezes().await?;
                if report.cleared > 0 {
                    // The clears fold from the owner's own stream: what is left is judged over the head that holds them.
                    self.catch_up().await?;
                }
                report.until = self.next_freeze_clear();
                report.waiting = report.until.is_some();
            }
            OwedScope::Compaction if registers => {
                report.compacted = self.compact_purged(jobs.receipts.as_ref(), jobs.retained.as_ref()).await?;
            }
            OwedScope::FreezeClear | OwedScope::Compaction => {}
        }
        Ok(report)
    }

    /// The instant the first freeze this shard still holds on an anchor it owns, which no erase closed, passes the bound on the
    /// keeper-witnessed clock: when a later fire clears it. `None` where it holds none.
    pub(crate) fn next_freeze_clear(&self) -> Option<Timestamp> {
        let placement = self.head().meta.shard_placement();
        let bound = i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX);
        placement.unit_scopes().anchors().iter()
            .filter(|(unit, anchor)| anchor.closed.is_none() && placement.owner(anchor_cell(unit)).shard == self.shard)
            .filter_map(|(_, anchor)| anchor.erasing.map(|erasing| Timestamp(erasing.since_micros.saturating_add(bound))))
            .min()
    }

    /// The freezes this shard's anchors hold that stand since before `now` less [`FREEZE_CLEAR_AFTER`], by the plan each names
    /// (K4, X8): only those of anchors this shard owns by its placement map now, since only the anchor's current owner clears
    /// one, and none of a unit an erase closed. Each plan's units, in digest order, and the bound they are cleared before.
    pub(crate) fn stale_freezes(&self) -> (BTreeMap<[u8; 32], Vec<[u8; 32]>>, Timestamp) {
        let before = Timestamp(self.head().cut().system_time.0.saturating_sub(i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX)));
        let placement = self.head().meta.shard_placement();
        let mut plans: BTreeMap<[u8; 32], Vec<[u8; 32]>> = BTreeMap::new();
        for (unit, anchor) in placement.unit_scopes().anchors() {
            let Some(erasing) = anchor.erasing else { continue };
            if anchor.closed.is_none() && erasing.since_micros < before.0 && placement.owner(anchor_cell(unit)).shard == self.shard {
                plans.entry(erasing.plan).or_default().push(*unit);
            }
        }
        (plans, before)
    }

    /// Clears every stale freeze this shard owns (K4): per plan, one [`AnchorCommit::Clear`] decided at the anchor's owner over
    /// the anchors as they stand at `v - 1`, which clears only the named plan's freeze and only one that stands since before the
    /// bound. Answers the number of units it asked to clear.
    pub(crate) async fn clear_stale_freezes(&mut self) -> Result<usize> {
        let (plans, before) = self.stale_freezes();
        let mut cleared = 0;
        for (plan, units) in plans {
            let count = units.len();
            self.commit_anchors(AnchorCommit::Clear { plan, units, before }).await?;
            cleared += count;
        }
        Ok(cleared)
    }

    /// The closed anchors this shard owns that the compaction has not reduced, by the version of the erase that closed each.
    pub(crate) fn closed_anchors(&self) -> BTreeMap<u64, Vec<[u8; 32]>> {
        let placement = self.head().meta.shard_placement();
        let mut closed: BTreeMap<u64, Vec<[u8; 32]>> = BTreeMap::new();
        for (unit, anchor) in placement.unit_scopes().anchors() {
            if let (Some(at), false) = (anchor.closed, anchor.compacted)
                && placement.owner(anchor_cell(unit)).shard == self.shard
            {
                closed.entry(at).or_default().push(*unit);
            }
        }
        closed
    }

    /// Compacts the anchors this shard owns of every closed unit whose purge receipt landed (§2): [`AnchorCommit::Compact`] in
    /// the live row, then the tombstones of every anchor this shard compacted, in every retained version. The second step runs
    /// whether or not the first had anything to do, so a rewrite that failed once is asked again. Answers the number of units
    /// compacted live.
    pub(crate) async fn compact_purged(&mut self, receipts: &dyn PurgeReceipts, retained: &dyn RetainedScopes) -> Result<usize> {
        let closed = self.closed_anchors();
        let mut compacted = 0;
        let mut tombstones = BTreeMap::new();
        if !closed.is_empty() {
            let purged = receipts.purged(&closed.keys().copied().collect()).await?;
            let units: Vec<[u8; 32]> = closed.iter().filter(|(at, _)| purged.contains(at)).flat_map(|(_, units)| units.iter().copied()).collect();
            if !units.is_empty() {
                // The tombstones of the anchors about to compact are those of their closed rows: the retained rewrite does not
                // wait for this shard to fold its own compaction.
                let scopes = self.head().meta.shard_placement().unit_scopes();
                tombstones.extend(units.iter().filter_map(|unit| scopes.anchor(unit).and_then(UnitAnchor::tombstone).map(|row| (*unit, row))));
                compacted = units.len();
                self.commit_anchors(AnchorCommit::Compact { units }).await?;
            }
        }
        tombstones.extend(self.head().meta.shard_placement().unit_scopes().tombstones());
        if !tombstones.is_empty() {
            retained.compact_retained(&tombstones).await?;
        }
        Ok(compacted)
    }

    /// The pairs of `scan` this shard still has to register: each (unit, place) its owned cells attach that no marker here names
    /// yet, once, at the first cell of the place. A cell another shard owns is left to that shard's own scan.
    pub(crate) fn unregistered(&self, scan: &FileScan) -> Vec<Attach> {
        let placement = self.head().meta.shard_placement();
        let scopes = placement.unit_scopes();
        let mut seen: BTreeSet<([u8; 32], Place)> = BTreeSet::new();
        scan.attaches.iter()
            .filter(|(_, cell)| placement.owner(*cell).shard == self.shard)
            .filter(|(unit, cell)| !scopes.is_marked(unit, registered_place(*cell)))
            .filter(|(unit, cell)| seen.insert((*unit, registered_place(*cell))))
            .map(|(unit, cell)| Attach { unit: *unit, cell: *cell })
            .collect()
    }

    /// Registers `attaches`, the pairs one file or staged part attaches that this owner has not marked, a batch at a time.
    /// Answers whether a unit of theirs stands frozen by an erase, which defers the file or part to the next pass; the batches
    /// registered before it stay registered, and are marked.
    async fn register_attaches(&mut self, attaches: &[Attach], report: &mut BackfillReport) -> Result<bool> {
        let mut deferred = false;
        for batch in attaches.chunks(BACKFILL_BATCH) {
            match self.commit_anchors(AnchorCommit::Backfill { attaches: batch.to_vec() }).await {
                Ok(_) => report.registered += batch.len(),
                Err(error) if error.code == UNIT_ERASING => {
                    deferred = true;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(deferred)
    }

    /// Runs the switch-over scan over this shard's files and staged parts (§6 step 2): for each file `ground` lists, registers
    /// the pairs its rows attach that this owner has not marked, a batch at a time, then hands the ground the file's sidecar;
    /// then, through `staging`, the same for every open staged part of this owner's staging root. A file or part whose unit an
    /// erase froze is deferred, not failed: the freeze closes or clears, and the next pass registers it. Restartable and
    /// idempotent: it keeps no state, and what an earlier pass registered is marked and skipped. With no `staging` the parts
    /// are not read, and a scan of an owner that holds any is not complete.
    pub async fn backfill_scope(&mut self, ground: &dyn BackfillGround, staging: Option<&StagingGround>) -> Result<BackfillReport> {
        let mut report = BackfillReport::default();
        let mut after: Option<String> = None;
        loop {
            let head = self.head().clone();
            let Some(scan) = ground.next(&head, after.as_deref()).await? else { break };
            after = Some(scan.name.clone());
            let attaches = self.unregistered(&scan);
            let deferred = self.register_attaches(&attaches, &mut report).await?;
            if deferred {
                report.deferred += 1;
                continue;
            }
            // The sidecar names the file's units as the registration found them: it follows the registration, so a file that
            // carries a set was covered by it.
            if let Some(record) = scan.sidecar {
                ground.publish_sidecar(record).await?;
            }
            report.files += 1;
        }
        let Some(staging) = staging else {
            // With no ground the parts cannot be read: a root that holds a directory leaves the scan not durable until a pass
            // reads them, and one that holds none has none to read.
            if self.head().meta.staging_root().directory().is_some() {
                report.deferred += 1;
            }
            return Ok(report);
        };
        let mut after: Option<Vec<u8>> = None;
        loop {
            let head = self.head().clone();
            let page = staging.directory()
                .staged_registrations(head.meta.staging_root(), head.snapshot(), after.as_deref(), STAGED_PAGE).await?;
            let Some((last, _)) = page.last() else { break };
            after = Some(last.clone());
            for (_, registrations) in page {
                let scan = FileScan { attaches: registrations.into_iter().map(|(unit, cell)| (unit.0, cell)).collect(), ..FileScan::default() };
                let attaches = self.unregistered(&scan);
                if self.register_attaches(&attaches, &mut report).await? {
                    report.deferred += 1;
                } else {
                    report.parts += 1;
                }
            }
        }
        Ok(report)
    }

    /// The operator's switch-over of the database (SHARD-v2 §5.1 §6), at home: from the gate it appends `Registering`, which
    /// arms every owner's scan ([`Self::switch_scope`]); from `Registering` or `Scoped` it appends nothing and answers the stage
    /// it stands at, so a repeated call is idempotent. `Scoped` is appended by home's own scan due once every owner's scan is
    /// durable ([`Self::migrate_scope`]), never by the operator.
    pub async fn advance_scope(&mut self) -> Result<ScopeAdvance> {
        if self.shard != ShardId::HOME {
            return Err(super::home_only_refusal("Only home switches the database's erase scope"));
        }
        match self.head().meta.shard_placement().unit_scopes().stage() {
            Some(stage) => Ok(ScopeAdvance { stage, switched: None }),
            None => {
                let version = self.switch_scope(ScopeStage::Registering).await?;
                Ok(ScopeAdvance { stage: ScopeStage::Registering, switched: Some(version) })
            }
        }
    }

    /// Appends the stage `Scoped` once every shard's scan is durable (§6 step 3, the switch-over's `Migrated`): at home alone,
    /// and only from `Registering`. Answers its version, `None` where the database is scoped already.
    pub(crate) async fn migrate_scope(&mut self) -> Result<Option<rtdb_value::coord::Version>> {
        if self.head().meta.shard_placement().unit_scopes().scoped() {
            return Ok(None);
        }
        self.switch_scope(ScopeStage::Scoped).await.map(Some)
    }
}
