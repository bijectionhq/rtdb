//! A shard's scoped-erase maintenance (SHARD-v2 §5.1 §2, §6, K4, R56): the three jobs that keep the anchor table honest.
//!
//! 1. **The switch-over scan (§6 step 2).** Registration is on before the scan starts (`ScopeSwitch{Registering}`), so every
//!    row written from then on attaches itself (K3). The scan covers the rows written before: the history within retention
//!    and the staged parts the shard's older files and stage hold. For each file it registers every (unit, cell) the rows
//!    attach, at the unit's anchor with the owner's marker, as one [`AnchorCommit::Backfill`]; then it writes the file's
//!    fingerprint-set sidecar ([`rtdb_fold_persisted::catalog::unit_set_sidecar`]), which only a scan that registered the file's
//!    rows may publish. It keeps no state of its own and is restartable at any point: a pair already marked at this owner is
//!    left out of its next step, a unit an erase froze defers the file to the next pass, and a run that stopped is run again
//!    over the same files. When every shard's scan is durable, home appends the stage `Scoped`, which is the switch-over's
//!    `Migrated`: an erase by unit leaves the gating list.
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

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::{Duration, Instant}};

use async_trait::async_trait;
use rtdb_fold_persisted::{catalog::PublishRecord, errors::UNIT_ERASING, history::{UnitAnchor, anchor_cell, registered_place}};
use rtdb_format::log_record::shard::{ScopeStage, ShardId};
use rtdb_tx::{anchors::{AnchorCommit, Attach}, transact::HeadState};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, id::Place, timestamp::Timestamp};

use super::{SLOT_WINDOW_MAX, ShardWriter};

/// How long a freeze stands before the anchor's owner may clear it (K4, X8): the bound the coordinator waits for its
/// participants by.
pub const FREEZE_CLEAR_AFTER: Duration = SLOT_WINDOW_MAX;

/// The pairs one [`AnchorCommit::Backfill`] registers: its decision reads an anchor path for each.
pub const BACKFILL_BATCH: usize = 256;

/// How often a lane runs its shard's jobs while it has work for them.
pub const SCOPE_JOBS_PERIOD: Duration = Duration::from_secs(5);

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

/// Where the switch-over scan reads the files and staged parts of a shard (SHARD-v2 §6 step 2): its retained history within
/// retention and its staged parts and staged bytes. The runtime supplies it over the shard's catalog and stage.
#[async_trait]
pub trait BackfillGround: Send + Sync {
    /// The file after `after` (the first for `None`) that this shard's head still lists and the scan has to cover, with what
    /// its rows attach. `None` once there is no later file.
    async fn next(&self, head: &HeadState, after: Option<&str>) -> Result<Option<FileScan>>;

    /// Publishes a sidecar the scan built, once its file's pairs are registered.
    async fn publish_sidecar(&self, record: PublishRecord) -> Result<()>;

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

/// What a shard's lane runs its jobs over.
#[derive(Clone)]
pub struct ScopeJobs {
    pub backfill: Arc<dyn BackfillGround>,
    pub receipts: Arc<dyn PurgeReceipts>,
    pub retained: Arc<dyn RetainedScopes>,
}

/// A shard's jobs state: what it runs over, when it ran last, and whether its scan is complete.
pub(super) struct JobsState {
    jobs: ScopeJobs,
    last: Option<Instant>,
    scanned: bool,
}

impl JobsState {
    pub(super) fn new(jobs: ScopeJobs) -> Self { Self { jobs, last: None, scanned: false } }
}

/// What one run of a shard's jobs did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobsReport {
    pub registered: usize,
    pub files: usize,
    pub deferred: usize,
    pub cleared: usize,
    pub compacted: usize,
    pub switched: bool,
}

/// What a scan of this shard did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackfillReport {
    /// The (unit, place) pairs registered.
    pub registered: usize,
    /// The files covered.
    pub files: usize,
    /// The files left to the next pass, because a unit of theirs stands frozen by an erase.
    pub deferred: usize,
}

impl BackfillReport {
    /// Whether the scan covered every file: this shard's scan is durable.
    pub fn complete(&self) -> bool { self.deferred == 0 }
}

impl ShardWriter {
    /// This writer, running `jobs` from its lane (SHARD-v2 §5.1 R56).
    pub(crate) fn with_scope_jobs(mut self, jobs: ScopeJobs) -> Self {
        self.scope_jobs = Some(JobsState::new(jobs));
        self
    }

    /// How long until the jobs are next due, `None` where this writer runs none: it has no ground, its database registers no
    /// unit (N = 1, or not switched), or it is fenced. Zero where they never ran.
    pub(crate) fn scope_jobs_delay(&self) -> Option<Duration> {
        let state = self.scope_jobs.as_ref()?;
        if self.fenced() || !self.head().meta.shard_placement().registers_units() {
            return None;
        }
        Some(state.last.map_or(Duration::ZERO, |last| SCOPE_JOBS_PERIOD.saturating_sub(last.elapsed())))
    }

    /// One run of this shard's jobs: the freeze clear, the compaction, and until this shard's scan is complete, the scan; then,
    /// at home, the switch to `Scoped` once every shard's scan is. A job that fails does not stop the others; the first error
    /// is answered after all ran, and the next run asks again.
    pub(crate) async fn run_scope_jobs(&mut self) -> Result<JobsReport> {
        let Some(state) = self.scope_jobs.as_mut() else { return Ok(JobsReport::default()) };
        state.last = Some(Instant::now());
        let (jobs, mut scanned) = (state.jobs.clone(), state.scanned);
        let mut report = JobsReport::default();
        let mut failed: Option<Anomaly> = None;
        match self.clear_stale_freezes().await {
            Ok(cleared) => report.cleared = cleared,
            Err(error) => { failed.get_or_insert(error); }
        }
        match self.compact_purged(jobs.receipts.as_ref(), jobs.retained.as_ref()).await {
            Ok(compacted) => report.compacted = compacted,
            Err(error) => { failed.get_or_insert(error); }
        }
        if self.head().meta.shard_placement().unit_scopes().scoped() {
            return failed.map_or(Ok(report), Err);
        }
        if !scanned {
            match self.backfill_scope(jobs.backfill.as_ref()).await {
                Ok(done) => {
                    (report.registered, report.files, report.deferred) = (done.registered, done.files, done.deferred);
                    scanned = done.complete();
                    if let Some(state) = self.scope_jobs.as_mut() { state.scanned = scanned; }
                }
                Err(error) => { failed.get_or_insert(error); }
            }
        }
        if scanned && self.shard == ShardId::HOME {
            match jobs.backfill.every_shard_scanned().await {
                Ok(true) => match self.migrate_scope().await {
                    Ok(_) => report.switched = true,
                    Err(error) => { failed.get_or_insert(error); }
                },
                Ok(false) => {}
                Err(error) => { failed.get_or_insert(error); }
            }
        }
        failed.map_or(Ok(report), Err)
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

    /// Runs the switch-over scan over this shard's files (§6 step 2): for each file `ground` lists, registers the pairs its rows
    /// attach that this owner has not marked, a batch at a time, then publishes the file's sidecar. A file whose unit an erase
    /// froze is deferred, not failed: the freeze closes or clears, and the next pass registers it. Restartable and idempotent:
    /// it keeps no state, and what an earlier pass registered is marked and skipped.
    pub async fn backfill_scope(&mut self, ground: &dyn BackfillGround) -> Result<BackfillReport> {
        let mut report = BackfillReport::default();
        let mut after: Option<String> = None;
        loop {
            let head = self.head().clone();
            let Some(scan) = ground.next(&head, after.as_deref()).await? else { return Ok(report) };
            after = Some(scan.name.clone());
            let mut deferred = false;
            for batch in self.unregistered(&scan).chunks(BACKFILL_BATCH) {
                match self.commit_anchors(AnchorCommit::Backfill { attaches: batch.to_vec() }).await {
                    Ok(_) => report.registered += batch.len(),
                    Err(error) if error.code == UNIT_ERASING => {
                        deferred = true;
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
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
