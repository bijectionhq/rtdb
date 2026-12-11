//! A shard's scoped-erase maintenance (SHARD-v2 §5.1 §2, K4, R56): the two jobs that keep the anchor table honest. The rows a
//! database wrote before its first `Place` are registered by home's scan at the first split ([`super::first_split`]), not by a
//! job: a database is scoped from that `Place` on.
//!
//! 1. **The freeze clear (K4).** An erase whose coordinator died before its grant leaves `Erasing{plan}` on its units' anchors.
//!    The anchor's current owner clears each one once `slot_window_max` (X8) passed since the freeze, by
//!    [`AnchorCommit::Clear`] naming the plan: a late grant of that erase then finds no freeze at `v - 1` and refuses (K5). A
//!    freeze younger than the bound is a live coordinator's, and a freeze of another plan is another erase's: neither clears.
//! 2. **The post-purge compaction (§2).** Once a closed unit's purge receipt landed, its anchor is reduced to the tombstone
//!    `{digest, closed, plan history}` by [`AnchorCommit::Compact`] in the live row, and in every retained version of the
//!    anchor table by the shard's retained-version ground; a fork member's inherited reference is compacted the same way, by
//!    the member's own job after its own purge.
//!
//! Every job selects its work from the shard's own anchors and runs only at the anchor's current owner; nothing runs in a
//! database never placed, which registers no unit.
//!
//! **Scheduling.** No lane keeps a clock for them. Each job is a due of the issuer targeted at its owner
//! ([`rtdb_writer::due::ScopeJobDue`], armed as `AfterErase` is) that the due runner fires at the owner's writer, waking a cold
//! database as every due that reaches a writer does ([`ShardWriter::run_scope_job`]): the freeze clear by the coordinator that
//! froze the anchor, for the instant the bound X8 passes on the keeper-witnessed clock ([`ShardWriter::arm_freeze_clears`]), and
//! the compaction by the writer that ledgers the erase, which waits for the erase's purge receipt. A due the pool paces early
//! finds nothing due: the owner judges its work on its own head's witnessed time, and a job with work left answers `waiting`,
//! which the pool asks again.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_fold_persisted::history::{UnitAnchor, anchor_cell};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::anchors::AnchorCommit;
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::due::{DueReporter, OwedScope, ScopeJobDue};
use uuid::Uuid;

use super::{SLOT_WINDOW_MAX, ShardWriter};

/// How long a freeze stands before the anchor's owner may clear it (K4, X8): the bound the coordinator waits for its
/// participants by.
pub const FREEZE_CLEAR_AFTER: Duration = SLOT_WINDOW_MAX;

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

/// What a shard's jobs run over (SHARD-v2 §5.1 R56): where a purge receipt is read and where retained versions are rewritten.
/// The due runner builds it for the job it fires.
#[derive(Clone)]
pub struct ScopeJobs {
    pub receipts: Arc<dyn PurgeReceipts>,
    pub retained: Arc<dyn RetainedScopes>,
}

/// What one run of a shard's job did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobsReport {
    pub cleared: usize,
    pub compacted: usize,
    /// Work is left for a later run, which the pool asks for again: a freeze that stands younger than the bound.
    pub waiting: bool,
    /// The instant on the keeper-witnessed clock the work left comes due, where it has one: the instant the youngest freeze this
    /// shard owns passes the bound.
    pub until: Option<Timestamp>,
    /// The owner's writer runs on another node, which runs its own jobs.
    pub elsewhere: bool,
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
    /// - [`OwedScope::FreezeClear`]: the clear of every freeze the shard owns that stands since before the bound; one younger
    ///   waits.
    /// - [`OwedScope::Compaction`]: the compaction of the closed anchors whose purge receipt landed, in the live row and in every
    ///   retained version.
    ///
    /// Nothing is owed in a database that registers no unit: one never placed.
    pub async fn run_scope_job(&mut self, job: OwedScope, jobs: &ScopeJobs) -> Result<JobsReport> {
        let mut report = JobsReport::default();
        if !self.head().meta.shard_placement().registers_units() {
            return Ok(report);
        }
        match job {
            OwedScope::FreezeClear => {
                report.cleared = self.clear_stale_freezes().await?;
                if report.cleared > 0 {
                    // The clears fold from the owner's own stream: what is left is judged over the head that holds them.
                    self.catch_up().await?;
                }
                report.until = self.next_freeze_clear();
                report.waiting = report.until.is_some();
            }
            OwedScope::Compaction => {
                report.compacted = self.compact_purged(jobs.receipts.as_ref(), jobs.retained.as_ref()).await?;
            }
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
}
