//! A shard's scoped-erase maintenance (SHARD-v2 §5.1 §2, K4, R56): the two jobs that keep the anchor table honest. The rows a
//! database wrote before its first `Place` are registered by home's scan at the first split ([`super::first_split`]), not by a
//! job: a database is scoped from that `Place` on.
//!
//! 1. **The freeze clear (K4).** An erase whose coordinator died before its grant leaves `Erasing{plan}` on its units' anchors.
//!    The anchor's current owner clears each one once `slot_window_max` (X8) passed since the freeze, by
//!    [`AnchorCommit::Clear`] naming the plan and attempt: a late grant of that erase then finds no freeze at `v - 1` and refuses (K5). A
//!    freeze younger than the bound is a live coordinator's, and a freeze of another plan is another erase's: neither clears.
//! 2. **The post-purge compaction (§2).** Once a closed unit's purge receipt landed, its anchor is reduced to the tombstone
//!    `{digest, closed, plan history}` by [`AnchorCommit::Compact`] in the live row. The anchor table persists only as the page
//!    each root names, written from the live rows, so the owner's next root names a page that holds only the tombstone: where
//!    the root the owner last wrote still holds an older row of a purged unit ([`ShardWriter::root_holds_purged_rows`]), the
//!    shard runtime writes the owner's root before it answers the job, and the job is done once the owner's current root holds
//!    no such row. An older root keeps its page only until it retires, as a rewritten data file's predecessor does. A fork
//!    member's inherited reference is compacted the same way, by the member's own job after its own purge.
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
use rtdb_value::unit_digest::UnitAnchorKey;
use rtdb_fold_persisted::history::FreezeAttempt;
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

/// What a shard's jobs run over (SHARD-v2 §5.1 R56): where a purge receipt is read. The due runner builds it for the job it
/// fires. The anchor table a root names is written by the shard runtime's own flush, so no ground rewrites it.
#[derive(Clone)]
pub struct ScopeJobs {
    pub receipts: Arc<dyn PurgeReceipts>,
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

pub(crate) type StaleFreezes = BTreeMap<([u8; 32], Option<FreezeAttempt>), Vec<UnitAnchorKey>>;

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
    pub(crate) async fn arm_freeze_clears(&self, units: &[UnitAnchorKey]) -> Result<()> {
        let placement = self.head().meta.shard_placement();
        let owners: BTreeSet<ShardId> = units.iter().map(|unit| placement.owner(unit.cell()).shard).collect();
        let bound = i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX);
        let at = Timestamp(self.head().cut().system_time.0.saturating_add(bound));
        for owner in owners {
            self.arm_scope_job(OwedScope::FreezeClear, owner, at).await?;
        }
        Ok(())
    }

    /// Rebuilds the scope dues from an owner's folded state before it serves or acknowledges an adoption.
    pub(crate) async fn arm_folded_scope_jobs(&self) -> Result<()> {
        self.arm_folded_freeze_clears().await?;
        let Some(dues) = &self.scope_dues else { return Ok(()) };
        let placement = self.head().meta.shard_placement();
        if !placement.registers_units() {
            return Ok(());
        }
        let scopes = placement.unit_scopes();
        let tombstones = scopes.tombstones();
        let still_rooted: BTreeSet<_> = self.head().catalog().anchor_table().compactable(&tombstones).collect();
        let owed: BTreeSet<_> = scopes.anchors().iter()
            .filter(|(unit, anchor)| placement.owner(unit.cell()).shard == self.shard
                && (!anchor.compacted || still_rooted.contains(unit)))
            .filter_map(|(_, anchor)| anchor.closed)
            .collect();
        for erase in owed {
            if let Some((issuer, due)) = self.scope_due(OwedScope::Compaction, self.shard, erase) {
                dues.reporter.arm_scope_job(issuer, due, 0).await?;
            }
        }
        Ok(())
    }

    /// At adoption and seat open, re-arm the clear for the earliest freeze on an anchor this shard now owns.
    /// The job handles all its due anchors and keeps an appointment for those that still stand.
    pub(crate) async fn arm_folded_freeze_clears(&self) -> Result<()> {
        if self.scope_dues.is_some() && let Some(at) = self.next_freeze_clear() {
            self.arm_scope_job(OwedScope::FreezeClear, self.shard, at).await?;
        }
        Ok(())
    }

    pub(super) async fn arm_applied_freeze_clears(&self, applied: &rtdb_tx::transact::Applied) {
        use rtdb_fold_persisted::history::AnchorChange;
        use rtdb_tx::transact::Effect;

        if applied.effects.iter().any(|effect| matches!(effect, Effect::Anchor { change: AnchorChange::Erasing { .. }, .. }))
            && let Err(error) = self.arm_folded_freeze_clears().await
        {
            tracing::warn!(code = %error.code, shard = self.shard.0, "A folded freeze's clear could not be rearmed");
        }
    }

    /// Runs `job`, which this shard owes (SHARD-v2 §5.1 R56), over `jobs`: what its due, fired by the due runner, asks. Answers
    /// what it did and whether work is left for a later fire ([`JobsReport::waiting`]).
    ///
    /// - [`OwedScope::FreezeClear`]: the clear of every freeze the shard owns that stands since before the bound; one younger
    ///   waits.
    /// - [`OwedScope::Compaction`]: the compaction of the closed anchors named by this due's erase when its purge receipt landed,
    ///   in the live row, folded
    ///   before it answers so that its runtime judges the root it last wrote over the compacted rows
    ///   ([`Self::root_holds_purged_rows`]).
    ///
    /// Nothing is owed in a database that registers no unit: one never placed.
    pub async fn run_scope_job(&mut self, due: &ScopeJobDue, jobs: &ScopeJobs) -> Result<JobsReport> {
        let mut report = JobsReport::default();
        if due.shard() != Some(self.shard) || !self.head().meta.shard_placement().registers_units() {
            return Ok(report);
        }
        match due.job {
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
                report.compacted = self.compact_purged(due.erase, jobs.receipts.as_ref()).await?;
                if report.compacted > 0 {
                    // The compaction folds from the owner's own stream: the root its runtime writes next holds the tombstones.
                    self.catch_up().await?;
                }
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
            .filter(|(unit, anchor)| anchor.closed.is_none() && placement.owner(unit.cell()).shard == self.shard)
            .filter_map(|(_, anchor)| anchor.erasing.map(|erasing| Timestamp(erasing.since_micros.saturating_add(bound))))
            .min()
    }

    /// The freezes this shard's anchors hold that stand since before `now` less [`FREEZE_CLEAR_AFTER`], by the plan each names
    /// (K4, X8): only those of anchors this shard owns by its placement map now, since only the anchor's current owner clears
    /// one, and none of a unit an erase closed. Each plan's units, in anchor-cell order, and the bound they are cleared before.
    pub(crate) fn stale_freezes(&self) -> (StaleFreezes, Timestamp) {
        let before = Timestamp(self.head().cut().system_time.0.saturating_sub(i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX)));
        let placement = self.head().meta.shard_placement();
        let mut plans = StaleFreezes::new();
        for (unit, anchor) in placement.unit_scopes().anchors() {
            let Some(erasing) = anchor.erasing else { continue };
            if anchor.closed.is_none() && erasing.since_micros < before.0 && placement.owner(unit.cell()).shard == self.shard {
                plans.entry((erasing.plan, erasing.attempt)).or_default().push(*unit);
            }
        }
        (plans, before)
    }

    /// Clears every stale freeze this shard owns (K4): per plan and attempt, one [`AnchorCommit::Clear`] decided at the anchor's owner over
    /// the anchors as they stand at `v - 1`, which clears only the named attempt's freeze and only one that stands since before the
    /// bound. Answers the number of units it asked to clear.
    pub(crate) async fn clear_stale_freezes(&mut self) -> Result<usize> {
        let (plans, before) = self.stale_freezes();
        let mut cleared = 0;
        for ((plan, attempt), units) in plans {
            let count = units.len();
            self.commit_anchors(AnchorCommit::Clear { plan, attempt, units, before }).await?;
            cleared += count;
        }
        Ok(cleared)
    }

    /// The uncompacted anchors this shard owns that the named erase closed.
    fn closed_anchors(&self, erase: u64) -> Vec<UnitAnchorKey> {
        let placement = self.head().meta.shard_placement();
        placement.unit_scopes().anchors().iter()
            .filter(|(unit, anchor)| anchor.closed == Some(erase) && !anchor.compacted && placement.owner(unit.cell()).shard == self.shard)
            .map(|(unit, _)| *unit)
            .collect()
    }

    /// Compacts the anchors this shard owns of the erase whose purge receipt landed (§2): [`AnchorCommit::Compact`] in
    /// the live row. Answers the number of units it asked to compact. The anchor table a root names follows at the owner's next
    /// root ([`Self::root_holds_purged_rows`]).
    pub(crate) async fn compact_purged(&mut self, erase: u64, receipts: &dyn PurgeReceipts) -> Result<usize> {
        let units = self.closed_anchors(erase);
        if units.is_empty() || !receipts.purged(&BTreeSet::from([erase])).await?.contains(&erase) {
            return Ok(0);
        }
        let compacted = units.len();
        self.commit_anchors(AnchorCommit::Compact { erase, units }).await?;
        Ok(compacted)
    }

    /// Whether the root this writer last wrote or installed names an anchor table that still holds a row of a purged unit other
    /// than its tombstone (§2): the live row is compacted, so the owner's next root writes the tombstone-only table, and the
    /// compaction job is done only once it has. Read off the page the head's catalog names, which the install or the flush that
    /// wrote it holds in memory. False for an owner whose table holds no purged unit, which writes nothing.
    pub(crate) fn root_holds_purged_rows(&self) -> bool {
        let tombstones = self.head().meta.shard_placement().unit_scopes().tombstones();
        !tombstones.is_empty() && self.head().catalog().anchor_table().compactable(&tombstones).next().is_some()
    }
}
