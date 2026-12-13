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
//!    the root Home lists still holds an older row of a purged unit, the shard runtime writes and lists a clean root.
//!    The due settles once the owner's durable head and Home's listing both hold no such row. An older root keeps its page only until it retires, as a rewritten data file's predecessor does. A fork
//!    member's inherited reference is compacted the same way, by the member's own job after its own purge.
//!
//! Every job selects its work from the shard's own anchors and runs only at the anchor's current owner; nothing runs in a
//! database never placed, which registers no unit. A durable owner fold arms new work. The pool can fire it
//! through Home, and a seated owner also reads the queue on its own timer.
//!

use crate::HeadPlacement as _;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_value::unit_digest::UnitAnchorKey;
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_format::log_record::shard::{SLOT_WINDOW_MAX, ShardId};
use rtdb_tx::anchors::AnchorCommit;
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};
use rtdb_writer::due::{DueReporter, HoldFenceClose, OwedScope, PlacedScopeJobDue};
use uuid::Uuid;

use super::ShardWriter;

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

    /// Arms `issuer`'s `HoldFenceClose` due, now (§2.10-H.2.2, H.19 U6): its Home judges every instance it added, woken where it
    /// is parked. Arming it again arms the same due.
    pub(crate) async fn arm_hold_fence_close(&self, issuer: Uuid) -> Result<()> {
        self.reporter.arm_hold_fence_close(HoldFenceClose(issuer)).await
    }

    /// Arms compaction for settled anchors at the owners named by a fresh durable Home head.
    pub async fn arm_current_compactions(
        &self, opener: &rtdb_writer::DatabaseOpener, pools: &dyn rtdb_writer::OwnerPoolResolver,
        anchors: &BTreeSet<UnitAnchorKey>, erase: u64, now: i64,
    ) -> Result<()> {
        use logkeeper_contract::{Head, Refusal};
        use rtdb_store::register::Db;

        let log = pools.owner_pool(Db(self.issuer), self.issuer).await?.database(self.issuer);
        let observed = match log.head().await {
            Ok(observed) if !matches!(&observed.value, Head::End { .. }) => observed,
            Ok(_) | Err(Refusal::NotFound) => return Ok(()),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let buffers = opener.buffers();
        let durable = opener.reader_at_head(log, observed, buffers.object_store().as_ref(), None).await?
            .confirmed_head().await?;
        let placement = durable.meta.shard_placement();
        let owners: BTreeSet<_> = anchors.iter().map(|anchor| placement.owner(anchor.cell()).shard).collect();
        for shard in owners {
            let database = if shard == ShardId::HOME { self.issuer } else {
                placement.stream_of(shard).ok_or_else(|| rtdb_value::error::Anomaly::from_code(
                    rtdb_writer::errors::INCOMPLETE, "The current anchor owner has no stream database",
                ))?.database()
            };
            let due = PlacedScopeJobDue::compaction(shard, database, erase);
            self.reporter.arm_scope_job(self.issuer, due, now).await?;
        }
        Ok(())
    }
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

/// What a durable read of the owner and Home's published root proves about a compaction due.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompactionDebt {
    Superseded,
    Clean,
    Owed,
    Reroot,
    AwaitingListing,
}

/// What a passive read proves about the freezes of a scope due's owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreezeDebt {
    Superseded,
    Clean,
    DueAt(Timestamp),
    AwaitingListing,
}

enum ScopeOwnerHead {
    Superseded,
    AwaitingListing,
    Current { home: rtdb_fold_persisted::HeadState, owner: rtdb_fold_persisted::HeadState },
}

/// Folds the current owner's sealed log over the root Home lists, without taking a seat.
async fn read_scope_owner(
    opener: &rtdb_writer::DatabaseOpener, log: rtdb_log::DatabaseLog, due: &PlacedScopeJobDue,
) -> Result<ScopeOwnerHead> {
    use logkeeper_contract::{Head, Refusal};
    use crate::multi::{remote::{peers::fold_participant, topology::ReadTail}, own::own_log::ShardDatabases};

    let shard = due.owner;
    let issuer = log.database();
    let observed = match log.head().await {
        Ok(observed) if !matches!(&observed.value, Head::End { .. }) => observed,
        Ok(_) | Err(Refusal::NotFound) => return Ok(ScopeOwnerHead::Superseded),
        Err(error) => return Err(rtdb_log::log_error(error)),
    };
    let buffers = opener.buffers();
    let home = opener.reader_at_head(log.clone(), observed, buffers.object_store().as_ref(), None).await?
        .confirmed_head().await?;
    if due.job == OwedScope::Compaction && home.check_not_undone(due.erase).is_err() {
        return Ok(ScopeOwnerHead::Superseded);
    }
    let placement = home.meta.shard_placement();
    if !placement.registers_units() {
        return Ok(ScopeOwnerHead::Superseded);
    }
    if shard == ShardId::HOME {
        return Ok(if due.database == issuer {
            ScopeOwnerHead::Current { owner: home.clone(), home }
        } else {
            ScopeOwnerHead::Superseded
        });
    }
    let Some(stream) = placement.stream_of(shard).filter(|stream| stream.database() == due.database) else {
        return Ok(ScopeOwnerHead::Superseded);
    };
    if placement.ranges_of(shard).is_empty() {
        // A composed merge leaves its giver no anchor. Until adoption, there is no complete owner head to judge.
        return Ok(if placement.merged_streams().any(|(_, merge)| {
            merge.shard() == shard && home.catalog().merge_composed(Version(merge.place()))
        }) { ScopeOwnerHead::Superseded } else { ScopeOwnerHead::AwaitingListing });
    }
    let Some(listed) = home.catalog().shard_roots().iter().find(|root| root.shard == shard) else {
        return Ok(ScopeOwnerHead::AwaitingListing);
    };
    let databases = crate::shard_databases(opener, issuer, log).await?;
    let tail = ReadTail(databases.home_reader().await?);
    let owner_log = databases.log_of(stream.database()).await?;
    match owner_log.head().await {
        Ok(observed) if matches!(observed.value, Head::End { .. }) => return Ok(ScopeOwnerHead::Superseded),
        Ok(_) => {}
        Err(Refusal::NotFound) => return Ok(ScopeOwnerHead::AwaitingListing),
        Err(error) => return Err(rtdb_log::log_error(error)),
    }
    let owner = databases.reader(stream.database()).await?;
    let (owner, _, _) = fold_participant(&home, &tail, owner.as_ref(), shard, listed, Version(u64::MAX),
        &opener.settings().memory, &buffers).await?;
    Ok(ScopeOwnerHead::Current { home, owner })
}

pub async fn read_compaction_debt(
    opener: &rtdb_writer::DatabaseOpener, log: rtdb_log::DatabaseLog, due: &PlacedScopeJobDue,
) -> Result<CompactionDebt> {
    match read_scope_owner(opener, log, due).await? {
        ScopeOwnerHead::Superseded => Ok(CompactionDebt::Superseded),
        ScopeOwnerHead::AwaitingListing => Ok(CompactionDebt::AwaitingListing),
        ScopeOwnerHead::Current { home, owner } => listed_compaction_debt(&home, &owner, due.owner, Version(due.erase)).await,
    }
}

pub async fn read_freeze_debt(
    opener: &rtdb_writer::DatabaseOpener, log: rtdb_log::DatabaseLog, due: &PlacedScopeJobDue,
) -> Result<FreezeDebt> {
    match read_scope_owner(opener, log, due).await? {
        ScopeOwnerHead::Superseded => Ok(FreezeDebt::Superseded),
        ScopeOwnerHead::AwaitingListing => Ok(FreezeDebt::AwaitingListing),
        ScopeOwnerHead::Current { home, owner } => Ok(next_freeze_in(
            owner.meta.shard_placement(), home.meta.shard_placement(), due.owner,
        ).map_or(FreezeDebt::Clean, FreezeDebt::DueAt)),
    }
}

/// Judges an owner's live work against the catalog in Home's root of roots, even if the owner has flushed again locally.
pub(crate) async fn listed_compaction_debt(
    home: &rtdb_fold_persisted::HeadState, head: &rtdb_fold_persisted::HeadState, shard: ShardId, erase: Version,
) -> Result<CompactionDebt> {
    if shard == ShardId::HOME {
        return Ok(compaction_debt(home, head, home.meta.shard_placement(), shard, erase));
    }
    let Some(root) = home.catalog().shard_roots().iter().find(|root| root.shard == shard) else {
        return Ok(CompactionDebt::AwaitingListing);
    };
    let listed = home.shard_root_head(root, &crate::PlacedHead).await?;
    let debt = compaction_debt(&listed, head, home.meta.shard_placement(), shard, erase);
    if debt == CompactionDebt::Clean && listed.meta.shard_placement().epoch(shard) != home.meta.shard_placement().epoch(shard) {
        return Ok(CompactionDebt::AwaitingListing);
    }
    Ok(debt)
}

pub(crate) fn compaction_debt(
    listed: &rtdb_fold_persisted::HeadState, head: &rtdb_fold_persisted::HeadState,
    placement: &crate::shard_placement::ShardPlacement, shard: ShardId, erase: Version,
) -> CompactionDebt {
    let anchors = head.meta.shard_placement().unit_scopes().anchors();
    if anchors.iter().any(|(unit, anchor)| anchor.closed.map(Version) == Some(erase) && !anchor.compacted && placement.owner(unit.cell()).shard == shard) {
        return CompactionDebt::Owed;
    }
    let tombstones = anchors.iter().filter(|(_, anchor)| anchor.closed.map(Version) == Some(erase) && anchor.compacted)
        .map(|(unit, anchor)| (*unit, anchor.clone())).collect();
    if listed.catalog().anchor_table().compactable(&tombstones).next().is_some() {
        return CompactionDebt::Reroot;
    }
    CompactionDebt::Clean
}

impl ShardWriter {
    /// This writer, arming the dues of the jobs it owes or orders through `dues` (SHARD-v2 §5.1 R56).
    pub(crate) fn with_scope_dues(mut self, dues: Option<ScopeDues>) -> Self {
        self.scope_dues = dues;
        self
    }

    /// The due of `job` at `owner`, as this writer's placement map names the owner now: the database its stream lives in, home's
    /// where it has none. `None` where this writer arms no due.
    fn scope_due(&self, job: OwedScope, owner: ShardId, erase: Version) -> Option<(Uuid, PlacedScopeJobDue)> {
        let dues = self.scope_dues.as_ref()?;
        let placement = self.head().meta.shard_placement();
        let database = placement.stream_of(owner).map_or(dues.issuer, |stream| stream.database());
        Some((dues.issuer, PlacedScopeJobDue { job, owner, database, erase: erase.0 }))
    }

    /// Arms `job` at `owner`, no sooner than `at` on the keeper-witnessed clock: idempotent, and a due armed again keeps its
    /// earlier instant.
    async fn arm_scope_job(&self, job: OwedScope, owner: ShardId, at: Timestamp) -> Result<()> {
        let (Some(dues), Some((issuer, due))) = (self.scope_dues.as_ref(), self.scope_due(job, owner, Version(0))) else { return Ok(()) };
        dues.reporter.arm_scope_job(issuer, due, at.0).await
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
            .filter_map(|(_, anchor)| anchor.closed.map(Version))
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

    /// Arms from a durable owner share after it has folded the changed anchors.
    pub(crate) async fn arm_applied_scope_jobs(&self, applied: &rtdb_tx::transact::Applied) {
        use rtdb_fold_persisted::history::AnchorChange;
        use rtdb_tx::transact::Effect;

        let Some(dues) = &self.scope_dues else { return };

        if applied.effects.iter().any(|effect| matches!(effect, Effect::Anchor { change: AnchorChange::Erasing { .. }, .. }))
            && let Err(error) = self.arm_folded_freeze_clears().await
        {
            tracing::warn!(code = %error.code, shard = self.shard.0, "A folded freeze's clear could not be rearmed");
        }
        let placement = self.head().meta.shard_placement();
        let closed: BTreeSet<_> = applied.effects.iter().filter_map(|effect| match effect {
            Effect::Anchor { unit, change: AnchorChange::Close { at, .. } }
                if placement.owner(unit.cell()).shard == self.shard
                    && placement.unit_scopes().anchor(unit).is_some_and(|anchor| anchor.closed == Some(*at) && !anchor.compacted) => Some(Version(*at)),
            _ => None,
        }).collect();
        for erase in closed {
            if let Some((issuer, due)) = self.scope_due(OwedScope::Compaction, self.shard, erase)
                && let Err(error) = dues.reporter.arm_scope_job(issuer, due, 0).await
            {
                tracing::warn!(code = %error.code, shard = self.shard.0, erase = erase.0, "A folded closure's compaction due could not be rearmed");
            }
        }
    }

    /// Runs `job`, which this shard owes (SHARD-v2 §5.1 R56), over `jobs`: what its due, fired by the due runner, asks. Answers
    /// what it did and whether work is left for a later fire ([`JobsReport::waiting`]).
    ///
    /// - [`OwedScope::FreezeClear`]: the clear of every freeze the shard owns that stands since before the bound; one younger
    ///   waits.
    /// - [`OwedScope::Compaction`]: compacts the live anchors named by this due's erase once its receipt lands.
    ///   The runtime checks the root Home lists over the folded compaction.
    ///
    /// Nothing is owed in a database that registers no unit: one never placed.
    pub async fn run_scope_job(&mut self, due: &PlacedScopeJobDue, jobs: &ScopeJobs) -> Result<JobsReport> {
        let mut report = JobsReport::default();
        if due.owner != self.shard || !self.head().meta.shard_placement().registers_units() {
            return Ok(report);
        }
        match due.job {
            OwedScope::FreezeClear => {
                if self.next_freeze_clear().is_some() {
                    let witnessed = self.port.keeper_lower().await?;
                    report.cleared = self.clear_stale_freezes(witnessed).await?;
                }
                if report.cleared > 0 {
                    // The clears fold from the owner's own stream: what is left is judged over the head that holds them.
                    self.catch_up().await?;
                }
                report.until = self.next_freeze_clear();
                report.waiting = report.until.is_some();
            }
            OwedScope::Compaction => {
                report.compacted = self.compact_purged(Version(due.erase), jobs.receipts.as_ref()).await?;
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
        next_freeze_in(placement, placement, self.shard)
    }

    /// The freezes this shard's anchors hold that stand since before `now` less [`FREEZE_CLEAR_AFTER`], by the plan each names
    /// (K4, X8): only those of anchors this shard owns by its placement map now, since only the anchor's current owner clears
    /// one, and none of a unit an erase closed. Each plan's units, in anchor-cell order, and the bound they are cleared before.
    pub(crate) fn stale_freezes(&self, witnessed: Timestamp) -> (StaleFreezes, Timestamp) {
        let before = Timestamp(witnessed.0.saturating_sub(i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX)));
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
    pub(crate) async fn clear_stale_freezes(&mut self, witnessed: Timestamp) -> Result<usize> {
        let (plans, before) = self.stale_freezes(witnessed);
        let mut cleared = 0;
        for ((plan, attempt), units) in plans {
            let count = units.len();
            self.commit_anchors(AnchorCommit::Clear { plan, attempt, units, before }).await?;
            cleared += count;
        }
        Ok(cleared)
    }

    /// The uncompacted anchors this shard owns that the named erase closed.
    fn closed_anchors(&self, erase: Version) -> Vec<UnitAnchorKey> {
        let placement = self.head().meta.shard_placement();
        placement.unit_scopes().anchors().iter()
            .filter(|(unit, anchor)| anchor.closed.map(Version) == Some(erase) && !anchor.compacted && placement.owner(unit.cell()).shard == self.shard)
            .map(|(unit, _)| *unit)
            .collect()
    }

    /// Compacts the anchors this shard owns of the erase whose purge receipt landed (§2): [`AnchorCommit::Compact`] in
    /// the live row. Answers the number of units it asked to compact. The anchor table a root names follows at the owner's next
    /// root listed by Home.
    pub(crate) async fn compact_purged(&mut self, erase: Version, receipts: &dyn PurgeReceipts) -> Result<usize> {
        let units = self.closed_anchors(erase);
        if units.is_empty() || !receipts.purged(&BTreeSet::from([erase.0])).await?.contains(&erase.0) {
            return Ok(0);
        }
        self.reader().lock_trim().await.require_retention_ready()?;
        let compacted = units.len();
        self.commit_anchors(AnchorCommit::Compact { erase: erase.0, units }).await?;
        Ok(compacted)
    }

}

fn next_freeze_in(
    anchors: &crate::shard_placement::ShardPlacement, placement: &crate::shard_placement::ShardPlacement, shard: ShardId,
) -> Option<Timestamp> {
    let bound = i64::try_from(FREEZE_CLEAR_AFTER.as_micros()).unwrap_or(i64::MAX);
    anchors.unit_scopes().anchors().iter()
        .filter(|(unit, anchor)| anchor.closed.is_none() && placement.owner(unit.cell()).shard == shard)
        .filter_map(|(_, anchor)| anchor.erasing.map(|erasing| Timestamp(erasing.since_micros.saturating_add(bound))))
        .min()
}
