//! Bounded, restartable, tenure-fenced reclamation of pool-scoped `ControlFamily::Receipt` records
//! behind the monotone `ControlFamily::ReceiptWatermark` floor.
//!
//! Per-pool sweep tenure `(epoch, owner, authority)` and pagination cursor (`PoolReceiptSweepPass`)
//! plus cell-wide pool backlog pagination (`PoolBacklogCursor`) persist in `ControlFamily::ReceiptSweep`
//! (`GrantClass::CellControlOnly`), while `ControlFamily::ReceiptWatermark` remains unchanged (`PoolMutable`,
//! format `1`, `i64`):
//! - Repeated Control restarts mid-sweep resume from the durable cursor strictly past preserved
//!   unfinished, active-move, or active-fork receipts rather than rescanning from key 0 (`C12-17`).
//! - Every individual delete re-verifies the active `AuthorityCut` incarnation, the durable
//!   `ControlFamily::ReceiptSweep` lease `(tag, write_id, tenure)`, and `ControlFamily::ReceiptWatermark`
//!   before issuing a conditional `prepare_delete`/`send_delete`/`settle_delete` (`C12-16`, `C12-18`).
//! - Projecting an approved watermark never fences an active Control sweeper, while competing
//!   Control sweepers mutually fence each other even when `ReceiptWatermark` does not change.

use std::collections::BTreeSet;

use rtdb_store::register::{
    DeleteSendOutcome, DeleteSettlement, Identified, SendOutcome, WriteId, WriteSettlement,
};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::routes::RouteState;
use super::{ReceiptLeader, receipt_clock::Publication};
use super::{
    Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Duration, ForkDisposition,
    LifecycleOutcome, Pool, Register, RegisterKey, Tag, Uuid,
};
use crate::timing::{ForkTimeWitness, ReceiptCutoff, TargetClockPolicy, ValidatedClockBounds};

/// Upper bound on pool lifecycle receipt keys listed or deleted in a single reclamation step.
pub const MAX_RECEIPT_RECLAIM_PAGE: usize = 256;

/// Upper bound on pools selected in a single cell-wide reclamation backlog batch.
pub const MAX_RECEIPT_RECLAIM_POOLS_PAGE: usize = 128;

/// Durable owner tenure for bounded Control-owned pool receipt reclamation (`ControlFamily::ReceiptSweep`).
///
/// `epoch` increases monotonically on every claim or takeover and `authority` binds the cell's active
/// `AuthorityCut` incarnation, so retired leaders (even under UUID reuse) and old cursors crossing an
/// authority change are fenced before every delete and every cursor commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptSweepTenure {
    pub epoch: u64,
    pub owner: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority: Option<Uuid>,
}

/// Atomic mid-pass state for a pool's bounded `ControlFamily::Receipt` sweep.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolReceiptSweepPass {
    /// Exclusive register key cursor of the last key processed in this watermark-bounded prefix.
    pub cursor: String,
    /// Watermark frozen when this pass started from `None`.
    pub pass_watermark_millis: i64,
    /// True if any candidate was deferred due to contention, ambiguous delete settlement, or decode error.
    #[serde(default)]
    pub incomplete: bool,
    /// True if any row below the watermark was preserved due to live references (unfinished, active move,
    /// active fork, or future `fork_expires_at`).
    #[serde(default)]
    pub had_live_retained: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PoolReceiptSweepRow {
    tenure: ReceiptSweepTenure,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pass: Option<PoolReceiptSweepPass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    swept_watermark_millis: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy_floor: Option<ValidatedClockBounds>,
}

/// Verified, tenure-bound snapshot of a pool's durable `ControlFamily::ReceiptSweep` row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolReceiptSweepLease {
    pool: Pool,
    tenure: ReceiptSweepTenure,
    sweep_tag: Tag,
    sweep_write: WriteId,
    pass: Option<PoolReceiptSweepPass>,
    swept_watermark_millis: Option<i64>,
    policy_floor: Option<ValidatedClockBounds>,
}

impl PoolReceiptSweepLease {
    pub fn pool(&self) -> &Pool { &self.pool }
    pub const fn tenure(&self) -> ReceiptSweepTenure { self.tenure }
    pub const fn sweep_write(&self) -> WriteId { self.sweep_write }
    pub fn cursor(&self) -> Option<&str> { self.pass.as_ref().map(|pass| pass.cursor.as_str()) }
    pub fn pass(&self) -> Option<&PoolReceiptSweepPass> { self.pass.as_ref() }
    pub const fn swept_watermark_millis(&self) -> Option<i64> { self.swept_watermark_millis }
    pub const fn policy_floor(&self) -> Option<ValidatedClockBounds> { self.policy_floor }

    /// Whether a clean full pass at `watermark_millis` has not yet completed.
    pub fn has_work_at(&self, watermark_millis: i64) -> bool {
        self.pass.is_some()
            || self.swept_watermark_millis.is_none_or(|done| done < watermark_millis)
    }

    fn as_identified(&self) -> Identified<PoolReceiptSweepRow> {
        Identified {
            value: PoolReceiptSweepRow {
                tenure: self.tenure,
                pass: self.pass.clone(),
                swept_watermark_millis: self.swept_watermark_millis,
                policy_floor: self.policy_floor,
            },
            tag: self.sweep_tag.clone(),
            write: self.sweep_write,
        }
    }

    fn from_identified(pool: Pool, identified: Identified<PoolReceiptSweepRow>) -> Self {
        Self {
            pool,
            tenure: identified.value.tenure,
            sweep_tag: identified.tag,
            sweep_write: identified.write,
            pass: identified.value.pass,
            swept_watermark_millis: identified.value.swept_watermark_millis,
            policy_floor: identified.value.policy_floor,
        }
    }
}

/// Which pool discovery source the cell-wide durable pool backlog cursor is currently scanning.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolBacklogPhase {
    #[default]
    Draining,
    Closed,
    Tracked,
}

impl PoolBacklogPhase {
    const fn next(self) -> Self {
        match self {
            Self::Draining => Self::Closed,
            Self::Closed => Self::Tracked,
            Self::Tracked => Self::Draining,
        }
    }
}

/// Durable cell-wide scheduler cursor rotating fairly across live, draining, closed, and
/// previously tracked (including lost) pools without full scans or starvation under large backlogs,
/// plus durable `ForkTime` probe rotation (`probe_after_pool`) separated cleanly from expiry
/// permission.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolBacklogCursor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority: Option<Uuid>,
    #[serde(default)]
    pub phase: PoolBacklogPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// True if an earlier batch in the current multi-batch pool cycle reported remaining work.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cycle_more: bool,
    /// Exclusive stable pool name of the last failed/uncovered live pool probed for `ForkTime`.
    /// Persisted separately from expiry permission so a cell with more live pools than the
    /// per-step probe cap rotates cleanly across repeated Control restarts while performing zero
    /// writes once a healthy covering source keeps answering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_after_pool: Option<String>,
}

impl PoolBacklogCursor {
    pub fn initial(authority: Option<Uuid>) -> Self {
        Self {
            authority,
            phase: PoolBacklogPhase::Draining,
            cursor: None,
            cycle_more: false,
            probe_after_pool: None,
        }
    }

    pub fn is_wrapped(&self) -> bool {
        self.phase == PoolBacklogPhase::Draining && self.cursor.is_none()
    }
}

/// Selection-time pool reclamation batch carrying the exact observed [`PoolBacklogCursor`]
/// identity (`observed`) used to compute `next_cursor`, so [`ControlRecords::advance_pool_backlog_cursor`]
/// binds its CAS strictly to the selection-time state rather than rereading a newer concurrent write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolBacklogBatch {
    pub pools: Vec<Pool>,
    pub observed: Option<Identified<PoolBacklogCursor>>,
    pub base_cursor: PoolBacklogCursor,
    pub next_cursor: PoolBacklogCursor,
    pub more: bool,
}

/// Explicit time and policy evidence supplied to [`ControlRecords::reclaim_expired_receipts_owned`].
///
/// Advancing a pool's durable `ReceiptWatermark` requires both a validated [`ForkTimeWitness`]
/// and an explicit admissible [`TargetClockPolicy`]; there is no `None` fallback for clock bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WatermarkAdvanceEvidence {
    /// Use only a previously projected watermark, without acquiring any new policy.
    DrainOnly,
    /// No live covering witness available; never advance `ReceiptWatermark`, while still allowing
    /// bounded cleanup behind an already-persisted durable watermark.
    NoWitness { target_policy: TargetClockPolicy },
    /// A verified keeper `ForkTime` witness paired with the target pool's admissible clock policy.
    Witness {
        witness: ForkTimeWitness,
        target_policy: TargetClockPolicy,
    },
}

/// Result of one bounded pool `ControlFamily::Receipt` reclamation step.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReceiptReclaimOutcome {
    pub deleted: usize,
    pub scanned: usize,
    /// Candidates deferred due to contention, ambiguous delete settlement, or unreadable row data.
    pub deferred: usize,
    /// Preserved live-referenced receipts (`outcome == None`, `fork_expires_at > watermark`, active move, active fork).
    pub retained_live: usize,
    /// Exclusive key cursor persisted for the next bounded step when mid-pass; `None` once the
    /// watermark-bounded prefix has wrapped.
    pub next_cursor: Option<String>,
    /// True if more expired receipts or deferred retries remain in this pool's current pass.
    pub more: bool,
    /// True if sweep tenure, active authority, or `ReceiptWatermark` changed concurrently, fencing this pass cleanly.
    pub fenced: bool,
}

impl ControlRecords {
    fn pool_receipt_sweeps(&self) -> Register<PoolReceiptSweepRow> {
        self.store().family(ControlFamily::ReceiptSweep.declaration())
    }

    fn pool_receipt_sweep_key(cell: &Cell, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::ReceiptSweep.key(cell.as_str(), &["pool", pool.as_str()])
    }

    fn pool_backlog_cursors(&self) -> Register<PoolBacklogCursor> {
        self.store().family(ControlFamily::ReceiptSweep.declaration())
    }

    fn pool_backlog_cursor_key(cell: &Cell) -> Result<RegisterKey> {
        ControlFamily::ReceiptSweep.key(cell.as_str(), &["pools"])
    }

    async fn receipt_authority_matches(&self, cell: &Cell, authority: Option<Uuid>) -> bool {
        let Some(expected) = authority else {
            return true;
        };
        self.active_authority_incarnation(cell).await.is_ok_and(|active| active == expected)
    }

    pub(super) async fn project_pool_policy(
        &self, cell: &Cell, pool: &Pool, bounds: ValidatedClockBounds,
    ) -> Result<()> {
        let key = Self::pool_receipt_sweep_key(cell, pool)?;
        self.pool_receipt_sweeps().cas_update(&key, DEFAULT_CAS_BUDGET, |current| {
            if current.and_then(|row| row.policy_floor).is_some_and(|prior| prior.covers(bounds)) {
                return Ok(None);
            }
            // Epoch zero reserves the pool for discovery. No lease is ever issued at epoch zero.
            let mut row = current.cloned().unwrap_or(PoolReceiptSweepRow {
                tenure: ReceiptSweepTenure { epoch: 0, owner: Uuid::nil(), authority: None },
                pass: None,
                swept_watermark_millis: None,
                policy_floor: None,
            });
            row.policy_floor = Some(row.policy_floor.map_or(bounds, |prior| prior.join(bounds)));
            Ok(Some(row))
        }).await?.or_contended(&key)?;
        Ok(())
    }

    /// Returns the durably persisted monotone clock policy floor for `pool`'s receipt sweep, if any.
    pub async fn pool_sweep_policy_floor(
        &self,
        cell: &Cell,
        pool: &Pool,
    ) -> Result<Option<ValidatedClockBounds>> {
        let key = Self::pool_receipt_sweep_key(cell, pool)?;
        Ok(self.pool_receipt_sweeps().read(&key).await?.and_then(|row| row.value.policy_floor))
    }

    /// Selects up to `limit` distinct pools across live, draining, closed, and tracked (including lost)
    /// pools using the cell's durable [`PoolBacklogCursor`], returning a [`PoolBacklogBatch`] that
    /// carries the exact selection-time `observed` register version for CAS binding.
    ///
    /// Old cursors from a prior `AuthorityCut` incarnation reset cleanly to `PoolBacklogCursor::initial`.
    /// Never performs an unbounded `list_all`; every phase call lists at most `limit` keys with strict
    /// cursor monotonicity verification.
    pub async fn next_reclaim_pools_batch(
        &self,
        cell: &Cell,
        authority: Option<Uuid>,
        limit: usize,
    ) -> Result<PoolBacklogBatch> {
        let limit = limit.min(MAX_RECEIPT_RECLAIM_POOLS_PAGE);
        if limit == 0 {
            let initial = PoolBacklogCursor::initial(authority);
            return Ok(PoolBacklogBatch {
                pools: Vec::new(),
                observed: None,
                base_cursor: initial.clone(),
                next_cursor: initial,
                more: false,
            });
        }
        if !self.receipt_authority_matches(cell, authority).await {
            return Err(Anomaly::from_code(
                rtdb_store::errors::STORE,
                "The requested authority epoch is unavailable for pool reclamation discovery",
            ));
        }

        let backlog_key = Self::pool_backlog_cursor_key(cell)?;
        let stored = self.pool_backlog_cursors().read_identified(&backlog_key).await?;
        let base_cursor = match &stored {
            Some(row) if row.value.authority == authority => row.value.clone(),
            _ => PoolBacklogCursor::initial(authority),
        };
        let mut cursor_state = base_cursor.clone();
        let prev_cycle_more = cursor_state.cycle_more;

        let mut selected: BTreeSet<Pool> = BTreeSet::new();
        let mut phases_checked = 0usize;

        while selected.len() < limit && phases_checked < 3 {
            let remaining = limit - selected.len();
            let prefix = match cursor_state.phase {
                PoolBacklogPhase::Draining => ControlFamily::RoutePoolDrain.prefix(cell.as_str(), &[])?,
                PoolBacklogPhase::Closed => ControlFamily::RoutePoolClosure.prefix(cell.as_str(), &[])?,
                PoolBacklogPhase::Tracked => ControlFamily::ReceiptSweep.prefix(cell.as_str(), &["pool"])?,
            };
            let after = cursor_state.cursor.as_deref();
            let keys = self.store().list(prefix.as_str(), after, remaining).await?;
            let mut prev_key: Option<&str> = None;
            for key in &keys {
                if let Some(after_key) = after
                    && key.as_str() <= after_key
                {
                    return Err(Anomaly::from_code(
                        rtdb_store::errors::STORE,
                        "Pool backlog listing cursor did not advance strictly",
                    ));
                }
                if let Some(prev) = prev_key
                    && key.as_str() <= prev
                {
                    return Err(Anomaly::from_code(
                        rtdb_store::errors::STORE,
                        "Pool backlog listing returned out-of-order keys",
                    ));
                }
                prev_key = Some(key.as_str());
                if let Some(name) = key.strip_prefix(prefix.as_str())
                    && !name.is_empty()
                    && !name.contains('/')
                    && name != rtdb_identity::CONTROL_POOL
                {
                    selected.insert(Pool::new(name));
                }
            }
            if keys.len() >= remaining {
                cursor_state.cursor = keys.last().cloned();
                break;
            } else {
                let wrapped = cursor_state.phase == PoolBacklogPhase::Tracked;
                cursor_state.phase = cursor_state.phase.next();
                cursor_state.cursor = None;
                phases_checked += 1;
                if wrapped {
                    break;
                }
            }
        }

        let wrapped = cursor_state.is_wrapped();
        cursor_state.cycle_more = if wrapped { false } else { prev_cycle_more };
        let backlog_more = !wrapped || prev_cycle_more;
        Ok(PoolBacklogBatch {
            pools: selected.into_iter().collect(),
            observed: stored,
            base_cursor,
            next_cursor: cursor_state,
            more: backlog_more,
        })
    }

    /// Persists `next` as the cell's durable [`PoolBacklogCursor`] strictly conditioned on the
    /// selection-time `observed` register identity (never rereading a newer version).
    ///
    /// Performs zero writes when `next` is identical to `observed` (or equals `initial` when
    /// `observed.is_none()`). Returns `Ok(true)` if committed or unchanged, or `Ok(false)` if
    /// authority changed or a concurrent leader already updated the backlog cursor.
    pub async fn advance_pool_backlog_cursor(
        &self,
        cell: &Cell,
        observed: Option<&Identified<PoolBacklogCursor>>,
        next: &PoolBacklogCursor,
    ) -> Result<bool> {
        if !self.receipt_authority_matches(cell, next.authority).await {
            return Ok(false);
        }
        if let Some(existing) = observed
            && existing.value == *next
        {
            return Ok(true);
        }
        if observed.is_none() && *next == PoolBacklogCursor::initial(next.authority) {
            return Ok(true);
        }
        Ok(self.replace_pool_backlog_cursor(cell, observed, next).await?.is_some())
    }

    /// Keep the exact successor identity for a later conditional completion.
    /// A reservation moves only probe navigation, never the target batch.
    pub async fn reserve_probe_window(
        &self, cell: &Cell, batch: &PoolBacklogBatch, last: &Pool,
    ) -> Result<Option<Identified<PoolBacklogCursor>>> {
        let mut reserved = batch.base_cursor.clone();
        if !self.receipt_authority_matches(cell, reserved.authority).await {
            return Ok(None);
        }
        reserved.probe_after_pool = Some(last.as_str().to_owned());
        self.replace_pool_backlog_cursor(cell, batch.observed.as_ref(), &reserved).await
    }

    async fn replace_pool_backlog_cursor(
        &self, cell: &Cell, observed: Option<&Identified<PoolBacklogCursor>>, next: &PoolBacklogCursor,
    ) -> Result<Option<Identified<PoolBacklogCursor>>> {
        let key = Self::pool_backlog_cursor_key(cell)?;
        let register = self.pool_backlog_cursors();
        let mut prepared = register.prepare_cas(&key, observed, next)?;
        match register.send(&mut prepared).await? {
            SendOutcome::Applied(tag) => Ok(Some(Identified {
                value: next.clone(), tag, write: prepared.write_id(),
            })),
            SendOutcome::NotApplied => Ok(None),
            SendOutcome::Unknown => match register.settle(&prepared).await? {
                WriteSettlement::Applied(row) => Ok(Some(row)),
                WriteSettlement::NotApplied(_) => Ok(None),
                WriteSettlement::Pending(_) | WriteSettlement::Unknown(_) => {
                    Err(Anomaly::from_code(
                        rtdb_store::errors::OUTCOME_UNKNOWN,
                        "Pool reclamation backlog cursor CAS outcome is unknown",
                    ))
                }
            },
        }
    }

    /// Claims a fresh monotone sweep tenure `(epoch, owner, authority)` on `ControlFamily::ReceiptSweep`
    /// for `pool`, preserving the policy acquired through the clock register.
    ///
    /// Every claim increments `epoch` strictly and installs a fresh `WriteId` so retired owners (even
    /// after UUID reuse) cannot satisfy the successor's tenure. When `authority` changes relative to the
    /// prior tenure, any mid-pass cursor and `swept_watermark_millis` from the old authority are reset
    /// while `policy_floor` is preserved monotonically.
    async fn claim_pool_receipt_sweep(
        &self,
        cell: &Cell,
        pool: &Pool,
        leader: impl ReceiptLeader,
        authority: Option<Uuid>,
    ) -> Result<PoolReceiptSweepLease> {
        if !self.receipt_authority_matches(cell, authority).await {
            return Err(Anomaly::from_code(
                rtdb_store::errors::STORE,
                "The requested authority epoch is unavailable for pool receipt sweep",
            ));
        }
        let key = Self::pool_receipt_sweep_key(cell, pool)?;
        let sweeps = self.pool_receipt_sweeps();
        for attempt in 0..DEFAULT_CAS_BUDGET {
            if !self.receipt_authority_matches(cell, authority).await {
                return Err(Anomaly::from_code(
                    rtdb_store::errors::STORE,
                    "The requested authority epoch changed during pool receipt sweep claim",
                ));
            }
            let current = sweeps.read_identified(&key).await?;
            let authority_changed = current
                .as_ref()
                .is_some_and(|row| row.value.tenure.authority != authority);
            let next_epoch = current
                .as_ref()
                .map_or(0, |row| row.value.tenure.epoch)
                .checked_add(1)
                .ok_or_else(|| {
                    Anomaly::from_code(rtdb_store::errors::STORE, "Pool receipt sweep tenure epoch overflowed")
                })?;
            let tenure = ReceiptSweepTenure { epoch: next_epoch, owner: leader.instance(), authority };
            let (next_pass, next_swept) = if authority_changed {
                (None, None)
            } else {
                (
                    current.as_ref().and_then(|row| row.value.pass.clone()),
                    current.as_ref().and_then(|row| row.value.swept_watermark_millis),
                )
            };
            let next_policy = current.as_ref().and_then(|row| row.value.policy_floor);
            let next_row = PoolReceiptSweepRow {
                tenure,
                pass: next_pass,
                swept_watermark_millis: next_swept,
                policy_floor: next_policy,
            };
            let mut prepared = sweeps.prepare_cas(&key, current.as_ref(), &next_row)?;
            if !leader.ranked(authority).await? {
                return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Pool receipt leadership changed"));
            }
            match sweeps.send(&mut prepared).await? {
                SendOutcome::Applied(tag) => {
                    return Ok(PoolReceiptSweepLease {
                        pool: pool.clone(),
                        tenure,
                        sweep_tag: tag,
                        sweep_write: prepared.write_id(),
                        pass: next_row.pass,
                        swept_watermark_millis: next_row.swept_watermark_millis,
                        policy_floor: next_row.policy_floor,
                    });
                }
                SendOutcome::NotApplied => {
                    if attempt + 1 < DEFAULT_CAS_BUDGET {
                        tokio::time::sleep(std::time::Duration::from_micros(100 << attempt.min(6))).await;
                    }
                }
                SendOutcome::Unknown => match sweeps.settle(&prepared).await? {
                    WriteSettlement::Applied(landed) => {
                        return Ok(PoolReceiptSweepLease::from_identified(pool.clone(), landed));
                    }
                    WriteSettlement::NotApplied(_) | WriteSettlement::Pending(_) | WriteSettlement::Unknown(_) => {
                        return Err(Anomaly::from_code(
                            rtdb_store::errors::OUTCOME_UNKNOWN,
                            "Pool receipt sweep tenure CAS outcome is unknown",
                        ));
                    }
                },
            }
        }
        Err(Anomaly::from_code(
            rtdb_store::errors::CONTENDED,
            format!("Pool receipt sweep tenure claim contended on {key}"),
        ))
    }

    async fn pool_sweep_matches_lease(&self, cell: &Cell, lease: &PoolReceiptSweepLease) -> Result<bool> {
        if !self.receipt_authority_matches(cell, lease.tenure.authority).await {
            return Ok(false);
        }
        let key = Self::pool_receipt_sweep_key(cell, &lease.pool)?;
        let Some(current) = self.pool_receipt_sweeps().read_identified(&key).await? else {
            return Ok(false);
        };
        Ok(current.tag == lease.sweep_tag
            && current.write == lease.sweep_write
            && current.value.tenure == lease.tenure)
    }

    /// Executes one bounded, cursor-paginated, tenure-fenced `ControlFamily::Receipt` sweep page under `lease`.
    ///
    /// Preserves every unexpired (`issued_at_millis > watermark`), unfinished (`outcome.is_none()`),
    /// active-fork (`fork_expires_at > watermark` or `ForkDisposition::{Attaching, Discarding}`), and
    /// active-move (`RouteState::Moving`) receipt. Before every delete, re-verifies BOTH the active
    /// authority + durable `ControlFamily::ReceiptSweep` lease `(tag, write_id, tenure)` AND the pool's
    /// durable `ControlFamily::ReceiptWatermark`, then settles via `prepare_delete`/`send_delete`/`settle_delete`.
    /// Concurrent conflicts, ambiguous delete settlements, and per-row decode errors step past with
    /// `incomplete = true` so expired receipts behind a contested row do not starve, while withholding
    /// `swept_watermark_millis` advancement until a clean pass finishes.
    pub async fn sweep_expired_receipts_page(
        &self,
        cell: &Cell,
        lease: &PoolReceiptSweepLease,
        page_limit: usize,
        delete_limit: usize,
    ) -> Result<ReceiptReclaimOutcome> {
        let page_limit = page_limit.min(MAX_RECEIPT_RECLAIM_PAGE);
        let delete_limit = delete_limit.min(MAX_RECEIPT_RECLAIM_PAGE);
        if page_limit == 0 || delete_limit == 0 {
            return Ok(ReceiptReclaimOutcome::default());
        }
        if !self.pool_sweep_matches_lease(cell, lease).await? {
            return Ok(ReceiptReclaimOutcome {
                deleted: 0,
                scanned: 0,
                deferred: 0,
                retained_live: 0,
                next_cursor: lease.cursor().map(str::to_owned),
                more: true,
                fenced: true,
            });
        }

        let wm_key = self.receipt_watermark_key(&lease.pool)?;
        let Some(watermark) = self.receipt_watermarks().read_identified(&wm_key).await? else {
            return Ok(ReceiptReclaimOutcome::default());
        };

        let prefix = ControlFamily::Receipt.prefix(lease.pool.as_str(), &[])?;
        let receipts = self.receipts();
        let page = receipts.list_page(&prefix, lease.cursor(), page_limit).await?;

        let pass_watermark_millis = lease
            .pass
            .as_ref()
            .map_or(watermark.value, |pass| pass.pass_watermark_millis.min(watermark.value));
        let mut pass_incomplete = lease.pass.as_ref().is_some_and(|pass| pass.incomplete);
        let mut had_live_retained = lease.pass.as_ref().is_some_and(|pass| pass.had_live_retained);
        let mut deleted = 0usize;
        let mut scanned = 0usize;
        let mut deferred = 0usize;
        let mut retained_live = 0usize;
        let mut last_processed: Option<String> = None;
        let mut reached_watermark = false;
        let mut stopped_early = false;

        for full in &page {
            if let Some(prev_cursor) = lease.cursor()
                && full.as_str() <= prev_cursor
            {
                return Err(Anomaly::from_code(
                    rtdb_store::errors::STORE,
                    "Lifecycle receipt listing cursor did not advance strictly",
                ));
            }
            if let Some(prev) = last_processed.as_deref()
                && full.as_str() <= prev
            {
                return Err(Anomaly::from_code(
                    rtdb_store::errors::STORE,
                    "Lifecycle receipt listing returned out-of-order keys",
                ));
            }

            let Some(rest) = full.strip_prefix(prefix.as_str()) else {
                pass_incomplete = true;
                deferred += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let mut parts = rest.split('/');
            let (Some(issued_str), Some(principal), Some(key_part), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                pass_incomplete = true;
                deferred += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let Some(key_issued_millis) = issued_str.parse::<i64>().ok().filter(|_| {
                issued_str.len() == 20 && issued_str.bytes().all(|byte| byte.is_ascii_digit())
            }) else {
                pass_incomplete = true;
                deferred += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            // Keys are ordered by 20-digit zero-padded issued_at_millis; stop once strictly above watermark.
            if key_issued_millis > watermark.value {
                reached_watermark = true;
                break;
            }
            if deleted >= delete_limit {
                stopped_early = true;
                break;
            }
            let Ok(reg_key) = ControlFamily::Receipt.key(lease.pool.as_str(), &[issued_str, principal, key_part]) else {
                pass_incomplete = true;
                deferred += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let observed = match receipts.read_identified(&reg_key).await {
                Ok(Some(observed)) => observed,
                Ok(None) => {
                    last_processed = Some(full.clone());
                    scanned += 1;
                    continue;
                }
                Err(error) if is_per_row_decode_error(&error) => {
                    pass_incomplete = true;
                    deferred += 1;
                    last_processed = Some(full.clone());
                    scanned += 1;
                    continue;
                }
                Err(error) => return Err(error),
            };

            if observed.value.issued_at_millis.max(0) != key_issued_millis {
                pass_incomplete = true;
                deferred += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }
            // Preserve any unexpired, unfinished, or live-referenced receipt.
            if observed.value.issued_at_millis > watermark.value {
                had_live_retained = true;
                retained_live += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }
            if observed.value.outcome.is_none()
                || observed.value.fork_expires_at.is_some_and(|exp| exp > watermark.value)
            {
                had_live_retained = true;
                retained_live += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }
            if let Some(db) = observed.value.planned {
                let route_key = self.route_key(cell, db)?;
                if self.routes().read(&route_key).await?.is_some_and(|slot| {
                    matches!(slot.value.state(), RouteState::Moving { .. })
                }) {
                    had_live_retained = true;
                    retained_live += 1;
                    last_processed = Some(full.clone());
                    scanned += 1;
                    continue;
                }
            }
            if let Some(LifecycleOutcome::Forked { child, .. }) = &observed.value.outcome
                && self.fork_disposition(&lease.pool, *child).await?.is_some_and(|disp| {
                    matches!(
                        disp.value,
                        ForkDisposition::Attaching { .. } | ForkDisposition::Discarding { .. }
                    )
                })
            {
                had_live_retained = true;
                retained_live += 1;
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }

            // Re-verify BOTH active authority + durable ReceiptSweep tenure AND durable ReceiptWatermark.
            if !self.pool_sweep_matches_lease(cell, lease).await? {
                return Ok(ReceiptReclaimOutcome {
                    deleted,
                    scanned,
                    deferred,
                    retained_live,
                    next_cursor: last_processed.or_else(|| lease.cursor().map(str::to_owned)),
                    more: true,
                    fenced: true,
                });
            }
            let Some(current_wm) = self.receipt_watermarks().read_identified(&wm_key).await? else {
                return Ok(ReceiptReclaimOutcome {
                    deleted,
                    scanned,
                    deferred,
                    retained_live,
                    next_cursor: last_processed.or_else(|| lease.cursor().map(str::to_owned)),
                    more: true,
                    fenced: true,
                });
            };
            if current_wm.value < observed.value.issued_at_millis
                || observed.value.fork_expires_at.is_some_and(|exp| exp > current_wm.value)
            {
                return Ok(ReceiptReclaimOutcome {
                    deleted,
                    scanned,
                    deferred,
                    retained_live,
                    next_cursor: last_processed.or_else(|| lease.cursor().map(str::to_owned)),
                    more: true,
                    fenced: true,
                });
            }

            let mut delete = receipts.prepare_delete(&reg_key, &observed)?;
            match receipts.send_delete(&mut delete).await? {
                DeleteSendOutcome::Deleted => deleted += 1,
                DeleteSendOutcome::Absent => {}
                DeleteSendOutcome::Conflict => {
                    pass_incomplete = true;
                    deferred += 1;
                }
                DeleteSendOutcome::Unknown => match receipts.settle_delete(&delete).await? {
                    DeleteSettlement::Absent => deleted += 1,
                    DeleteSettlement::Pending(_) | DeleteSettlement::Superseded(_) => {
                        pass_incomplete = true;
                        deferred += 1;
                    }
                },
            }
            last_processed = Some(full.clone());
            scanned += 1;
        }

        if !self.receipt_authority_matches(cell, lease.tenure.authority).await {
            return Ok(ReceiptReclaimOutcome {
                deleted,
                scanned,
                deferred,
                retained_live,
                next_cursor: last_processed.or_else(|| lease.cursor().map(str::to_owned)),
                more: true,
                fenced: true,
            });
        }

        let reached_end = reached_watermark || (!stopped_early && page.len() < page_limit);
        let (next_pass, next_swept_wm, more) = if reached_end {
            let swept = if pass_incomplete || had_live_retained {
                lease.swept_watermark_millis
            } else {
                Some(
                    lease
                        .swept_watermark_millis
                        .map_or(pass_watermark_millis, |prev| prev.max(pass_watermark_millis)),
                )
            };
            // Re-run promptly if any candidate was deferred by contention/ambiguity or if the watermark
            // advanced past pass_watermark_millis mid-pass. If only live-referenced rows remain at an
            // unchanged watermark, wait for the next idle interval (swept stays < watermark so the next
            // idle tick re-checks once those live ops finish).
            let more = pass_incomplete || watermark.value > pass_watermark_millis;
            (None, swept, more)
        } else {
            let cursor = last_processed.or_else(|| lease.cursor().map(str::to_owned));
            let pass = cursor.map(|cursor| PoolReceiptSweepPass {
                cursor,
                pass_watermark_millis,
                incomplete: pass_incomplete,
                had_live_retained,
            });
            (pass, lease.swept_watermark_millis, true)
        };

        let sweep_key = Self::pool_receipt_sweep_key(cell, &lease.pool)?;
        let next_cursor_out = next_pass.as_ref().map(|pass| pass.cursor.clone());
        let next_row = PoolReceiptSweepRow {
            tenure: lease.tenure,
            pass: next_pass,
            swept_watermark_millis: next_swept_wm,
            policy_floor: lease.policy_floor,
        };
        let sweeps = self.pool_receipt_sweeps();
        let observed_lease = lease.as_identified();
        let mut prepared = sweeps.prepare_replace(&sweep_key, &observed_lease, &next_row)?;
        match sweeps.send(&mut prepared).await? {
            SendOutcome::Applied(_) => Ok(ReceiptReclaimOutcome {
                deleted,
                scanned,
                deferred,
                retained_live,
                next_cursor: next_cursor_out,
                more,
                fenced: false,
            }),
            SendOutcome::NotApplied => Ok(ReceiptReclaimOutcome {
                deleted,
                scanned,
                deferred,
                retained_live,
                next_cursor: next_cursor_out,
                more: true,
                fenced: true,
            }),
            SendOutcome::Unknown => match sweeps.settle(&prepared).await? {
                WriteSettlement::Applied(_) => Ok(ReceiptReclaimOutcome {
                    deleted,
                    scanned,
                    deferred,
                    retained_live,
                    next_cursor: next_cursor_out,
                    more,
                    fenced: false,
                }),
                WriteSettlement::NotApplied(_) | WriteSettlement::Pending(_) | WriteSettlement::Unknown(_) => {
                    Err(Anomaly::from_code(
                        rtdb_store::errors::OUTCOME_UNKNOWN,
                        "Pool receipt sweep cursor commit outcome is unknown",
                    ))
                }
            },
        }
    }

    /// Advances `pool`'s monotone `ReceiptWatermark` using the single scope-aware
    /// [`crate::timing::receipt_watermark_cutoff`] when `advance` supplies a validated
    /// [`ForkTimeWitness`] covering the pool's effective target policy (`target_policy` joined with
    /// any durably persisted `PoolReceiptSweepRow.policy_floor`), claims a durable tenure on
    /// `ControlFamily::ReceiptSweep`, and drains one bounded page of expired, settled, unreferenced
    /// `ControlFamily::Receipt` rows.
    ///
    /// Never falls back to an optional `None` clock-bounds cutoff. When `advance` is `NoWitness` or
    /// its witness policy does not cover the target policy, `ReceiptWatermark` is NOT advanced,
    /// while bounded cleanup behind any already-persisted durable watermark still progresses.
    /// When `skip_if_idle` is true and the pool has already completed a clean sweep through its
    /// current `ReceiptWatermark` under matching `authority` and covering `policy_floor`, performs
    /// zero register writes and zero listing or deletion work.
    #[allow(clippy::too_many_arguments)]
    pub async fn reclaim_expired_receipts_owned(
        &self,
        cell: &Cell,
        pool: &Pool,
        leader: impl ReceiptLeader,
        authority: Option<Uuid>,
        advance: WatermarkAdvanceEvidence,
        retry_for: Duration,
        max_future_skew_millis: i64,
        page_limit: usize,
        delete_limit: usize,
        skip_if_idle: bool,
    ) -> Result<ReceiptReclaimOutcome> {
        let page_limit = page_limit.min(MAX_RECEIPT_RECLAIM_PAGE);
        let delete_limit = delete_limit.min(MAX_RECEIPT_RECLAIM_PAGE);
        if page_limit == 0 || delete_limit == 0 {
            return Ok(ReceiptReclaimOutcome::default());
        }
        if !self.receipt_authority_matches(cell, authority).await {
            return Err(Anomaly::from_code(
                rtdb_store::errors::STORE,
                "The requested authority epoch is unavailable for pool receipt reclamation",
            ));
        }

        let wm_key = self.receipt_watermark_key(pool)?;
        let required_policy = match advance {
            WatermarkAdvanceEvidence::DrainOnly => None,
            WatermarkAdvanceEvidence::NoWitness { target_policy } => {
                Some(self.acquire_pool_policy(cell, pool, target_policy.bounds()).await?)
            }
            WatermarkAdvanceEvidence::Witness { witness, target_policy } => {
                self.acquire_pool_policy(cell, pool, target_policy.bounds()).await?;
                let snapshot = self.ready_clock(cell).await?;
                let persisted = self.pool_sweep_policy_floor(cell, pool).await?.ok_or_else(|| {
                    Anomaly::from_code(rtdb_store::errors::STORE, "Missing acquired receipt policy")
                })?;
                let effective = target_policy.join(persisted).join(snapshot.value.bounds);
                if let ReceiptCutoff::AdvanceTo(through) = crate::timing::receipt_watermark_cutoff(
                    &witness, effective, retry_for, max_future_skew_millis,
                ) && self.receipt_watermarks().read(&wm_key).await?.is_none_or(|row| row.value < through) {
                    if !leader.ranked(authority).await? {
                        return Ok(ReceiptReclaimOutcome { fenced: true, more: true, ..Default::default() });
                    }
                    self.decide_clock(cell, &snapshot, Publication::Watermark { pool: pool.clone(), through }).await?;
                }
                Some(persisted)
            }
        };

        let Some(watermark) = self.receipt_watermarks().read_identified(&wm_key).await? else {
            return Ok(ReceiptReclaimOutcome::default());
        };

        if skip_if_idle {
            let sweep_key = Self::pool_receipt_sweep_key(cell, pool)?;
            if let Some(existing) = self.pool_receipt_sweeps().read_identified(&sweep_key).await? {
                let policy_widened = required_policy.is_some_and(|req| {
                    existing.value.policy_floor.is_none_or(|cur| !cur.covers(req))
                });
                if !policy_widened
                    && existing.value.pass.is_none()
                    && existing.value.tenure.authority == authority
                    && existing.value.swept_watermark_millis.is_some_and(|done| done >= watermark.value)
                {
                    return Ok(ReceiptReclaimOutcome::default());
                }
            }
        }

        let lease = self
            .claim_pool_receipt_sweep(cell, pool, leader, authority)
            .await?;
        if skip_if_idle && !lease.has_work_at(watermark.value) {
            return Ok(ReceiptReclaimOutcome::default());
        }
        self.sweep_expired_receipts_page(cell, &lease, page_limit, delete_limit)
            .await
    }
}

fn is_per_row_decode_error(error: &Anomaly) -> bool {
    error.code == rtdb_store::errors::FORMAT_UNSUPPORTED
        || error.code == rtdb_store::errors::CODEC
        || error.code == rtdb_store::errors::KEY
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::ClockBounds;
    use rtdb_store::register::{Db, RegisterStore};
    use uuid::Uuid;

    use crate::records::{AuthorityEpoch, MoveAdmission, ReceiptRecord, Relocation};
    use crate::standing::ReceiptKey;
    use crate::timing::{RETRY_FOR, millis};

    use super::*;

    fn witness_micros(lo_micros: i64, policy: ValidatedClockBounds, effective: ValidatedClockBounds) -> ForkTimeWitness {
        ForkTimeWitness::from_validated(lo_micros, lo_micros.saturating_add(1_000), policy, effective).unwrap()
    }

    fn evidence_default_ms(lo_ms: i64) -> WatermarkAdvanceEvidence {
        let b = ValidatedClockBounds::DEFAULT;
        WatermarkAdvanceEvidence::Witness {
            witness: witness_micros(lo_ms * 1_000, b, b),
            target_policy: TargetClockPolicy::PoolPolicy(b),
        }
    }

    fn settled_receipt(issued_at_millis: i64, db: Db, pool: &Pool) -> ReceiptRecord {
        ReceiptRecord {
            request_fingerprint: [1; 32],
            planned: Some(db),
            fork_expires_at: None,
            drop_plan: None,
            outcome: Some(LifecycleOutcome::Created {
                database: db,
                writer_epoch: 1,
                pool: pool.clone(),
                birth_bytes: Vec::new(),
            }),
            issued_at_millis,
        }
    }

    #[tokio::test]
    async fn expired_settled_pool_receipts_reclaim_behind_monotone_watermark_while_live_references_stay() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        records.acquire_cell_policy(&cell, ValidatedClockBounds::DEFAULT).await.unwrap();
        let pool = Pool::new("p1");
        let dest = Pool::new("p2");

        let db_done = Db(Uuid::from_u128(1));
        let db_unfinished = Db(Uuid::from_u128(2));
        let db_moving = Db(Uuid::from_u128(3));
        let db_fresh = Db(Uuid::from_u128(4));

        let k_done = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "done".into() };
        let k_unfinished = ReceiptKey { issued_at_millis: 1_100, principal: "p".into(), key: "unfinished".into() };
        let k_moving = ReceiptKey { issued_at_millis: 1_200, principal: "p".into(), key: "moving".into() };
        let k_fresh = ReceiptKey { issued_at_millis: 50_000, principal: "p".into(), key: "fresh".into() };

        records.begin_receipt(&pool, &k_done, &settled_receipt(1_000, db_done, &pool)).await.unwrap().unwrap();
        let mut unfinished = settled_receipt(1_100, db_unfinished, &pool);
        unfinished.outcome = None;
        records.begin_receipt(&pool, &k_unfinished, &unfinished).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k_moving, &settled_receipt(1_200, db_moving, &pool)).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k_fresh, &settled_receipt(50_000, db_fresh, &pool)).await.unwrap().unwrap();

        // Mark db_moving as actively moving so k_moving has a live route-move reference.
        records.publish_unnamed_route(&cell, &pool, db_moving).await.unwrap();
        let route = records.read_route(&cell, db_moving).await.unwrap().unwrap().value;
        let _ = records
            .reserve_route_move(
                &cell,
                &pool,
                &dest,
                db_moving,
                route.generation,
                &Relocation::Lifecycle(k_moving.clone()),
                MoveAdmission::Order { name: None },
            )
            .await
            .unwrap();

        // No trusted quorum and no prior watermark deletes nothing.
        let no_floor = records
            .reclaim_expired_receipts_owned(
                &cell,
                &pool,
                Uuid::from_u128(1),
                None,
                WatermarkAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::PoolPolicy(ValidatedClockBounds::DEFAULT) },
                RETRY_FOR,
                60_000,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(no_floor.deleted, 0);
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_done).unwrap()).await.unwrap().is_some());

        // Advance watermark to 5_000 via keeper-witnessed lower bound = 5_000 + RETRY_FOR + skew.
        let skew_ms = 60_000;
        let safe_lower_ms = 5_000 + millis(RETRY_FOR) + skew_ms;
        let out = records
            .reclaim_expired_receipts_owned(
                &cell,
                &pool,
                Uuid::from_u128(1),
                None,
                evidence_default_ms(safe_lower_ms),
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert!(!out.fenced);
        assert!(!out.more);
        assert_eq!(out.deleted, 1);
        assert_eq!(out.retained_live, 2);

        assert!(records.receipts().read(&records.receipt_key(&pool, &k_done).unwrap()).await.unwrap().is_none());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_unfinished).unwrap()).await.unwrap().is_some());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_moving).unwrap()).await.unwrap().is_some());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_fresh).unwrap()).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn durable_pool_receipt_cursor_prevents_starvation_across_repeated_restarts_past_preserved_rows() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        records.acquire_cell_policy(&cell, ValidatedClockBounds::DEFAULT).await.unwrap();
        let pool = Pool::new("p1");

        // 8 unfinished receipts precede 4 expired settled receipts, with page_limit = 3.
        // A volatile in-memory cursor would reset to None on every restart and delete 0 forever (C12-17).
        let mut preserved_keys = Vec::new();
        for i in 0..8i64 {
            let db = Db(Uuid::from_u128(10 + i as u128));
            let key = ReceiptKey { issued_at_millis: 1_000 + i, principal: "p".into(), key: format!("live-{i}") };
            let mut rec = settled_receipt(1_000 + i, db, &pool);
            rec.outcome = None;
            records.begin_receipt(&pool, &key, &rec).await.unwrap().unwrap();
            preserved_keys.push(key);
        }
        let mut expired_keys = Vec::new();
        for i in 0..4i64 {
            let db = Db(Uuid::from_u128(100 + i as u128));
            let key = ReceiptKey { issued_at_millis: 2_000 + i, principal: "p".into(), key: format!("done-{i}") };
            records.begin_receipt(&pool, &key, &settled_receipt(2_000 + i, db, &pool)).await.unwrap().unwrap();
            expired_keys.push(key);
        }
        records.advance_receipt_watermark(&pool, 5_000).await.unwrap();

        // Simulate Control restarting with a fresh handle and brand-new instance UUID after EVERY bounded step,
        // with no live pools supplying a new keeper witness (NoWitness).
        let mut total_deleted = 0usize;
        let mut steps = 0usize;
        loop {
            steps += 1;
            assert!(steps <= 12, "durable pool receipt cursor must drain past preserved rows across restarts");
            let restarted = ControlRecords::on(store.clone());
            let out = restarted
                .reclaim_expired_receipts_owned(
                    &cell,
                    &pool,
                    Uuid::from_u128(1_000 + steps as u128),
                    None,
                    WatermarkAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::PoolPolicy(ValidatedClockBounds::DEFAULT) },
                    RETRY_FOR,
                    60_000,
                    3,
                    3,
                    true,
                )
                .await
                .unwrap();
            assert!(!out.fenced);
            total_deleted += out.deleted;
            if !out.more {
                break;
            }
        }
        assert_eq!(total_deleted, expired_keys.len());
        for key in &expired_keys {
            assert!(records.receipts().read(&records.receipt_key(&pool, key).unwrap()).await.unwrap().is_none());
        }
        for key in &preserved_keys {
            assert!(records.receipts().read(&records.receipt_key(&pool, key).unwrap()).await.unwrap().is_some());
        }
    }

    #[tokio::test]
    async fn pool_receipt_tenure_fences_stale_leader_on_unchanged_watermark_and_authority_change() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store);
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let AuthorityEpoch::Active(auth_1) = records.open_authority_epoch(&cell).await.unwrap() else {
            panic!("fresh cell activates authority epoch");
        };

        let k1 = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "r1".into() };
        let k2 = ReceiptKey { issued_at_millis: 1_100, principal: "p".into(), key: "r2".into() };
        let k3 = ReceiptKey { issued_at_millis: 1_200, principal: "p".into(), key: "r3".into() };
        records.begin_receipt(&pool, &k1, &settled_receipt(1_000, Db(Uuid::from_u128(1)), &pool)).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k2, &settled_receipt(1_100, Db(Uuid::from_u128(2)), &pool)).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k3, &settled_receipt(1_200, Db(Uuid::from_u128(3)), &pool)).await.unwrap().unwrap();
        records.advance_receipt_watermark(&pool, 5_000).await.unwrap();

        // Owner o1 claims epoch 1 under auth_1 while ReceiptWatermark stays completely unchanged.
        let o1 = Uuid::from_u128(1);
        let o2 = Uuid::from_u128(2);
        let stale_o1 = records.claim_pool_receipt_sweep(&cell, &pool, o1, Some(auth_1)).await.unwrap();
        assert_eq!(stale_o1.tenure(), ReceiptSweepTenure { epoch: 1, owner: o1, authority: Some(auth_1) });

        // Replacement owner o2 takes over epoch 2 WITHOUT touching ReceiptWatermark.
        let o2_lease = records.claim_pool_receipt_sweep(&cell, &pool, o2, Some(auth_1)).await.unwrap();
        assert_eq!(o2_lease.tenure(), ReceiptSweepTenure { epoch: 2, owner: o2, authority: Some(auth_1) });

        // Stalled o1 wakes up: fenced immediately by ReceiptSweep tenure with 0 deletes (even though watermark never moved!).
        let fenced_o1 = records.sweep_expired_receipts_page(&cell, &stale_o1, 64, 64).await.unwrap();
        assert!(fenced_o1.fenced);
        assert_eq!(fenced_o1.deleted, 0);
        assert!(records.receipts().read(&records.receipt_key(&pool, &k1).unwrap()).await.unwrap().is_some());

        // o2 runs page 1 (limit 1) and records a durable mid-pass cursor under auth_1.
        let page1 = records.sweep_expired_receipts_page(&cell, &o2_lease, 1, 1).await.unwrap();
        assert!(!page1.fenced);
        assert_eq!(page1.deleted, 1);
        assert!(page1.next_cursor.is_some());

        // Capture a fresh auth_1 lease holding that mid-pass cursor, then rotate AuthorityCut auth_1 -> auth_2.
        let auth1_cursor_lease = records.claim_pool_receipt_sweep(&cell, &pool, o2, Some(auth_1)).await.unwrap();
        assert!(auth1_cursor_lease.cursor().is_some());
        let auth_2 = Uuid::from_u128(2002);
        records.rotate_authority_incarnation_for_test(&cell, auth_2).await.unwrap();

        // Old auth_1 lease fences immediately with 0 deletes.
        let fenced_auth = records.sweep_expired_receipts_page(&cell, &auth1_cursor_lease, 64, 64).await.unwrap();
        assert!(fenced_auth.fenced);
        assert_eq!(fenced_auth.deleted, 0);

        // Claiming under auth_2 resets old cursor cleanly and finishes remaining receipts.
        let auth2_lease = records.claim_pool_receipt_sweep(&cell, &pool, o1, Some(auth_2)).await.unwrap();
        assert_eq!(auth2_lease.tenure().authority, Some(auth_2));
        assert_eq!(auth2_lease.cursor(), None, "old pool cursor must not cross authority change");
        let done = records.sweep_expired_receipts_page(&cell, &auth2_lease, 64, 64).await.unwrap();
        assert!(!done.fenced);
        assert!(!done.more);
        assert_eq!(done.deleted, 2);
    }

    #[tokio::test]
    async fn pool_backlog_cursor_rotates_fairly_across_closed_draining_and_lost_pools_across_restarts() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");

        // Seed 5 closed pools, 3 draining pools, and 1 lost pool (tracked only via ReceiptSweep, no drain/closure marker).
        let mut expected_pools = BTreeSet::new();
        for i in 1..=5 {
            let p = Pool::new(format!("closed-{i:02}"));
            let key = ControlFamily::RoutePoolClosure.key(cell.as_str(), &[p.as_str()]).unwrap();
            records.store().create(key.as_str(), bytes::Bytes::from_static(b"{}")).await.unwrap().applied().unwrap();
            expected_pools.insert(p);
        }
        for i in 1..=3 {
            let p = Pool::new(format!("drain-{i:02}"));
            let key = ControlFamily::RoutePoolDrain.key(cell.as_str(), &[p.as_str()]).unwrap();
            records.store().create(key.as_str(), bytes::Bytes::from_static(b"{}")).await.unwrap().applied().unwrap();
            expected_pools.insert(p);
        }
        let lost_pool = Pool::new("lost-99");
        records.advance_receipt_watermark(&lost_pool, 5_000).await.unwrap();
        let _ = records.claim_pool_receipt_sweep(&cell, &lost_pool, Uuid::from_u128(1), None).await.unwrap();
        expected_pools.insert(lost_pool);

        // Rotate with bounded batch size 3 across fresh ControlRecords handles (restarting after every step).
        let mut visited = BTreeSet::new();
        let mut steps = 0usize;
        loop {
            steps += 1;
            assert!(steps <= 12, "durable pool backlog cursor must visit every pool in bounded steps");
            let restarted = ControlRecords::on(store.clone());
            let batch = restarted
                .next_reclaim_pools_batch(&cell, None, 3)
                .await
                .unwrap();
            assert!(batch.pools.len() <= 3, "work per step must remain strictly bounded");
            visited.extend(batch.pools);
            assert!(restarted.advance_pool_backlog_cursor(&cell, batch.observed.as_ref(), &batch.next_cursor).await.unwrap());
            if !batch.more {
                break;
            }
        }
        assert_eq!(visited, expected_pools, "every draining, closed, and lost pool must be visited without starvation");
    }

    #[tokio::test]
    async fn receipt_watermark_cutoff_and_boundaries_remain_conservative_at_exact_cutoff() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        records.acquire_cell_policy(&cell, ValidatedClockBounds::DEFAULT).await.unwrap();
        let pool = Pool::new("p1");
        let skew_ms = 60_000;

        // Negative cutoff (< 0) must NOT write a negative watermark or delete anything.
        let k_zero = ReceiptKey { issued_at_millis: 0, principal: "p".into(), key: "zero".into() };
        records.begin_receipt(&pool, &k_zero, &settled_receipt(0, Db(Uuid::from_u128(1)), &pool)).await.unwrap().unwrap();
        let too_early = records
            .reclaim_expired_receipts_owned(
                &cell,
                &pool,
                Uuid::from_u128(1),
                None,
                evidence_default_ms(1_000),
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(too_early.deleted, 0);
        assert!(records.receipt_watermarks().read(&records.receipt_watermark_key(&pool).unwrap()).await.unwrap().is_none());

        // Sub-millisecond floor: lo = (5_000 + RETRY_FOR + skew) ms + 999 us => div_euclid(1_000) yields exact 5_000 ms (not 5_001).
        let k_at = ReceiptKey { issued_at_millis: 5_000, principal: "p".into(), key: "at".into() };
        let k_above = ReceiptKey { issued_at_millis: 5_001, principal: "p".into(), key: "above".into() };
        let k_fork_at = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "fork-at".into() };
        let k_fork_above = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "fork-above".into() };

        records.begin_receipt(&pool, &k_at, &settled_receipt(5_000, Db(Uuid::from_u128(2)), &pool)).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k_above, &settled_receipt(5_001, Db(Uuid::from_u128(3)), &pool)).await.unwrap().unwrap();
        let mut fork_at = settled_receipt(1_000, Db(Uuid::from_u128(4)), &pool);
        fork_at.fork_expires_at = Some(5_000);
        records.begin_receipt(&pool, &k_fork_at, &fork_at).await.unwrap().unwrap();
        let mut fork_above = settled_receipt(1_000, Db(Uuid::from_u128(5)), &pool);
        fork_above.fork_expires_at = Some(5_001);
        records.begin_receipt(&pool, &k_fork_above, &fork_above).await.unwrap().unwrap();

        let exact_micros = (5_000 + millis(RETRY_FOR) + skew_ms) * 1_000 + 999;
        let wide_bounds = ValidatedClockBounds::new(
            ClockBounds::new(120_000_000, 120_000_000, 500).unwrap(),
        )
        .unwrap();
        let wide_witness = witness_micros(exact_micros, wide_bounds, wide_bounds);
        let wide_pool = Pool::new("other-wide");
        // Wide ClockBounds (120 s > 60 s skew) reserves the wider bound => cutoff -55_000 ms < 0 (no advance).
        let wide_out = records
            .reclaim_expired_receipts_owned(
                &cell,
                &wide_pool,
                Uuid::from_u128(1),
                None,
                WatermarkAdvanceEvidence::Witness {
                    witness: wide_witness,
                    target_policy: TargetClockPolicy::PoolPolicy(wide_bounds),
                },
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(wide_out.deleted, 0, "wide ClockBounds (120s) reserves 60s more than skew_ms, yielding cutoff < 0");

        // Under DEFAULT target policy (1.5 s <= 60 s skew), the wide 120 s witness covers the narrow target
        // WITHOUT double-widening, yielding exact 5_000 ms: k_zero, k_at, k_fork_at delete; k_above & k_fork_above stay.
        let exact_out = records
            .reclaim_expired_receipts_owned(
                &cell,
                &pool,
                Uuid::from_u128(1),
                None,
                WatermarkAdvanceEvidence::Witness {
                    witness: wide_witness,
                    target_policy: TargetClockPolicy::PoolPolicy(ValidatedClockBounds::DEFAULT),
                },
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(exact_out.deleted, 3);
        assert_eq!(records.receipt_watermarks().read(&records.receipt_watermark_key(&pool).unwrap()).await.unwrap().unwrap().value, 5_000);
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_at).unwrap()).await.unwrap().is_none());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_fork_at).unwrap()).await.unwrap().is_none());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_above).unwrap()).await.unwrap().is_some());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_fork_above).unwrap()).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn malformed_first_page_does_not_certify_wrap_or_starve_the_next_key() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let bounds = ValidatedClockBounds::DEFAULT;
        records.acquire_cell_policy(&cell, bounds).await.unwrap();
        let bad = ControlFamily::Receipt.key(pool.as_str(), &["00000000000000000001", "p", "bad"]).unwrap();
        records.store().create(bad.as_str(), bytes::Bytes::from_static(b"{}")).await.unwrap().applied().unwrap();
        let key = ReceiptKey { issued_at_millis: 2, principal: "p".into(), key: "next".into() };
        records.begin_receipt(&pool, &key, &settled_receipt(2, Db(Uuid::new_v4()), &pool)).await.unwrap().unwrap();
        records.advance_receipt_watermark(&pool, 2).await.unwrap();
        for (deferred, deleted) in [(1, 0), (0, 1), (0, 0), (1, 0)] {
            let reopened = ControlRecords::on(store.clone());
            let outcome = reopened.reclaim_expired_receipts_owned(
                &cell, &pool, Uuid::new_v4(), None,
                WatermarkAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::PoolPolicy(bounds) },
                RETRY_FOR, 60_000, 1, 1, true,
            ).await.unwrap();
            assert_eq!((outcome.deferred, outcome.deleted), (deferred, deleted));
            assert!(outcome.more);
        }
    }

    #[tokio::test]
    async fn front_of_page_receipt_delete_conflict_advances_cursor_without_starving_later_receipts() {
        use std::{ops::Range, sync::{Arc, Mutex}};
        use async_trait::async_trait;
        use bytes::Bytes;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage, NamespaceId,
            ReadContext, ReplaceOutcome, StagePayload, StorageRoot, UploadToken,
            error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
        };

        struct ConflictOnce {
            inner: Arc<dyn BlobStore>,
            target: Arc<Mutex<Option<ObjectKey>>>,
        }

        #[async_trait]
        impl BlobStore for ConflictOnce {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<DeleteOutcome> {
                if self.target.lock().unwrap().as_ref() == Some(key) {
                    return Ok(DeleteOutcome::Conflict);
                }
                self.inner.delete_tagged(key, tag).await
            }
            async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
        }

        let blob = Arc::new(MemoryBlobStore::new());
        let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
        let target: Arc<Mutex<Option<ObjectKey>>> = Arc::new(Mutex::new(None));
        let (decorated, _) = blob.open_decorated(&StorageRoot::root(), |inner| {
            Arc::new(ConflictOnce { inner, target: Arc::clone(&target) })
        }).unwrap();
        let records = ControlRecords::new(decorated.registers);
        let cell = Cell::new("c1");
        records.acquire_cell_policy(&cell, ValidatedClockBounds::DEFAULT).await.unwrap();
        let pool = Pool::new("p1");

        let k1 = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "a".into() };
        let k2 = ReceiptKey { issued_at_millis: 1_100, principal: "p".into(), key: "b".into() };
        let k3 = ReceiptKey { issued_at_millis: 1_200, principal: "p".into(), key: "c".into() };
        records.begin_receipt(&pool, &k1, &settled_receipt(1_000, Db(Uuid::from_u128(1)), &pool)).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k2, &settled_receipt(1_100, Db(Uuid::from_u128(2)), &pool)).await.unwrap().unwrap();
        records.begin_receipt(&pool, &k3, &settled_receipt(1_200, Db(Uuid::from_u128(3)), &pool)).await.unwrap().unwrap();
        records.advance_receipt_watermark(&pool, 5_000).await.unwrap();

        let k1_reg = records.receipt_key(&pool, &k1).unwrap();
        let k1_qualified = plain.registers.qualify(&ObjectKey::new(k1_reg.as_str()).unwrap()).unwrap();
        *target.lock().unwrap() = Some(k1_qualified);

        // Pass 1 hits Conflict on k1: must still delete k2 & k3 and keep more=true so k1 retries.
        let p1 = records
            .reclaim_expired_receipts_owned(
                &cell,
                &pool,
                Uuid::from_u128(9),
                None,
                WatermarkAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::PoolPolicy(ValidatedClockBounds::DEFAULT) },
                RETRY_FOR,
                60_000,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(p1.deleted, 2);
        assert_eq!(p1.deferred, 1);
        assert!(p1.more);
        assert!(records.receipts().read(&k1_reg).await.unwrap().is_some());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k2).unwrap()).await.unwrap().is_none());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k3).unwrap()).await.unwrap().is_none());

        // Clear fault: Pass 2 deletes k1 and settles cleanly.
        *target.lock().unwrap() = None;
        let p2 = records
            .reclaim_expired_receipts_owned(
                &cell,
                &pool,
                Uuid::from_u128(9),
                None,
                WatermarkAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::PoolPolicy(ValidatedClockBounds::DEFAULT) },
                RETRY_FOR,
                60_000,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(p2.deleted, 1);
        assert_eq!(p2.deferred, 0);
        assert!(!p2.more);
        assert!(records.receipts().read(&k1_reg).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn overlapping_leader_backlog_cas_rejects_stale_batch_without_overwriting_newer_cursor() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store);
        let cell = Cell::new("c1");
        let pools: Vec<Pool> = ["a", "b", "c", "d", "e"].into_iter().map(Pool::new).collect();

        records.acquire_cell_policy(&cell, ValidatedClockBounds::DEFAULT).await.unwrap();
        for pool in &pools {
            records.acquire_pool_policy(&cell, pool, ValidatedClockBounds::DEFAULT).await.unwrap();
        }
        // Both Leader 1 and Leader 2 observe the initial cursor (None) and select [a, b].
        let leader1_batch = records.next_reclaim_pools_batch(&cell, None, 2).await.unwrap();
        let leader2_batch = records.next_reclaim_pools_batch(&cell, None, 2).await.unwrap();
        assert_eq!(leader1_batch.observed, None);
        assert_eq!(leader2_batch.observed, None);

        // Leader 2 advances cursor to v1 (after "b"), then runs a second batch to v2 (after "d").
        assert!(records.advance_pool_backlog_cursor(&cell, leader2_batch.observed.as_ref(), &leader2_batch.next_cursor).await.unwrap());
        let leader2_step2 = records.next_reclaim_pools_batch(&cell, None, 2).await.unwrap();
        assert_eq!(leader2_step2.pools, vec![Pool::new("c"), Pool::new("d")]);
        assert!(records.advance_pool_backlog_cursor(&cell, leader2_step2.observed.as_ref(), &leader2_step2.next_cursor).await.unwrap());

        // Stalled Leader 1 now tries to commit its stale batch (observed = None): MUST return false
        // and leave Leader 2's v2 cursor intact (never rereading v2 as CAS predecessor!).
        assert!(!records.advance_pool_backlog_cursor(&cell, leader1_batch.observed.as_ref(), &leader1_batch.next_cursor).await.unwrap());
        let after = records.next_reclaim_pools_batch(&cell, None, 2).await.unwrap();
        assert_eq!(after.pools, vec![Pool::new("e")], "stale leader must not clobber newer backlog cursor");
    }

    #[tokio::test]
    async fn stronger_policy_mid_pass_and_lost_pool_persisted_policy_block_narrow_witness_advances() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        records.acquire_cell_policy(&cell, ValidatedClockBounds::DEFAULT).await.unwrap();
        let lost_pool = Pool::new("lost-wide");
        let skew_ms = 60_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let wide_b = ValidatedClockBounds::new(ClockBounds::new(120_000_000, 120_000_000, 500).unwrap()).unwrap();

        let k_old = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "old".into() };
        let k_mid = ReceiptKey { issued_at_millis: 10_000, principal: "p".into(), key: "mid".into() };
        records.begin_receipt(&lost_pool, &k_old, &settled_receipt(1_000, Db(Uuid::from_u128(1)), &lost_pool)).await.unwrap().unwrap();
        records.begin_receipt(&lost_pool, &k_mid, &settled_receipt(10_000, Db(Uuid::from_u128(2)), &lost_pool)).await.unwrap().unwrap();

        // Step 1: initial sweep under 1.5 s policy advances watermark to 5_000 and leaves mid-pass state.
        let l1_ms = 5_000 + millis(RETRY_FOR) + skew_ms;
        let step1 = records
            .reclaim_expired_receipts_owned(
                &cell,
                &lost_pool,
                Uuid::from_u128(1),
                None,
                WatermarkAdvanceEvidence::Witness {
                    witness: witness_micros(l1_ms * 1_000, default_b, default_b),
                    target_policy: TargetClockPolicy::PoolPolicy(default_b),
                },
                RETRY_FOR,
                skew_ms,
                1,
                1,
                true,
            )
            .await
            .unwrap();
        assert_eq!(step1.deleted, 1);
        assert_eq!(records.receipt_watermarks().read(&records.receipt_watermark_key(&lost_pool).unwrap()).await.unwrap().unwrap().value, 5_000);

        // Step 2: stronger 120 s policy arrives mid-pass while only a narrow 1.5 s witness at a later time is present.
        // Watermark MUST NOT advance past 5_000, while the stronger 120 s policy persists on the pool sweep row.
        let l2_ms = 20_000 + millis(RETRY_FOR) + 120_000;
        let _step2 = records
            .reclaim_expired_receipts_owned(
                &cell,
                &lost_pool,
                Uuid::from_u128(1),
                None,
                WatermarkAdvanceEvidence::Witness {
                    witness: witness_micros(l2_ms * 1_000, default_b, default_b),
                    target_policy: TargetClockPolicy::PoolPolicy(wide_b),
                },
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(records.receipt_watermarks().read(&records.receipt_watermark_key(&lost_pool).unwrap()).await.unwrap().unwrap().value, 5_000);
        assert_eq!(records.pool_sweep_policy_floor(&cell, &lost_pool).await.unwrap(), Some(wide_b));

        // Step 3: after Control restarts (forgetting in-memory pool config for lost_pool), even passing
        // default 1.5 s target_policy still enforces the durably persisted 120 s policy_floor!
        let restarted = ControlRecords::on(store);
        let blocked = restarted
            .reclaim_expired_receipts_owned(
                &cell,
                &lost_pool,
                Uuid::from_u128(2),
                None,
                WatermarkAdvanceEvidence::Witness {
                    witness: witness_micros(l2_ms * 1_000, default_b, wide_b),
                    target_policy: TargetClockPolicy::PoolPolicy(default_b),
                },
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(blocked.deleted, 0);
        assert_eq!(restarted.receipt_watermarks().read(&restarted.receipt_watermark_key(&lost_pool).unwrap()).await.unwrap().unwrap().value, 5_000);

        // Step 4: a covering 120 s witness advances watermark to 20_000 and reclaims k_mid.
        let covered = restarted
            .reclaim_expired_receipts_owned(
                &cell,
                &lost_pool,
                Uuid::from_u128(2),
                None,
                WatermarkAdvanceEvidence::Witness {
                    witness: witness_micros(l2_ms * 1_000, wide_b, wide_b),
                    target_policy: TargetClockPolicy::PoolPolicy(default_b),
                },
                RETRY_FOR,
                skew_ms,
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(covered.deleted, 1);
        assert_eq!(restarted.receipt_watermarks().read(&restarted.receipt_watermark_key(&lost_pool).unwrap()).await.unwrap().unwrap().value, 20_000);
        assert!(restarted.receipts().read(&restarted.receipt_key(&lost_pool, &k_mid).unwrap()).await.unwrap().is_none());
    }
}
