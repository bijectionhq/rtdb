//! Cell-level bounded, restartable reclamation Active Object owned by [`ControlPlane`].
//!
//! Ensures cleanup progresses even when the last database, writer, fork, or installation has
//! disappeared and across repeated Control restarts or authority rotations:
//! - Advances `PrincipalReceiptBirthFloor` strictly from X-7 keeper-witnessed lower bounds
//!   (never a host wall clock) obtained from any reachable live data-pool node, and drains expired
//!   bounded `PrincipalReceiptBirth` rows in bounded, durably cursor-paginated, tenure- and
//!   authority-fenced passes.
//! - Even if no data-pool node is reachable, continues draining any remaining durable cursor
//!   behind an already-persisted `PrincipalReceiptBirthFloor` or `ReceiptWatermark`.
//! - Advances per-pool `ReceiptWatermark` behind `receipt_watermark_cutoff` from the same X-7
//!   keeper-witnessed lower bound and reclaims settled, unreferenced `ControlFamily::Receipt`
//!   rows across live, draining, closed, and previously tracked (including lost) pools via
//!   durable per-pool sweep leases and the cell-wide `PoolBacklogCursor` in
//!   `ControlFamily::ReceiptSweep`.

use std::sync::atomic::Ordering;

use tokio_util::sync::CancellationToken;

use super::*;

const RECLAMATION_IDLE_INTERVAL: Duration = Duration::from_secs(30);
const RECLAMATION_DRAIN_INTERVAL: Duration = Duration::from_secs(1);
const RECLAMATION_ERROR_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const FORK_TIME_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_FORK_TIME_PROBES_PER_STEP: usize = 4;
const RECEIPT_BIRTH_SWEEP_PAGE: usize = 128;
const RECEIPT_BIRTH_SWEEP_DELETE_LIMIT: usize = 64;
const RECEIPT_SWEEP_PAGE: usize = 128;
const RECEIPT_SWEEP_DELETE_LIMIT: usize = 64;
const MAX_RECLAIM_POOLS_PER_STEP: usize = 8;

fn next_reclamation_wait(step: &Result<bool>, was_draining: bool) -> (Duration, bool) {
    match step {
        Ok(true) => (RECLAMATION_DRAIN_INTERVAL, true),
        Ok(false) => (RECLAMATION_IDLE_INTERVAL, false),
        Err(_) => (
            if was_draining {
                RECLAMATION_ERROR_RETRY_INTERVAL
            } else {
                RECLAMATION_IDLE_INTERVAL
            },
            was_draining,
        ),
    }
}

impl ControlPlane {
    /// Returns the active `AuthorityCut` incarnation when this Control instance is currently the
    /// ranked `ControlRank::Reclamation` leader for its cell, or `Ok(None)` otherwise.
    pub(super) async fn reclamation_leader_authority(&self) -> Result<Option<Uuid>> {
        let cell = self.desk.cell();
        let records = self.desk.records();
        let Ok(authority) = records.active_authority_incarnation(cell).await else {
            return Ok(None);
        };
        let first = Membership::resolve_control(
            records,
            self.wall.as_ref(),
            ControlQuery::Ranked(ControlRank::Reclamation(cell.as_str())),
        )
        .await?
        .into_iter()
        .next();
        let own_node = self.dialer.identity().node().to_string();
        if !first.is_some_and(|member| {
            member.instance() == self.instance && member.node().as_str() == own_node.as_str()
        }) {
            return Ok(None);
        }
        Ok(Some(authority))
    }

    /// Active Object driving bounded, restartable cell-level reclamation on Control.
    pub async fn run_reclamation(&self, cancellation: CancellationToken) {
        cancellation
            .run_until_cancelled(async {
                let mut was_draining = false;
                loop {
                    let step = self.reclaim_cell_step().await;
                    if let Err(error) = &step {
                        tracing::debug!(code = %error.code, "Cell reclamation step was deferred");
                    }
                    let (wait, next_draining) = next_reclamation_wait(&step, was_draining);
                    was_draining = next_draining;
                    tokio::time::sleep(wait).await;
                }
            })
            .await;
    }

    /// Executes one bounded, restartable cell-level reclamation step under Control ranked leadership
    /// and the active `AuthorityCut` incarnation.
    ///
    /// All sweep cursors and pool-backlog pagination live durably in `PrincipalReceiptBirthFloor`
    /// and `ControlFamily::ReceiptSweep`, so restarts after any step resume without rescanning from
    /// key zero or starving later pools.
    ///
    /// Returns `Ok(true)` when additional bounded pages or pool batches remain and the caller should
    /// schedule a prompt follow-up step, or `Ok(false)` when idle or not currently the ranked
    /// reclamation leader.
    pub async fn reclaim_cell_step(&self) -> Result<bool> {
        let _turn = self.reclamation_turn.lock().await;
        let Some(authority) = self.reclamation_leader_authority().await? else {
            return Ok(false);
        };

        let cell = self.desk.cell();
        let records = self.desk.records();
        let live_pools: Vec<Pool> = self
            .membership()
            .pool_views()
            .into_iter()
            .map(|(pool, _)| pool)
            .filter(|pool| pool.as_str() != rtdb_identity::CONTROL_POOL)
            .collect();

        // Witness X-7 keeper time from up to MAX_FORK_TIME_PROBES_PER_STEP live data pools using
        // a bounded per-pool probe budget and rotating start offset so a dead/lost pool cannot stall
        // the step or block healthy pools behind it. Never substitute a host wall clock when no data
        // pool or keeper quorum is reachable.
        let mut witnessed_lo = None;
        if !live_pools.is_empty() {
            let start = self.reclamation_probe_offset.load(Ordering::Relaxed) % live_pools.len();
            let probe_count = live_pools.len().min(MAX_FORK_TIME_PROBES_PER_STEP);
            let mut next_offset = start;
            for step in 0..probe_count {
                let idx = (start + step) % live_pools.len();
                let pool = &live_pools[idx];
                let probe_budget =
                    DispatchBudget::until(tokio::time::Instant::now() + FORK_TIME_PROBE_TIMEOUT);
                if let Ok(LifecycleReadAnswer::ForkTime { lo_micros, .. }) = self
                    .dispatcher
                    .read(pool, LifecycleRead::ForkTime, probe_budget)
                    .await
                {
                    witnessed_lo = Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(
                        rtdb_value::timestamp::Timestamp(lo_micros),
                    ));
                    next_offset = idx;
                    break;
                }
                next_offset = (idx + 1) % live_pools.len();
            }
            self.reclamation_probe_offset.store(next_offset, Ordering::Relaxed);
        }

        // Re-verify leadership and active AuthorityCut incarnation after network probing so a
        // stalled former leader cannot claim tenure or advance durable floors/watermarks.
        if self.reclamation_leader_authority().await? != Some(authority) {
            return Ok(false);
        }

        let mut more = false;
        match records
            .reclaim_expired_receipt_births_owned(
                cell,
                self.instance,
                Some(authority),
                witnessed_lo,
                RECEIPT_BIRTH_SWEEP_PAGE,
                RECEIPT_BIRTH_SWEEP_DELETE_LIMIT,
                true,
            )
            .await
        {
            Ok(outcome) => {
                if outcome.fenced {
                    let still_leader = self.reclamation_leader_authority().await? == Some(authority);
                    return Ok(still_leader);
                }
                more |= outcome.more;
            }
            Err(error) => {
                tracing::debug!(
                    code = %error.code,
                    "Principal receipt birth reclamation step was deferred"
                );
                more = true;
            }
        }

        let (pools, mut next_cursor, backlog_more) = records
            .next_reclaim_pools_batch(cell, &live_pools, Some(authority), MAX_RECLAIM_POOLS_PER_STEP)
            .await?;

        let mut batch_more = false;
        let mut fenced = false;
        for pool in pools {
            if self.reclamation_leader_authority().await? != Some(authority) {
                fenced = true;
                break;
            }
            match records
                .reclaim_expired_receipts_owned(
                    cell,
                    &pool,
                    self.instance,
                    Some(authority),
                    witnessed_lo,
                    None,
                    rtdb_cell_records::timing::RETRY_FOR,
                    MAX_FUTURE_SKEW_MILLIS,
                    RECEIPT_SWEEP_PAGE,
                    RECEIPT_SWEEP_DELETE_LIMIT,
                    true,
                )
                .await
            {
                Ok(outcome) => {
                    if outcome.fenced {
                        fenced = true;
                        break;
                    }
                    if outcome.more {
                        batch_more = true;
                    }
                }
                Err(error) => {
                    tracing::debug!(
                        pool = pool.as_str(),
                        code = %error.code,
                        "Pool lifecycle receipt reclamation step was deferred"
                    );
                    batch_more = true;
                }
            }
        }

        if fenced {
            let still_leader = self.reclamation_leader_authority().await? == Some(authority);
            return Ok(still_leader);
        }

        if !next_cursor.is_wrapped() && batch_more {
            next_cursor.cycle_more = true;
        }
        if self.reclamation_leader_authority().await? != Some(authority) {
            return Ok(false);
        }
        if !records.advance_pool_backlog_cursor(cell, &next_cursor).await? {
            let still_leader = self.reclamation_leader_authority().await? == Some(authority);
            return Ok(still_leader);
        }

        Ok(more || batch_more || backlog_more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reclamation_wait_retries_promptly_after_error_while_draining_and_backs_off_when_idle() {
        assert_eq!(next_reclamation_wait(&Ok(true), false), (RECLAMATION_DRAIN_INTERVAL, true));
        assert_eq!(next_reclamation_wait(&Ok(false), true), (RECLAMATION_IDLE_INTERVAL, false));
        let deferred = Err(Anomaly::from_code(rtdb_store::errors::STORE, "transient"));
        assert_eq!(next_reclamation_wait(&deferred, true), (RECLAMATION_ERROR_RETRY_INTERVAL, true));
        assert_eq!(next_reclamation_wait(&deferred, false), (RECLAMATION_IDLE_INTERVAL, false));
    }
}
