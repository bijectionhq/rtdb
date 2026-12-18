//! Cell-level bounded, restartable reclamation Active Object owned by [`ControlPlane`].
//!
//! Ensures cleanup progresses even when the last database, writer, fork, or installation has
//! disappeared:
//! - Advances `PrincipalReceiptBirthFloor` strictly from X-7 keeper-witnessed lower bounds
//!   (never a host wall clock) obtained from any live data-pool node, and drains expired bounded
//!   `PrincipalReceiptBirth` rows in bounded, cursor-paginated, tenure-fenced passes.
//! - Even if no data-pool node is reachable, continues draining any remaining durable cursor
//!   behind an already-persisted `PrincipalReceiptBirthFloor`.
//! - Advances per-pool `ReceiptWatermark` behind `receipt_watermark_cutoff` from the same X-7
//!   keeper-witnessed lower bound and reclaims settled, unreferenced `ControlFamily::Receipt`
//!   rows across live, draining, and closed pools.

use std::collections::BTreeMap;

use tokio_util::sync::CancellationToken;

use super::*;

const RECLAMATION_IDLE_INTERVAL: Duration = Duration::from_secs(30);
const RECLAMATION_DRAIN_INTERVAL: Duration = Duration::from_secs(1);
const RECEIPT_BIRTH_SWEEP_PAGE: usize = 128;
const RECEIPT_BIRTH_SWEEP_DELETE_LIMIT: usize = 64;
const RECEIPT_SWEEP_PAGE: usize = 128;
const RECEIPT_SWEEP_DELETE_LIMIT: usize = 64;
const MAX_RECLAIM_POOLS: usize = 128;

impl ControlPlane {
    /// Active Object driving bounded, restartable cell-level reclamation on Control.
    pub async fn run_reclamation(&self, cancellation: CancellationToken) {
        let mut receipt_cursors = BTreeMap::new();
        cancellation.run_until_cancelled(async {
            loop {
                let more = match self.reclaim_cell_step(&mut receipt_cursors).await {
                    Ok(more) => more,
                    Err(error) => {
                        tracing::debug!(code = %error.code, "Cell reclamation step was deferred");
                        false
                    }
                };
                let wait = if more { RECLAMATION_DRAIN_INTERVAL } else { RECLAMATION_IDLE_INTERVAL };
                tokio::time::sleep(wait).await;
            }
        }).await;
    }

    /// Executes one bounded, restartable cell-level reclamation step under Control ranked leadership.
    ///
    /// Returns `Ok(true)` when additional bounded pages remain and the caller should schedule a
    /// prompt follow-up step, or `Ok(false)` when idle or not currently the ranked reclamation leader.
    pub async fn reclaim_cell_step(&self, receipt_cursors: &mut BTreeMap<Pool, String>) -> Result<bool> {
        let cell = self.desk.cell();
        let records = self.desk.records();
        if records.require_active_authority_cut(cell).await.is_err() {
            return Ok(false);
        }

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
            return Ok(false);
        }

        let live_pools: Vec<Pool> = self
            .membership()
            .pool_views()
            .into_iter()
            .map(|(pool, _)| pool)
            .filter(|pool| pool.as_str() != rtdb_identity::CONTROL_POOL)
            .collect();

        // Witness X-7 keeper time from any live data pool (works with zero databases/writers/forks).
        // Never substitute a host wall clock when no data pool or keeper quorum is reachable.
        let mut witnessed_lo = None;
        for pool in &live_pools {
            if let Ok(LifecycleReadAnswer::ForkTime { lo_micros, .. }) = self
                .dispatcher
                .read(pool, LifecycleRead::ForkTime, DispatchBudget::standard())
                .await
            {
                witnessed_lo = Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(
                    rtdb_value::timestamp::Timestamp(lo_micros),
                ));
                break;
            }
        }

        let birth_outcome = records
            .reclaim_expired_receipt_births_owned(
                cell,
                self.instance,
                witnessed_lo,
                RECEIPT_BIRTH_SWEEP_PAGE,
                RECEIPT_BIRTH_SWEEP_DELETE_LIMIT,
                true,
            )
            .await?;

        let mut pools: BTreeSet<Pool> = live_pools.into_iter().collect();
        if let Ok(retired) = records.closed_or_draining_pools(cell, MAX_RECLAIM_POOLS).await {
            for pool in retired {
                if pools.len() >= MAX_RECLAIM_POOLS {
                    break;
                }
                pools.insert(pool);
            }
        }
        receipt_cursors.retain(|pool, _| pools.contains(pool));

        let mut more = birth_outcome.more;
        for pool in pools {
            let after = receipt_cursors.get(&pool).map(String::as_str);
            match records
                .reclaim_expired_receipts_page(
                    cell,
                    &pool,
                    witnessed_lo,
                    rtdb_cell_records::timing::RETRY_FOR,
                    MAX_FUTURE_SKEW_MILLIS,
                    after,
                    RECEIPT_SWEEP_PAGE,
                    RECEIPT_SWEEP_DELETE_LIMIT,
                )
                .await
            {
                Ok(outcome) => {
                    match outcome.next_cursor {
                        Some(cursor) => {
                            receipt_cursors.insert(pool, cursor);
                        }
                        None => {
                            receipt_cursors.remove(&pool);
                        }
                    }
                    if outcome.more {
                        more = true;
                    }
                }
                Err(error) => {
                    tracing::debug!(
                        pool = pool.as_str(),
                        code = %error.code,
                        "Pool lifecycle receipt reclamation step was deferred"
                    );
                }
            }
        }

        Ok(more)
    }
}
