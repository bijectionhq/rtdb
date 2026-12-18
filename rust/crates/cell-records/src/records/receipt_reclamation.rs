//! Bounded, restartable reclamation of pool-scoped `ControlFamily::Receipt` records behind the
//! monotone `ControlFamily::ReceiptWatermark` floor, preserving every unfinished, move-referenced,
//! or active-fork receipt.

use std::collections::BTreeSet;

use rtdb_store::register::{DeleteSendOutcome, DeleteSettlement};
use rtdb_value::{error::{Anomaly, Result}, lapse::WitnessedLower};

use super::routes::RouteState;
use super::{Cell, ControlFamily, ControlRecords, Duration, ForkDisposition, LifecycleOutcome, Pool};

/// Upper bound on pool lifecycle receipt keys listed or deleted in a single reclamation step.
pub const MAX_RECEIPT_RECLAIM_PAGE: usize = 256;

/// Result of one bounded pool `ControlFamily::Receipt` reclamation step.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReceiptReclaimOutcome {
    pub deleted: usize,
    pub scanned: usize,
    /// Exclusive key cursor to resume from when `more` is true; `None` once the expired prefix is drained.
    pub next_cursor: Option<String>,
    /// True if more expired receipts may remain in this pool.
    pub more: bool,
    /// True if `ReceiptWatermark` changed concurrently before a delete, fencing this pass cleanly.
    pub fenced: bool,
}

impl ControlRecords {
    /// Lists up to `limit` draining or closed route pools in `cell` via bounded `list_page` calls so
    /// even pools whose last data node has departed still drain expired receipts behind their watermark.
    pub async fn closed_or_draining_pools(&self, cell: &Cell, limit: usize) -> Result<Vec<Pool>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut pools = BTreeSet::new();
        for family in [ControlFamily::RoutePoolDrain, ControlFamily::RoutePoolClosure] {
            let prefix = family.prefix(cell.as_str(), &[])?;
            let keys = self.store().list(prefix.as_str(), None, limit).await?;
            for key in keys {
                if let Some(name) = key.strip_prefix(prefix.as_str())
                    && !name.is_empty()
                    && !name.contains('/')
                {
                    pools.insert(Pool::new(name));
                    if pools.len() >= limit {
                        return Ok(pools.into_iter().collect());
                    }
                }
            }
        }
        Ok(pools.into_iter().collect())
    }

    /// Advances `pool`'s monotone `ReceiptWatermark` (when `witnessed_lo` yields a non-negative
    /// cutoff under `retry_for` + `max_future_skew_millis`) and deletes up to `delete_limit` expired,
    /// settled, unreferenced `ControlFamily::Receipt` rows within a single bounded `list_page` scan.
    ///
    /// Never uses a raw keeper reading or host wall clock: `witnessed_lo` must be a widened-once
    /// X-7 [`WitnessedLower`] (`earliest_end_us <= t_end`). Never deletes unfinished receipts
    /// (`outcome.is_none()`), receipts referenced by an active `RouteState::Moving`, or receipts for
    /// an attaching/discarding fork. Every delete re-verifies the durable `ReceiptWatermark` row's
    /// `(tag, write_id, value)` and settles through [`Register::prepare_delete`].
    #[allow(clippy::too_many_arguments)]
    pub async fn reclaim_expired_receipts_page(
        &self,
        cell: &Cell,
        pool: &Pool,
        witnessed_lo: Option<WitnessedLower>,
        retry_for: Duration,
        max_future_skew_millis: i64,
        after: Option<&str>,
        page_limit: usize,
        delete_limit: usize,
    ) -> Result<ReceiptReclaimOutcome> {
        let page_limit = page_limit.min(MAX_RECEIPT_RECLAIM_PAGE);
        let delete_limit = delete_limit.min(MAX_RECEIPT_RECLAIM_PAGE);
        if page_limit == 0 || delete_limit == 0 {
            return Ok(ReceiptReclaimOutcome::default());
        }

        if let Some(lo) = witnessed_lo {
            let safe_lower_millis = lo.as_micros().div_euclid(1_000);
            let cutoff = crate::timing::receipt_watermark_cutoff(safe_lower_millis, retry_for, max_future_skew_millis);
            if cutoff >= 0 {
                let _ = self.advance_receipt_watermark(pool, cutoff).await?;
            }
        }

        let wm_key = self.receipt_watermark_key(pool)?;
        let Some(watermark) = self.receipt_watermarks().read_identified(&wm_key).await? else {
            return Ok(ReceiptReclaimOutcome::default());
        };

        let prefix = ControlFamily::Receipt.prefix(pool.as_str(), &[])?;
        let receipts = self.receipts();
        let page = receipts.list_page(&prefix, after, page_limit).await?;

        let mut deleted = 0usize;
        let mut scanned = 0usize;
        let mut last_processed: Option<String> = None;
        let mut reached_watermark = false;
        let mut stopped_early = false;

        for full in &page {
            if let Some(prev_cursor) = after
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
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let mut parts = rest.split('/');
            let (Some(issued_str), Some(principal), Some(key_part), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let Ok(key_issued_millis) = issued_str.parse::<i64>() else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            // Keys are ordered by 20-digit zero-padded issued_at_millis; stop once above watermark.
            if key_issued_millis > watermark.value {
                reached_watermark = true;
                break;
            }
            if deleted >= delete_limit {
                stopped_early = true;
                break;
            }
            let Ok(reg_key) = ControlFamily::Receipt.key(pool.as_str(), &[issued_str, principal, key_part]) else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let Some(observed) = receipts.read_identified(&reg_key).await? else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };

            // Preserve any unexpired, unfinished, or live-referenced receipt.
            if observed.value.issued_at_millis > watermark.value
                || observed.value.outcome.is_none()
                || observed.value.fork_expires_at.is_some_and(|exp| exp > watermark.value)
            {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }
            if let Some(db) = observed.value.planned {
                let route_key = self.route_key(cell, db)?;
                if self.routes().read(&route_key).await?.is_some_and(|slot| {
                    matches!(slot.value.state(), RouteState::Moving { .. })
                }) {
                    last_processed = Some(full.clone());
                    scanned += 1;
                    continue;
                }
            }
            if let Some(LifecycleOutcome::Forked { child, .. }) = &observed.value.outcome
                && self.fork_disposition(pool, *child).await?.is_some_and(|disp| {
                    matches!(
                        disp.value,
                        ForkDisposition::Attaching { .. } | ForkDisposition::Discarding { .. }
                    )
                })
            {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }

            // Re-verify durable ReceiptWatermark row (tag + WriteId + value) before deleting.
            let Some(current_wm) = self.receipt_watermarks().read_identified(&wm_key).await? else {
                return Ok(ReceiptReclaimOutcome {
                    deleted,
                    scanned,
                    next_cursor: last_processed.or_else(|| after.map(str::to_owned)),
                    more: true,
                    fenced: true,
                });
            };
            if current_wm.tag != watermark.tag
                || current_wm.write != watermark.write
                || current_wm.value < observed.value.issued_at_millis
            {
                return Ok(ReceiptReclaimOutcome {
                    deleted,
                    scanned,
                    next_cursor: last_processed.or_else(|| after.map(str::to_owned)),
                    more: true,
                    fenced: true,
                });
            }

            let mut delete = receipts.prepare_delete(&reg_key, &observed)?;
            match receipts.send_delete(&mut delete).await? {
                DeleteSendOutcome::Deleted => deleted += 1,
                DeleteSendOutcome::Absent => {}
                DeleteSendOutcome::Conflict => {
                    stopped_early = true;
                    break;
                }
                DeleteSendOutcome::Unknown => match receipts.settle_delete(&delete).await? {
                    DeleteSettlement::Absent => deleted += 1,
                    DeleteSettlement::Pending(_) | DeleteSettlement::Superseded(_) => {
                        stopped_early = true;
                        break;
                    }
                },
            }
            last_processed = Some(full.clone());
            scanned += 1;
        }

        let done = reached_watermark || (!stopped_early && page.len() < page_limit);
        let next_cursor = if done {
            None
        } else {
            last_processed.or_else(|| after.map(str::to_owned))
        };
        Ok(ReceiptReclaimOutcome {
            deleted,
            scanned,
            next_cursor,
            more: !done,
            fenced: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::register::{Db, RegisterStore};
    use uuid::Uuid;

    use crate::records::{ReceiptRecord, Relocation, MoveAdmission};
    use crate::standing::ReceiptKey;
    use crate::timing::{RETRY_FOR, millis};

    use super::*;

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

        // Advance watermark to 5_000 via keeper-witnessed lower bound = 5_000 + RETRY_FOR + skew.
        let skew_ms = 60_000;
        let safe_lower_ms = 5_000 + millis(RETRY_FOR) + skew_ms;
        let witnessed_lo = WitnessedLower::from_persisted_widened(
            rtdb_value::timestamp::Timestamp(safe_lower_ms * 1_000),
        );
        let out = records
            .reclaim_expired_receipts_page(&cell, &pool, Some(witnessed_lo), RETRY_FOR, skew_ms, None, 64, 64)
            .await
            .unwrap();
        assert!(!out.fenced);
        assert!(!out.more);
        assert_eq!(out.deleted, 1);

        assert!(records.receipts().read(&records.receipt_key(&pool, &k_done).unwrap()).await.unwrap().is_none());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_unfinished).unwrap()).await.unwrap().is_some());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_moving).unwrap()).await.unwrap().is_some());
        assert!(records.receipts().read(&records.receipt_key(&pool, &k_fresh).unwrap()).await.unwrap().is_some());
    }
}
