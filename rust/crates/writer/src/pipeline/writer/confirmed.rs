//! A caller can certify a published committed prefix without inserting a barrier into the WAL queue.
//! The speculative head only supplies its revocable lifetime. No staged rows are borrowed from it.
use super::*;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_log::FreshCut;

pub(super) struct CommittedPrefix {
    stand: Arc<rtdb_log::seat::Stand>,
    through: Lsn,
    head: HeadState,
}

impl CommittedPrefix {
    pub(super) fn capture(database: &WriterCore) -> Option<Self> {
        let state = database.seat.phase.ready()?;
        if state.transactions.owed_notice().is_some() { return None; }
        let stand = database.db_log.seat()?.stand();
        let head = state.capture_basis(database.durable_transactions().ok()?.head().clone()).ok()?;
        Some(Self { stand, through: state.head, head })
    }

    fn confirms(&self, cut: FreshCut, snapshot: &PublishedSnapshot) -> bool {
        let FreshCut::Hot { segment, target, last_masking } = cut else { return false };
        let current = snapshot.seat.stand();
        self.through >= target && last_masking <= self.through && current.owns_segment(segment)
            && !self.stand.fence_seen() && !self.stand.unknown_seen()
            && !current.fence_seen() && !current.unknown_seen() && snapshot.decision.is_live()
    }
}

impl WriterHandle {
    pub(super) async fn confirmed_prefix(&self, cut: FreshCut) -> Result<Option<(HeadState, LedgerMark)>> {
        let FreshCut::Hot { segment, target, .. } = cut else { return Ok(None) };
        let mut snapshots = self.snapshot.clone();
        let snapshot = loop {
            let current = snapshots.borrow_and_update().clone();
            let Some(snapshot) = current else { return Ok(None) };
            let Some(prefix) = &snapshot.committed else { return Ok(None) };
            if prefix.confirms(cut, &snapshot) {
                break snapshot;
            }
            let stand = snapshot.seat.stand();
            let in_flight = snapshot.decision.mark.position > prefix.head.cut().basis.position();
            if !in_flight || prefix.through >= target || !stand.owns_segment(segment)
                || stand.fence_seen() || stand.unknown_seen()
                || prefix.stand.fence_seen() || prefix.stand.unknown_seen() || !snapshot.decision.is_live()
            {
                return Ok(None);
            }
            // A scheduling wait (kind (c)): it bounds how long this caller watches, and decides nothing.
            tokio::select! {
                biased;
                changed = snapshots.changed() => match changed {
                    Ok(()) => continue,
                    Err(_) => return Ok(None),
                },
                () = self.monotonic.sleep(std::time::Duration::from_millis(50)) => return Ok(None),
            }
        };
        let prefix = snapshot.committed.as_ref().expect("checked committed prefix");
        let ancestors = prefix.head.meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = rtdb_maintenance::jobs::lineage_chain(
            snapshot.domain_objects.as_ref(), Uuid::from_bytes(self.database_id), ancestors,
        ).await?;
        let Some((masks, mark)) = snapshot.erasures.confirmed_masks(&chain).await? else { return Ok(None) };
        let still_live = self.snapshot.borrow().as_ref().is_some_and(|current| {
            current.decision.mark.generation == snapshot.decision.mark.generation
                && prefix.confirms(cut, current)
        });
        if !still_live || self.input.is_closed() {
            return Ok(None);
        }
        let head = prefix.head.with_lineage_erasures(masks)
            .with_erasure_reader(Arc::clone(&snapshot.erasures), mark.clone(), snapshot.erase_ledger_bytes);
        Ok(Some((head, mark)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    #[tokio::test]
    async fn a_confirmed_prefix_covers_its_target_and_requires_a_live_stand() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
        let receipt = handle.transact(put(1, 1, "committed")).await.unwrap();
        handle.confirm_read().await.unwrap();
        let cut = handle.fresh_cut().await.unwrap();
        let FreshCut::Hot { segment, target, last_masking } = cut else { panic!("serving writer") };
        let (head, mark) = handle.confirmed_prefix(cut).await.unwrap().unwrap();
        assert_eq!(head.cut().basis, receipt.basis);
        assert_eq!(mark, handle.snapshot.borrow().as_ref().unwrap().erasures.mark());
        let ahead = FreshCut::Hot { segment, target: Lsn(target.0 + 1), last_masking };
        assert!(handle.confirmed_prefix(ahead).await.unwrap().is_none());
        let cold = FreshCut::Cold { through: target, last_masking };
        assert!(handle.confirmed_prefix(cold).await.unwrap().is_none());
        let later = handle.transact(put(2, 2, "later")).await.unwrap();
        let (covered, _) = handle.confirmed_prefix(cut).await.unwrap().unwrap();
        assert_eq!(covered.cut().basis, later.basis);
        let masks = handle.read_masks().await.unwrap();
        assert!(masks.unresolved().is_empty());
        handle.shutdown().await.unwrap();
        assert!(handle.confirmed_prefix(cut).await.unwrap().is_none());
        assert!(handle.read_masks().await.unwrap().unresolved().is_empty());
    }

    fn withdraw_probe(handle: &WriterHandle) {
        *handle.fresh.lock().unwrap() = None;
    }

    /// Answers `read` with the fresh probe withdrawn, so only a lease confirmation can answer it, renewing the head lease
    /// with a write before each attempt and retrying only an attempt whose lease lapsed under load.
    async fn under_lease<T>(
        handle: &WriterHandle, keys: std::ops::RangeInclusive<u8>, mut read: impl FnMut(&WriterHandle) -> futures::future::BoxFuture<'_, Result<T>>,
    ) -> (Receipt, T) {
        for key in keys {
            let receipt = handle.transact(put(key, i64::from(key), "renews the lease")).await.unwrap();
            withdraw_probe(handle);
            match read(handle).await {
                Ok(answer) => return (receipt, answer),
                Err(error) if error.code == crate::errors::FRESH_UNPROBED && !handle.holds_head_lease() => continue,
                Err(error) => panic!("a leased read failed: {error:?}"),
            }
        }
        panic!("the head lease never held through a read")
    }

    #[tokio::test]
    async fn a_leased_writer_confirms_linearizable_reads_without_a_fresh_round() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);

        let (receipt, position) = under_lease(&handle, 1..=20, |handle| Box::pin(handle.confirm_read())).await;
        assert!(position.0 >= receipt.basis.position());
        let (receipt, index) = under_lease(&handle, 21..=40, |handle| Box::pin(handle.certify_read_index(None))).await;
        assert!(index.basis().order(receipt.basis).is_some_and(|order| order.is_ge()));
        let (receipt, head) = under_lease(&handle, 41..=60, |handle| Box::pin(handle.confirmed_head())).await;
        assert_eq!(head.cut().basis, receipt.basis);
    }

    #[tokio::test]
    async fn a_lapsed_lease_confirms_linearizable_reads_through_a_fresh_round() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
        let receipt = handle.transact(put(1, 1, "committed")).await.unwrap();
        for _ in 0..20 {
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            if handle.holds_head_lease() { continue }
            assert!(handle.confirm_read().await.unwrap().0 >= receipt.basis.position());
            assert_eq!(handle.confirmed_head().await.unwrap().cut().basis, receipt.basis);
            if handle.holds_head_lease() { continue }
            withdraw_probe(&handle);
            if let Err(error) = handle.confirm_read().await {
                return assert_eq!(error.code, crate::errors::FRESH_UNPROBED);
            }
        }
        panic!("the writer's own appends never let its head lease lapse")
    }
}
