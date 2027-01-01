//! A caller can certify a published committed prefix without inserting a barrier into the WAL queue.
//! The speculative head only supplies its revocable lifetime. No staged rows are borrowed from it.
use super::*;
use rtdb_fold_core::erasure::LedgerMark;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix_step;
use prefix_step::{Answers, Asked};

pub(super) struct CommittedPrefix {
    seat: Arc<super::super::LogSeat>,
    through: Lsn,
    head: HeadState,
}

impl CommittedPrefix {
    pub(super) fn capture(database: &WriterCore) -> Option<Self> {
        let state = database.seat.phase.ready()?;
        let through = prefix_step::captured_through(state.head.0, state.transactions.owed_notice().is_some())?;
        let seat = Arc::clone(database.db_log.seat()?);
        let head = state.capture_basis(database.durable_transactions().ok()?.head().clone()).ok()?;
        Some(Self { seat, through: Lsn(through), head })
    }

    /// Whether this prefix answers a read that must see `target` under the seat of `snapshot`. A parked database has no published prefix to ask.
    fn answers(&self, target: Lsn, snapshot: &PublishedSnapshot) -> Answers {
        let current = &snapshot.seat;
        Asked {
            through: self.through.0,
            target: target.0,
            leads: Arc::ptr_eq(&self.seat, current) && current.leads(),
            doubted: prefix_step::doubted(
                self.seat.closed(), self.seat.unsettled(), current.closed(), current.unsettled(),
            ),
            live: snapshot.decision.is_live(),
            in_flight: prefix_step::in_flight(snapshot.decision.mark.position, self.head.cut().basis.position()),
        }.answers()
    }
}

impl WriterHandle {
    pub(super) async fn confirmed_prefix(&self, target: Lsn) -> Result<Option<(HeadState, LedgerMark)>> {
        let mut snapshots = self.snapshot.clone();
        let snapshot = loop {
            let current = snapshots.borrow_and_update().clone();
            let Some(snapshot) = current else { return Ok(None) };
            let Some(prefix) = &snapshot.committed else { return Ok(None) };
            match prefix.answers(target, &snapshot) {
                Answers::Now => break snapshot,
                Answers::Later => {}
                Answers::Never => return Ok(None),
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
        let Some(prefix) = snapshot.committed.as_ref() else { return Ok(None) };
        let descent = prefix.head.meta.descent();
        let chain = rtdb_maintenance::jobs::lineage_chain(
            snapshot.domain_objects.as_ref(), Uuid::from_bytes(self.database_id), descent,
        ).await?;
        let Some(read) = snapshot.erasures.confirmed_masks(&chain).await? else { return Ok(None) };
        let answer = self.snapshot.borrow().as_ref()
            .filter(|current| current.decision.mark.generation == snapshot.decision.mark.generation)
            .map(|current| prefix.answers(target, current));
        if !prefix_step::after_masks(answer, self.input.is_closed()) {
            return Ok(None);
        }
        let head = prefix.head.with_lineage_erasures(Arc::clone(read.erasures()))
            .with_erasure_reader(Arc::clone(&snapshot.erasures), read.shared_mark());
        Ok(Some((head, read.mark().clone())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    #[tokio::test]
    async fn a_confirmed_prefix_covers_its_target_and_requires_an_open_seat() {
        // A published prefix can answer directly only while this writer holds a lease.
        let cell = Cell::with_lease(std::time::Duration::from_secs(1));
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.options.flush_max_age = std::time::Duration::from_secs(60);
        writer.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
        let handle = WriterHandle::new(writer);
        let receipt = handle.transact(put(1, 1, "committed")).await.unwrap();
        handle.confirm_read().await.unwrap();
        let end = handle.log.fresh_end().await.unwrap();
        assert!(handle.holds_lease());
        let (head, mark) = handle.confirmed_prefix(end).await.unwrap().expect("a leased prefix covering the committed end");
        assert_eq!(head.cut().basis, receipt.basis);
        assert_eq!(&mark, handle.snapshot.borrow().as_ref().unwrap().erasures.require_reading().unwrap().mark());
        assert!(handle.confirmed_prefix(Lsn(end.0 + 1)).await.unwrap().is_none());
        let later = handle.transact(put(2, 2, "later")).await.unwrap();
        let (covered, _) = handle.confirmed_prefix(end).await.unwrap().unwrap();
        assert_eq!(covered.cut().basis, later.basis);
        assert!(handle.read_masks().await.unwrap().0.unresolved().is_empty());
        handle.shutdown().await.unwrap();
        assert!(handle.confirmed_prefix(end).await.unwrap().is_none());
        assert!(handle.read_masks().await.unwrap().0.unresolved().is_empty());
    }

    #[tokio::test]
    async fn reads_confirm_at_the_last_commit_with_a_lease_and_without_one() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.options.flush_max_age = std::time::Duration::from_secs(60);
        writer.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
        let handle = WriterHandle::new(writer);
        let receipt = handle.transact(put(1, 1, "committed")).await.unwrap();
        assert!(handle.confirm_read().await.unwrap().0 >= receipt.basis.position());
        let index = handle.certify_read_index(None).await.unwrap();
        assert!(index.basis().order(receipt.basis).is_some_and(|order| order.is_ge()));
        assert_eq!(handle.confirmed_head().await.unwrap().cut().basis, receipt.basis);
        assert_eq!(handle.fresh_planned_head().await.unwrap().0.cut().basis, receipt.basis);
    }
}
