use std::{future::Future, sync::Arc};

use rtdb_fold::HeadState;
use rtdb_cell::read_files::DatabaseFiles;
use rtdb_cell::read_progress::AppliedProgress;
use rtdb_types::applied_cut::RestoreMark;
use rtdb_types::store::read::KeyRange;
use rtdb_fold::store::store_watch_window;
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result, rtdb_v1::Basis};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use rtdb_cell::store_reads::{StoreTouches, require_store_closure_ready, require_unlabelled_store, store_touches};

pub struct StoreWatch {
    pub ranges: Vec<KeyRange>,
    pub after: Basis,
    pub deadline: Instant,
}

#[derive(Debug)]
pub struct StoreWatchResult {
    pub touched: Option<Basis>,
    pub through: Basis,
    pub matched_ranges: Vec<usize>,
    /// The restore the watch's cursor crosses, reported ahead of any touch: every version after its cap up to its
    /// record reads as never written. A cursor at the cap watches on without a rebuild.
    pub restored: Option<RestoreMark>,
}

impl StoreWatch {
    pub async fn poll_attachment<Head>(
        &self, applied: impl Future<Output = AppliedProgress>, mut current_head: impl FnMut() -> Head,
        now: impl Fn() -> Instant, interrupted: impl FnOnce() -> Anomaly,
        storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, database_id: [u8; 16], cancellation: &CancellationToken,
    ) -> Result<StoreWatchResult>
    where
        Head: Future<Output = Result<HeadState>>,
    {
        cancellation.run_until_cancelled(async {
            let mut applied = applied.await;
            loop {
                applied.mark_seen();
                let head = current_head().await?;
                require_unlabelled_store(&head)?;
                let floor = Basis::new(database_id, head.meta.store().history_floor());
                let through = head.cut().basis;
                require_store_closure_ready(&head, storage, &self.ranges, self.after).await?;
                let touches = store_touches(&head, storage, memory, self.after, through).await?;
                let result = self.inspect_page(&touches, floor)?;
                if Self::answers(&result) || now() >= self.deadline {
                    return Ok(result);
                }
                drop(head);
                applied.changed(self.deadline).await?;
            }
        }).await.ok_or_else(interrupted)?
    }

    fn inspect(&self, touches: &StoreTouches, floor: Basis, through: Basis) -> Result<StoreWatchResult> {
        if floor.database_id() != through.database_id() {
            return Err(Anomaly::fault("rtdb.store/watch-cut", "The Store watch floor belongs to another database id"));
        }
        let after = self.after.position();
        let same_database_id = self.after.database_id() == through.database_id();
        match store_watch_window::cursor(same_database_id, after, floor.position(), through.position()) {
            store_watch_window::Cursor::Expired => {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The Store watch cursor is below the retained floor"));
            }
            store_watch_window::Cursor::Ahead => {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead", "The requested basis has not applied"));
            }
            store_watch_window::Cursor::Retained => (),
        }
        let Some(touch) = touches.first_touch(&self.ranges, after)? else {
            return Ok(StoreWatchResult { touched: None, through, matched_ranges: Vec::new(), restored: None });
        };
        if !store_watch_window::admits_touch(after, through.position(), touch.position) {
            return Err(Anomaly::fault("rtdb.store/watch-cut", "The Store watch touch is outside the inspected history"));
        }
        let touched = Basis::new(through.database_id(), touch.position);
        Ok(StoreWatchResult { touched: Some(touched), through: touched, matched_ranges: touch.matched_ranges, restored: None })
    }

    /// The watch over one feed page: what [`StoreWatch::inspect`] finds in it, carrying the page's restore marker.
    fn inspect_page(&self, touches: &StoreTouches, floor: Basis) -> Result<StoreWatchResult> {
        let result = self.inspect(touches, floor, touches.through)?;
        Ok(StoreWatchResult { restored: touches.restored, ..result })
    }

    /// Whether the watch answers now rather than wait for another applied batch.
    fn answers(result: &StoreWatchResult) -> bool {
        result.touched.is_some() || result.restored.is_some()
    }
}

#[test]
fn store_watch_rejects_an_expired_cursor_and_a_touch_past_the_head() {
    let database_id = [1; 16];
    let watch = StoreWatch {
        ranges: vec![KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }],
        after: Basis::new(database_id, 7),
        deadline: Instant::now(),
    };
    let head = Basis::new(database_id, 9);
    let cut = rtdb_types::applied_cut::Cut { basis: Basis::new(database_id, 10), system_time: rtdb_types::Timestamp(0) };
    let watches = rtdb_cell::store_reads::store_touches_from_batches(&[
        rtdb_cell::retained_batches::AppliedBatch {
            cut, previous: cut,
            writes: vec![rtdb_cell::retained_batches::BatchWrite {
                table: rtdb_fold::meta::store_rows::store_table(),
                id: rtdb_types::EntityId::Binary(b"a".to_vec()),
                event: rtdb_format::data::StoredEvent {
                    iid: rtdb_types::Iid::MIN, entity_key: None, position: None, origin: None,
                    system_from: cut.system_time, valid_time: rtdb_types::Interval::ALL, commit_position: 0,
                    operation: rtdb_format::data::StoredOperation::Delete, recency: None,
                },
            }],
        }
    ], cut.basis, None);
    let expired = watch.inspect(&watches, Basis::new(database_id, 8), head).unwrap_err();
    assert_eq!(expired.category, AnomalyCategory::NotFound);
    let invalid = watch.inspect(&watches, watch.after, head).unwrap_err();
    assert_eq!(invalid.category, AnomalyCategory::Fault);
    let result = watch.inspect(&watches, watch.after, Basis::new(database_id, 10)).unwrap();
    assert_eq!(result.touched, Some(Basis::new(database_id, 10)));
    assert_eq!(result.matched_ranges, vec![0]);
}
