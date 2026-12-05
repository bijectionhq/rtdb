use std::{future::Future, sync::Arc};

use rtdb_cell::database_handle::read_capture::CapturedHead;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_cell::database_handle::read_progress::AppliedProgress;
use rtdb_store::read::KeyRange;
use {rtdb_value::{error::{Anomaly, Result}, position::WireBasis as Basis}, rtdb_budget::memory::MemoryBudget};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use rtdb_cell::database_handle::store_reads::{StoreWatchResult, require_store_closure_ready, require_unlabelled_store, store_touches};

pub struct StoreWatch {
    pub ranges: Vec<KeyRange>,
    pub after: Basis,
    pub deadline: Instant,
}

impl StoreWatch {
    pub async fn poll_attachment<Head>(
        &self, applied: impl Future<Output = AppliedProgress>, mut current_head: impl FnMut() -> Head,
        now: impl Fn() -> Instant, interrupted: impl FnOnce() -> Anomaly,
        storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, database_id: [u8; 16], cancellation: &CancellationToken,
    ) -> Result<StoreWatchResult>
    where
        Head: Future<Output = Result<CapturedHead>>,
    {
        cancellation.run_until_cancelled(async {
            let mut applied = applied.await;
            loop {
                applied.mark_seen();
                let head = current_head().await?;
                require_unlabelled_store(&head)?;
                let floor = Basis::new(database_id, head.store_history_floor());
                let through = head.cut().basis;
                require_store_closure_ready(&head, storage, &self.ranges, self.after).await?;
                let touches = store_touches(&head, storage, memory, self.after, through).await?;
                let result = touches.inspect_page(&self.ranges, self.after, floor)?;
                if Self::answers(&result) || now() >= self.deadline {
                    return Ok(result);
                }
                drop(head);
                applied.changed(self.deadline).await?;
            }
        }).await.ok_or_else(interrupted)?
    }

    /// Whether the watch answers now rather than wait for another applied batch.
    fn answers(result: &StoreWatchResult) -> bool {
        result.touched.is_some() || result.restored.is_some()
    }
}
