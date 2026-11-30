use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use rtdb_index::{LiveIndex, PreparedLiveBlock};
use rtdb_types::{BlockIndex, MemoryBudget};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub(crate) struct CheckpointPreparer {
    prepared: Option<Arc<PreparedLiveBlock>>,
    job: Option<PreparationJob>,
    last: Option<(BlockIndex, u64, Instant)>,
    memory: Arc<MemoryBudget>,
}

struct PreparationJob {
    block: BlockIndex,
    cancellation: CancellationToken,
    handle: JoinHandle<PreparedLiveBlock>,
}

impl CheckpointPreparer {
    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Self {
        let limit = (memory.limit_bytes() / 16).min(32 << 20);
        Self { prepared: None, job: None, last: None, memory: memory.scope_with_limit(limit) }
    }

    pub(crate) fn advance(&mut self, live: &Arc<LiveIndex>, rows_per_block: u64, term: &CancellationToken) {
        let block = live.block_index();
        self.harvest(block);
        let rows = live.block_row_count();
        let threshold = (rows_per_block / 2).clamp(1, 2048);
        if self.job.is_some() || rows < threshold || self.last.is_some_and(|(old, read, started)| {
            old == block && (read == rows || started.elapsed() < Duration::from_millis(25))
        }) { return; }

        let live = Arc::clone(live);
        let previous = self.prepared.as_ref().filter(|previous| previous.block_index() == block).cloned();
        let memory = Arc::clone(&self.memory);
        let cancellation = term.child_token();
        let task_cancellation = cancellation.clone();
        let handle = tokio::task::spawn_blocking(move || {
            PreparedLiveBlock::prepare(&live, previous.as_deref(), &memory, || task_cancellation.is_cancelled())
        });
        self.last = Some((block, rows, Instant::now()));
        self.job = Some(PreparationJob { block, cancellation, handle });
    }

    pub(crate) fn take(&mut self, block: BlockIndex) -> Option<Arc<PreparedLiveBlock>> {
        self.harvest(block);
        if let Some(job) = &self.job && job.block == block { job.cancellation.cancel(); }
        self.prepared.take().filter(|prepared| prepared.block_index() == block)
    }

    pub(crate) async fn close(&mut self) {
        self.prepared = None;
        if let Some(job) = self.job.take() {
            job.cancellation.cancel();
            let _ = job.handle.await;
        }
    }

    fn harvest(&mut self, block: BlockIndex) {
        if self.prepared.as_ref().is_some_and(|prepared| prepared.block_index() != block) { self.prepared = None; }
        if self.job.as_ref().is_some_and(|job| job.handle.is_finished()) {
            let job = self.job.take().expect("Finished preparation job");
            if job.block == block && !job.cancellation.is_cancelled()
                && let Some(Ok(prepared)) = job.handle.now_or_never()
            {
                self.prepared = Some(Arc::new(prepared));
            }
        }
    }
}

impl Drop for CheckpointPreparer {
    fn drop(&mut self) {
        if let Some(job) = &self.job {
            job.cancellation.cancel();
            job.handle.abort();
        }
    }
}
