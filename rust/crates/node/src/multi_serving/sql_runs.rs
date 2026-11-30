use std::sync::Arc;

use rtdb_db::{SqlCheckpoint, SqlRunView};
use rtdb_format::journal::ObjectId;
use rtdb_index::Snapshot;
use rtdb_storage::cache::BufferPool;
use rtdb_types::{AnomalyKind, MemoryBudget, Result};
use tokio::sync::{Mutex, OnceCell};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct SqlRuns {
    current: Mutex<Option<(ObjectId, Arc<OnceCell<Option<SqlRunView>>>)>>,
}

impl SqlRuns {
    pub async fn open(
        &self, checkpoint: &SqlCheckpoint, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Option<(Snapshot, Arc<BufferPool>)>> {
        let manifest = checkpoint.source.manifest();
        let entry = {
            let mut current = self.current.lock().await;
            match current.as_ref() {
                Some((previous, entry)) if *previous == manifest => Arc::clone(entry),
                Some((previous, _)) if (previous.epoch, previous.seq) > (manifest.epoch, manifest.seq) => Arc::new(OnceCell::new()),
                _ => {
                    let entry = Arc::new(OnceCell::new());
                    *current = Some((manifest, Arc::clone(&entry)));
                    entry
                }
            }
        };
        let mounted = entry.get_or_try_init(|| checkpoint.source.open(checkpoint.cut, memory)).await;
        match mounted {
            Ok(mounted) => Ok(mounted.as_ref().map(|mounted| (mounted.base.clone(), Arc::clone(&mounted.storage)))),
            Err(error) if !cancellation.is_cancelled() && error.is(AnomalyKind::ResourceExhausted) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn invalidate(&self) {
        self.current.lock().await.take();
    }
}
