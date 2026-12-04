//! A written database's external source: its driver reads upstream and the writer ingests each batch
//! (`dev/doc/multi-external-sources.md`).

use std::{sync::Arc, time::{Duration, Instant}};

use async_trait::async_trait;
use rtdb_writer::{MultiDatabase, WritePipeline};
use rtdb_tx::external_source::{IngestBatch, IngestPort, Ingested, SourceFactories, SourceStart, unknown_source_kind};
use rtdb_index_meta::SourceCursor;
use rtdb_types::Result;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// The writer's ingest port as one running source sees it, which remembers when it last committed a batch: a database
/// whose source still commits is not idle, so it parks only once upstream has gone quiet.
pub(super) struct IngestActivity {
    clock: &'static dyn rtdb_types::HostClock,
    writes: Arc<WritePipeline>,
    committed: std::sync::Mutex<Option<Instant>>,
}

impl IngestActivity {
    pub(super) fn new(writes: Arc<WritePipeline>, clock: &'static dyn rtdb_types::HostClock) -> Arc<Self> { Arc::new(Self { writes, clock, committed: Default::default() }) }

    /// Whether no batch committed in the last `after`.
    pub(super) fn quiet_for(&self, after: Duration) -> bool {
        self.committed.lock().expect("ingest activity lock").is_none_or(|at| self.clock.runtime_now().saturating_duration_since(at) >= after)
    }
}

#[async_trait]
impl IngestPort for IngestActivity {
    async fn ingest(&self, batch: IngestBatch) -> Result<Ingested> {
        let ingested = self.writes.ingest(batch).await?;
        if matches!(ingested, Ingested::Committed { .. }) {
            *self.committed.lock().expect("ingest activity lock") = Some(self.clock.runtime_now());
        }
        Ok(ingested)
    }

    async fn restart(&self, bound_at: u64, snapshot_until: Option<SourceCursor>) -> Result<SourceStart> {
        self.writes.restart(bound_at, snapshot_until).await
    }
}

const RETRY_AFTER: Duration = Duration::from_secs(1);
const RETRY_AT_MOST: Duration = Duration::from_secs(60);

/// Runs the database's source until `cancellation` fires or it runs none. A driver that fails or returns is reopened,
/// after a backoff, under whichever binding then runs and from its cursor, so what it had read and not ingested is
/// read again, and a rebind, whether a lifecycle command's or a driver's restart, takes the new binding's settings.
pub(super) async fn run(
    db_id: Uuid, kinds: SourceFactories, database: Arc<Mutex<MultiDatabase>>, port: Arc<dyn IngestPort>,
    cancellation: CancellationToken,
) {
    let mut backoff = RETRY_AFTER;
    loop {
        let Some((binding, start)) = SourceStart::running(&database.lock().await.head().meta) else { return };
        let run = async {
            let factory = kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
            let driver = factory.open(&binding).await?;
            driver.run(start, Arc::clone(&port), cancellation.child_token()).await
        };
        let result = tokio::select! {
            result = run => result,
            () = cancellation.cancelled() => return,
        };
        let wait = match result {
            Ok(()) => {
                backoff = RETRY_AFTER;
                RETRY_AFTER
            }
            Err(error) => {
                tracing::warn!(%db_id, code = %error.code, "The source driver stopped; it reopens from the cursor");
                let wait = backoff;
                backoff = (backoff * 2).min(RETRY_AT_MOST);
                wait
            }
        };
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = cancellation.cancelled() => return,
        }
    }
}
