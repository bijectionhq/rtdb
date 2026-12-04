//! A written database's external source: its driver reads upstream and the writer ingests each batch
//! (`dev/doc/multi-external-sources.md`).

use std::{sync::Arc, time::Duration};

use rtdb_db::{IngestPort, MultiDatabase, SourceFactory};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const RETRY_AFTER: Duration = Duration::from_secs(1);
const RETRY_AT_MOST: Duration = Duration::from_secs(60);

/// Runs the source bound at `bound_at` until `cancellation` fires or the binding is no longer the running one. A driver
/// that fails is reopened from the database's cursor after a backoff, so what it had read and not ingested is read again.
pub(super) async fn run(
    db_id: Uuid, factory: Arc<dyn SourceFactory>, bound_at: u64, database: Arc<Mutex<MultiDatabase>>,
    port: Arc<dyn IngestPort>, cancellation: CancellationToken,
) {
    let mut backoff = RETRY_AFTER;
    loop {
        let Some((binding, start)) = database.lock().await.source_start() else { return };
        if start.bound_at != bound_at {
            return;
        }
        let run = async {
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
