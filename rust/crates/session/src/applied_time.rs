use std::future::Future;

use rtdb_cell::database_handle::read_progress::AppliedProgress;
use rtdb_effects::Monotonic;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Waits for the held attachment to apply the requested system time.
pub async fn await_applied_time<Time>(
    watch: impl Future<Output = AppliedProgress>, mut applied_time: impl FnMut() -> Time,
    time: Timestamp, deadline: Instant, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    cancelled: impl FnOnce() -> Anomaly,
) -> Result<()>
where
    Time: Future<Output = Result<Timestamp>>,
{
    let wait = async {
        let mut applied = watch.await;
        loop {
            applied.mark_seen();
            if applied_time().await? >= time { return Ok(()); }
            if monotonic.now().into_tokio() >= deadline {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.session/await-tx-timeout", "Timed out awaiting indexed progress"));
            }
            applied.changed(deadline).await?;
        }
    };
    cancellation.run_until_cancelled(wait).await.ok_or_else(cancelled)?
}
