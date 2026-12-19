use std::future::Future;

use rtdb_database::read_progress::AppliedProgress;
use logkeeper_contract::effects::Monotonic;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Waits for the held attachment to apply the requested system time.
pub async fn await_applied_time<Time>(
    watch: impl Future<Output = AppliedProgress>, mut applied_time: impl FnMut() -> Time,
    time: Timestamp, deadline: Instant, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    cancelled: impl FnOnce() -> Anomaly,
) -> Result<()>
where
    Time: Future<Output = Result<Option<Timestamp>>>,
{
    let wait = async {
        let mut applied = watch.await;
        loop {
            applied.mark_seen();
            if applied_time().await?.map_or(time == Timestamp::MIN, |applied| applied >= time) { return Ok(()); }
            if tokio::time::Instant::from_std(monotonic.now().into_std()) >= deadline {
                return Err(Anomaly::from_code(crate::errors::AWAIT_TX_TIMEOUT, "Timed out awaiting indexed progress"));
            }
            applied.changed(deadline).await?;
        }
    };
    cancellation.run_until_cancelled(wait).await.ok_or_else(cancelled)?
}
