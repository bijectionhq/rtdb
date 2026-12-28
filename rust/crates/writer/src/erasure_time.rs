//! A fresh lower bound from the scoped log judges each pass of the removal job.
use std::sync::Arc;
use rtdb_log::RtdbLog;
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

pub struct ErasureTime(pub Arc<dyn RtdbLog>);

#[async_trait::async_trait]
impl rtdb_maintenance::jobs::ErasureTime for ErasureTime {
    async fn witnessed_lower(&self, db: Uuid) -> Option<Timestamp> {
        match self.0.trusted_time().await {
            Ok(time) => Some(time.timestamp()),
            Err(reason) => {
                tracing::debug!(database = %db, ?reason, "No trusted lower bound for removal this pass");
                None
            }
        }
    }
}
