use std::sync::Arc;

use rtdb_database::{DatabaseHandle, read_progress::InflightBasis};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

/// The delivery guard of a statement over a cut view. The view never advances, so each delivery asks the database's
/// erase ledgers what followed the capture. The caller's authority is re-admitted beside it, by whoever delivers.
pub struct ViewedQueryDelivery {
    source: Arc<DatabaseHandle>,
    /// The position and family closure the read was captured under.
    inflight: InflightBasis,
}

impl ViewedQueryDelivery {
    pub fn new(source: Arc<DatabaseHandle>, inflight: InflightBasis) -> Self { Self { source, inflight } }
}

#[async_trait::async_trait]
impl rtdb_query::QueryDeliveryGuard for ViewedQueryDelivery {
    async fn check(&self, _: &CancellationToken) -> Result<rtdb_domain::region_answer::RegionServed> {
        self.source.check_erased_since(&self.inflight).await
    }

    async fn still_reads(&self, lost: &rtdb_query::LostFile) -> Result<bool> {
        crate::restart::still_reads(&self.source, lost).await
    }
}
