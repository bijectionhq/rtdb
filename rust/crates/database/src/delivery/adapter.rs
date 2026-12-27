use async_trait::async_trait;
use rtdb_domain::region_answer::RegionServed;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

/// Recheck the erasure basis and serving region of the captured read.
#[async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(&self, cancellation: &CancellationToken) -> Result<RegionServed>;
}
