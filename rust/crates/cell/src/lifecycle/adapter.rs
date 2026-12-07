use async_trait::async_trait;
use rtdb_value::coord::TimedCut as Cut;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_tx::adapter_erase::{EraseRows, ErasedRows}};
use tokio_util::sync::CancellationToken;

/// The attachment operations that maintain an adapter feed and its protected rows.
#[async_trait]
pub trait AdapterLifecycle: Send + Sync {
    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<Cut>;

    /// Release a feed pin by its scoped name. Releasing an absent pin succeeds.
    async fn release_pin(&self, name: String, cancellation: &CancellationToken) -> Result<()>;

    /// The adapter's erase, through the database's one erase entry point.
    async fn erase_rows(&self, request: EraseRows, cancellation: &CancellationToken) -> Result<ErasedRows>;
}
