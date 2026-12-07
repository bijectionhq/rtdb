use async_trait::async_trait;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::{error::Result, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

/// Where an erase a typed submit recorded stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErasureState {
    /// Masked at commit at `erased`; its physical purge is owed by `erase_by`.
    Pending { erased: Cut, erase_by: Timestamp },
    /// The database's erase job covered the erase at `erased`, as observed at `observed`.
    Purged { erased: Cut, observed: Timestamp },
}

/// The attachment operations that maintain an adapter feed and its erases.
#[async_trait]
pub trait AdapterLifecycle: Send + Sync {
    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<Cut>;

    /// Release a feed pin by its scoped name. Releasing an absent pin succeeds.
    async fn release_pin(&self, name: String, cancellation: &CancellationToken) -> Result<()>;

    /// The state of the erase the batch at `position` recorded; a position not yet applied is refused not found.
    async fn erase_status(&self, position: u64, cancellation: &CancellationToken) -> Result<ErasureState>;
}
