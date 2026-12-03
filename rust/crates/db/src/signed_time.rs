use async_trait::async_trait;
use rtdb_types::{Result, Timestamp};

/// A time interval the keepers signed: the true time of the stamp lies within `[lower, upper]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedTime {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

/// Signed time, each stamp over a fresh challenge (`Keepers::stamp`).
#[async_trait]
pub trait StampSource: Send + Sync {
    async fn stamp(&self) -> Result<SignedTime>;
}
