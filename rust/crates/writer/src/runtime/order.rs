//! Ordered operations for seals on the seated stream.

use async_trait::async_trait;
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_tx::transact::Receipt;
use rtdb_value::error::Result;

/// The base seal operations used by an ordered runtime.
#[async_trait]
pub trait ExactStream: Send + Sync {
    async fn apply_through(&mut self, position: u64) -> Result<()>;
    async fn aligned_exact(&self, receipt: &Receipt) -> Result<Option<SealedFrame>>;
}
