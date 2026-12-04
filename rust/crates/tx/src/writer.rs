use async_trait::async_trait;
use rtdb_types::{Anomaly, Result, Timestamp};

use crate::{UserMetadata, resolver::OpenTransaction};

pub struct WriterPublication<'a> {
    pub clock: &'a (dyn Fn() -> Timestamp + Send + Sync),
    pub maximum_inline_bytes: Option<usize>,
    pub maximum_timed_original_bytes: Option<usize>,
}

#[async_trait]
pub trait TransactionWriter: Send {
    async fn write(&mut self, transaction: &mut OpenTransaction<'_>) -> Result<WriterResult>;
}
pub enum WriterResult { Committed { user_metadata: Option<UserMetadata> }, Aborted { error: Anomaly, user_metadata: Option<UserMetadata> } }
