//! Exact-basis replica read port for `rtdb.v1` queries against warm replicas.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::{read_progress::InflightBasis, read_tokens::ReadTokens};
use rtdb_session::{QueryFiles, QueryView, cut::QuerySource, serving::Attachment};
use rtdb_value::error::Result;
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[async_trait::async_trait]
pub trait ExactReplicaRead: Send + Sync {
    fn database_id(&self) -> [u8; 16];
    fn read_tokens(&self) -> ReadTokens;

    async fn open(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryView>;

    async fn check_read_delivery(
        &self, generation: Option<u64>, cancellation: &CancellationToken,
    ) -> Result<()>;

    async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()>;
}

#[async_trait::async_trait]
impl ExactReplicaRead for Attachment {
    fn database_id(&self) -> [u8; 16] { Attachment::database_id(self) }

    fn read_tokens(&self) -> ReadTokens { Attachment::read_tokens(self) }

    async fn open(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryView> {
        self.query().open(source, false, now, cancellation).await
    }

    async fn check_read_delivery(
        &self, generation: Option<u64>, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.query().check_read_delivery(generation, cancellation).await
    }

    async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()> {
        self.query().check_erased_since(basis, cancellation).await
    }
}

/// Passive handle to an enrolled warm replica serving exact-basis reads outside the writer catalog.
#[derive(Clone)]
pub struct ExactReplicaAttachment {
    pub database: String,
    pub installation: Uuid,
    pub instance: Uuid,
    pub read: Arc<dyn ExactReplicaRead>,
    pub files: QueryFiles,
    pub memory: Arc<MemoryBudget>,
    pub cpu: Option<rtdb_session::ReadCpuAllowance>,
}

pub trait ExactReplicaResolver: std::fmt::Debug + Send + Sync {
    fn resolve(&self, database: &str, installation: Uuid, instance: Uuid) -> Option<ExactReplicaAttachment>;
}
