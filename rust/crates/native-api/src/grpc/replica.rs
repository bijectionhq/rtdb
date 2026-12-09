//! Exact-basis replica read port for `rtdb.v1` queries against warm replicas.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::{read_progress::InflightBasis, read_tokens::ReadTokens};
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_cell::database_handle::read_selector::ReadSelector;
use rtdb_session::{AdmittedQuery, serving::Attachment};
use rtdb_value::error::Result;
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[async_trait::async_trait]
pub trait ExactReplicaRead: Send + Sync {
    fn database_id(&self) -> [u8; 16];
    fn read_tokens(&self) -> ReadTokens;

    /// The read `at` admits for the statements of `sql` against `database` (Pass J §3.1 stage 1).
    async fn admit_sql(
        &self, at: ReadSelector, database: &str, sql: &str, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<AdmittedQuery>;

    async fn check_read_delivery(
        &self, generation: Option<u64>, cancellation: &CancellationToken,
    ) -> Result<()>;

    async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()>;
}

#[async_trait::async_trait]
impl ExactReplicaRead for Attachment {
    fn database_id(&self) -> [u8; 16] { Attachment::database_id(self) }

    fn read_tokens(&self) -> ReadTokens { Attachment::read_tokens(self) }

    async fn admit_sql(
        &self, at: ReadSelector, database: &str, sql: &str, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<AdmittedQuery> {
        self.query().admit_sql(at, database, sql, now, cancellation).await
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
    pub storage: DatabaseFiles,
    pub memory: Arc<MemoryBudget>,
    pub cpu: Option<rtdb_session::ReadCpuAllowance>,
}

/// The exact replicas a node enrolls: the replica serving exact reads of `database`, a database this node does not write.
pub trait ExactReplicaResolver: std::fmt::Debug + Send + Sync {
    fn resolve(&self, database: &str) -> Option<ExactReplicaAttachment>;
}
