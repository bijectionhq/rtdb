//! Exact-basis replica read port for `rtdb.v1` queries against warm replicas.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_database::{delivery::cleared::Cleared, held_read::HeldRead, read_progress::InflightBasis};
use rtdb_adapter_feeds::read_tokens::ReadTokens;
use rtdb_adapter_feeds::read_files::DatabaseFiles;
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_session::serving::Attachment;
use rtdb_value::error::Result;
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;
pub use rtdb_session::admission::ExactReplicaTarget;

#[async_trait::async_trait]
pub trait ExactReplicaRead: Send + Sync {
    fn database_id(&self) -> [u8; 16];
    fn capability_scope(&self) -> Option<(&str, &[u8])>;
    fn read_tokens(&self) -> ReadTokens;

    /// The read `at` admits for statements (Pass J §3.1 stage 1). It carries no reader scope.
    async fn admit(&self, at: ReadSelector, now: Timestamp, cancellation: &CancellationToken) -> Result<HeldRead>;

    async fn clear_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<Cleared<()>>;
}

#[async_trait::async_trait]
impl ExactReplicaRead for Attachment {
    fn database_id(&self) -> [u8; 16] { self.placed().database_id() }

    fn capability_scope(&self) -> Option<(&str, &[u8])> { self.placed().capability_scope() }

    fn read_tokens(&self) -> ReadTokens { self.placed().read_tokens() }

    async fn admit(&self, at: ReadSelector, now: Timestamp, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.query().admit(at, now, cancellation).await
    }

    async fn clear_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<Cleared<()>> {
        self.placed().clear_erased_since(basis, cancellation).await
    }
}

/// Passive handle to an enrolled warm replica serving exact-basis reads outside the writer catalog.
#[derive(Clone)]
pub struct ExactReplicaAttachment {
    pub target: ExactReplicaTarget,
    pub read: Arc<dyn ExactReplicaRead>,
    pub storage: DatabaseFiles,
    pub memory: Arc<MemoryBudget>,
    pub cpu: Option<rtdb_session::ReadCpuAllowance>,
}

/// The node's exact replica enrollment authority.
/// A resolution verifies the name's current birth, logical pool, immutable publication audience,
/// installation and replica instance together.
pub trait ExactReplicaResolver: std::fmt::Debug + Send + Sync {
    fn resolve(&self, database: &str) -> Option<ExactReplicaAttachment>;
}
