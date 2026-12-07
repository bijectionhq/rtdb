use std::sync::Arc;

use rtdb_observe::ExecutionObserver;
use rtdb_sql::PreparedDml;
use rtdb_tx::scheduled_operation::ScheduledOperation;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};
use tokio_util::sync::CancellationToken;

use rtdb_auth::SessionIdentity;
use crate::connection::{NativeSession, NativeSessionBackend, SessionCapture, TransactionWrite};

/// Connects a wire listener to the host's session backend and attachment catalog.
#[async_trait::async_trait]
pub trait NativeSessionHost: Clone + Send + Sync + 'static {
    type Attachment: Send + Sync + 'static;
    type Capture: SessionCapture;
    type Backend: NativeSessionBackend<
        Attachment = Self::Attachment,
        Capture = Self::Capture,
        Write: TransactionWrite<Self::Capture, Operation = ScheduledOperation<PreparedDml>>,
    >;

    fn attachment(&self, database: &str) -> Result<Arc<Self::Attachment>>;
    fn database_id(&self, database: &str) -> Result<[u8; 16]>;
    fn open_session(&self, database: &str, identity: Arc<dyn SessionIdentity>) -> Result<NativeSession<Self::Backend>>;
    async fn reopen_settled(&self, database: &str);

    fn memory(&self) -> &Arc<MemoryBudget>;
    fn query_memory(&self) -> Arc<MemoryBudget>;
    fn cancellation(&self) -> &CancellationToken;
    fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic>;
    fn wall_now(&self) -> rtdb_value::timestamp::Timestamp;
    fn execution_observer(&self) -> Option<Arc<dyn ExecutionObserver>>;
}
