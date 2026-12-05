use std::future::Future;

use async_trait::async_trait;
use rtdb_tx::scheduled_operation::ScheduledWrite;
use rtdb_value::error::Result;

use crate::{connection::{FirstAttempt, QueryBasis, ResolvedWrite, SessionCapture, TransactionWrite}};

#[async_trait]
pub trait OpenWriteBackend: Send + Sync + 'static {
    type Capture: SessionCapture;
    type Operation: ScheduledWrite;

    async fn apply(&mut self, operation: Self::Operation) -> Result<()>;
    fn capture(&self, timezone: String) -> Result<QueryBasis<Self::Capture>>;
}

/// The staged write of a session and whether the client has read from it.
pub struct OpenWrite<B> {
    staged: B,
    read: bool,
}

impl<B> OpenWrite<B> {
    pub fn new(staged: B) -> Self { Self { staged, read: false } }

    /// The transaction's first resolution carries whether its client has already read from it.
    pub async fn resolve_first<Resolve>(self, resolve: impl FnOnce(B) -> Resolve) -> Result<FirstAttempt>
    where
        Resolve: Future<Output = Result<ResolvedWrite>>,
    {
        let resolved = resolve(self.staged).await?;
        Ok(if self.read { FirstAttempt::Read(resolved) } else { FirstAttempt::Unread(resolved) })
    }
}

#[async_trait]
impl<B: OpenWriteBackend> TransactionWrite<B::Capture> for OpenWrite<B> {
    type Operation = B::Operation;

    async fn apply(&mut self, operation: Self::Operation) -> Result<()> {
        self.staged.apply(operation).await
    }

    fn read_basis(&mut self, timezone: String) -> Result<QueryBasis<B::Capture>> {
        self.read = true;
        self.staged.capture(timezone)
    }

    fn prepare_basis(&self, timezone: String) -> Result<QueryBasis<B::Capture>> {
        self.staged.capture(timezone)
    }
}
