use std::sync::Arc;

use async_trait::async_trait;
use rtdb_tx::transact::{Outcome, Receipt, Transact};
use rtdb_types::{MemoryReservation, Result, Timestamp, scoped_hold::ScopedHoldCommand};
use tokio_util::sync::CancellationToken;

use crate::{ChangePage, Changes, QueryView, ServingScope, Writer, cut::QuerySource};

pub enum TransactionWriter<'a> {
    Unscoped(&'a dyn Writer),
    Scoped { visibility: &'a dyn RowVisibility, scope: ServingScope },
}

impl TransactionWriter<'_> {
    pub async fn transact(self, request: Transact, cancellation: &CancellationToken) -> Result<Receipt> {
        match self {
            Self::Unscoped(writer) => writer.transact(request, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.transact_scoped(request, scope, cancellation).await,
        }
    }

    pub async fn tx_status(self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        match self {
            Self::Unscoped(writer) => writer.tx_status(key, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.tx_status_scoped(key, &scope, cancellation).await,
        }
    }
}

/// Reads and writes under a caller's row-visibility labels.
#[async_trait]
pub trait RowVisibility: Send + Sync {
    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView>;

    async fn transact_scoped(&self, request: Transact, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt>;

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt>;

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage>;
}


impl dyn RowVisibility + '_ {
    /// Orders a scoped hold under the same labels used to read its publication.
    pub async fn order_scoped_hold(
        &self, command: ScopedHoldCommand, scope: &ServingScope, memory: Arc<MemoryReservation>,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        let mut request = Transact::scoped_hold(command);
        request.request_memory = Some(memory);
        let receipt = self.transact_scoped(request, scope.clone(), cancellation).await?;
        match receipt.outcome {
            Outcome::Then => Ok(true),
            Outcome::Refused { error } => Err(error),
            Outcome::Otherwise { .. } | Outcome::StoreDenied | Outcome::StoreWriterClosed { .. } => Ok(false),
        }
    }
}
