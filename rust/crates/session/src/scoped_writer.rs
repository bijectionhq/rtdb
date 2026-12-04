use async_trait::async_trait;
use rtdb_tx::transact::{Receipt, Transact};
use rtdb_types::{Result, Timestamp};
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
