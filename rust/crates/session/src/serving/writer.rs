use async_trait::async_trait;
use rtdb_database::transaction::OrderedTransaction;
use rtdb_domain::retry_identity::RetryIdentity;
use rtdb_storage_encoding::id::Place;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

/// Transactions submitted to the attachment's database, and their receipts.
#[async_trait]
pub trait Writer: Send + Sync {
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<Receipt>;

    /// The receipt under `key` in receipt `namespace` its request anchored at `anchor`, which lives at that place
    /// (SHARD-v1 §7): across shards the writer reads it at the shard owning the place.
    async fn tx_status_at(&self, key: &RetryIdentity, namespace: [u8; 32], anchor: Place, cancellation: &CancellationToken) -> Result<Receipt>;
}
