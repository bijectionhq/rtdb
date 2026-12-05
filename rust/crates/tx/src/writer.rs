use async_trait::async_trait;
use rtdb_columnar::OwnedBatch;
use rtdb_format::data::StoredEvent;
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, position::TransactionKey, value::Value}, rtdb_keys::lineage::TableIids};

use crate::transaction_api::submission::UserMetadata;

pub struct WriterPublication<'a> {
    pub clock: &'a (dyn Fn() -> Timestamp + Send + Sync),
    pub maximum_inline_bytes: Option<usize>,
    pub maximum_timed_original_bytes: Option<usize>,
}

/// The transaction-local operations available to an external writer.
#[async_trait]
pub trait WriteTransaction: Send + Sync {
    fn tx_key(&self) -> TransactionKey;
    fn iids(&self, table: &TableRef) -> TableIids;
    fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()>;
    async fn execute_sql(&mut self, sql: &str, arguments: Option<&[Value]>) -> Result<()>;

    /// Pins the transaction's current snapshot, including its staged writes, for the cursor.
    async fn open_query(&self, sql: &str, arguments: Vec<Value>) -> Result<Box<dyn WriteQueryCursor>>;
}

/// The batches of a query over a transaction-local snapshot.
#[async_trait]
pub trait WriteQueryCursor: Send {
    async fn next_batch(&mut self) -> Result<Option<OwnedBatch>>;
}

/// Runs within the resolver's cancellable external transaction call.
#[async_trait]
pub trait TransactionWriter: Send {
    async fn write(&mut self, transaction: &mut dyn WriteTransaction) -> Result<WriterResult>;
}
pub enum WriterResult { Committed { user_metadata: Option<UserMetadata> }, Aborted { error: Anomaly, user_metadata: Option<UserMetadata> } }
