use rtdb_format::{diagnostic::RetainedAnomaly, ipc::funded::RetainedBytes};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}, position::{TransactionKey, TxId}};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmittedTx {
    pub database: DatabaseId,
    /// The writer decides a session's write before the submission returns.
    pub result: TransactionResult,
}
impl SubmittedTx {
    pub fn tx_id(&self) -> TxId { self.result.tx_key().tx_id }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransactionResult { Committed { tx_key: TransactionKey }, Aborted { tx_key: TransactionKey, error: Option<RetainedAnomaly> } }
impl TransactionResult {
    pub fn tx_key(&self) -> TransactionKey { match self { Self::Committed { tx_key } | Self::Aborted { tx_key, .. } => *tx_key } }
    pub fn committed(&self) -> bool { matches!(self, Self::Committed { .. }) }
    pub fn error(&self) -> Option<&Anomaly> { match self { Self::Committed { .. } => None, Self::Aborted { error, .. } => error.as_deref() } }
    pub fn encoded_error(&self) -> Result<Option<RetainedBytes>> { match self { Self::Committed { .. } => Ok(None), Self::Aborted { error, .. } => error.as_ref().map(RetainedAnomaly::encode).transpose() } }
}
