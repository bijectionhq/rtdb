use rtdb_format::ipc::funded::RetainedBytes;
use rtdb_value::{error::{Anomaly, Result}, position::TxId};

mod outcome;
pub use outcome::{SubmittedTx, TransactionResult};

impl SubmittedTx {
    pub fn tx_id(&self) -> TxId { self.result.tx_key().tx_id }
}

impl TransactionResult {
    pub fn error(&self) -> Option<&Anomaly> { match self { Self::Committed { .. } => None, Self::Aborted { error, .. } => error.as_deref() } }
    pub fn encoded_error(&self) -> Result<Option<RetainedBytes>> { match self { Self::Committed { .. } => Ok(None), Self::Aborted { error, .. } => error.as_ref().map(rtdb_format::diagnostic::RetainedAnomaly::encode).transpose() } }
}
