use rtdb_format::ipc::funded::RetainedBytes;
use rtdb_value::{error::{Anomaly, Result}, position::TxId};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod outcome;
pub use outcome::{SubmittedTx, TransactionResult};

impl SubmittedTx {
    pub fn tx_id(&self) -> TxId { self.result.tx_key().tx_id }
}

impl TransactionResult {
    pub fn error(&self) -> Option<&Anomaly> {
        self.retained_error().map(std::ops::Deref::deref)
    }

    pub fn encoded_error(&self) -> Result<Option<RetainedBytes>> {
        self.retained_error().map(rtdb_format::diagnostic::RetainedAnomaly::encode).transpose()
    }
}

#[cfg(test)]
#[test]
fn only_a_retained_refusal_is_encoded_and_a_failed_encoding_stays_a_failure() -> Result<()> {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::diagnostic::RetainedAnomaly;
    use rtdb_value::{position::TransactionKey, timestamp::Timestamp};

    let tx_key = TransactionKey { tx_id: TxId(7), system_time: Timestamp(11) };
    for result in [TransactionResult::Committed { tx_key }, TransactionResult::Aborted { tx_key, error: None }] {
        assert!(result.error().is_none());
        assert!(result.encoded_error()?.is_none());
    }
    let limit = 1 << 20;
    let memory = MemoryBudget::new(limit);
    let error = RetainedAnomaly::new(Anomaly::capacity_exceeded(), &memory)?;
    let aborted = TransactionResult::Aborted { tx_key, error: Some(error.clone()) };
    let full = memory.reserve(limit - memory.used_bytes())?;
    assert_eq!(aborted.error(), Some(&*error));
    assert!(aborted.encoded_error().is_err());
    drop(full);
    let bytes = aborted.encoded_error()?.unwrap();
    assert_eq!(RetainedAnomaly::from_json(bytes.as_slice(), &memory)?, error);
    Ok(())
}
