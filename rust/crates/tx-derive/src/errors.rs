use rtdb_value::error::{Anomaly, Code, FaultKind, IncorrectKind, Kind, public};

pub use rtdb_tx_contract::errors::INVALID_RESOLVED_TRANSACTION;

pub fn invalid_record() -> Anomaly {
    Anomaly::from_code(INVALID_RESOLVED_TRANSACTION, "The record cannot be applied at the committed position")
}

pub const NEED_READS: Code = public::NEED_READS.named("rtdb.tx/need-reads");
pub const STORED_ROW: Code = Code::new("rtdb.typed/stored-row", Kind::Incorrect(IncorrectKind::Invalid));

pub const INVALID_FAMILY_RECORD: Code = Code::new("rtdb.tx/invalid-family-record", Kind::Fault(FaultKind::Internal));

pub const INVALID_SUBMIT_FRAME: Code = Code::new("rtdb.adapter/invalid-submit-frame", Kind::Fault(FaultKind::Internal));

pub const RECORD_ENCODING: Code = Code::new("rtdb.tx/record-encoding", Kind::Fault(FaultKind::Internal));

pub const TRANSACTION_ENCODING: Code = Code::new("rtdb/transaction-encoding", Kind::Incorrect(IncorrectKind::Invalid));
