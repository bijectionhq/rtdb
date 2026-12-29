use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, public};

pub use rtdb_tx_contract::errors::INVALID_RESOLVED_TRANSACTION;

pub fn invalid_record() -> Anomaly {
    Anomaly::from_code(INVALID_RESOLVED_TRANSACTION, "The record cannot be applied at the committed position")
}

pub const NEED_READS: Code = public::NEED_READS.named("rtdb.tx/need-reads");
pub const STORED_ROW: Code = Code::new("rtdb.typed/stored-row", Kind::Incorrect(IncorrectKind::Invalid));
