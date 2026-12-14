//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};

pub const INVALID_ENVELOPE: Code = Code::new("rtdb.seal/invalid-envelope", Kind::Fault(FaultKind::Internal));
pub const INVALID_RANGE: Code = Code::new("rtdb.seal/invalid-range", Kind::Incorrect(IncorrectKind::Invalid));
