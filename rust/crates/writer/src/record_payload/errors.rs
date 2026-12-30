//! The error codes this module raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, Kind, UnavailableKind};

pub const RECORD_KEY_LEASE: Code =
    Code::new("rtdb.log/record-key-lease", Kind::Unavailable(UnavailableKind::Unavailable));
pub const RECORD_PAYLOAD: Code = Code::new("rtdb.log/record-payload", Kind::Fault(FaultKind::Internal));
