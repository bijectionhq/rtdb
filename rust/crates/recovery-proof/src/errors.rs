//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, Kind, UnavailableKind};

/// The evidence is false or malformed: it names another cut, bucket, Cell or signer than the one it stands for.
pub const RECOVERY_EVIDENCE: Code = Code::new("rtdb.recovery/evidence", Kind::Fault(FaultKind::Internal));
/// The evidence may hold, but not against the view it was judged with. A fresh view decides.
pub const RECOVERY_UNSETTLED: Code = Code::new("rtdb.recovery/unsettled", Kind::Unavailable(UnavailableKind::Unavailable));
