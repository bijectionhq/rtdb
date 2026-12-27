//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, Kind};

pub const KEY_ENTROPY: Code = Code::new("rtdb.crypto/key-entropy", Kind::Fault(FaultKind::Internal));
pub const SIGNATURE: Code = Code::new("rtdb.identity/signature", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const SIGN: Code = Code::new("rtdb.identity/sign", Kind::Fault(FaultKind::Internal));
