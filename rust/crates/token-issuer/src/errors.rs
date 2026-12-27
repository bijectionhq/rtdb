//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind};

pub const CURSOR_EXPIRED: Code = Code::new("rtdb/cursor-expired", Kind::NotFound(NotFoundKind::NotRetained));
pub const INVALID_CLAIM: Code = Code::new("rtdb/invalid-claim", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_DEPLOYMENT_ERASURE: Code =
    Code::new("rtdb/invalid-deployment-erasure", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_EXPORT: Code = Code::new("rtdb/invalid-export", Kind::Incorrect(IncorrectKind::Invalid));
pub const PAGE_TOKEN_EXPIRED: Code = Code::new("rtdb/page-token-expired", Kind::Incorrect(IncorrectKind::Invalid));
pub const TOKEN_AUTHORITY_METADATA: Code = Code::new("rtdb/token-authority-metadata", Kind::Fault(FaultKind::Internal));
pub const TOKEN_AUTHORITY_UNAVAILABLE: Code =
    Code::new("rtdb/token-authority-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TOKEN_KEY: Code = Code::new("rtdb.crypt/token-key", Kind::Fault(FaultKind::Internal));
