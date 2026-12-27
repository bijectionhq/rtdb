//! The error codes that only `rtdb-cell` raises of the logs and keys of a process.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnavailableKind};

pub const CELL: Code = Code::new("rtdb.multi/cell", Kind::Incorrect(IncorrectKind::Invalid));
pub const CERTIFICATE_ROLE: Code = Code::new("rtdb.host/certificate-role", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const KEY_HOME: Code = Code::new("rtdb.server/key-home", Kind::Unavailable(UnavailableKind::Unavailable));
pub const LOG_TIER: Code = Code::new("rtdb.multi/log-tier", Kind::Unavailable(UnavailableKind::Unavailable));
pub const LOG_TIER_INPUT: Code = Code::new("rtdb.multi/log-tier-input", Kind::Incorrect(IncorrectKind::Invalid));
/// The node's keeper port and its certificate name different keys (`LogkeeperLogs::over`).
pub const WRITER_KEY_MISMATCH: Code = Code::new("rtdb.multi/writer-key-mismatch", Kind::Fault(FaultKind::Internal));
pub const UNEXPECTED_PAGE: Code = Code::new("rtdb.cell/unexpected-page", Kind::Fault(FaultKind::Internal));
