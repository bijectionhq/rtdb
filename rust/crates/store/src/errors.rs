//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, UnavailableKind};

pub const CODEC: Code = Code::new("rtdb.directory/codec", Kind::Fault(FaultKind::Internal));
pub const CONTENDED: Code = Code::new(crate::register::CONTENDED, Kind::Busy(BusyKind::Busy));
pub const DELETE_VERSION: Code = Code::new("rtdb.directory/delete-version", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_STAGING_PENDING: Code =
    Code::new("rtdb.multi/fork-staging-pending", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FORMAT_UNSUPPORTED: Code =
    Code::new("rtdb.directory/format-unsupported", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEY: Code = Code::new("rtdb.directory/key", Kind::Incorrect(IncorrectKind::Invalid));
pub const NOT_ENDED: Code = Code::new(crate::directory::log_ended::NOT_ENDED, Kind::Incorrect(IncorrectKind::NotEnded));
pub const OUTCOME_UNKNOWN: Code =
    Code::new(crate::register::OUTCOME_UNKNOWN, Kind::Unavailable(UnavailableKind::OutcomeUnknown));
pub const S3: Code = Code::new("rtdb.directory/s3", Kind::Unavailable(UnavailableKind::Unavailable));
pub const STORE: Code = Code::new("rtdb.directory/store", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_REGISTER: Code = Code::new("rtdb/terminal-register", Kind::Fault(FaultKind::Internal));
