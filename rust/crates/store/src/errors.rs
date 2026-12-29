//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, ForbiddenKind, UnsupportedKind, UnavailableKind};

pub const CODEC: Code = Code::new("rtdb.directory/codec", Kind::Fault(FaultKind::Internal));
pub const CONTENDED_NAME: &str = "rtdb.register/contended";
pub const CONTENDED: Code = Code::new(CONTENDED_NAME, Kind::Busy(BusyKind::Busy));
pub const DELETE_VERSION: Code =
    Code::new("rtdb.directory/delete-version", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const WRITE_DISCIPLINE: Code = Code::new("rtdb.directory/write-discipline", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const FORMAT_UNSUPPORTED: Code =
    Code::new("rtdb.directory/format-unsupported", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEY: Code = rtdb_register_schema::errors::KEY;
pub const OUTCOME_UNKNOWN_NAME: &str = "rtdb.directory/outcome-unknown";
pub const OUTCOME_UNKNOWN: Code =
    public::OUTCOME_UNKNOWN.named(OUTCOME_UNKNOWN_NAME);
pub const S3: Code = Code::new("rtdb.directory/s3", Kind::Unavailable(UnavailableKind::Unavailable));
pub const STORE: Code = Code::new("rtdb.directory/store", Kind::Unavailable(UnavailableKind::Unavailable));
