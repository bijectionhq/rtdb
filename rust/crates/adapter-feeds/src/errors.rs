//! Typed read and page refusals.
use rtdb_value::error::{Anomaly, Code, ForbiddenKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind, UnsupportedKind};

pub const FOLLOWER_SOURCE: Code = Code::new("rtdb/follower-source", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const BASIS_UNRETAINED: Code = Code::new(
    "rtdb/basis-unretained",
    Kind::NotFound(NotFoundKind::NotRetained),
);
pub const CHANGE_BASIS_AHEAD: Code = Code::new(
    "rtdb/change-basis-ahead",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const CHANGE_LIMIT: Code = Code::new(
    "rtdb/change-limit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CHANGE_RANGE: Code = Code::new(
    "rtdb/change-range",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CURSOR_EXPIRED: Code = Code::new(
    "rtdb/cursor-expired",
    Kind::NotFound(NotFoundKind::NotRetained),
);
pub const DATABASE_NOT_GRANTED: Code = Code::new(
    "rtdb.session/database-not-granted",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const NOT_A_TYPED_TABLE: Code = Code::new(
    "rtdb.adapter/not-a-typed-table",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SNAPSHOT_BEFORE_FLOOR: Code = Code::new(
    "rtdb/snapshot-before-floor",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// The parts of a read do not fit together, so it has no answer.
pub fn broken_read(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::QUERY_EXECUTION_FAILED, message)
}

