//! Refusal and anomaly codes raised by a placed database and its catalog.

use rtdb_value::error::{Anomaly, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, RouteRefusal, UnavailableKind, UnsupportedKind};

pub const ANCHOR_UNPLACED: Code = Code::new("rtdb.place/anchor-unplaced", Kind::Fault(FaultKind::Internal));
pub const ANSWER_EGRESS: Code = Code::new("rtdb.cell/answer-egress", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CATALOG_ALLOCATION: Code = Code::new("rtdb.node/catalog-allocation", Kind::Incorrect(IncorrectKind::Invalid));
pub const DATABASE_NOT_HELD: Code = Code::new("rtdb.node/database-not-held", Kind::Route(RouteRefusal::NotHere { redirect: None }));
pub const DB_EXISTS: Code = Code::new("rtdb.cell/db-exists", Kind::Conflict(ConflictKind::Conflict));
pub const FOLLOWER_SOURCE: Code = Code::new("rtdb/follower-source", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const MULTI_ATTACHMENT: Code = Code::new("rtdb/multi-attachment", Kind::Incorrect(IncorrectKind::Invalid));
pub const NO_SUCH_DB: Code = Code::new("rtdb.cell/no-such-db", Kind::NotFound(NotFoundKind::Database));
pub const REPLICA_CLOSED: Code = Code::new("rtdb/replica-closed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const RESTRICTED_PEER_DECISION: Code = Code::new("rtdb.peer/restricted-decision", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNKNOWN_DB: Code = Code::new("rtdb.cell/unknown-db", Kind::Incorrect(IncorrectKind::Invalid));
pub const ERASE_ISSUED_BY_ANCESTOR: Code = Code::new("rtdb.adapter/erase-issued-by-ancestor", Kind::NotFound(NotFoundKind::NotFound));
pub const UNKNOWN_ERASURE: Code = Code::new("rtdb.adapter/unknown-erasure", Kind::NotFound(NotFoundKind::NotFound));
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
pub const FOLLOWER_PROGRESS_UNAVAILABLE: Code = Code::new(
    "rtdb/follower-progress-unavailable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const FOREIGN_BASIS: Code = Code::new(
    "rtdb/foreign-basis",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NOT_A_TYPED_TABLE: Code = Code::new(
    "rtdb.adapter/not-a-typed-table",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// The read asks for a cut before one that its session must see, and the database holds both.
pub const SNAPSHOT_BEFORE_FLOOR: Code = Code::new(
    "rtdb/snapshot-before-floor",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRANSACTION_ORDER: Code = Code::new(
    "rtdb/transaction-order",
    Kind::Fault(FaultKind::Internal),
);
pub const REQUEST_CANCELLED: Code = Code::new(
    "rtdb/request-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const OPERATION_CANCELLED: Code = Code::new(
    "rtdb.session/operation-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const DATABASE_NOT_GRANTED: Code = Code::new(
    "rtdb.session/database-not-granted",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
pub const UNAVAILABLE: Code = Code::new(
    "rtdb/unavailable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

/// The parts of a read do not fit together, so it has no answer.
pub(crate) fn broken_read(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::QUERY_EXECUTION_FAILED, message)
}

/// A family read could not obtain the current cut of a member.
pub fn incomplete_family_member(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, message)
}

/// The requested cut still needs a verifying certificate.
pub fn needs_cut_certificate(error: &Anomaly) -> bool {
    error.code.is(&rtdb_history::errors::CERTIFICATE_REQUIRED)
}

/// The erase stands and is hidden, but this reply comes too late to certify its in-flight bound.
pub fn erase_acknowledged_late(error: &Anomaly) -> bool {
    error.code.is(&rtdb_fold_core::errors::ERASE_ACKNOWLEDGED_LATE)
}

/// The requested cut's exact seal is temporarily unavailable.
/// Whether a firing gave up history that is not lost.
pub fn nothing_lost(error: &Anomaly) -> bool { error.code.is(&rtdb_writer::errors::NOTHING_LOST) }

pub fn seal_unavailable(error: &Anomaly) -> bool {
    error.code.is(&rtdb_writer::errors::SEAL_UNAVAILABLE)
}
