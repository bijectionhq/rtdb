//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, NotFoundKind, UnavailableKind};

pub const UNAUTHENTICATED: Code = Code::new(
    "rtdb.auth/unauthenticated",
    Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
);
pub const INVALID_REQUEST: Code = Code::new(
    "rtdb.native/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNAVAILABLE: Code = Code::new(
    "rtdb.native/unavailable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const UNSUPPORTED: Code = Code::new(
    "rtdb.native/unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_INCORRECT: Code = Code::new(
    "rtdb.native/incorrect",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_NOT_FOUND: Code = Code::new(
    "rtdb.native/notfound",
    Kind::NotFound(NotFoundKind::NotFound),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_UNAUTHENTICATED: Code = Code::new(
    "rtdb.native/unauthenticated",
    Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_FORBIDDEN: Code = Code::new(
    "rtdb.native/forbidden",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_CONFLICT: Code = Code::new(
    "rtdb.native/conflict",
    Kind::Conflict(ConflictKind::Conflict),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_BUSY: Code = Code::new(
    "rtdb.native/busy",
    Kind::Busy(BusyKind::Busy),
);
/// The deadline of a call passed, here or, on a foreign gRPC status without `rtdb-error-bin`, at the other side.
pub const STATUS_DEADLINE_EXCEEDED: Code = Code::new(
    "rtdb.native/deadline-exceeded",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
/// The node's statement time ended a call.
pub const STATEMENT_TIMEOUT: Code = Code::new(
    "rtdb.native/statement-timeout",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_CANCELLED: Code = Code::new(
    "rtdb.native/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_COMPLETION_UNKNOWN: Code = Code::new(
    "rtdb.native/completion-unknown",
    Kind::Interrupted(InterruptedKind::CompletionUnknown),
);
/// A foreign gRPC status without `rtdb-error-bin`, mapped by its status code.
pub const STATUS_FAULT: Code = Code::new(
    "rtdb.native/fault",
    Kind::Fault(FaultKind::Internal),
);

pub const SERVICE_ABSENT: Code = Code::new(
    "rtdb.native-api/service-absent",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

pub const TRANSPORT: Code = Code::new(
    "rtdb.flight-sql/transport",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

pub const MISSING_EGRESS: Code = Code::new(
    "rtdb.grpc/missing-egress",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
