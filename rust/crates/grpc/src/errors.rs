//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, UnavailableKind};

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
/// A request that the transport may not carry.
pub const STATUS_FORBIDDEN: Code = Code::new(
    "rtdb.native/forbidden",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);
/// The deadline of a call passed.
pub const STATUS_DEADLINE_EXCEEDED: Code = Code::new(
    "rtdb.native/deadline-exceeded",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
/// The node's statement time ended a call.
pub const STATEMENT_TIMEOUT: Code = Code::new(
    "rtdb.native/statement-timeout",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
/// The caller ended its call.
pub const STATUS_CANCELLED: Code = Code::new(
    "rtdb.native/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
/// A refusal whose reason cannot be read.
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
