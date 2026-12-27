//! The codes this crate raises, each bound to its kind at declaration.
//!
//! The bare names are those of the C interface profile, which the other libraries of the family use for the same thing.
//! The rest is RTDB's own.
#![forbid(unsafe_code)]

use rtdb_value::error::{
    BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, UnavailableKind,
    UnsupportedKind,
};

const INVALID: Kind = Kind::Incorrect(IncorrectKind::Invalid);
const INTERNAL: Kind = Kind::Fault(FaultKind::Internal);

pub(crate) const INVALID_HANDLE: Code = Code::new("invalid_handle", INVALID);
pub(crate) const STALE_HANDLE: Code = Code::new("stale_handle", INVALID);
pub(crate) const WRONG_HANDLE: Code = Code::new("wrong_handle", INVALID);
pub(crate) const FOREIGN_HANDLE: Code = Code::new("foreign_handle", INVALID);
pub(crate) const HANDLE_LIMIT: Code = Code::new("handle_limit", Kind::Busy(BusyKind::ResourceExhausted));
pub(crate) const REENTRANT_CALL: Code = Code::new("reentrant_call", INVALID);
pub(crate) const SESSION_STOPPED: Code = Code::new("session_stopped", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const COMMIT_UNKNOWN: Code = Code::new("commit_unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown));
pub(crate) const DRIVE_UNKNOWN: Code = Code::new("drive_unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown));
pub(crate) const INVALID_KEYSTORE: Code = Code::new("invalid_keystore", INVALID);
pub(crate) const KEYSTORE_REFUSED: Code = Code::new("keystore_refused", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub(crate) const KEYSTORE_FAILED: Code = Code::new("keystore_failed", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const ALREADY_OPEN: Code = Code::new("already_open", Kind::Conflict(ConflictKind::Conflict));

pub(crate) const ARROW_ANSWER: Code = Code::new("rtdb.ffi/arrow-answer", INTERNAL);
pub(crate) const DATABASE_FULL: Code = Code::new("rtdb.ffi/database-full", Kind::Busy(BusyKind::ResourceExhausted));
pub(crate) const DATABASE_ABSENT: Code = Code::new("rtdb.ffi/database-absent", Kind::NotFound(NotFoundKind::NotFound));
pub(crate) const DIRECTORY_KEY: Code = Code::new("rtdb.ffi/directory-key", INTERNAL);
pub(crate) const STORAGE: Code = Code::new("rtdb.ffi/storage", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const UNSUPPORTED: Code = Code::new("rtdb.ffi/unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub(crate) const WRITE_REFUSED: Code = Code::new("rtdb.ffi/write-refused", Kind::Conflict(ConflictKind::Conflict));
pub(crate) const WRITE_SEALED: Code = Code::new("rtdb.ffi/write-sealed", INVALID);

pub(crate) const ARROW: Code = Code::new(
    "rtdb.ffi/arrow",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const BIND_WITHOUT_PREPARE: Code = Code::new(
    "rtdb.ffi/bind-without-prepare",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const BULK_INGEST_NO_PREPARE: Code = Code::new(
    "rtdb.ffi/bulk-ingest-no-prepare",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const BULK_INGEST_NO_QUERY: Code = Code::new(
    "rtdb.ffi/bulk-ingest-no-query",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const CLOSED: Code = Code::new(
    "rtdb.ffi/closed",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const DIAGNOSTIC_BUDGET: Code = Code::new(
    "rtdb.ffi/diagnostic-budget",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub(crate) const INCORRECT_ARG_COUNT: Code = Code::new(
    "rtdb.ffi/incorrect-arg-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const INTERRUPTED: Code = Code::new(
    "rtdb.ffi/interrupted",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub(crate) const INVALID_ARGUMENT: Code = Code::new(
    "rtdb.ffi/invalid-argument",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const NO_SQL: Code = Code::new(
    "rtdb.ffi/no-sql",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const NOT_A_QUERY: Code = Code::new(
    "rtdb.ffi/not-a-query",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const NOT_AN_UPDATE: Code = Code::new(
    "rtdb.ffi/not-an-update",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const NOT_PREPARED: Code = Code::new(
    "rtdb.ffi/not-prepared",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const PANIC: Code = Code::new(
    "rtdb.ffi/panic",
    Kind::Fault(FaultKind::Internal),
);
pub(crate) const RUNTIME: Code = Code::new(
    "rtdb.ffi/runtime",
    Kind::Fault(FaultKind::Internal),
);
pub(crate) const TASK: Code = Code::new(
    "rtdb.ffi/task",
    Kind::Fault(FaultKind::Internal),
);
pub(crate) const TEMPDIR: Code = Code::new(
    "rtdb.ffi/tempdir",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub(crate) const TX_CONTROL_AS_SQL: Code = Code::new(
    "rtdb.ffi/tx-control-as-sql",
    Kind::Incorrect(IncorrectKind::Invalid),
);
