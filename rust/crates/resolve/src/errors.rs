//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, ConflictKind, FaultKind, IncorrectKind, InterruptedKind, Kind, LimitKind, UnsupportedKind, NotFoundKind};

pub const INDEX_DECLARATION: Code = Code::new(
    "rtdb.multi/index-declaration",
    Kind::Fault(FaultKind::Internal),
);
pub const SESSION_IDENTITY: Code = Code::new(
    "rtdb.multi/session-identity",
    Kind::Fault(FaultKind::Internal),
);
pub const SESSION_REDACTED: Code = Code::new(
    "rtdb.multi/session-redacted",
    Kind::Fault(FaultKind::Internal),
);
pub const SESSION_WRITE_FAILED: Code = Code::new(
    "rtdb.multi/session-write-failed",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SYSTEM_TIME: Code = Code::new(
    "rtdb.multi/system-time",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_VALID_TIMES: Code = Code::new(
    "rtdb.query-operators/invalid-valid-times",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ASSERT_FAILED: Code = Code::new(
    "rtdb.resolve/assert-failed",
    Kind::Conflict(ConflictKind::OptimisticConflict),
);
pub const FORBIDDEN_COLUMNS: Code = Code::new(
    "rtdb.resolve/forbidden-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INCORRECT_SQL_ARG_COUNT: Code = Code::new(
    "rtdb.resolve/incorrect-sql-arg-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INDEX_ALREADY_EXISTS: Code = Code::new(
    "rtdb.resolve/index-already-exists",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INDEX_NOT_FOUND: Code = Code::new(
    "rtdb.resolve/index-not-found",
    Kind::NotFound(NotFoundKind::NotFound),
);
pub const INVALID_TIMESTAMP_COL_TYPE: Code = Code::new(
    "rtdb.resolve/invalid-timestamp-col-type",
    Kind::Fault(FaultKind::Internal),
);
pub const MISSING_SQL_ARGS: Code = Code::new(
    "rtdb.resolve/missing-sql-args",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A name of a prepared write reaches another table than when it was prepared.
pub const NAMES_MOVED: Code = Code::new(
    "rtdb.resolve/names-moved",
    Kind::Conflict(ConflictKind::Conflict),
);
/// A SQL statement reached a transaction without the binding that its session gives it.
pub const UNBOUND_SQL: Code = Code::new(
    "rtdb.resolve/unbound-sql",
    Kind::Fault(FaultKind::Internal),
);
pub const TRANSACTION_CANCELLED: Code = Code::new(
    "rtdb.resolve/transaction-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const NO_PART: Code = Code::new(
    "rtdb.shard/no-part",
    Kind::Fault(FaultKind::Internal),
);
pub const UNKNOWN_KIND: Code = Code::new(
    "rtdb.side-index/unknown-kind",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_SQL_TX_OP: Code = Code::new(
    "rtdb.sql/invalid-sql-tx-op",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EXISTS: Code = Code::new(
    "rtdb.tx/exists",
    Kind::Conflict(ConflictKind::Conflict),
);
pub const FORBIDDEN_TABLE: Code = Code::new(
    "rtdb.tx/forbidden-table",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INSERT_TABLE: Code = Code::new(
    "rtdb.tx/insert-table",
    Kind::Fault(FaultKind::Internal),
);
pub const MUTATION_DOCUMENT: Code = Code::new(
    "rtdb.tx/mutation-document",
    Kind::Fault(FaultKind::Internal),
);
pub const PATCH_FIELD_SETS: Code = Code::new(
    "rtdb.tx/patch-field-sets",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const PATCH_NULL: Code = Code::new(
    "rtdb.tx/patch-null",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_PARAMETERS: Code = Code::new(
    "rtdb.tx/patch-parameters",
    Kind::Fault(FaultKind::Internal),
);
pub const PLACEMENT_LOCALITY: Code = Code::new(rtdb_storage_encoding::id::PLACEMENT_LOCALITY, Kind::Incorrect(IncorrectKind::Invalid));
pub const LOCALITY_UNKEYED: Code = Code::new(
    "rtdb.resolve/locality-unkeyed",
    Kind::Fault(FaultKind::Internal),
);
