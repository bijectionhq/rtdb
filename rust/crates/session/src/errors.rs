//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind, NotFoundKind, UnavailableKind};

pub const DUPLICATE_HANDLE: Code = Code::new(
    "rtdb.flight-sql/duplicate-handle",
    Kind::Fault(FaultKind::Internal),
);
pub const LEASE_SIZE: Code = Code::new(
    "rtdb.flight-sql/lease-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const SESSION_OUTCOME: Code = Code::new(
    "rtdb.multi/session-outcome",
    Kind::Fault(FaultKind::Internal),
);
pub const UNGUARDED_DELIVERY: Code = Code::new(
    "rtdb.multi/unguarded-delivery",
    Kind::Fault(FaultKind::Internal),
);
pub const TRANSACTION_ATTACHMENT: Code = Code::new(
    "rtdb.multi/transaction-attachment",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const COMMIT_MODE: Code = Code::new(
    "rtdb.node/commit-mode",
    Kind::Fault(FaultKind::Internal),
);
pub const EXECUTE_RESULT: Code = Code::new(
    "rtdb.node/execute-result",
    Kind::Fault(FaultKind::Internal),
);
pub const FRAGMENT_BASIS: Code = Code::new(
    "rtdb.node/fragment-basis",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const FRAGMENT_BASIS_POSITION: Code = Code::new(
    "rtdb.node/fragment-basis-position",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_ORIGIN: Code = Code::new(
    "rtdb.node/fragment-origin",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const INVALID_MEMORY_BUDGET: Code = Code::new(
    "rtdb.node/invalid-memory-budget",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_OPTIONS: Code = Code::new(
    "rtdb.node/invalid-options",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const METRIC_ALLOCATION: Code = Code::new(
    "rtdb.node/metric-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PREPARATION_SIZE: Code = Code::new(
    "rtdb.node/preparation-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const PREPARED_SESSION_STATEMENT: Code = Code::new(
    "rtdb.node/prepared-session-statement",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const SESSION_ALLOCATION: Code = Code::new(
    "rtdb.node/session-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const STATEMENT_KIND: Code = Code::new(
    "rtdb.node/statement-kind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SUBMIT_RESULT: Code = Code::new(
    "rtdb.node/submit-result",
    Kind::Fault(FaultKind::Internal),
);
pub const TRANSACTION_STATE: Code = Code::new(
    "rtdb.node/transaction-state",
    Kind::Fault(FaultKind::Internal),
);
pub const ANCHOR_UNSUPPORTED: Code = Code::new(
    "rtdb.place/anchor-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const FRAGMENT_DISPATCH: Code = Code::new(
    "rtdb.query/fragment-dispatch",
    Kind::Fault(FaultKind::Internal),
);
pub const SHARED_PLAN_SIZE: Code = Code::new(
    "rtdb.query/shared-plan-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const COMMIT_IN_AUTOCOMMIT: Code = Code::new(
    "rtdb.session/commit-in-autocommit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CONNECTION_CANCELLED: Code = Code::new(
    "rtdb.session/connection-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
/// `statement_timeout` ended the statement, and nothing of it was handed to a writer.
pub const STATEMENT_TIMEOUT: Code = Code::new(
    "rtdb.session/statement-timeout",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
pub const COPY_OUT_FRONTEND: Code = Code::new(
    "rtdb.session/copy-out-frontend",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const DATABASE_CLOSED: Code = Code::new(
    "rtdb.session/database-closed",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const DISCARD_IN_TX: Code = Code::new(
    "rtdb.session/discard-in-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_AWAIT_TOKEN: Code = Code::new(
    "rtdb.session/invalid-await-token",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CLIENT_KEY: Code = Code::new(
    "rtdb.session/invalid-client-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COPY_FORMAT: Code = Code::new(
    "rtdb.session/invalid-copy-format",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_READ_FLOOR: Code = Code::new(
    "rtdb.session/invalid-read-floor",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IDENTITY_SETTING: Code = Code::new(
    "rtdb.session/identity-setting",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// A setting of PostgreSQL that this server does not follow, with another value than the one that holds here.
pub const UNOBEYED_SETTING: Code = Code::new(
    "rtdb.session/unobeyed-setting",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// A name that no setting has.
pub const UNKNOWN_SETTING: Code = Code::new(
    "rtdb.session/unknown-setting",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_SETTING_VALUE: Code = Code::new(
    "rtdb.session/invalid-setting-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SNAPSHOT_TOKEN: Code = Code::new(
    "rtdb.session/invalid-snapshot-token",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_TRANSACTION_OPTION: Code = Code::new(
    "rtdb.session/invalid-transaction-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_ACCESS_MODE: Code = Code::new(
    "rtdb.session/missing-access-mode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_PARAMETER: Code = Code::new(
    "rtdb.session/missing-parameter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NODE_CLOSED: Code = Code::new(
    "rtdb.session/node-closed",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
/// An update was asked of a statement that produces rows. Every frontend that tells queries from updates refuses it with this code.
pub const NOT_AN_UPDATE: Code = Code::new(
    "rtdb.session/not-an-update",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PARAMETER_COUNT_MISMATCH: Code = Code::new(
    "rtdb.session/parameter-count-mismatch",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PROTOCOL_VIOLATION: Code = Code::new(
    "rtdb.session/protocol-violation",
    Kind::Incorrect(IncorrectKind::ProtocolViolation),
);
pub const QUERIES_IN_READ_WRITE_TX: Code = Code::new(
    "rtdb.session/queries-in-read-write-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const READ_ONLY_TX: Code = Code::new(
    "rtdb.session/read-only-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROLLBACK_IN_AUTOCOMMIT: Code = Code::new(
    "rtdb.session/rollback-in-autocommit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SERIALIZATION_FAILURE: Code = Code::new(
    "rtdb.session/serialization-failure",
    Kind::Conflict(ConflictKind::SerializationFailure),
);
pub const SET_TRANSACTION_OUTSIDE_TX: Code = Code::new(
    "rtdb.session/set-transaction-outside-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SET_TZ_IN_WRITE_TX: Code = Code::new(
    "rtdb.session/set-tz-in-write-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TX_ALREADY_IN_PROGRESS: Code = Code::new(
    "rtdb.session/tx-already-in-progress",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TX_ALREADY_OPEN: Code = Code::new(
    "rtdb.session/tx-already-open",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// SQL that begins or ends a transaction, on a frontend that has calls for it.
pub const TX_CONTROL_AS_SQL: Code = Code::new(
    "rtdb.session/tx-control-as-sql",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TX_FAILED: Code = Code::new(
    "rtdb.session/tx-failed",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNINDEXED_TX: Code = Code::new(
    "rtdb.session/unindexed-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NO_PART: Code = Code::new(
    "rtdb.shard/no-part",
    Kind::Fault(FaultKind::Internal),
);
pub const UNKNOWN_KIND: Code = Code::new(
    "rtdb.side-index/unknown-kind",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const CLOCK_TIME_IN_TRANSACTION: Code = Code::new(
    "rtdb/clock-time-in-transaction",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IDEMPOTENCY_CONFLICT: Code = Code::new(
    "rtdb/idempotency-conflict",
    Kind::Conflict(ConflictKind::Conflict),
);
