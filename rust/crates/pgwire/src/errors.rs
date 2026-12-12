//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, NotFoundKind, Overload, UnavailableKind};

pub const MALFORMED_CLIENT_CREDENTIALS: Code = Code::new(
    "rtdb.auth/malformed-client-credentials",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CONFIGURATION: Code = Code::new(
    "rtdb.pgwire/configuration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CONNECTION_TASK: Code = Code::new(
    "rtdb.pgwire/connection-task",
    Kind::Fault(FaultKind::Internal),
);
pub const COPY_IN_READ_ONLY_TX: Code = Code::new(
    "rtdb.pgwire/copy-in-read-only-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COPY_INPUT: Code = Code::new(
    "rtdb.pgwire/copy-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COPY_LIMIT: Code = Code::new(
    "rtdb.pgwire/copy-limit",
    Kind::Busy(BusyKind::Busy),
);
pub const COPY_OUTPUT: Code = Code::new(
    "rtdb.pgwire/copy-output",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DML_IN_READ_ONLY_SERVER: Code = Code::new(
    "rtdb.pgwire/dml-in-read-only-server",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DML_IN_READ_ONLY_TX: Code = Code::new(
    "rtdb.pgwire/dml-in-read-only-tx",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INSTALLATION: Code = Code::new(
    "rtdb.pgwire/installation",
    Kind::NotFound(NotFoundKind::Database),
);
pub const INVALID_AUTH_SPEC: Code = Code::new(
    "rtdb.pgwire/invalid-auth-spec",
    Kind::Forbidden(ForbiddenKind::NoMatchingRule),
);
pub const INVALID_CATALOG: Code = Code::new(
    "rtdb.pgwire/invalid-catalog",
    Kind::NotFound(NotFoundKind::Database),
);
pub const INVALID_RESULT_FORMAT: Code = Code::new(
    "rtdb.pgwire/invalid-result-format",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_ARG_TYPES: Code = Code::new(
    "rtdb.pgwire/missing-arg-types",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const POOL_CAPACITY: Code = Code::new(
    "rtdb.pgwire/pool-capacity",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const PROCESS_ID: Code = Code::new(
    "rtdb.pgwire/process-id",
    Kind::Fault(FaultKind::Internal),
);
pub const READER_TASK: Code = Code::new(
    "rtdb.pgwire/reader-task",
    Kind::Fault(FaultKind::Internal),
);
pub const TOO_MANY_CONNECTIONS: Code = Code::new(
    "rtdb.pgwire/too-many-connections",
    Kind::Busy(BusyKind::Overloaded(Overload::Connections)),
);
pub const UNKNOWN_CLIENT_MSG: Code = Code::new(
    "rtdb.pgwire/unknown-client-msg",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_EXECUTE: Code = Code::new(
    "rtdb.pgwire/unsupported-execute",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_PARAM_TYPE: Code = Code::new(
    "rtdb.pgwire/unsupported-param-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNKNOWN: Code = Code::new(
    "rtdb.pgwire/unknown",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_ARG_TEXT: Code = Code::new(
    "rtdb.pgwire/invalid-arg-text",
    Kind::Incorrect(IncorrectKind::InvalidArgText),
);
pub const INVALID_ARG_BINARY: Code = Code::new(
    "rtdb.pgwire/invalid-arg-binary",
    Kind::Incorrect(IncorrectKind::InvalidArgBinary),
);
