//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnavailableKind};

pub(crate) const ARROW: Code = Code::new(
    "rtdb.ffi/arrow",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const BIND_WITHOUT_PREPARE: Code = Code::new(
    "rtdb.ffi/bind-without-prepare",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const BUFFER_TOO_SMALL: Code = Code::new(
    "rtdb.ffi/buffer-too-small",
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
pub(crate) const CATALOG_STATUS: Code = Code::new(
    "rtdb.ffi/catalog-status",
    Kind::Fault(FaultKind::Internal),
);
pub(crate) const CLOSED: Code = Code::new(
    "rtdb.ffi/closed",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const DIAGNOSTIC_BUDGET: Code = Code::new(
    "rtdb.ffi/diagnostic-budget",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub(crate) const DRIVER_INFO: Code = Code::new(
    "rtdb.ffi/driver-info",
    Kind::Fault(FaultKind::Internal),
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
pub(crate) const NOT_ATTACHED: Code = Code::new(
    "rtdb.ffi/not-attached",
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
pub(crate) const SERVING_SCOPE: Code = Code::new(
    "rtdb.ffi/serving-scope",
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
pub(crate) const INVALID_NODE_CONFIG: Code = Code::new(
    "rtdb.host/invalid-node-config",
    Kind::Incorrect(IncorrectKind::Invalid),
);
