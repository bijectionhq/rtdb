//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind};

pub const INVALID_SLEEP_DURATION: Code = Code::new(
    "rtdb.lang/invalid-sleep-duration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CARDINALITY_VIOLATION: Code = Code::new(
    "rtdb.query-operators/cardinality-violation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_VALID_TIMES: Code = Code::new(
    "rtdb.query-operators/invalid-valid-times",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PERCENTILE_FRACTION_OUT_OF_RANGE: Code = Code::new(
    "rtdb.query-operators/percentile-fraction-out-of-range",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const QUERY_CANCELLED: Code = Code::new(
    "rtdb.query-operators/query-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const UNKNOWN: Code = Code::new(
    "rtdb.query-operators/unknown",
    Kind::Fault(FaultKind::Internal),
);
pub const AGGREGATE_SIZE: Code = Code::new(
    "rtdb.query/aggregate-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const AGGREGATE_STATE: Code = Code::new(
    "rtdb.query/aggregate-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BATCH_JOIN: Code = Code::new(
    "rtdb.query/batch-join",
    Kind::Fault(FaultKind::Internal),
);
pub const BOOLEAN_SETTER: Code = Code::new(
    "rtdb.query/boolean-setter",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const DECIMAL_SUM: Code = Code::new(
    "rtdb.query/decimal-sum",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EMPTY_EFFECT_DISPATCH: Code = Code::new(
    "rtdb.query/empty-effect-dispatch",
    Kind::Fault(FaultKind::Internal),
);
pub const EXPECTED_NUMBER: Code = Code::new(
    "rtdb.query/expected-number",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EXPRESSION_SIZE: Code = Code::new(
    "rtdb.query/expression-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const FIXED_LIST_LAYOUT: Code = Code::new(
    "rtdb.query/fixed-list-layout",
    Kind::Fault(FaultKind::Internal),
);
pub const FIXED_LIST_SPAN: Code = Code::new(
    "rtdb.query/fixed-list-span",
    Kind::Fault(FaultKind::Internal),
);
pub const FIXED_LIST_WIDTH: Code = Code::new(
    "rtdb.query/fixed-list-width",
    Kind::Fault(FaultKind::Internal),
);
pub const JOIN_KEY: Code = Code::new(
    "rtdb.query/join-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_PARTITIONS: Code = Code::new(
    "rtdb.query/join-partitions",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const LIST_RESULT: Code = Code::new(
    "rtdb.query/list-result",
    Kind::Fault(FaultKind::Internal),
);
pub const MIN_MAX_SETTER: Code = Code::new(
    "rtdb.query/min-max-setter",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const MISSING_MONOTONIC: Code = Code::new(
    "rtdb.query/missing-monotonic",
    Kind::Fault(FaultKind::Internal),
);
pub const PERCENTILE_RANK: Code = Code::new(
    "rtdb.query/percentile-rank",
    Kind::Fault(FaultKind::Internal),
);
pub const SET_SIZE: Code = Code::new(
    "rtdb.query/set-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SMALL_INTEGER_SUM: Code = Code::new(
    "rtdb.query/small-integer-sum",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const SORT_SIZE: Code = Code::new(
    "rtdb.query/sort-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const SORT_STATE: Code = Code::new(
    "rtdb.query/sort-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SPILL_IO: Code = Code::new(
    "rtdb.query/spill-io",
    Kind::Fault(FaultKind::Internal),
);
pub const UNSUPPORTED_EXTENSION_EFFECT: Code = Code::new(
    "rtdb.query/unsupported-extension-effect",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const VARIANCE_INPUT: Code = Code::new(
    "rtdb.query/variance-input",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const WINDOW_TOP_K_SIZE: Code = Code::new(
    "rtdb.query/window-top-k-size",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub const DECIMAL_SUM_INPUT: Code = Code::new(
    "rtdb.query/decimal-sum-input",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const SUM_INPUT: Code = Code::new(
    "rtdb.query/sum-input",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
