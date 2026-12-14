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
pub const AGGREGATE_COLUMN: Code = Code::new(
    "rtdb.query/aggregate-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const AGGREGATE_GROUP: Code = Code::new(
    "rtdb.query/aggregate-group",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const AGGREGATE_INPUT: Code = Code::new(
    "rtdb.query/aggregate-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const APPLY_DOCUMENT: Code = Code::new(
    "rtdb.query/apply-document",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BATCH_SIZE: Code = Code::new(
    "rtdb.query/batch-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_GATHER: Code = Code::new(
    "rtdb.query/column-gather",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_ID: Code = Code::new(
    "rtdb.query/column-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_LIST: Code = Code::new(
    "rtdb.query/column-list",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_LITERAL: Code = Code::new(
    "rtdb.query/column-literal",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_TABLE_SIZE: Code = Code::new(
    "rtdb.query/column-table-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CROSS_JOIN_SIZE: Code = Code::new(
    "rtdb.query/cross-join-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const GROUP_COUNT: Code = Code::new(
    "rtdb.query/group-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPILL: Code = Code::new(
    "rtdb.query/invalid-spill",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_LAYOUT_SIZE: Code = Code::new(
    "rtdb.query/join-layout-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_SCHEMA: Code = Code::new(
    "rtdb.query/join-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_SIZE: Code = Code::new(
    "rtdb.query/join-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_SPILL: Code = Code::new(
    "rtdb.query/join-spill",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_SPILL_LAYOUT: Code = Code::new(
    "rtdb.query/join-spill-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MARK_INPUT: Code = Code::new(
    "rtdb.query/mark-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MARK_SIZE: Code = Code::new(
    "rtdb.query/mark-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MARK_TYPE: Code = Code::new(
    "rtdb.query/mark-type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MATERIALIZED_BINDING: Code = Code::new(
    "rtdb.query/materialized-binding",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MATERIALIZED_SIZE: Code = Code::new(
    "rtdb.query/materialized-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_RELATION: Code = Code::new(
    "rtdb.query/missing-relation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ORDINALITY_OVERFLOW: Code = Code::new(
    "rtdb.query/ordinality-overflow",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTER_SIZE: Code = Code::new(
    "rtdb.query/outer-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PAGE_SOURCE: Code = Code::new(
    "rtdb.query/page-source",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_COLUMN: Code = Code::new(
    "rtdb.query/patch-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_ENDPOINT_SIZE: Code = Code::new(
    "rtdb.query/patch-endpoint-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_IID: Code = Code::new(
    "rtdb.query/patch-iid",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_PARAMETER: Code = Code::new(
    "rtdb.query/patch-parameter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_SIZE: Code = Code::new(
    "rtdb.query/patch-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PERCENTILE_INPUT: Code = Code::new(
    "rtdb.query/percentile-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PERCENTILE_STATE: Code = Code::new(
    "rtdb.query/percentile-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PUSHDOWN_KEY: Code = Code::new(
    "rtdb.query/pushdown-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PUSHDOWN_SIZE: Code = Code::new(
    "rtdb.query/pushdown-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_SIZE: Code = Code::new(
    "rtdb.query/row-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_WIDTH: Code = Code::new(
    "rtdb.query/row-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUNTIME_COLUMN: Code = Code::new(
    "rtdb.query/runtime-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUNTIME_PLAN: Code = Code::new(
    "rtdb.query/runtime-plan",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUNTIME_SCHEMA_SIZE: Code = Code::new(
    "rtdb.query/runtime-schema-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SET_STATE: Code = Code::new(
    "rtdb.query/set-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SLEEP_ARITY: Code = Code::new(
    "rtdb.query/sleep-arity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SPILL_COLUMNS: Code = Code::new(
    "rtdb.query/spill-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SPILL_LAYOUT: Code = Code::new(
    "rtdb.query/spill-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SPILL_LIMIT: Code = Code::new(
    "rtdb.query/spill-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)),
);
pub const TABLE_SIZE: Code = Code::new(
    "rtdb.query/table-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TABLE_WIDTH: Code = Code::new(
    "rtdb.query/table-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNNEST_SIZE: Code = Code::new(
    "rtdb.query/unnest-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_COLUMN: Code = Code::new(
    "rtdb.query/window-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_COUNT: Code = Code::new(
    "rtdb.query/window-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_OFFSET: Code = Code::new(
    "rtdb.query/window-offset",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_PARTITION: Code = Code::new(
    "rtdb.query/window-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_SIZE: Code = Code::new(
    "rtdb.query/window-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const APPLY_INPUT: Code = Code::new(
    "rtdb.query/apply-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
