//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind};

pub const MISSING_ID: Code = Code::new(
    "missing-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BINARY_CELL: Code = Code::new(
    "rtdb.columnar/binary-cell",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_UNION_LAYOUT: Code = Code::new(
    "rtdb.columnar/invalid-union-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OFFSET_OVERFLOW: Code = Code::new(
    "rtdb.columnar/offset-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const PAGE_ALLOCATION_SIZE: Code = Code::new(
    "rtdb.columnar/page-allocation-size",
    Kind::Fault(FaultKind::Internal),
);
pub const PAGE_MISSING_NON_NULLABLE: Code = Code::new(
    "rtdb.columnar/page-missing-non-nullable",
    Kind::Fault(FaultKind::Internal),
);
pub const PAGE_OUTSIDE_DECLARED_TYPE: Code = Code::new(
    "rtdb.columnar/page-outside-declared-type",
    Kind::Fault(FaultKind::Internal),
);
pub const REPLAYED_COLUMN_TYPE: Code = Code::new(
    "rtdb.columnar/replayed-column-type",
    Kind::Fault(FaultKind::Internal),
);
pub const TEXT_CELL: Code = Code::new(
    "rtdb.columnar/text-cell",
    Kind::Fault(FaultKind::Internal),
);
pub const ZERO_LEG_READ: Code = Code::new(
    "rtdb.columnar/zero-leg-read",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_ARROW: Code = Code::new(
    "rtdb.format/invalid-arrow",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ARTEFACT_PACK: Code = Code::new(
    "rtdb.format/invalid-artefact-pack",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_KEY: Code = Code::new(
    "rtdb.format/invalid-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_TRIE_KEY: Code = Code::new(
    "rtdb.format/invalid-trie-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NEGATIVE_POSITION: Code = Code::new(
    "rtdb.format/negative-position",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNPARSEABLE_ARROW_FILE: Code = Code::new(
    "rtdb.format/unparseable-arrow-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNRESOLVABLE_OBJECT_NAME: Code = Code::new(
    "rtdb.format/unresolvable-object-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_HANDLE: Code = Code::new(
    "rtdb.owned/invalid-handle",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BATCH_STATE: Code = Code::new(
    "rtdb.query/batch-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_FILTER: Code = Code::new(
    "rtdb.query/column-filter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_GATHER: Code = Code::new(
    "rtdb.query/column-gather",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_LIST: Code = Code::new(
    "rtdb.query/column-list",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_ROW: Code = Code::new(
    "rtdb.query/column-row",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_SIZE: Code = Code::new(
    "rtdb.query/column-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_LAYOUT: Code = Code::new(
    "rtdb.query/fragment-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_SIZE: Code = Code::new(
    "rtdb.query/join-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ORDINALITY_OVERFLOW: Code = Code::new(
    "rtdb.query/ordinality-overflow",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_SIZE: Code = Code::new(
    "rtdb.query/row-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DOCUMENT_PRESENCE: Code = Code::new(
    "rtdb.tx/document-presence",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DOCUMENT_SCHEMA: Code = Code::new(
    "rtdb.tx/document-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_IIDS: Code = Code::new(
    "rtdb.tx/invalid-iids",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_IPC: Code = Code::new(
    "rtdb.tx/invalid-ipc",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SOURCE_TRANSACTION: Code = Code::new(
    "rtdb.tx/invalid-source-transaction",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MUTATION_SCHEMA: Code = Code::new(
    "rtdb.tx/mutation-schema",
    Kind::Fault(FaultKind::Internal),
);
pub const ALLOCATION_BOUND: Code = Code::new(
    "rtdb/allocation-bound",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const ARRAY_LAYOUT: Code = Code::new(
    "rtdb/array-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARROW_ARRAY_TYPE: Code = Code::new(
    "rtdb/arrow-array-type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARROW_CELL: Code = Code::new(
    "rtdb/arrow-cell",
    Kind::Fault(FaultKind::Internal),
);
pub const ARROW_TYPE: Code = Code::new(
    "rtdb/arrow-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const BATCH_COLUMN: Code = Code::new(
    "rtdb/batch-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BINARY_WIDTH: Code = Code::new(
    "rtdb/binary-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_INDEX: Code = Code::new(
    "rtdb/column-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_SELECTION: Code = Code::new(
    "rtdb/column-selection",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RTDB_COLUMN_SIZE: Code = Code::new(
    "rtdb/column-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const COLUMN_TYPE_MISMATCH: Code = Code::new(
    "rtdb/column-type-mismatch",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DECIMAL_PRECISION: Code = Code::new(
    "rtdb/decimal-precision",
    Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
);
pub const DECIMAL_WIDTH: Code = Code::new(
    "rtdb/decimal-width",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const DUPLICATE_STRUCT_FIELD: Code = Code::new(
    "rtdb/duplicate-struct-field",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ENCODED_UNION_LEG: Code = Code::new(
    "rtdb/encoded-union-leg",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const EXTENSION_STORAGE_TYPE: Code = Code::new(
    "rtdb/extension-storage-type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const HASH_ARRAY_LAYOUT: Code = Code::new(
    "rtdb/hash-array-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_ENCODING: Code = Code::new(
    "rtdb/iid-encoding",
    Kind::Fault(FaultKind::Internal),
);
pub const IID_INDEX: Code = Code::new(
    "rtdb/iid-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_LAYOUT: Code = Code::new(
    "rtdb/iid-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_RUN_WIDTH: Code = Code::new(
    "rtdb/iid-run-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_VALUES: Code = Code::new(
    "rtdb/iid-values",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INTERLEAVE: Code = Code::new(
    "rtdb/interleave",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RTDB_INVALID_ARROW: Code = Code::new(
    "rtdb/invalid-arrow",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const LIST_OFFSET_OVERFLOW: Code = Code::new(
    "rtdb/list-offset-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const LIST_SIZE: Code = Code::new(
    "rtdb/list-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MAP_ENTRIES: Code = Code::new(
    "rtdb/map-entries",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NON_MONOMORPHIC_LEG: Code = Code::new(
    "rtdb/non-monomorphic-leg",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NULL_MAP_KEY: Code = Code::new(
    "rtdb/null-map-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_INDEX: Code = Code::new(
    "rtdb/row-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUN_END_FIELDS: Code = Code::new(
    "rtdb/run-end-fields",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUN_END_OVERFLOW: Code = Code::new(
    "rtdb/run-end-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const RUN_END_SELECTION_WIDTH: Code = Code::new(
    "rtdb/run-end-selection-width",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const RUN_END_TYPE: Code = Code::new(
    "rtdb/run-end-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const RUN_END_WIDTH: Code = Code::new(
    "rtdb/run-end-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SELECTION_ALLOCATION_BOUND: Code = Code::new(
    "rtdb/selection-allocation-bound",
    Kind::Fault(FaultKind::Internal),
);
pub const SHARED_ALLOCATION_RESERVATION: Code = Code::new(
    "rtdb/shared-allocation-reservation",
    Kind::Fault(FaultKind::Internal),
);
pub const SLICE_BOUNDS: Code = Code::new(
    "rtdb/slice-bounds",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TIME_OVERFLOW: Code = Code::new(
    "rtdb/time-overflow",
    Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
);
pub const TIME_WIDTH: Code = Code::new(
    "rtdb/time-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TIMESTAMP_RANGE: Code = Code::new(
    "rtdb/timestamp-range",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TOO_MANY_UNION_LEGS: Code = Code::new(
    "rtdb/too-many-union-legs",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNADMITTED_CALENDAR_VALUE: Code = Code::new(
    "rtdb/unadmitted-calendar-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNION_OFFSET_OVERFLOW: Code = Code::new(
    "rtdb/union-offset-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const UNION_VALUE: Code = Code::new(
    "rtdb/union-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_ARROW_EXTENSION: Code = Code::new(
    "rtdb/unknown-arrow-extension",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_LOG_ENVELOPE: Code = Code::new(
    "rtdb.format/invalid-log-envelope",
    Kind::Fault(FaultKind::Internal),
);
