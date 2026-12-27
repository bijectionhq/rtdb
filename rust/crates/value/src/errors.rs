//! The codes this crate raises, each bound to its kind at declaration. A code that a contract names is written as its
//! fields, which Verus reads as a value.

use crate::error::public;
use crate::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind, UnavailableKind, UnsupportedKind};

#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const ACCOUNT_ID: Code = Code { detail: None, name: "rtdb.identity/account-id", kind: Kind::Incorrect(IncorrectKind::Invalid) };
/// The host has no memory left for an allocation that was admitted.
pub const ALLOCATION_FAILED: Code = Code::new("rtdb/allocation-failed", Kind::Busy(BusyKind::ResourceExhausted));
/// The head of the reader is below the cut that a request names, and can still reach it.
pub const BASIS_AHEAD: Code = public::BASIS_AHEAD.named("rtdb/basis-ahead");
pub const BASIS_ENCODING: Code = Code::new("rtdb/invalid-basis", Kind::Incorrect(IncorrectKind::Invalid));
pub const CANONICAL_SIZE_OVERFLOW: Code = Code::new("rtdb.value/canonical-size-overflow", Kind::Fault(FaultKind::Internal));
pub const DATE_OUT_OF_RANGE: Code = Code::new("rtdb.value/date-out-of-range", Kind::Incorrect(IncorrectKind::Invalid));
pub const DATE_TIME_PARSE: Code = Code::new("rtdb/date-time-parse", Kind::Incorrect(IncorrectKind::Invalid));
pub const DECIMAL_METADATA: Code = Code::new("rtdb/decimal-metadata", Kind::Incorrect(IncorrectKind::Invalid));
pub const FOLLOWER_UNAVAILABLE: Code =
    Code::new("rtdb/follower-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FUNCTION_TYPE_MISMATCH: Code = Code::new("rtdb.lang/function-type-mismatch", Kind::Incorrect(IncorrectKind::Invalid));
pub const INTERVAL_MONTHS_UNCOMPARABLE: Code = Code::new("rtdb.lang/cannot-compare-mdn-interval-with-months", Kind::Incorrect(IncorrectKind::Invalid));
pub const INTERVAL_UNITS_DIFFER: Code = Code::new("rtdb.lang/cannot-compare-different-unit-intervals", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_BASIS: Code = Code::new("rtdb.value/invalid-basis", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_CELL_RANGE: Code = Code { detail: None, name: "rtdb.value/invalid-cell-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_CELL_NAME: Code = Code { detail: None, name: "rtdb/invalid-cell-name", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_DATE: Code = Code { detail: None, name: "rtdb.value/invalid-date", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_DATE_TIME: Code = Code::new("rtdb.sql/invalid-date-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_DECIMAL: Code = Code::new("rtdb.value/invalid-decimal", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_DOMAIN_NAME: Code = Code { detail: None, name: "rtdb/invalid-domain-name", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_ENTITY_ID: Code = public::INVALID_ENTITY_ID.named("rtdb.value/invalid-id");
pub const INVALID_GEOMETRY: Code = Code::new("rtdb.spatial/invalid", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_HANDLE: Code = Code::new("rtdb.owned/invalid-handle", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_IID: Code = Code::new("rtdb.value/invalid-iid", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_INSTANT: Code = Code { detail: None, name: "rtdb.value/invalid-instant", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_KEYWORD: Code = Code::new("rtdb.value/invalid-keyword", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_KEY_RANGE: Code = Code::new("rtdb/invalid-key-range", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_NODE_ID: Code = Code { detail: None, name: "rtdb/invalid-node-id", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_POOL_NAME: Code = Code { detail: None, name: "rtdb/invalid-pool-name", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_ROOT_ID: Code = Code { detail: None, name: "rtdb/invalid-root-id", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_TABLE_REF: Code = Code::new("rtdb.value/invalid-table-ref", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TEMPORAL_RANGE: Code = Code { detail: None, name: "rtdb.value/invalid-temporal-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIME: Code = Code { detail: None, name: "rtdb.value/invalid-time", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIMESTAMP: Code = Code { detail: None, name: "rtdb/invalid-timestamp", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIMEZONE: Code = Code { detail: None, name: "rtdb/invalid-timezone", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_TYPE: Code = Code::new("rtdb.value/invalid-type", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TYPED_RANGE: Code = Code::new(crate::id::INVALID_TYPED_RANGE, Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_URI: Code = Code::new("rtdb.value/invalid-uri", Kind::Incorrect(IncorrectKind::Invalid));
pub const NUMBER_FORMAT: Code = Code::new("rtdb.expression/number-format-error", Kind::Incorrect(IncorrectKind::Invalid));
pub const ORDER_KEY: Code = Code::new("rtdb/order-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const OVERFLOW_ERROR: Code = Code::new("rtdb.lang/overflow-error", Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
pub const PLACEMENT_INVALID: Code = Code::new(crate::id::PLACEMENT_INVALID, Kind::Incorrect(IncorrectKind::Invalid));
pub const ROW_PAGE_UNBOUNDED: Code = Code::new(crate::error::ROW_PAGE_UNBOUNDED, Kind::Incorrect(IncorrectKind::RowPageUnbounded));
pub const QUERY_EXECUTION_FAILED: Code = Code::new(
    "rtdb.query-operators/unknown",
    Kind::Fault(FaultKind::Internal),
);
pub const RUN_END_TYPE: Code = Code::new("rtdb.value/unsupported-run-end-type", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const TEMPORAL_TEXT: Code = Code::new("rtdb.format/temporal-text", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const TIMED_LOG_CUTOFF: Code = Code { detail: None, name: "rtdb.owned/timed-log-cutoff", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const TIME_OVERFLOW: Code = Code { detail: None, name: "rtdb.value/time-overflow", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const TRIE_ROW: Code = Code::new("rtdb/trie-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const TYPE_RENDERING: Code = Code::new("rtdb.value/unsupported-type-rendering", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const TYPE_SIZE: Code = Code::new("rtdb/type-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const TZDB_UNAVAILABLE: Code = Code::new("rtdb/tzdb-unavailable", Kind::Fault(FaultKind::Internal));
pub const UNKNOWN_ARROW_EXTENSION: Code = Code::new("rtdb/unknown-arrow-extension", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNSIGNED_RANGE: Code = Code::new("rtdb/unsigned-range", Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
pub const VALUE_SIZE_OVERFLOW: Code = Code::new("rtdb/value-size-overflow", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const ZONE_TIME_OVERFLOW: Code = Code { detail: None, name: "rtdb/time-overflow", kind: Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) };

pub const WRONG_FAMILY: Code = Code::new(
    "rtdb.history/wrong-family",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A persisted schema this node cannot read yet: a node that reads it takes the request.
pub const BEHIND_SCHEMA: Code = Code::new("rtdb.history/behind-schema", Kind::Unsupported(UnsupportedKind::BehindSchema));
pub const INVALID_KEY: Code = Code::new(
    "rtdb.format/invalid-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNRESOLVABLE_OBJECT_NAME: Code = Code::new(
    "rtdb.format/unresolvable-object-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// A text that is no value of the PostgreSQL type it is read as.
pub const INVALID_COLUMN_VALUE: Code = Code::new("rtdb.pg-codec/invalid-column-value", Kind::Incorrect(IncorrectKind::Invalid));
/// A numeric width that no PostgreSQL type has.
pub const UNSUPPORTED_NUMERIC_WIDTH: Code = Code::new("rtdb.pg-codec/unsupported-numeric-width", Kind::Unsupported(UnsupportedKind::Unsupported));

/// A vector component that is no finite number.
pub const VECTOR_COMPONENT: Code = Code::new("rtdb.vector/component", Kind::Incorrect(IncorrectKind::Invalid));
/// A vector without a direction where a cosine distance to it is asked for, now or by an index.
pub const VECTOR_ZERO_NORM: Code = Code::new("rtdb.vector/zero-norm", Kind::Incorrect(IncorrectKind::Invalid));

impl crate::coercion::Refusal {
    /// The one code of a refusal, whichever door gives it.
    pub fn code(self) -> Code {
        errors_step::by_refusal(self, OVERFLOW_ERROR, UNSIGNED_RANGE, INVALID_DATE)
    }
}

impl From<crate::coercion::Refusal> for crate::error::Anomaly {
    fn from(refusal: crate::coercion::Refusal) -> Self {
        Self::from_code(refusal.code(), errors_step::by_refusal(
            refusal,
            "data exception - overflow error",
            "The value is above the largest signed integer of its width",
            "Date is outside the ISO proleptic Gregorian calendar",
        ))
    }
}

pub const ENTROPY: Code = Code::new(
    "rtdb.effects/entropy",
    Kind::Fault(FaultKind::Internal),
);

/// An entropy source could not supply the requested bytes.
pub fn entropy_failed() -> crate::error::Anomaly {
    crate::error::Anomaly::from_code(ENTROPY, errors_step::entropy_message())
}

/// A page layout has an empty page, or none that tile the object.
pub const PAGE_LAYOUT: Code = Code::new("rtdb.layout/page-layout", Kind::Incorrect(IncorrectKind::Invalid));

pub const INVALID_HLL: Code = Code::new(
    "rtdb.format/invalid-hll",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// Stored sketch registers that no writer makes.
pub const CORRUPT_HLL: Code = public::CORRUPT_OBJECT.named("rtdb.format/corrupt-hll");

/// A stored format that this reader cannot interpret.
pub const FORMAT_UNSUPPORTED: Code = Code::new(
    "rtdb/format-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
