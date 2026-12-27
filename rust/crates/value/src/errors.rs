//! The codes this crate raises, each bound to its kind at declaration. A code that a contract names is written as its
//! fields, which Verus reads as a value.

use crate::error::{BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, Kind, LimitKind, UnavailableKind, UnsupportedKind};

#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const ACCOUNT_ID: Code = Code { name: "rtdb.identity/account-id", kind: Kind::Incorrect(IncorrectKind::Invalid) };
/// The head of the reader is below the cut that a request names, and can still reach it.
pub const BASIS_AHEAD: Code = Code::new("rtdb/basis-ahead", Kind::Busy(BusyKind::BasisAhead));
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
pub const INVALID_CELL_RANGE: Code = Code { name: "rtdb.value/invalid-cell-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_CELL_NAME: Code = Code { name: "rtdb/invalid-cell-name", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_DATE: Code = Code { name: "rtdb.value/invalid-date", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_DATE_TIME: Code = Code::new("rtdb.sql/invalid-date-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_DECIMAL: Code = Code::new("rtdb.value/invalid-decimal", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_DOMAIN_NAME: Code = Code { name: "rtdb/invalid-domain-name", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_ENTITY_ID: Code = Code::new("rtdb.value/invalid-id", Kind::Incorrect(IncorrectKind::InvalidEntityId));
pub const INVALID_GEOMETRY: Code = Code::new("rtdb.spatial/invalid", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_HANDLE: Code = Code::new("rtdb.owned/invalid-handle", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_IID: Code = Code::new("rtdb.value/invalid-iid", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_INSTANT: Code = Code { name: "rtdb.value/invalid-instant", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_KEYWORD: Code = Code::new("rtdb.value/invalid-keyword", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_KEY_RANGE: Code = Code::new("rtdb/invalid-key-range", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_NODE_ID: Code = Code { name: "rtdb/invalid-node-id", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_POOL_NAME: Code = Code { name: "rtdb/invalid-pool-name", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_ROOT_ID: Code = Code { name: "rtdb/invalid-root-id", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_TABLE_REF: Code = Code::new("rtdb.value/invalid-table-ref", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TEMPORAL_RANGE: Code = Code { name: "rtdb.value/invalid-temporal-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIME: Code = Code { name: "rtdb.value/invalid-time", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIMESTAMP: Code = Code { name: "rtdb/invalid-timestamp", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIMEZONE: Code = Code { name: "rtdb/invalid-timezone", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_TYPE: Code = Code::new("rtdb.value/invalid-type", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TYPED_RANGE: Code = Code::new(crate::id::INVALID_TYPED_RANGE, Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_URI: Code = Code::new("rtdb.value/invalid-uri", Kind::Incorrect(IncorrectKind::Invalid));
pub const NUMBER_FORMAT: Code = Code::new("rtdb.expression/number-format-error", Kind::Incorrect(IncorrectKind::Invalid));
pub const ORDER_KEY: Code = Code::new("rtdb/order-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const OVERFLOW_ERROR: Code = Code::new("rtdb.lang/overflow-error", Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
pub const PLACEMENT_INVALID: Code = Code::new(crate::id::PLACEMENT_INVALID, Kind::Incorrect(IncorrectKind::Invalid));
pub const DOMAIN_INVALID: Code = Code::new(crate::domain::DOMAIN_INVALID, Kind::Incorrect(IncorrectKind::Invalid));
pub const ROW_PAGE_UNBOUNDED: Code = Code::new(crate::error::ROW_PAGE_UNBOUNDED, Kind::Incorrect(IncorrectKind::RowPageUnbounded));
pub const QUERY_EXECUTION_FAILED: Code = Code::new(
    "rtdb.query-operators/unknown",
    Kind::Fault(FaultKind::Internal),
);
pub const RUN_END_TYPE: Code = Code::new("rtdb.value/unsupported-run-end-type", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const TEMPORAL_TEXT: Code = Code::new("rtdb.format/temporal-text", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const TIMED_LOG_CUTOFF: Code = Code { name: "rtdb.owned/timed-log-cutoff", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const TIME_OVERFLOW: Code = Code { name: "rtdb.value/time-overflow", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const TRIE_ROW: Code = Code::new("rtdb/trie-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const TYPE_RENDERING: Code = Code::new("rtdb.value/unsupported-type-rendering", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const TYPE_SIZE: Code = Code::new("rtdb/type-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const TZDB_UNAVAILABLE: Code = Code::new("rtdb/tzdb-unavailable", Kind::Fault(FaultKind::Internal));
pub const UNKNOWN_ARROW_EXTENSION: Code = Code::new("rtdb/unknown-arrow-extension", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNSIGNED_RANGE: Code = Code::new("rtdb/unsigned-range", Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
pub const VALUE_SIZE_OVERFLOW: Code = Code::new("rtdb/value-size-overflow", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const ZONE_TIME_OVERFLOW: Code = Code { name: "rtdb/time-overflow", kind: Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) };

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
/// A fresh decision or read whose structural epoch expectation differs from the epochs in force; nothing was applied.
pub const STRUCTURAL_EPOCHS_MOVED: Code = Code::new("rtdb.epochs/moved", Kind::Conflict(ConflictKind::HeadMoved));
/// A checked structural coordinate no longer distinguishes successive writes.
pub const STRUCTURAL_EPOCHS_EXHAUSTED: Code = Code::new("rtdb.epochs/exhausted", Kind::Unsupported(UnsupportedKind::Unsupported));
/// An erasure epoch expectation on a database with ancestors, whose masks can change it without a local commit.
pub const STRUCTURAL_EPOCHS_ANCESTRY: Code = Code::new("rtdb.epochs/ancestor-erasure", Kind::Unsupported(UnsupportedKind::Unsupported));
/// An expectation naming a dependency domain no table declares at the checked cut, or naming it in a shape it does not
/// take; nothing was applied, and no domain is ever defaulted.
pub const STRUCTURAL_EPOCHS_UNDECLARED: Code = Code::new("rtdb.epochs/undeclared-domain", Kind::Unsupported(UnsupportedKind::Unsupported));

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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const CENSUS_REGISTER: Code = Code { name: "rtdb.census/register", kind: Kind::Incorrect(IncorrectKind::Invalid) };
