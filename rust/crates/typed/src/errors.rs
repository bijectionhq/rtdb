//! Anomalies raised by the typed engine.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind};

pub const CORRUPT_SECTION: Code = Code::new("rtdb.index/corrupt-section", Kind::Fault(FaultKind::CorruptObject));

pub const DUPLICATE_INDEX_ENTRY: Code =
    Code::new("rtdb.index/duplicate-entry", Kind::Fault(FaultKind::Internal));

pub const INVALID_PROJECTION: Code = Code::new("rtdb.index/invalid-projection", Kind::Incorrect(IncorrectKind::Invalid));

pub const NO_STAGED_INDEX: Code = Code::new("rtdb.index/no-staged-generation", Kind::Incorrect(IncorrectKind::Invalid));

pub const SECTION_MISSING: Code = Code::new("rtdb.index/section-missing", Kind::Fault(FaultKind::Internal));

pub const STAGED_INDEX_UNCOVERED: Code =
    Code::new("rtdb.index/staged-uncovered", Kind::Busy(BusyKind::Busy));

pub const VECTOR_WORK: Code = Code::new(
    "rtdb.index/vector-work", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)),
);

pub const VECTOR_UNCALIBRATED: Code = Code::new(
    "rtdb.index/vector-uncalibrated", Kind::Unavailable(UnavailableKind::VectorUncalibrated),
);

pub const ORDERED_SUMMARY: Code = Code::new(
    "rtdb.adapter/ordered-summary",
    Kind::Fault(FaultKind::CorruptObject),
);
pub const INVALID_PREDICATE: Code = Code::new("rtdb.adapter/invalid-predicate", Kind::Incorrect(IncorrectKind::InvalidPredicate));
pub const UNKNOWN_TABLE: Code = Code::new("rtdb/unknown-table", Kind::NotFound(rtdb_value::error::NotFoundKind::Table));

pub const INVALID_SPATIAL: Code = Code::new(
    "rtdb.spatial/invalid",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SPATIAL_WORK_LIMIT: Code = Code::new(
    "rtdb.spatial/work-limit",
    Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
);
