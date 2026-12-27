//! Anomalies raised by the shared index model.

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind, UnavailableKind};

pub const CORRUPT_SECTION: Code = public::CORRUPT_OBJECT.named("rtdb.index/corrupt-section");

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
