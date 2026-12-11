//! Anomalies raised by the typed table engine.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};

pub const ORDERED_SUMMARY: Code = Code::new(
    "rtdb.adapter/ordered-summary",
    Kind::Fault(FaultKind::CorruptObject),
);
pub const INVALID_PREDICATE: Code = Code::new("rtdb.adapter/invalid-predicate", Kind::Incorrect(IncorrectKind::InvalidPredicate));
pub const UNKNOWN_TABLE: Code = Code::new("rtdb/unknown-table", Kind::NotFound(rtdb_value::error::NotFoundKind::Table));
pub const INVALID_HELD_IMAGE: Code = Code::new("rtdb.typed/invalid-held-image", Kind::Incorrect(IncorrectKind::Invalid));
