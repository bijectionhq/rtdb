//! Anomalies raised by the typed table engine.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};
use rtdb_value::error::{BusyKind, ConflictKind};

pub const ORDERED_SUMMARY: Code = Code::new(
    "rtdb.adapter/ordered-summary",
    Kind::Fault(FaultKind::CorruptObject),
);
pub const INVALID_PREDICATE: Code = Code::new("rtdb.adapter/invalid-predicate", Kind::Incorrect(IncorrectKind::InvalidPredicate));
pub const UNKNOWN_TABLE: Code = Code::new("rtdb/unknown-table", Kind::NotFound(rtdb_value::error::NotFoundKind::Table));
pub const INVALID_HELD_IMAGE: Code = Code::new("rtdb.typed/invalid-held-image", Kind::Incorrect(IncorrectKind::Invalid));
pub const FENCED: Code = Code::new("rtdb/fenced", Kind::Conflict(ConflictKind::Conflict));
pub const FENCES_UNCONFIRMED: Code = Code::new("rtdb/fences-unconfirmed", Kind::Conflict(ConflictKind::Conflict));
pub const FENCES_UNENROLLED: Code = Code::new("rtdb/fences-unenrolled", Kind::Busy(BusyKind::Busy));
pub const INCARNATION_CHANGED: Code = Code::new("rtdb/incarnation-changed", Kind::Conflict(ConflictKind::Conflict));
pub const FENCE_LINEAGE_SUPERSEDED: Code = Code::new("rtdb/fence-lineage-superseded", Kind::Conflict(ConflictKind::Conflict));
pub const FENCE_REGISTER_BEHIND: Code = Code::new("rtdb/fence-register-behind", Kind::Busy(BusyKind::Busy));
pub const FENCE_REGISTER_REBUILT: Code = Code::new("rtdb/fence-register-rebuilt", Kind::Busy(BusyKind::Busy));
pub const FENCE_REGISTERS_UNAVAILABLE: Code = Code::new("rtdb/fence-registers-unavailable", Kind::Busy(BusyKind::Busy));
