//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind, UnavailableKind};

pub const ALLOCATION_FAILED: Code = Code::new("rtdb/allocation-failed", Kind::Busy(BusyKind::ResourceExhausted));
pub const CEILING_SIZE: Code =
    Code::new("rtdb.temporal/ceiling-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const CHANGE_FEED_UNCOVERED: Code =
    Code::new("rtdb.owned/change-feed-uncovered", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CORRUPT_SECTION: Code = Code::new("rtdb.index/corrupt-section", Kind::Fault(FaultKind::CorruptObject));
pub const DUPLICATE_INDEX_ENTRY: Code =
    Code::new("rtdb.index/duplicate-entry", Kind::Fault(FaultKind::Internal));
pub const ERASED_ASSERTION: Code = Code::new("rtdb.temporal/erased-assertion", Kind::Incorrect(IncorrectKind::Invalid));
pub const ERASED_SINCE_BASIS: Code = Code::new(crate::erasure::ERASED_SINCE_BASIS, Kind::Busy(BusyKind::Busy));
pub const HISTORY_ROW_SIZE: Code =
    Code::new("rtdb.temporal/history-row-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const INVALID_PROJECTION: Code = Code::new("rtdb.index/invalid-projection", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ERASE_INFLIGHT: Code =
    Code::new("rtdb/invalid-erase-inflight", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_POLYGON: Code = Code::new("rtdb.fold-core/invalid-polygon", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TEMPORAL_BASIS: Code =
    Code::new("rtdb/invalid-temporal-basis", Kind::Incorrect(IncorrectKind::Invalid));
pub const NO_STAGED_INDEX: Code = Code::new("rtdb.index/no-staged-generation", Kind::Incorrect(IncorrectKind::Invalid));
pub const RECORDED_ERASE_INFLIGHT: Code =
    Code::new("rtdb.fold-core/recorded-erase-inflight", Kind::Fault(FaultKind::Internal));
pub const SECTION_MISSING: Code = Code::new("rtdb.index/section-missing", Kind::Fault(FaultKind::Internal));
pub const STAGED_INDEX_UNCOVERED: Code =
    Code::new("rtdb.index/staged-uncovered", Kind::Busy(BusyKind::Busy));
pub const TEMPORAL_CEILING: Code = Code::new("rtdb/temporal-ceiling", Kind::Fault(FaultKind::Internal));
pub const UNSORTED_EVENTS: Code = Code::new("rtdb.fold-core/unsorted-events", Kind::Incorrect(IncorrectKind::Invalid));
pub const TERM_SEQUENCE_OVERFLOW: Code = Code::new(
    "rtdb.format/term-sequence-overflow",
    Kind::Fault(FaultKind::Internal),
);
