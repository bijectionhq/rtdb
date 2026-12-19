//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind, UnavailableKind};

pub const ALLOCATION_FAILED: Code = Code::new("rtdb/allocation-failed", Kind::Busy(BusyKind::ResourceExhausted));
pub const CEILING_SIZE: Code =
    Code::new("rtdb.temporal/ceiling-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const CHANGE_FEED_UNCOVERED: Code =
    Code::new("rtdb.owned/change-feed-uncovered", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ERASED_ASSERTION: Code = Code::new("rtdb.temporal/erased-assertion", Kind::Incorrect(IncorrectKind::Invalid));
/// Retryable: a re-opened read holds every erase acknowledged so far.
pub const ERASED_SINCE_BASIS: Code = Code::new("rtdb/erased-since-basis", Kind::Busy(BusyKind::Busy));
/// An erase became visible too late to certify its in-flight bound: it stands, and its acknowledgement is refused.
pub const ERASE_ACKNOWLEDGED_LATE: Code = Code::new("rtdb/erase-acknowledged-late", Kind::Fault(FaultKind::ErasureIncident));
pub const HISTORY_ROW_SIZE: Code =
    Code::new("rtdb.temporal/history-row-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const INVALID_ERASURE_BOUNDS: Code =
    Code::new("rtdb/invalid-erasure-bounds", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ERASE_INFLIGHT: Code =
    Code::new("rtdb/invalid-erase-inflight", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_POLYGON: Code = Code::new("rtdb.fold-core/invalid-polygon", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TEMPORAL_BASIS: Code =
    Code::new("rtdb/invalid-temporal-basis", Kind::Incorrect(IncorrectKind::Invalid));
pub const RECORDED_ERASE_INFLIGHT: Code =
    Code::new("rtdb.fold-core/recorded-erase-inflight", Kind::Fault(FaultKind::Internal));
pub const TEMPORAL_CEILING: Code = Code::new("rtdb/temporal-ceiling", Kind::Fault(FaultKind::Internal));
pub const UNSORTED_EVENTS: Code = Code::new("rtdb.fold-core/unsorted-events", Kind::Incorrect(IncorrectKind::Invalid));
pub const TERM_SEQUENCE_OVERFLOW: Code = Code::new(
    "rtdb.format/term-sequence-overflow",
    Kind::Fault(FaultKind::Internal),
);
