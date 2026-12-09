//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind};

pub const INVALID_LOG_EPOCH: Code = Code::new(
    "rtdb.budget/invalid-log-epoch",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_LOG_OFFSET: Code = Code::new(
    "rtdb.budget/invalid-log-offset",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ALLOCATION_SCOPE: Code = Code::new(
    "rtdb.expr/allocation-scope",
    Kind::Fault(FaultKind::Internal),
);
pub const ALLOCATION_SIZE: Code = Code::new(
    "rtdb.expr/allocation-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const PAGE_LAYOUT: Code = Code::new(
    "rtdb.format/page-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb.tx/allocation-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const ALREADY_SELECTED: Code = Code::new(
    "rtdb.version/already-selected",
    Kind::Fault(FaultKind::Internal),
);
pub const RTDB_ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb/allocation-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const MEMORY_BUDGET_EXCEEDED: Code = Code::new(
    "rtdb/memory-budget-exceeded",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub const RESERVATION_BACKING: Code = Code::new(
    "rtdb/reservation-backing",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RESERVATION_BUDGET: Code = Code::new(
    "rtdb/reservation-budget",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RESERVATION_GROWTH: Code = Code::new(
    "rtdb/reservation-growth",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RESERVATION_SHRINK: Code = Code::new(
    "rtdb/reservation-shrink",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RESERVATION_SIZE: Code = Code::new(
    "rtdb/reservation-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const UNDERSIZED_RESERVATION: Code = Code::new(
    "rtdb/undersized-reservation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
