//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, LimitKind};

pub const ALLOCATION_SCOPE: Code = Code::new(
    "rtdb.expr/allocation-scope",
    Kind::Fault(FaultKind::Internal),
);
pub const ALLOCATION_SIZE: Code = Code::new(
    "rtdb.expr/allocation-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb.tx/allocation-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const RTDB_ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb/allocation-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const MEMORY_BUDGET_EXCEEDED: Code = Code::new(
    "rtdb/memory-budget-exceeded",
    Kind::Busy(BusyKind::ResourceExhausted),
);
/// Refusal of a charge past the ceiling a speculative step set on the read's admission.
pub const SPECULATION_ALLOWANCE: Code = Code::new("rtdb/speculation-allowance", Kind::Busy(BusyKind::ResourceExhausted));
/// One erase reads more than `memory::ERASE_READ_BYTES`. The writer answers it as a fault of its own.
pub const ERASE_READS_TOO_LONG: Code = Code::new("rtdb/erase-reads-too-long", Kind::Busy(BusyKind::ResourceExhausted));
/// One page that an erase goes through takes more than `memory::ERASE_PAGE_BYTES`. The writer answers it as a fault of its own.
pub const ERASE_PAGE_TOO_LARGE: Code = Code::new("rtdb/erase-page-too-large", Kind::Busy(BusyKind::ResourceExhausted));
/// Another erase of the node holds the memory beyond its budget. The writer waits for it.
pub const ERASE_RESERVE_LENT: Code = Code::new("rtdb/erase-reserve-lent", Kind::Busy(BusyKind::ResourceExhausted));
/// A budget stands under more others than `memory::MOST_LEVELS` allows. The code that opened it is wrong, and no limit helps.
pub const TOO_MANY_BUDGET_LEVELS: Code = Code::new("rtdb/too-many-budget-levels", Kind::Fault(FaultKind::Internal));
/// A read, or the decision of a write, needs more memory than its budget ever gives. Waiting does not help: a smaller request or a
/// larger budget does.
pub const READ_OVER_MEMORY: Code = Code::new(
    "rtdb/read-over-memory",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)),
);
pub const RESERVATION_BACKING: Code = Code::new(
    "rtdb/reservation-backing",
    Kind::Fault(FaultKind::Internal),
);
pub const RESERVATION_BUDGET: Code = Code::new(
    "rtdb/reservation-budget",
    Kind::Fault(FaultKind::Internal),
);
pub const RESERVATION_SIZE: Code = Code::new(
    "rtdb/reservation-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const UNDERSIZED_RESERVATION: Code = Code::new(
    "rtdb/undersized-reservation",
    Kind::Fault(FaultKind::Internal),
);
