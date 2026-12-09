//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, Kind};

pub const DETERMINISTIC_RUNTIME: Code = Code::new(
    "rtdb.effects/deterministic-runtime",
    Kind::Fault(FaultKind::Internal),
);
pub const ENTROPY: Code = Code::new(
    "rtdb.effects/entropy",
    Kind::Fault(FaultKind::Internal),
);
pub const THREAD_CPU: Code = Code::new(
    "rtdb.effects/thread-cpu",
    Kind::Fault(FaultKind::Internal),
);
