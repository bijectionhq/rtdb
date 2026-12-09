//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, LimitKind};

pub const ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb.metrics/allocation-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const CAPACITY: Code = Code::new(
    "rtdb.tracing/capacity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DECODE: Code = Code::new(
    "rtdb.tracing/decode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SIZE: Code = Code::new(
    "rtdb.tracing/size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
