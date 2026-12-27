//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, LimitKind};

pub(crate) const ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb.metrics/allocation-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub(crate) const CAPACITY: Code = Code::new(
    "rtdb.tracing/capacity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const DECODE: Code = Code::new(
    "rtdb.tracing/decode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const SIZE: Code = Code::new(
    "rtdb.tracing/size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub(crate) const DUPLICATE_INSTRUMENT: Code = Code::new(
    "rtdb.metrics/duplicate-instrument",
    Kind::Incorrect(IncorrectKind::Invalid),
);
