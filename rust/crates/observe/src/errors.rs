//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnsupportedKind};

pub const MISSING_STEP_PROVIDER: Code = Code::new(
    "rtdb.metrics/missing-step-provider",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_METRIC_NAME: Code = Code::new(
    "rtdb.observe/invalid-metric-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CAPACITY: Code = Code::new(
    "rtdb.tracing/capacity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SIZE: Code = Code::new(
    "rtdb.tracing/size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
