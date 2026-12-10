//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

pub const CANCELLED: Code = Code::new(
    "rtdb.ordered-index/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const INVALID_CLAIM: Code = Code::new(
    "rtdb.ordered-index/invalid-claim",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMNS: Code = Code::new(
    "rtdb.ordered-index/invalid-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PARTITION: Code = Code::new(
    "rtdb.ordered-index/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPEC: Code = Code::new(
    "rtdb.ordered-index/invalid-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_OPTION: Code = Code::new(
    "rtdb.ordered-index/unknown-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
