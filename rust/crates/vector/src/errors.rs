//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

pub const CANCELLED: Code = Code::new(
    "rtdb.vector/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const DEFINITION: Code = Code::new(
    "rtdb.vector/definition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CLAIM: Code = Code::new(
    "rtdb.vector/invalid-claim",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMNS: Code = Code::new(
    "rtdb.vector/invalid-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RECALL: Code = Code::new(
    "rtdb.vector/recall",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_OPTION: Code = Code::new(
    "rtdb.vector/unknown-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
