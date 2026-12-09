//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, InterruptedKind, Kind};

pub const CANCELLED: Code = Code::new(
    "rtdb.vector/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const CORRUPT_FILE: Code = Code::new(
    "rtdb.vector/corrupt-file",
    Kind::Fault(FaultKind::CorruptObject),
);
pub const DEFINITION: Code = Code::new(
    "rtdb.vector/definition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMNS: Code = Code::new(
    "rtdb.vector/invalid-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPEC: Code = Code::new(
    "rtdb.vector/invalid-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const METHOD: Code = Code::new(
    "rtdb.vector/method",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_DECLARATION: Code = Code::new(
    "rtdb.vector/missing-declaration",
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
