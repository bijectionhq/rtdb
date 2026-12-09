//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, InterruptedKind, Kind};

pub const INVALID_SEARCH_CORPUS: Code = Code::new(
    "rtdb.lang/invalid-search-corpus",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CANCELLED: Code = Code::new(
    "rtdb.search/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const CORRUPT_FILE: Code = Code::new(
    "rtdb.search/corrupt-file",
    Kind::Fault(FaultKind::CorruptObject),
);
pub const INVALID_CLAIM: Code = Code::new(
    "rtdb.search/invalid-claim",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMNS: Code = Code::new(
    "rtdb.search/invalid-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_OPTION: Code = Code::new(
    "rtdb.search/invalid-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PARTITION: Code = Code::new(
    "rtdb.search/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPEC: Code = Code::new(
    "rtdb.search/invalid-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_STATISTICS: Code = Code::new(
    "rtdb.search/invalid-statistics",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_DECLARATION: Code = Code::new(
    "rtdb.search/missing-declaration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_OPTION: Code = Code::new(
    "rtdb.search/unknown-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
