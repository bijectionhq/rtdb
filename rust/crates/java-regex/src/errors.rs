//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, LimitKind};

pub const ILLEGAL_ARGUMENT_EXCEPTION: Code = Code::new(
    "rtdb.lang/illegal-argument-exception",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_REPLACEMENT: Code = Code::new(
    "rtdb.regex/invalid-replacement",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATTERN_LIMIT: Code = Code::new(
    "rtdb.regex/pattern-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const UNSUPPORTED_CONSTRUCT: Code = Code::new(
    "rtdb.regex/unsupported-construct",
    Kind::Incorrect(IncorrectKind::Invalid),
);
