//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, LimitKind};

pub const PARSE_DEPTH_LIMIT: Code = Code::new(
    "rtdb.sql/parse-depth-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const PARSE_WORK_LIMIT: Code = Code::new(
    "rtdb.sql/parse-work-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const SYNTAX_ERROR: Code = Code::new(
    "rtdb.sql/syntax-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
