//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const UNKNOWN_ANALYZER: Code = Code::new(
    "rtdb.search/unknown-analyzer",
    Kind::Incorrect(IncorrectKind::Invalid),
);
