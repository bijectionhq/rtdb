//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const UNKNOWN_ANALYZER: Code = Code::new(
    "rtdb.search/unknown-analyzer",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const INVALID_SEARCH_QUERY: Code = Code::new(
    "rtdb.search/invalid-search-query",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const INVALID_SPEC: Code = Code::new(
    "rtdb.search/invalid-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
