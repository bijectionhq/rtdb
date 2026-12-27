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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_SPEC: Code = Code {
    detail: None,
    name: "rtdb.search/invalid-spec",
    kind: Kind::Incorrect(IncorrectKind::Invalid),
};
