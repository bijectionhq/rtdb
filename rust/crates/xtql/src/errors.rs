//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const EDN_READER: Code = Code::new(
    "xtql/edn-reader",
    Kind::Incorrect(IncorrectKind::Invalid),
);
