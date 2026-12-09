//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const SOURCE_MISCONFIGURED: Code = Code::new(
    "rtdb/source-misconfigured",
    Kind::Incorrect(IncorrectKind::Invalid),
);
