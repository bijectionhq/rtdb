use rtdb_value::error::{Code, IncorrectKind, Kind};

/// A text that no side index may be named.
pub const INVALID_NAME: Code = Code::new("rtdb.index/invalid-name", Kind::Incorrect(IncorrectKind::Invalid));
