use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const KEY: Code = Code::new("rtdb.directory/key", Kind::Incorrect(IncorrectKind::Invalid));
