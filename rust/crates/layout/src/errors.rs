use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const PAGE_LAYOUT: Code = Code::new("rtdb.layout/page-layout", Kind::Incorrect(IncorrectKind::Invalid));
