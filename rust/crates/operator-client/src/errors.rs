use rtdb_value::error::{Code, Kind, UnavailableKind};

pub const ROOT_ADMIN: Code = Code::new("rtdb.cell-api/root-admin", Kind::Unavailable(UnavailableKind::Unavailable));
