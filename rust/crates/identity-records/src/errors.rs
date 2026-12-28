use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const CLIENT_DOMAIN: Code = Code::new(
    "rtdb.identity/client-domain",
    Kind::Incorrect(IncorrectKind::Invalid),
);
