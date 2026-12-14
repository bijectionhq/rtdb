//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const INVALID_PEM: Code = Code::new(
    "rtdb.tls/invalid-pem",
    Kind::Incorrect(IncorrectKind::Invalid),
);
