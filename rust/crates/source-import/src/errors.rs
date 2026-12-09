//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnsupportedKind, UnavailableKind};

pub const INVALID_KEYSTORE: Code = Code::new(
    "rtdb.source-import/invalid-keystore",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IO: Code = Code::new(
    "rtdb.source-import/io",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const UNSUPPORTED_IDENTIFIER: Code = Code::new(
    "rtdb.source-import/unsupported-identifier",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const USAGE: Code = Code::new(
    "rtdb.source-import/usage",
    Kind::Incorrect(IncorrectKind::Invalid),
);
