//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnsupportedKind};

pub const SERVICE_ABSENT: Code = Code::new(
    "rtdb.native-api/service-absent",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNIMPLEMENTED: Code = Code::new(
    "rtdb.native-api/unimplemented",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const BRANCHES_RETIRED: Code = Code::new(
    "rtdb/branches-retired",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const RTDB_INVALID_REQUEST: Code = Code::new(
    "rtdb/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);
