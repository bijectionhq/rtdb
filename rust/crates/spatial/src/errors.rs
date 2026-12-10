//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

pub const CANCELLED: Code = Code::new(
    "rtdb.spatial/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const INVALID_CLAIM: Code = Code::new(
    "rtdb.spatial/invalid-claim",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMNS: Code = Code::new(
    "rtdb.spatial/invalid-columns",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ENCODING: Code = Code::new(
    "rtdb.spatial/invalid-encoding",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_OPTION: Code = Code::new(
    "rtdb.spatial/invalid-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_ENCODING: Code = Code::new(
    "rtdb.spatial/unknown-encoding",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_OPTION: Code = Code::new(
    "rtdb.spatial/unknown-option",
    Kind::Incorrect(IncorrectKind::Invalid),
);
