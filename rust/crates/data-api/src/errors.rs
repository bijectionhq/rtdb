//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, NotFoundKind};

pub const BELOW_ROOT: Code = Code::new(
    "rtdb.cell-logs/below-root",
    Kind::NotFound(NotFoundKind::NotFound),
);
pub const FORK_AT: Code = Code::new(
    "rtdb.cell-logs/fork-at",
    Kind::Incorrect(IncorrectKind::Invalid),
);
