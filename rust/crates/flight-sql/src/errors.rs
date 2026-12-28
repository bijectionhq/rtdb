//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, IncorrectKind, Kind};

/// A write changed a column of a query's answer between two of its tickets. The query can be asked again.
pub const COLUMNS_CHANGED: Code = Code::new("rtdb.flight-sql/columns-changed", Kind::Busy(BusyKind::Busy));

pub const CONFIGURATION: Code = Code::new(
    "rtdb.flight-sql/configuration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A header under this server's names that it does not know. Without a refusal its caller would believe that it has effect.
pub const UNKNOWN_HEADER: Code = Code::new(
    "rtdb.flight-sql/unknown-header",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A Flight SQL request header that is duplicated or contains non-ASCII bytes.
pub const INVALID_HEADER: Code = Code::new(
    "rtdb.flight-sql/invalid-header",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CUT_HEADER: Code = Code::new(
    "rtdb.flight-sql/invalid-cut-header",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_VALID_AT_HEADER: Code = Code::new(
    "rtdb.flight-sql/invalid-valid-at-header",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_VALID_TIME_RANGE_HEADER: Code = Code::new(
    "rtdb.flight-sql/invalid-valid-time-range-header",
    Kind::Incorrect(IncorrectKind::Invalid),
);
