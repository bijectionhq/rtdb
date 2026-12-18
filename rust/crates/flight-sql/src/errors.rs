//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const NOT_AN_UPDATE: Code = Code::new(
    "rtdb.ffi/not-an-update",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TX_CONTROL_AS_SQL: Code = Code::new(
    "rtdb.ffi/tx-control-as-sql",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CONFIGURATION: Code = Code::new(
    "rtdb.flight-sql/configuration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FLIGHT_SQL_TX_CONTROL_AS_SQL: Code = Code::new(
    "rtdb.flight-sql/tx-control-as-sql",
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
pub const INVALID_MEMBER_SCOPE_HEADER: Code = Code::new(
    "rtdb.flight-sql/invalid-member-scope-header",
    Kind::Incorrect(IncorrectKind::Invalid),
);
