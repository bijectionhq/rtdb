//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind};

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
pub const DEVELOPMENT_TLS: Code = Code::new(
    "rtdb.flight-sql/development-tls",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const STANDALONE: Code = Code::new(
    "rtdb.flight-sql/standalone",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRANSPORT: Code = Code::new(
    "rtdb.flight-sql/transport",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const FLIGHT_SQL_TX_CONTROL_AS_SQL: Code = Code::new(
    "rtdb.flight-sql/tx-control-as-sql",
    Kind::Incorrect(IncorrectKind::Invalid),
);
