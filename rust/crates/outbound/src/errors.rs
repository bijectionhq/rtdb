//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnavailableKind};

pub const TLS_CONFIG: Code = Code::new(
    "rtdb.outbound/tls-config",
    Kind::Fault(FaultKind::Internal),
);
pub const OUTBOUND_EGRESS: Code = Code::new(
    "rtdb/outbound-egress",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_HTTP: Code = Code::new(
    "rtdb/outbound-http",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_TIMEOUT: Code = Code::new(
    "rtdb/outbound-timeout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_TLS: Code = Code::new(
    "rtdb/outbound-tls",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_TRANSPORT: Code = Code::new(
    "rtdb/outbound-transport",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
