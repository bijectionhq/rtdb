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

pub(crate) fn outbound(error: bijection_outbound::Error) -> rtdb_value::error::Anomaly {
    use bijection_outbound::Error;
    let code = match error {
        Error::Denied => OUTBOUND_EGRESS,
        Error::Tls => OUTBOUND_TLS,
        Error::Invalid | Error::TooLarge => OUTBOUND_HTTP,
        Error::Grpc(_) | Error::Timeout | Error::Transport => OUTBOUND_TRANSPORT,
    };
    rtdb_value::error::Anomaly::from_code(code, error.to_string())
}
