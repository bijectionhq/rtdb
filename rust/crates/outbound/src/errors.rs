//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnavailableKind};

pub const OAUTH_ENDPOINT: Code = Code::new(
    "rtdb.outbound/oauth-endpoint",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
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
pub const OUTBOUND_OAUTH: Code = Code::new(
    "rtdb/outbound-oauth",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OUTBOUND_OAUTH_UNAUTHORIZED: Code = Code::new(
    "rtdb/outbound-oauth-unauthorized",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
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
