//! The error codes `rtdb-net` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind};

pub const ADDRESS_KIND: Code = Code::new("rtdb.net/address-kind", Kind::Incorrect(IncorrectKind::Invalid));
pub const MEMBER_IPV4: Code = Code::new("rtdb.net/member-ipv4", Kind::Incorrect(IncorrectKind::MemberIpv4));
pub const STREAM_SEVERED: Code = Code::new("rtdb.net/stream-severed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const LISTENER_CLOSED: Code = Code::new("rtdb.net/listener-closed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TLS_ACCEPT_FAILED: Code = Code::new("rtdb.net/tls-accept-failed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ADDRESS_IN_USE: Code = Code::new("rtdb.net/address-in-use", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CONNECTION_REFUSED: Code = Code::new("rtdb.net/connection-refused", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TLS_DIAL_FAILED: Code = Code::new("rtdb.net/tls-dial-failed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TLS_PEER_EXPIRED: Code = Code::new("rtdb.net/tls-peer-expired", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ACCEPT_FAILED: Code = Code::new("rtdb.net/accept-failed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const BIND_FAILED: Code = Code::new("rtdb.net/bind-failed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const DIAL_FAILED: Code = Code::new("rtdb.net/dial-failed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const RESOLVE_FAILED: Code = Code::new("rtdb.net/resolve-failed", Kind::Unavailable(UnavailableKind::Unavailable));
