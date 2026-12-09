//! The error codes `rtdb-edge` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, UnavailableKind};

pub const ADAPTER_RELAY: Code = Code::new("rtdb.edge/adapter-relay", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CLIENT_HELLO: Code = Code::new("rtdb.edge/client-hello", Kind::Incorrect(IncorrectKind::Invalid));
pub const CONTROL_ONLY: Code = Code::new("rtdb.edge/control-only", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A read follower was sent a request only a writing node or the control process answers.
pub const FOLLOWER_READS: Code = Code::new("rtdb.edge/follower-reads", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A draining read follower was relayed a read: it takes no new one, and the node relays it elsewhere.
pub const FOLLOWER_DRAINING: Code = Code::new("rtdb.edge/follower-draining", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FRONT_IO: Code = Code::new("rtdb.edge/front-io", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FRONT_REFUSED: Code = Code::new("rtdb.edge/front-refused", Kind::Unavailable(UnavailableKind::Unavailable));
pub const HELLO_TIMEOUT: Code = Code::new("rtdb.edge/hello-timeout", Kind::Unavailable(UnavailableKind::Unavailable));
pub const INGRESS_IO: Code = Code::new("rtdb.edge/ingress-io", Kind::Unavailable(UnavailableKind::Unavailable));
pub const INGRESS_LIMITS: Code = Code::new("rtdb.edge/ingress-limits", Kind::Incorrect(IncorrectKind::Invalid));
pub const NOT_CONTROL: Code = Code::new("rtdb.edge/not-control", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const NO_NODE: Code = Code::new("rtdb.edge/no-node", Kind::Unavailable(UnavailableKind::Unavailable));
/// A shard peer asked a node that holds no home of a database of more than one shard.
pub const SHARD_PORT: Code = Code::new("rtdb.edge/shard-port", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const SNI: Code = Code::new("rtdb.edge/sni", Kind::Incorrect(IncorrectKind::Invalid));
pub const TAKEOVER_POOL: Code = Code::new("rtdb.edge/takeover-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));
