//! The error codes `rtdb-pool-feed` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnavailableKind};

pub const CANCELLED: Code = Code::new("rtdb.pool_feed/cancelled", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MALFORMED_POSITION: Code = Code::new("rtdb.pool_feed/malformed-position", Kind::Incorrect(IncorrectKind::Invalid));
pub const POOL_FEED_CODEC: Code = Code::new("rtdb.pool_feed/codec", Kind::Fault(FaultKind::Internal));
pub const POOL_FEED_MALFORMED_FRAME: Code = Code::new("rtdb.pool_feed/malformed-frame", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNAVAILABLE: Code = Code::new("rtdb.pool_feed/unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
