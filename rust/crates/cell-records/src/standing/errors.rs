//! The error codes `rtdb-standing` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, ConflictKind, Kind};

pub const MULTI_HEAD_MOVED: Code = Code::new("rtdb.multi/head-moved", Kind::Conflict(ConflictKind::Conflict));
pub const STANDING_NON_ERASE_RECORD: Code = Code::new("rtdb.multi/standing-non-erase-record", Kind::Conflict(ConflictKind::Conflict));
pub const STANDING_STATE: Code = Code::new("rtdb.multi/standing-state", Kind::Conflict(ConflictKind::StandingState));
