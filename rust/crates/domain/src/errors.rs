//! The codes of a refusal that this crate makes.

use rtdb_value::error::{Code, ConflictKind, Kind, UnsupportedKind};

/// A fresh decision or read whose expected versions differ from those in force; nothing was applied.
pub const TABLE_VERSIONS_MOVED: Code = Code::new("rtdb.versions/moved", Kind::Conflict(ConflictKind::HeadMoved));
/// An expected version is at its limit, where it no longer tells successive writes apart.
pub const TABLE_VERSIONS_EXHAUSTED: Code = Code::new("rtdb.versions/exhausted", Kind::Unsupported(UnsupportedKind::Unsupported));
/// An expected erasure version on a database with ancestors, whose masks can change it without a local commit.
pub const TABLE_VERSIONS_ANCESTRY: Code = Code::new("rtdb.versions/ancestor-erasure", Kind::Unsupported(UnsupportedKind::Unsupported));
