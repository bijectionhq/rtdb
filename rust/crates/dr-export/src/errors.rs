use rtdb_value::error::{Code, ConflictKind, Kind, UnavailableKind, public};

/// A recovery export names a cut below the database's first root of its own: retried after its first flush.
pub const RECOVERY_UNROOTED: Code = Code::new("rtdb.writer/recovery-unrooted", Kind::Unavailable(UnavailableKind::Unavailable));
/// A recovery export names a cut the keepers have not committed.
pub const RECOVERY_UNCOMMITTED: Code = Code::new("rtdb.writer/recovery-uncommitted", Kind::Unavailable(UnavailableKind::Unavailable));
/// The committed log no longer reaches exactly the recovery cut above its root.
pub const RECOVERY_CUT_UNREACHABLE: Code =
    public::INCOMPLETE_HISTORY.named("rtdb.writer/recovery-cut-unreachable");
/// The record at a recovery cut was written under another writer tenure than the cut names.
pub const RECOVERY_WRITER_EPOCH: Code =
    Code::new("rtdb.writer/recovery-writer-epoch", Kind::Conflict(ConflictKind::Fenced));
