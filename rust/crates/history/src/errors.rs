//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, Kind, UnsupportedKind};

pub const ABSENT_SNAPSHOT: Code = Code::new("rtdb.history/absent-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
pub const DUPLICATE_CLAIM: Code = Code::new("rtdb.history/duplicate-claim", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_PIN: Code = Code::new("rtdb/fork-pin", Kind::Fault(FaultKind::Internal));
pub const FORK_RANGE: Code = Code::new("rtdb/fork-range", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ADMISSION: Code =
    Code::new("rtdb.history/invalid-admission", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_BIRTH: Code = Code::new("rtdb.history/invalid-birth", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ENTRY: Code = Code::new("rtdb.history/invalid-entry", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_RESTORE: Code = Code::new("rtdb.history/invalid-restore", Kind::Fault(FaultKind::Internal));
pub const MISSING_SNAPSHOT: Code = Code::new("rtdb.history/missing-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
pub const SPLIT_FILTER: Code = Code::new("rtdb/split-filter", Kind::Fault(FaultKind::Internal));
pub const FRAME_HEADER: Code = Code::new("rtdb.adapter/frame-header", Kind::Fault(FaultKind::Internal));
pub const FRAME_EXTENSION_UNSUPPORTED: Code =
    Code::new("rtdb/frame-extension-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The requested cut still needs a verifying certificate (R79 §3.5).
pub const CERTIFICATE_REQUIRED: Code = Code::new("rtdb.shard/certificate-required", Kind::Busy(BusyKind::Busy));
/// The requested owner does not hold this scope.
pub const SHARD_MOVED: Code = Code::new("rtdb.shard/moved", Kind::Conflict(ConflictKind::ShardMoved));

pub const SHARD_FRAME_UNSUPPORTED: Code = Code::new("rtdb/shard-frame-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const STREAM_MISALIGNED: Code = Code::new("rtdb/stream-misaligned", Kind::Fault(FaultKind::Internal));
pub const VERSION_UNMAPPED: Code = Code::new("rtdb/version-unmapped", Kind::Fault(FaultKind::Internal));
/// R79 §3.3: a cut certificate, or single-log evidence, that fails any step of its verifier (`rtdb_shard_proof::verify`, or the base judge `certificate::judge`).
pub const CERTIFICATE_INVALID: Code = Code::new("rtdb.shard/certificate-invalid", Kind::Incorrect(IncorrectKind::Invalid));
