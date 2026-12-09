//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, ConflictKind, UnsupportedKind, FaultKind, IncorrectKind, Kind};

pub const ENCODE: Code = Code::new(
    "rtdb.source-state/encode",
    Kind::Fault(FaultKind::Internal),
);
pub const SOURCE_CREDENTIAL: Code = Code::new(
    "rtdb/source-credential",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SOURCE_ENCODING: Code = Code::new(
    "rtdb/source-encoding",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SOURCE_FRONTIER: Code = Code::new(
    "rtdb/source-frontier",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SOURCE_INVALID_CHARSET: Code = Code::new(
    "rtdb/source-invalid-charset",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SOURCE_KIND: Code = Code::new(
    "rtdb/source-kind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// The bind names a source kind this node's registry does not hold: nothing is applied.
pub const SOURCE_KIND_NOT_INSTALLED: Code = Code::new(
    "rtdb/source-kind-not-installed",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const SOURCE_LEASE: Code = Code::new(
    "rtdb/source-lease",
    Kind::Fault(FaultKind::Internal),
);
pub const SOURCE_MISCONFIGURED: Code = Code::new(
    "rtdb/source-misconfigured",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SOURCE_NOT_OWNER: Code = Code::new(
    "rtdb/source-not-owner",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// The database runs no source, so no source session's binding is current.
pub const SOURCE_NOT_RUNNING: Code = Code::new(
    "rtdb/source-not-running",
    Kind::Conflict(ConflictKind::SourceStale),
);
pub const SOURCE_PROTOCOL: Code = Code::new(
    "rtdb/source-protocol",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A later binding of the source replaced the one the batch or halt was prepared under.
pub const SOURCE_REBOUND: Code = Code::new(
    "rtdb/source-rebound",
    Kind::Conflict(ConflictKind::SourceStale),
);
pub const SOURCE_UPSTREAM_MISMATCH: Code = Code::new(
    "rtdb/source-upstream-mismatch",
    Kind::Incorrect(IncorrectKind::Invalid),
);
