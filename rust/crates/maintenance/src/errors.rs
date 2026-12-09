//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, UnavailableKind};

pub const CAPTURED: Code = Code::new("rtdb.jobs/captured", Kind::Interrupted(InterruptedKind::Cancelled));
pub const COMPACTION_WORKER: Code = Code::new("rtdb.maintenance/compaction-worker", Kind::Fault(FaultKind::Internal));
pub const CONNECTION_LOST: Code =
    Code::new("rtdb.jobs/connection-lost", Kind::Unavailable(UnavailableKind::Unavailable));
pub const DERIVED_REFUSED: Code = Code::new("rtdb.maintenance/derived-refused", Kind::Fault(FaultKind::Internal));
pub const KIND_UNREGISTERED: Code = Code::new("rtdb.jobs/kind-unregistered", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const MALFORMED: Code = Code::new("rtdb.jobs/malformed", Kind::Incorrect(IncorrectKind::Invalid));
pub const PAGE_PATCH: Code = Code::new("rtdb.format/page-patch", Kind::Incorrect(IncorrectKind::Invalid));
pub const PUBLICATION_TABLE: Code = Code::new("rtdb.maintenance/publication-table", Kind::Fault(FaultKind::Internal));
pub const REWRITE_STAGING: Code = Code::new("rtdb.maintenance/rewrite-staging", Kind::Fault(FaultKind::Internal));
pub const ROOT: Code = Code::new("rtdb.jobs/root", Kind::Incorrect(IncorrectKind::Invalid));
pub const ROOT_META: Code = Code::new("rtdb.jobs/root-meta", Kind::Fault(FaultKind::Internal));
pub const WORKER_UNREACHABLE: Code =
    Code::new("rtdb.jobs/worker-unreachable", Kind::Unavailable(UnavailableKind::Unavailable));
