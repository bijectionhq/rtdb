//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{
    BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, UnavailableKind,
};

pub const CAPTURED: Code = Code::new("rtdb.jobs/captured", Kind::Interrupted(InterruptedKind::Cancelled));
pub const COMPACTION_WORKER: Code = Code::new("rtdb.maintenance/compaction-worker", Kind::Fault(FaultKind::Internal));
pub const CONNECTION_LOST: Code =
    Code::new("rtdb.jobs/connection-lost", Kind::Unavailable(UnavailableKind::Unavailable));
pub const DERIVED_REFUSED: Code = Code::new("rtdb.maintenance/derived-refused", Kind::Fault(FaultKind::Internal));
pub const MALFORMED: Code = Code::new("rtdb.jobs/malformed", Kind::Incorrect(IncorrectKind::Invalid));
pub const ONLINE_INDEX_ABORTED: Code =
    Code::new("rtdb.maintenance/online-index-aborted", Kind::Conflict(ConflictKind::Conflict));
pub const ONLINE_INDEX_CUTOVER_CONTENTION: Code =
    Code::new("rtdb.maintenance/online-index-cutover-contention", Kind::Busy(BusyKind::Busy));
pub const ONLINE_INDEX_NOT_FOUND: Code =
    Code::new("rtdb.maintenance/online-index-not-found", Kind::NotFound(NotFoundKind::NotFound));
pub const ONLINE_INDEX_OUT_OF_ORDER: Code =
    Code::new("rtdb.maintenance/online-index-out-of-order", Kind::Incorrect(IncorrectKind::InputOutOfOrder));
pub const PAGE_PATCH: Code = Code::new("rtdb.format/page-patch", Kind::Incorrect(IncorrectKind::Invalid));
pub const PUBLICATION_TABLE: Code = Code::new("rtdb.maintenance/publication-table", Kind::Fault(FaultKind::Internal));
pub const ROOT: Code = Code::new("rtdb.jobs/root", Kind::Incorrect(IncorrectKind::Invalid));
pub const ROOT_META: Code = Code::new("rtdb.jobs/root-meta", Kind::Fault(FaultKind::Internal));
pub const SECTION_FILE_NOT_NAMED: Code = Code::new("rtdb.index/section-file-not-named", Kind::Fault(FaultKind::Internal));
