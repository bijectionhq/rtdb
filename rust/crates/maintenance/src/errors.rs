//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{
    BusyKind, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnavailableKind, UnsupportedKind,
};

pub const CAPTURED: Code = Code::new("rtdb.jobs/captured", Kind::Interrupted(InterruptedKind::Cancelled));
pub const CONNECTION_LOST: Code =
    Code::new("rtdb.jobs/connection-lost", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MALFORMED: Code = Code::new("rtdb.jobs/malformed", Kind::Incorrect(IncorrectKind::Invalid));
pub const PAGE_PATCH: Code = Code::new("rtdb.format/page-patch", Kind::Incorrect(IncorrectKind::Invalid));
pub const PUBLICATION_TABLE: Code = Code::new("rtdb.maintenance/publication-table", Kind::Fault(FaultKind::Internal));
pub const ROOT: Code = Code::new("rtdb.jobs/root", Kind::Incorrect(IncorrectKind::Invalid));
pub const ROOT_META: Code = Code::new("rtdb.jobs/root-meta", Kind::Fault(FaultKind::Internal));
/// A rewrite cannot say what became of a row it read, so it publishes nothing and its inputs stay live.
/// The anomaly carries the files it refuses ([`crate::UnaccountedFile`]).
pub const UNACCOUNTED: Code = Code::new("rtdb.maintenance/unaccounted-row", Kind::Fault(FaultKind::Internal));
/// A rewrite read rows outside the time bounds that their file records. Reads may have left them out. The rewrite goes on and
/// writes bounds that hold them.
pub const OUTSIDE_BOUNDS: Code = Code::new("rtdb.maintenance/rows-outside-bounds", Kind::Fault(FaultKind::Internal));
/// A rewrite read rows with a unit that their file's unit filter or unit set leaves out, so an erase of the unit may have passed
/// the file over. The rewrite goes on and writes evidence that names every unit of its rows.
pub const UNITS_MISSED: Code = Code::new("rtdb.maintenance/units-missed", Kind::Fault(FaultKind::Internal));
/// A rewrite read a cell that no reader decodes. It copies the cell as it is stored and goes on.
pub const UNREAD_CELL: Code = Code::new("rtdb.maintenance/unread-cell", Kind::Fault(FaultKind::Internal));
/// A worker's reply that is no publication of the job it was asked for: its record does not decode, or its counts do not
/// close, or it publishes something else. The same build gives it again.
pub const UNUSABLE_REPLY: Code = Code::new("rtdb.jobs/unusable-reply", Kind::Fault(FaultKind::Internal));
/// The cold form cannot hold a value of a warm run, so the run is not graduated. It stays live and warm.
/// The anomaly says so in its context ([`crate::RefusedGraduation`]).
pub const STAYS_WARM: Code = Code::new("rtdb.maintenance/stays-warm", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The builder of a job had not the memory for it. The job's inputs stay live, and it is built again after a pause.
pub const JOB_MEMORY: Code = Code::new("rtdb.maintenance/job-memory", Kind::Busy(BusyKind::ResourceExhausted));
/// The claim on a job's uploads had not the time left that a publication needs. The job's inputs stay live, and it is built
/// again after a pause.
pub const JOB_LATE: Code = Code::new("rtdb.maintenance/job-late", Kind::Busy(BusyKind::Busy));
/// The index sections of a table have stayed without a build. The build goes on being tried.
pub const SECTION_UNBUILT: Code = Code::new("rtdb.maintenance/section-unbuilt", Kind::Fault(FaultKind::Internal));
pub const SECTION_FILE_NOT_NAMED: Code = Code::new("rtdb.index/section-file-not-named", Kind::Fault(FaultKind::Internal));
