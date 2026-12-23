//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, Kind, NotFoundKind, UnavailableKind};

pub const ROW_DEADLINE_INDEX: Code = Code::new("rtdb.fold/row-deadline-index", Kind::Fault(FaultKind::Internal));
/// A page or a root that a reader's head names is not stored. The sweep takes the pages of a superseded head, so the reader takes
/// the head again.
pub const PAGE_MISSING: Code = Code::new("rtdb.fold/row-deadline-page-missing", Kind::Unavailable(UnavailableKind::Unavailable));
/// The same, and the head has not moved since the reader took it. The page is lost.
pub const PAGE_LOST: Code = Code::new("rtdb.fold/row-deadline-page-lost", Kind::Fault(FaultKind::CorruptObject));
pub const CUT_RETIRED: Code = Code::new(rtdb_value::error::CUT_RETIRED, Kind::NotFound(NotFoundKind::CutRetired));
