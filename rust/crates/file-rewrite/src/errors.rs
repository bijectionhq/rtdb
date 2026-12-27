//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};

pub const PAGE_PATCH: Code = Code::new("rtdb.format/page-patch", Kind::Incorrect(IncorrectKind::Invalid));
/// A rewrite read rows outside the time bounds that their file records. Reads may have left them out. The rewrite goes on and
/// writes bounds that hold them.
pub const OUTSIDE_BOUNDS: Code = Code::new("rtdb.maintenance/rows-outside-bounds", Kind::Fault(FaultKind::Internal));
/// A rewrite read rows with a unit that their file's unit filter or unit set leaves out, so an erase of the unit may have passed
/// the file over. The rewrite goes on and writes evidence that names every unit of its rows.
pub const UNITS_MISSED: Code = Code::new("rtdb.maintenance/units-missed", Kind::Fault(FaultKind::Internal));
