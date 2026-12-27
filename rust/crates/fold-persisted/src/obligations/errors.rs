
use rtdb_value::error::{Code, Kind, UnsupportedKind};

/// The pool has no sink for the restore work.
pub const RESTORE_UNSUPPORTED: Code = Code::new("rtdb.cell/restore-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));

pub const DUE_EXECUTOR: Code = Code::new("rtdb.maintenance/due-executor", Kind::Fault(rtdb_value::error::FaultKind::Internal));
