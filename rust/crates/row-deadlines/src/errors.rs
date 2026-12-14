//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, Kind};

pub const ROW_DEADLINE_INDEX: Code = Code::new("rtdb.fold/row-deadline-index", Kind::Fault(FaultKind::Internal));
