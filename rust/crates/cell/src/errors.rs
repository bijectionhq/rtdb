//! Refusals local to cell execution.

use rtdb_value::error::{Code, FaultKind, Kind};

pub const UNEXPECTED_PAGE: Code = Code::new("rtdb.cell/unexpected-page", Kind::Fault(FaultKind::Internal));
