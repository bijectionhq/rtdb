use rtdb_value::error::{Code, FaultKind, Kind};

pub const ROOT_MISSING: Code = Code::new("rtdb/root-missing", Kind::Fault(FaultKind::Internal));
