use rtdb_value::error::{Code, FaultKind, InterruptedKind, Kind};

pub const FLUSH_IO: Code = Code::new("rtdb.replication/flush-io", Kind::Fault(FaultKind::Internal));
pub const INGESTION_INTERRUPTED: Code =
    Code::new("rtdb.writer/ingestion-interrupted", Kind::Interrupted(InterruptedKind::Cancelled));
