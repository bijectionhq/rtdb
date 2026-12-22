use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, Kind, UnsupportedKind};

pub const COLLECTION_KEY: Code = Code::new("rtdb/collection-key", Kind::Fault(FaultKind::Internal));
pub const DISPOSAL_TOMBSTONE: Code = Code::new("rtdb/disposal-tombstone", Kind::Fault(FaultKind::Internal));
pub const RETIREMENT_FORMAT: Code = Code::new("rtdb/retirement-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const RETIREMENT_RECORD: Code = Code::new("rtdb/retirement-record", Kind::Fault(FaultKind::Internal));
pub const ROOT_REGISTRY: Code = Code::new("rtdb/root-registry", Kind::Fault(FaultKind::Internal));
pub const ROOT_REGISTRY_FORMAT: Code = Code::new("rtdb/root-registry-format", Kind::Unsupported(UnsupportedKind::Unsupported));
/// An edit would leave a `RootRegister` without a covered root at or beyond its newest one.
pub const ROOT_REGRESSED: Code = Code::new("rtdb/root-regressed", Kind::Fault(FaultKind::Regressed));
/// The root a writer opened from was released before its register edit. The next recovery skips it.
pub const ROOT_RELEASED: Code = Code::new("rtdb/root-released", Kind::Busy(BusyKind::Busy));
/// A stale writer epoch tried to overwrite a `RootRegister`.
pub const WRITER_FENCED: Code = Code::new("rtdb/writer-fenced", Kind::Conflict(ConflictKind::Fenced));
