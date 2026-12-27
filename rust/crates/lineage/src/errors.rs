use rtdb_value::error::{Code, ConflictKind, FaultKind, IncorrectKind, Kind, NotFoundKind, UnsupportedKind};

pub const BIRTH_RECORD: Code = Code::new("rtdb/birth-record", Kind::Fault(FaultKind::Internal));
pub const BIRTH_RECORD_FORMAT: Code = Code::new("rtdb/birth-record-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORMAT_UNSUPPORTED: Code = Code::new("rtdb/format-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_EDGE_MISSING: Code = Code::new("rtdb/fork-edge-missing", Kind::Fault(FaultKind::Internal));
pub const FORK_PARENT_CONFLICT: Code = Code::new("rtdb/fork-parent-conflict", Kind::Fault(FaultKind::Internal));
pub const FORK_ROOT_REFERENCE_FORMAT: Code = Code::new("rtdb/fork-root-reference-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FENCE_ISSUER_ENDED: Code = Code::new("rtdb/fence-issuer-ended", Kind::NotFound(NotFoundKind::Database));
pub const LINEAGE_CYCLE: Code = Code::new("rtdb/lineage-cycle", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_MANIFEST: Code = Code::new("rtdb/lineage-manifest", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_MANIFEST_FORMAT: Code = Code::new("rtdb/lineage-manifest-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const LINEAGE_REGISTER_LOST: Code = Code::new("rtdb/lineage-register-lost", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_UNLINKED: Code = Code::new("rtdb/lineage-unlinked", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_UNRESOLVED: Code = Code::new("rtdb/lineage-unresolved", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNCONFIRMED_HOLDS_FULL: Code = Code::new("rtdb/unconfirmed-holds-full", Kind::Fault(FaultKind::Internal));
pub const UNCONFIRMED_HOLDS_MISSING: Code = Code::new("rtdb/unconfirmed-holds-missing", Kind::Fault(FaultKind::Internal));
pub const LOST_REGION_UNKNOWN: Code = Code::new("rtdb/lost-region-unknown", Kind::Incorrect(IncorrectKind::Invalid));
pub const HOLD_GATED: Code = Code::new("rtdb/hold-gated", Kind::Conflict(ConflictKind::HoldGated));
