//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::public;
use rtdb_value::error::{Code, ConflictKind, FaultKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, UnsupportedKind};

pub const ALLOCATION_EXHAUSTED: Code = Code::new("rtdb.storage/allocation-exhausted", Kind::Fault(FaultKind::Internal));
pub const ALLOCATION_FILE_LENGTH: Code =
    Code::new("rtdb.storage/allocation-file-length", Kind::Fault(FaultKind::Internal));
/// The database is being disposed of, so its writer claims and stores nothing more.
pub const CLAIMS_CLOSED: Code = Code::new("rtdb.storage/claims-closed", Kind::Conflict(ConflictKind::Fenced));
pub const CLAIM_RANDOMNESS: Code = Code::new("rtdb/claim-randomness", Kind::Fault(FaultKind::Internal));
/// The end asked for a job's upload claims is not later than the one they have, or they have none.
pub const LEASE_NOT_LATER: Code = Code::new("rtdb.storage/lease-not-later", Kind::Conflict(ConflictKind::Conflict));
/// A maintenance scope ended under the work it ran: the work was cancelled by its owner.
pub const MAINTENANCE_CLOSED: Code =
    Code::new("rtdb.maintenance/closed", Kind::Interrupted(InterruptedKind::Cancelled));
pub const EMPTY_RECORD: Code = Code::new("rtdb.unit-store/empty-record", Kind::Fault(FaultKind::Internal));
pub const INVALID_PARTITION: Code =
    Code::new("rtdb.unit-store/invalid-partition", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_STATE: Code = Code::new("rtdb.maintenance/invalid-state", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TOTAL_PARTITIONS: Code =
    Code::new("rtdb.unit-store/invalid-total-partitions", Kind::Incorrect(IncorrectKind::Invalid));
pub const LINEAGE_DELETED: Code = Code::new("rtdb/lineage-deleted", Kind::Incorrect(IncorrectKind::Invalid));
pub const NEGATIVE_POSITION: Code = Code::new("rtdb.format/negative-position", Kind::Incorrect(IncorrectKind::Invalid));
/// The one code of a damaged stored object in the metrics. The incident names the code that its reader raised.
pub const OBJECT_DAMAGED: Code = public::CORRUPT_OBJECT.named("rtdb.storage/object-damaged");
pub const PUBLICATION_DESCRIPTOR: Code =
    Code::new("rtdb.format/publication-descriptor", Kind::Fault(FaultKind::Internal));
/// The recovery history holds other bytes under an object's name than those the object's own record gives.
pub const RECOVERY_COPY_DIFFERS: Code =
    public::CORRUPT_OBJECT.named("rtdb.storage/recovery-copy-differs");

pub const BIRTH_RECORD: Code = Code::new("rtdb/birth-record", Kind::Fault(FaultKind::Internal));
pub const BIRTH_RECORD_FORMAT: Code = Code::new("rtdb/birth-record-format", Kind::Unsupported(UnsupportedKind::Unsupported));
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
pub const HOLD_GATED: Code = public::HOLD_GATED.named("rtdb/hold-gated");
