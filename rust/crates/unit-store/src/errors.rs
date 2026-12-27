//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, ConflictKind, FaultKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind, UnavailableKind};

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
pub const CURSOR_EXPIRED: Code = Code::new("rtdb/cursor-expired", Kind::NotFound(NotFoundKind::NotRetained));
pub const EMPTY_RECORD: Code = Code::new("rtdb.unit-store/empty-record", Kind::Fault(FaultKind::Internal));
pub const INVALID_CLAIM: Code = Code::new("rtdb/invalid-claim", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_DEPLOYMENT_ERASURE: Code =
    Code::new("rtdb/invalid-deployment-erasure", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_EXPORT: Code = Code::new("rtdb/invalid-export", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_PARTITION: Code =
    Code::new("rtdb.unit-store/invalid-partition", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_STATE: Code = Code::new("rtdb.maintenance/invalid-state", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TOTAL_PARTITIONS: Code =
    Code::new("rtdb.unit-store/invalid-total-partitions", Kind::Incorrect(IncorrectKind::Invalid));
pub const LINEAGE_DELETED: Code = Code::new("rtdb/lineage-deleted", Kind::Incorrect(IncorrectKind::Invalid));
pub const NEGATIVE_POSITION: Code = Code::new("rtdb.format/negative-position", Kind::Incorrect(IncorrectKind::Invalid));
/// The one code of a damaged stored object in the metrics. The incident names the code that its reader raised.
pub const OBJECT_DAMAGED: Code = Code::new("rtdb.storage/object-damaged", Kind::Fault(FaultKind::CorruptObject));
pub const PAGE_TOKEN_EXPIRED: Code = Code::new("rtdb/page-token-expired", Kind::Incorrect(IncorrectKind::Invalid));
pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::PlainCommitment));
pub const PUBLICATION_DESCRIPTOR: Code =
    Code::new("rtdb.format/publication-descriptor", Kind::Fault(FaultKind::Internal));
pub const RECORD_KEY_LEASE: Code =
    Code::new("rtdb.log/record-key-lease", Kind::Unavailable(UnavailableKind::Unavailable));
pub const RECORD_PAYLOAD: Code = Code::new("rtdb.log/record-payload", Kind::Fault(FaultKind::Internal));
/// The recovery history holds other bytes under an object's name than those the object's own record gives.
pub const RECOVERY_COPY_DIFFERS: Code =
    Code::new("rtdb.storage/recovery-copy-differs", Kind::Fault(FaultKind::CorruptObject));
pub const TOKEN_AUTHORITY_METADATA: Code = Code::new("rtdb/token-authority-metadata", Kind::Fault(FaultKind::Internal));
pub const TOKEN_AUTHORITY_UNAVAILABLE: Code =
    Code::new("rtdb/token-authority-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
