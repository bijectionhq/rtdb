//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, ConflictKind, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, NotFoundKind, UnavailableKind};

pub const ALLOCATION_EXHAUSTED: Code = Code::new("rtdb.storage/allocation-exhausted", Kind::Fault(FaultKind::Internal));
pub const ALLOCATION_FILE_LENGTH: Code =
    Code::new("rtdb.storage/allocation-file-length", Kind::Fault(FaultKind::Internal));
pub const BACKUP_OBJECT_VERSION: Code = Code::new("rtdb.store/backup-object-version", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const BIRTH_RECORD: Code = Code::new("rtdb/birth-record", Kind::Fault(FaultKind::Internal));
pub const BIRTH_RECORD_FORMAT: Code = Code::new("rtdb/birth-record-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const CLAIM_RANDOMNESS: Code = Code::new("rtdb/claim-randomness", Kind::Fault(FaultKind::Internal));
/// A maintenance scope ended under the work it ran: the work was cancelled by its owner.
pub const MAINTENANCE_CLOSED: Code =
    Code::new("rtdb.maintenance/closed", Kind::Interrupted(InterruptedKind::Cancelled));
pub const COLLECTION_KEY: Code = Code::new("rtdb/collection-key", Kind::Fault(FaultKind::Internal));
pub const CURSOR_EXPIRED: Code = Code::new("rtdb/cursor-expired", Kind::NotFound(NotFoundKind::NotFound));
/// A reference between databases names its own owner (SHARD-v2 R60 P1 §6).
pub const DATABASE_REFERENCE: Code = Code::new("rtdb/database-reference", Kind::Fault(FaultKind::Internal));
/// A stored reference between databases is of a format this node does not read (SHARD-v2 R60 P1 §6).
pub const DATABASE_REFERENCE_FORMAT: Code =
    Code::new("rtdb/database-reference-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const DISPOSAL_TOMBSTONE: Code = Code::new("rtdb/disposal-tombstone", Kind::Fault(FaultKind::Internal));
pub const EMPTY_RECORD: Code = Code::new("rtdb.unit-store/empty-record", Kind::Fault(FaultKind::Internal));
pub const FILE_SIZE: Code = Code::new("rtdb.store/file-size", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORMAT_UNSUPPORTED: Code = Code::new("rtdb/format-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_EDGE_MISSING: Code = Code::new("rtdb/fork-edge-missing", Kind::Fault(FaultKind::Internal));
pub const FORK_PARENT_CONFLICT: Code = Code::new("rtdb/fork-parent-conflict", Kind::Fault(FaultKind::Internal));
pub const FORK_ROOT_REFERENCE_FORMAT: Code = Code::new("rtdb/fork-root-reference-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const INVALID_DEPLOYMENT_ERASURE: Code =
    Code::new("rtdb/invalid-deployment-erasure", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_EXPORT: Code = Code::new("rtdb/invalid-export", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_PARTITION: Code =
    Code::new("rtdb.unit-store/invalid-partition", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_STATE: Code = Code::new("rtdb.maintenance/invalid-state", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TOTAL_PARTITIONS: Code =
    Code::new("rtdb.unit-store/invalid-total-partitions", Kind::Incorrect(IncorrectKind::Invalid));
pub const LINEAGE_CYCLE: Code = Code::new("rtdb/lineage-cycle", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_DELETED: Code = Code::new("rtdb/lineage-deleted", Kind::Incorrect(IncorrectKind::Invalid));
pub const LINEAGE_DESTROYED: Code = Code::new("rtdb/lineage-destroyed", Kind::NotFound(NotFoundKind::NotFound));
pub const LINEAGE_MANIFEST: Code = Code::new("rtdb/lineage-manifest", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_MANIFEST_FORMAT: Code = Code::new("rtdb/lineage-manifest-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const LINEAGE_UNLINKED: Code = Code::new("rtdb/lineage-unlinked", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_UNRESOLVED: Code = Code::new("rtdb/lineage-unresolved", Kind::Incorrect(IncorrectKind::Invalid));
pub const NEGATIVE_POSITION: Code = Code::new("rtdb.format/negative-position", Kind::Incorrect(IncorrectKind::Invalid));
pub const HOLD_GATED: Code = Code::new("rtdb/hold-gated", Kind::Conflict(ConflictKind::HoldGated));
pub const PAGE_TOKEN_EXPIRED: Code = Code::new("rtdb/page-token-expired", Kind::Incorrect(IncorrectKind::Invalid));
pub const PLAINTEXT_DELIVERY_EXPIRED: Code =
    Code::new("rtdb.storage/plaintext-delivery-expired", Kind::Conflict(ConflictKind::ReadExpired));
pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::PlainCommitment));
pub const PUBLICATION_DESCRIPTOR: Code =
    Code::new("rtdb.format/publication-descriptor", Kind::Fault(FaultKind::Internal));
pub const RECORD_KEY_LEASE: Code =
    Code::new("rtdb.log/record-key-lease", Kind::Unavailable(UnavailableKind::Unavailable));
pub const RECORD_PAYLOAD: Code = Code::new("rtdb.log/record-payload", Kind::Fault(FaultKind::Internal));
pub const RETIREMENT_FORMAT: Code = Code::new("rtdb/retirement-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const RETIREMENT_RECORD: Code = Code::new("rtdb/retirement-record", Kind::Fault(FaultKind::Internal));
pub const ROOT_REGISTRY: Code = Code::new("rtdb/root-registry", Kind::Fault(FaultKind::Internal));
pub const ROOT_REGISTRY_FORMAT: Code = Code::new("rtdb/root-registry-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const STALE_WORK_BOUND_LOWERED: Code = Code::new("rtdb/stale-work-bound-lowered", Kind::Incorrect(IncorrectKind::Invalid));
pub const TOKEN_AUTHORITY_METADATA: Code = Code::new("rtdb/token-authority-metadata", Kind::Fault(FaultKind::Internal));
pub const TOKEN_AUTHORITY_UNAVAILABLE: Code =
    Code::new("rtdb/token-authority-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
/// A stale writer epoch tried to overwrite a `RootRegister`.
pub const WRITER_FENCED: Code = Code::new("rtdb/writer-fenced", Kind::Conflict(ConflictKind::Fenced));
