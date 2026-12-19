//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnavailableKind};

pub const GENERATION_DESTROYED: Code = Code::new("rtdb.crypt/generation-destroyed", Kind::Fault(FaultKind::Internal));
pub const GENERATION_GAP: Code = Code::new("rtdb.crypt/generation-gap", Kind::Incorrect(IncorrectKind::Invalid));
pub const GENERATION_OVERFLOW: Code = Code::new("rtdb.crypt/generation-overflow", Kind::Fault(FaultKind::Internal));
pub const INVALID_CLAIM: Code = Code::new("rtdb/invalid-claim", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ENVELOPE: Code = Code::new("rtdb.crypt/invalid-envelope", Kind::Fault(FaultKind::Internal));
pub const KEY_DERIVATION: Code = Code::new("rtdb.lineage/key-derivation", Kind::Fault(FaultKind::Internal));
pub const KEY_FILE: Code = Code::new("rtdb.crypt/key-file", Kind::Unavailable(UnavailableKind::Unavailable));
pub const KEY_FILE_TASK: Code = Code::new("rtdb.keys/key-file-task", Kind::Fault(FaultKind::Internal));
pub const KEY_GRANT: Code = Code::new("rtdb.store/key-grant", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEY_HOME: Code = Code::new("rtdb/key-home", Kind::Unavailable(UnavailableKind::Unavailable));
pub const KEY_HOME_FAULT: Code = Code::new("rtdb.keys/key-home-fault", Kind::Fault(FaultKind::Internal));
pub const KEY_MEDIA_DRIFT: Code = Code::new("rtdb.crypt/key-media-drift", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEY_OBJECT: Code = Code::new("rtdb.crypt/key-object", Kind::Fault(FaultKind::Internal));
pub const KEY_OBJECT_NAME: Code = Code::new("rtdb.crypt/key-object-name", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEY_REPLICA_DIVERGED: Code = Code::new("rtdb.crypt/key-replica-diverged", Kind::Fault(FaultKind::Internal));
pub const KEY_SERVICE_ACK_LOST: Code =
    Code::new("rtdb.crypt/key-service-ack-lost", Kind::Unavailable(UnavailableKind::Unavailable));
pub const KEY_SERVICE_UNQUALIFIED: Code =
    Code::new("rtdb/key-service-unqualified", Kind::Incorrect(IncorrectKind::Invalid));
/// A keeper round straddled a deadline (`DeadlineVerdict::Undetermined`): it admits nothing, and it is no evidence that
/// the deadline passed; a fresh round decides.
pub const ROUND_UNDETERMINED: Code =
    Code::new("rtdb.clock/round-undetermined", Kind::Unavailable(UnavailableKind::Unavailable));
pub const RANDOMNESS: Code = Code::new("rtdb.crypt/randomness", Kind::Fault(FaultKind::Internal));
pub const STORAGE_DOMAIN: Code = Code::new("rtdb.crypt/storage-domain", Kind::Incorrect(IncorrectKind::Invalid));
pub const TOKEN_KEY: Code = Code::new("rtdb.crypt/token-key", Kind::Fault(FaultKind::Internal));
pub const UNKNOWN_GENERATION: Code =
    Code::new("rtdb.crypt/unknown-generation", Kind::Unavailable(UnavailableKind::Unavailable));
