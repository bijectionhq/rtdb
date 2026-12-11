//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnavailableKind};

pub const COLLECTION_DATABASE: Code = Code::new("rtdb/collection-database", Kind::Fault(FaultKind::Internal));
pub const DISPOSAL_AWAIT: Code = Code::new("rtdb.reclaim/disposal-await", Kind::Busy(BusyKind::Busy));
pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained", Kind::Busy(BusyKind::Busy));
pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::DisposedMarkLost));
pub const ERASE_AUDIT_FAILED: Code = Code::new("rtdb.multi/erase-audit-failed", Kind::Fault(FaultKind::Internal));
pub const ERASE_AUDIT_UNFINISHED: Code = Code::new("rtdb.multi/erase-audit-unfinished", Kind::Busy(BusyKind::Busy));
pub const ERASE_ISSUER_UNROOTED: Code = Code::new("rtdb.multi/erase-issuer-unrooted", Kind::Busy(BusyKind::Busy));
pub const ERASE_JOB: Code = Code::new("rtdb.multi/erase-job", Kind::Fault(FaultKind::Internal));
/// R60 RE5(a): a placed owner's K11 rewrite is not yet recorded by a durable root of the owner, so the purge receipt waits.
pub const ERASE_CHECKPOINT_PENDING: Code = Code::new("rtdb.erasure/erase-checkpoint-pending", Kind::Busy(BusyKind::Busy));
/// R60 RE5(b): the re-purge of an inherited root left an erased unit reachable, so its successor serves nothing.
pub const REPURGE_INCOMPLETE: Code = Code::new("rtdb.erasure/repurge-incomplete", Kind::Fault(FaultKind::Internal));
pub const ERASE_STAGING_HELD: Code = Code::new("rtdb.erasure/erase-staging-held", Kind::Busy(BusyKind::EraseStagingHeld));
pub const ERASE_RECOVERY_BEHIND: Code = Code::new("rtdb.multi/erase-recovery-behind", Kind::Busy(BusyKind::Busy));
pub const ERASE_PROGRESS: Code = Code::new("rtdb.multi/erase-progress", Kind::Fault(FaultKind::Internal));
pub const ERASURE_INCIDENT: Code = Code::new("rtdb.multi/erasure-incident", Kind::Fault(FaultKind::ErasureIncident));
pub const ERASURE_PATCH: Code = Code::new("rtdb.multi/erasure-patch", Kind::Fault(FaultKind::Internal));
pub const LOST_ENDING: Code = Code::new("rtdb.reclaim/lost-ending", Kind::Fault(FaultKind::Internal));
pub const NOT_DISPOSED: Code = Code::new("rtdb/not-disposed", Kind::Incorrect(IncorrectKind::NotDisposed));
pub const SEAL_UNAVAILABLE: Code =
    Code::new("rtdb.adapter/seal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SUCCESSOR_UNROOTED: Code = Code::new("rtdb.reclaim/successor-unrooted", Kind::Busy(BusyKind::Busy));
pub const UNCERTIFIED_COVERAGE: Code = Code::new("rtdb.reclaim/uncertified-coverage", Kind::Busy(BusyKind::UncertifiedCoverage));
