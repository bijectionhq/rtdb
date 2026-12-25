//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnavailableKind, UnsupportedKind};

pub const COLLECTION_DATABASE: Code = Code::new("rtdb/collection-database", Kind::Fault(FaultKind::Internal));
pub const DISPOSAL_AWAIT: Code = Code::new("rtdb.reclaim/disposal-await", Kind::Busy(BusyKind::Busy));
pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained", Kind::Busy(BusyKind::Busy));
/// A disposal without the capability that destroys the key series of its database.
pub const DISPOSAL_WITHOUT_RETIREMENT: Code = Code::new("rtdb.erasure/disposal-without-retirement", Kind::Fault(FaultKind::Internal));
pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::DisposedMarkLost));
pub const ERASE_AUDIT_FAILED: Code = Code::new("rtdb.multi/erase-audit-failed", Kind::Fault(FaultKind::Internal));
pub const ERASE_AUDIT_UNFINISHED: Code = Code::new("rtdb.multi/erase-audit-unfinished", Kind::Busy(BusyKind::Busy));
/// A database that would read a file of the erase is being born. Its edge is settled within its bound, and the timer runs the pass again.
pub const ERASE_BIRTH_UNDER_WAY: Code = Code::new("rtdb.multi/erase-birth-under-way", Kind::Busy(BusyKind::Busy));
pub const ERASE_ISSUER_UNROOTED: Code = Code::new("rtdb.multi/erase-issuer-unrooted", Kind::Busy(BusyKind::Busy));
pub const ERASE_JOB: Code = Code::new("rtdb.multi/erase-job", Kind::Fault(FaultKind::Internal));
/// Two attempts of a pass were spent, because one file or read of the rewrite took longer than the lease of its uploads: 15 minutes
/// for the first attempt, 4 hours for the second.
pub const ERASE_OUTLASTS_LEASE: Code = Code::new("rtdb.multi/erase-outlasts-lease", Kind::Busy(BusyKind::Busy));
pub const ERASE_STAGING_HELD: Code = Code::new("rtdb.erasure/erase-staging-held", Kind::Busy(BusyKind::EraseStagingHeld));
/// A living member of the family has not resolved the erase yet, so the unit postings stay and the pass is not finished.
pub const ERASE_MEMBER_UNRESOLVED: Code = Code::new("rtdb.multi/erase-member-unresolved", Kind::Busy(BusyKind::Busy));
pub const ERASE_RECOVERY_BEHIND: Code = Code::new("rtdb.multi/erase-recovery-behind", Kind::Busy(BusyKind::Busy));
pub const ERASE_PROGRESS: Code = Code::new("rtdb.multi/erase-progress", Kind::Fault(FaultKind::Internal));
pub use rtdb_reclaim::physical::ERASURE_INCIDENT;
pub const ERASURE_PATCH: Code = Code::new("rtdb.multi/erasure-patch", Kind::Fault(FaultKind::Internal));
pub const LOST_ENDING: Code = Code::new("rtdb.reclaim/lost-ending", Kind::Fault(FaultKind::Internal));
pub const NOT_DISPOSED: Code = Code::new("rtdb/not-disposed", Kind::Incorrect(IncorrectKind::NotDisposed));
pub const OWNER_REFERENCE: Code = Code::new("rtdb.erasure/owner-reference", Kind::Unsupported(UnsupportedKind::Unsupported));
/// Some object that a recovery point needs is damaged or gone here, or its copy differs, so the point was not published.
pub const RECOVERY_POINT_INCOMPLETE: Code = Code::new("rtdb.erasure/recovery-point-incomplete", Kind::Fault(FaultKind::CorruptObject));
/// The object of a database's newest root does not open. The database's own collection replaces it.
pub const ROOT_DAMAGED: Code = Code::new("rtdb.erasure/root-damaged", Kind::Busy(BusyKind::Busy));
pub const SEAL_UNAVAILABLE: Code =
    Code::new("rtdb.adapter/seal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SUCCESSOR_UNROOTED: Code = Code::new("rtdb.reclaim/successor-unrooted", Kind::Busy(BusyKind::Busy));
pub const UNCERTIFIED_COVERAGE: Code = Code::new("rtdb.reclaim/uncertified-coverage", Kind::Busy(BusyKind::UncertifiedCoverage));
