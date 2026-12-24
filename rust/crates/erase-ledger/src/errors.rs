//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, Kind, LimitKind, UnavailableKind, UnsupportedKind};

pub const ERASE_LEDGER: Code = Code::new("rtdb.multi/erase-ledger", Kind::Fault(FaultKind::Internal));
pub const ERASE_LEDGER_BUDGET: Code = Code::new(rtdb_value::error::Overload::Erase.code(),
    Kind::Busy(BusyKind::Overloaded(rtdb_value::error::Overload::Erase)));
/// An answer over rows was asked for before any erase ledger of the database was read. Whoever asks reads them first.
pub const ERASES_UNREAD: Code = Code::new("rtdb.erasure/erases-unread", Kind::Unavailable(UnavailableKind::Unavailable));
/// A question needs rows of old erases that stay in the ledger, and the ledger could not be read. Whether an erase explains
/// what was found is not known now. It is neither "erased" nor "lost", and a later try can answer.
pub const ERASES_NOT_KNOWN: Code = Code::new("rtdb.erasure/erases-not-known", Kind::Unavailable(UnavailableKind::Unavailable));
/// More units of one write have to be looked up among the older erases than one write may keep answers for. No repeat helps: the
/// caller divides the write.
pub const TOO_MANY_UNITS: Code =
    Code::new("rtdb.erasure/too-many-units", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)));
/// The runs of closed units end before an entry whose units only they know: a marker of a run is lost. Nobody can tell whether
/// one of those units is closed.
pub const CLOSED_UNITS_SHORT: Code = Code::new("rtdb.erasure/closed-units-short", Kind::Fault(FaultKind::Internal));
pub const ERASE_RETIRED: Code = Code::new("rtdb.erasure/erase-retired", Kind::Conflict(ConflictKind::EraseRetired));
pub const FORMAT_UNSUPPORTED: Code = Code::new("rtdb/format-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A publisher tried to raise the mark of a database that has ended.
pub const MASKING_MARK_CLOSED: Code = Code::new("rtdb.directory/masking-mark-closed", Kind::Conflict(ConflictKind::EraseRetired));
pub const MASKING_MARK_CONTENDED: Code = Code::new("rtdb.directory/masking-mark-contended", Kind::Busy(BusyKind::Busy));
/// A ledger holds entries, or retired some, and its database has no masking mark. The first entry follows the first mark, so
/// the mark was lost, and which erases were acknowledged is unknown.
pub const MASKING_MARK_MISSING: Code = Code::new("rtdb.erasure/masking-mark-missing", Kind::Fault(FaultKind::Internal));
/// A writer refuses a job's output once a ledger of its chain holds an entry newer than the job was planned against.
pub const PUBLISH_LEDGER_OVERTAKEN: Code =
    Code::new("rtdb/publish-ledger-overtaken", Kind::Conflict(ConflictKind::LedgerOvertaken));
