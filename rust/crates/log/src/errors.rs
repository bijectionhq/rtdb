//! The error codes `rtdb-log` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, public};
use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind, RouteRefusal, UnavailableKind};

pub const CHAIN_MISMATCH: Code = Code::new("rtdb/chain-mismatch", Kind::Fault(FaultKind::Internal));
pub const CUT_EVIDENCE: Code = Code::new("rtdb.adapter/cut-evidence", Kind::Fault(FaultKind::Internal));
pub const DATABASE_CLOSED: Code = Code::new("rtdb/database-closed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const DATABASE_ENDED: Code = Code::new("rtdb/database-ended", Kind::NotFound(NotFoundKind::Database));
pub const DATABASE_EXISTS: Code = Code::new("rtdb/database-exists", Kind::Conflict(ConflictKind::Conflict));
pub const DEADLINE_OVERFLOW: Code = Code::new("rtdb.clock/deadline-overflow", Kind::Fault(FaultKind::Internal));
pub const END_MISMATCH: Code = Code::new("rtdb/end-mismatch", Kind::Conflict(ConflictKind::Conflict));
/// A head or a record names evidence, and the object is not in the store.
pub const EVIDENCE_MISSING: Code = Code::new("rtdb/evidence-missing", Kind::NotFound(NotFoundKind::NotRetained));
/// A ledger keeps the fences of as many lineages as its head can list, and a write that would stamp one more is refused.
pub const LINEAGE_STAMPS_FULL: Code = Code::new("rtdb.log/lineage-stamps-full", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)));
/// The code of a head whose fence certificate or root basis does not admit the end and chain it records.
pub const FENCE_CERTIFICATE: Code = Code::new("rtdb/fence-certificate", Kind::Fault(FaultKind::Internal));
pub const FORK_DISPOSITION: Code = Code::new("rtdb.multi/fork-disposition", Kind::Conflict(ConflictKind::Conflict));
pub const FRESH_SETTLED_HOT: Code = Code::new("rtdb/fresh-settled-hot", Kind::Fault(FaultKind::Internal));
pub const FRESH_UNCOMMITTED_ROUND: Code = Code::new("rtdb/fresh-uncommitted-round", Kind::Fault(FaultKind::Internal));
/// The stored head of a database contradicts itself. The database exists and nothing says that a record is lost, so no reader
/// takes it for an absent head, an ended database or an outage.
pub const HEAD_DAMAGED: Code = Code::new("rtdb/head-damaged", Kind::Fault(FaultKind::Internal));
pub const HEAD_MOVED: Code = public::HEAD_MOVED.named("rtdb/head-moved");
/// Authentic quorum-authenticated history loss (wiped keepers, uncovered tombstone, or broken empty predecessor).
pub const HISTORY_LOST: Code = Code::new("rtdb/history-lost", Kind::Fault(FaultKind::Internal));
pub const HISTORY_WINDOW: Code = Code::new("rtdb/history-window", Kind::Incorrect(IncorrectKind::Invalid));
/// The idle Beacon sample was superseded before append (for example by in-flight policy widening)
/// and would not strictly advance the durable time floor; nothing was sent.
pub const IDLE_BEACON_SUPERSEDED: Code = Code::new("rtdb.clock/idle-beacon-superseded", Kind::Conflict(ConflictKind::Conflict));
pub const INVALID_KEEPERS: Code = Code::new("rtdb.log/invalid-keepers", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEEPER_MEDIA: Code = Code::new("rtdb.log/keeper-media", Kind::Fault(FaultKind::Internal));
pub const KEEPER_OPEN: Code = Code::new("rtdb.log/keeper-open", Kind::Fault(FaultKind::Internal));
/// A read in a cell whose region was lost and replaced: the replacement holds what was written and erased since.
pub const REGION_REPLACED: Code = Code::new("rtdb/region-replaced", Kind::Conflict(ConflictKind::Fenced));
/// A read in a cell with regional recovery whose node could not reach the recovery witness for longer than an observation of
/// it serves. The cell may have been replaced meanwhile, so nothing is answered until the witness answers.
pub const REGION_UNWITNESSED: Code = Code::new("rtdb/region-unwitnessed", Kind::Unavailable(UnavailableKind::Unavailable));
/// A user write that would leave more commits above the newest certified cut than the cell lets the loss of its region cost.
/// It is admitted again once a newer cut covers more. Nothing was written.
pub const REGION_UNCOVERED: Code = Code::new("rtdb/region-uncovered", Kind::Busy(BusyKind::Busy));
/// The code of a head slot that holds a database retired before its birth.
pub const RETIRED_UNBORN: Code = Code::new("RETIRED_UNBORN", Kind::NotFound(NotFoundKind::Database));
pub const RESUMING: Code = Code::new("rtdb/resuming", Kind::Busy(BusyKind::Busy));
/// A call or an order names a writer epoch that does not serve the database.
pub const WRITER_EPOCH_STALE: Code =
    public::WRITER_EPOCH_STALE.named(rtdb_value::error::WRITER_EPOCH_STALE);
/// A writer equivocation quarantined the database: only a resolution seals over its head.
pub const WRITER_QUARANTINED: Code =
    public::QUARANTINED.named(rtdb_value::error::WRITER_QUARANTINED);
pub const MOVING: Code = Code::new("rtdb/moving", Kind::Busy(BusyKind::Busy));
pub const LOG_BUSY: Code = Code::new("rtdb/log-busy", Kind::Busy(BusyKind::Busy));
pub const LOG_CONFLICT: Code = Code::new("rtdb/log-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const LOG_CORRUPTED: Code = Code::new("rtdb/log-corrupted", Kind::Fault(FaultKind::Internal));
pub const LOG_ENTRY: Code = Code::new("rtdb/log-entry", Kind::Fault(FaultKind::Internal));
pub const LOG_EXHAUSTED: Code = Code::new("rtdb/log-exhausted", Kind::Fault(FaultKind::Internal));
pub const LOG_FORMAT: Code = Code::new("rtdb/log-format", Kind::Fault(FaultKind::Internal));
pub const LOG_FULL: Code = public::LOG_FULL.named("rtdb/log-full");
/// Two signed votes name two histories of one segment. An incident: one of their keepers is wrong, and a retry finds the same votes.
pub const LOG_HISTORY_SPLIT: Code = Code::new("rtdb/log-history-split", Kind::Fault(FaultKind::Internal));
pub const LOG_MALFORMED_REQUEST: Code = Code::new("rtdb/log-malformed-request", Kind::Fault(FaultKind::Internal));
pub const LOG_RECORD_COMPRESSION: Code = Code::new("rtdb/log-record-compression", Kind::Fault(FaultKind::Internal));
/// The log moved backwards: its head is below what this process applied,
/// or a position it applied holds a different record. A log never
/// rewinds, so nothing here repairs it: the caller withdraws its writer and
/// refuses until an operator investigates.
pub const LOG_REGRESSED: Code = public::REGRESSED.named("rtdb/log-regressed");
/// The installed history no longer records the packet's origin end. Only
/// application evidence can now resolve the original write.
pub const LOG_END_UNRECORDED: Code = Code::new("rtdb/log-end-unrecorded", Kind::NotFound(NotFoundKind::NotRetained));
pub const LOG_SCOPE: Code = Code::new("rtdb/log-scope", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const LOG_UNAVAILABLE: Code = public::LOG_UNAVAILABLE.named("rtdb/log-unavailable");
/// The code of a write whose outcome Logkeeper could not settle: it may or may not have taken effect.
pub const LOG_UNKNOWN: Code = Code::new("rtdb.multi/log-unknown", Kind::Unavailable(UnavailableKind::Unavailable));
/// The code of a declared loss of something that was not lost: a quorum still answers the lost segment, or a member of a
/// segment that the loss gives up answers.
pub const LOSS_REFUTED: Code = public::LOSS_REFUTED.named("rtdb.multi/loss-refuted");
/// Refusal code when a loss-born database attempts to acquire a seat before its predecessor's checked
/// `End` names it as the declared-loss successor covering its start point.
pub const LOSS_UNDECLARED: Code = Code::new("rtdb.multi/loss-undeclared", Kind::Unavailable(UnavailableKind::Unavailable));
/// The code of a loss witness asked of a head that is not a declared loss's `End` naming a successor.
pub const MULTI_NOT_LOST: Code = Code::new("rtdb.multi/not-lost", Kind::Incorrect(IncorrectKind::Invalid));
pub const NOT_LOST: Code = Code::new("rtdb/not-lost", Kind::Conflict(ConflictKind::Conflict));
pub const NO_WRITER: Code = Code::new("rtdb/no-writer", Kind::Route(RouteRefusal::NoWriter));
/// The code of a database whose unpublished-bytes bound U exceeds the cell's per-database Logkeeper quota (SHARD-v2 R59):
/// Logkeeper would refuse its writes before RTDB's escrow of U does, so the configuration is refused where it opens.
pub const QUOTA_BELOW_UNPUBLISHED: Code = Code::new("rtdb.log/quota-below-unpublished", Kind::Incorrect(IncorrectKind::Invalid));
pub const RECORD_OPENING: Code = Code::new("rtdb.log/record-opening", Kind::Fault(FaultKind::Internal));
pub const RECORD_TOO_LARGE: Code = Code::new("rtdb/log-record-too-large", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)));
/// Logkeeper's definite refusals, one code per kind the refusal maps to ([`crate::StorageRefusal::anomaly`]).
pub const REFUSED_BUSY: Code = Code::new("rtdb.multi/log-refused-busy", Kind::Busy(BusyKind::Busy));
pub const REFUSED_CONFLICT: Code = Code::new("rtdb.multi/log-refused-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const REFUSED_FAULT: Code = Code::new("rtdb.multi/log-refused-fault", Kind::Fault(FaultKind::Internal));
pub const REFUSED_FORBIDDEN: Code = Code::new("rtdb.multi/log-refused-forbidden", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const REFUSED_INCORRECT: Code = Code::new("rtdb.multi/log-refused-incorrect", Kind::Incorrect(IncorrectKind::Invalid));
pub const REFUSED_NOT_FOUND: Code = public::INCOMPLETE_HISTORY.named("rtdb.multi/log-refused-not-found");
pub const REFUSED_UNAVAILABLE: Code = Code::new("rtdb.multi/log-refused-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROOT_BEYOND_TAIL: Code = Code::new("rtdb/root-beyond-tail", Kind::Fault(FaultKind::Internal));
/// The code of a park whose root and the log's recovered end disagree: the park retries over a fresh root.
pub const ROOT_UNSETTLED: Code = Code::new("rtdb.multi/root-unsettled", Kind::Busy(BusyKind::Busy));
/// An append that no keeper took, because its time bound had passed. The same write can go again under a new bound. It is not
/// [`REFUSED_BUSY`], which a reader of a head takes for a restore that hides the head.
pub const APPEND_OVERDUE: Code = Code::new("rtdb/append-overdue", Kind::Busy(BusyKind::Busy));
/// An append that every keeper refused, so none can hold it: the keepers of its segment have no space for it. The writer
/// rolls before it appends again, and a retry lands on the fresh segment.
pub const APPEND_REFUSED: Code = public::FLUSH_PRESSURE.named("rtdb/append-refused");
/// A write the log refused, appending nothing, because its segment reached its lifetime: the writer rolls at once, and a
/// retry lands on the fresh segment.
pub const SEGMENT_EXPIRED: Code = public::SEGMENT_EXPIRED.named("rtdb/segment-expired");
/// A write the log refused before it sent anything, because the writer was idle and the key home does not give its segment
/// key back. The writer keeps its segment, and the next write asks the key home again.
pub const SEGMENT_KEY_UNAVAILABLE: Code = Code::new("rtdb/segment-key-unavailable", Kind::Busy(BusyKind::Busy));
pub const SEAL_UNAVAILABLE: Code = Code::new("rtdb.adapter/seal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SEGMENT_NEEDED: Code = Code::new("rtdb/segment-needed", Kind::Conflict(ConflictKind::Conflict));
pub const TAIL_BEYOND_ROOT: Code = Code::new("rtdb/tail-beyond-root", Kind::Conflict(ConflictKind::Conflict));
pub const UNKNOWN_DATABASE: Code = public::NO_HEAD.named("rtdb/unknown-database");
pub const UNKNOWN_KEEPER: Code = Code::new("rtdb.log/unknown-keeper", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNPROVEN_LOSS: Code = Code::new("rtdb/unproven-loss", Kind::Incorrect(IncorrectKind::Invalid));
/// The keepers agree on a time that lies further past the last known one than any right clock can tell. It is an incident:
/// more than one clock of the cell is wrong, or this node's own. No time is taken from it.
pub const BEYOND_REACH: Code = Code::new("rtdb.clock/beyond-reach", Kind::Unavailable(UnavailableKind::Unavailable));
pub const UNWITNESSED: Code = Code::new("rtdb.clock/unwitnessed", Kind::Unavailable(UnavailableKind::Unavailable));
/// The code of an append a keeper answered as equivocation: an incident, since two processes hold one writer key.
pub const WRITER_EQUIVOCATED: Code = Code::new("rtdb/writer-equivocated", Kind::Interrupted(InterruptedKind::Equivocated));
pub const WRITER_FENCED: Code = Code::new("rtdb/writer-fenced", Kind::Conflict(ConflictKind::Fenced));
pub const NOT_ENDED: Code = public::NOT_ENDED.named("rtdb.multi/not-ended");
pub const TERMINAL_REGISTER: Code = Code::new("rtdb/terminal-register", Kind::Fault(FaultKind::Internal));

pub fn no_writer() -> Anomaly {
    Anomaly::from_code(NO_WRITER, "This node has no active writer epoch")
}

pub fn exhausted() -> Anomaly {
    Anomaly::from_code(LOG_EXHAUSTED, "The log has no next position")
}

pub fn regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(LOG_REGRESSED, format!("The log regressed: {detail}"))
}

pub fn tip_regressed(tip: Lsn, applied: Lsn) -> Anomaly {
    regressed(format!("it ends at {} but this process applied through {}", tip.0, applied.0))
}

pub fn record_changed(at: Lsn) -> Anomaly {
    regressed(format!("position {} holds a different record than the one this process applied", at.0))
}
