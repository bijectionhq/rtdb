//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{
    BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind, NotFoundKind,
    UnavailableKind,
};

pub const BIRTH_EVIDENCE_MISSING: Code =
    Code::new("rtdb/birth-evidence-missing", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CHANGE_BASIS_AHEAD: Code =
    Code::new("rtdb/change-basis-ahead", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CUT_NOT_APPLIED: Code =
    Code::new("rtdb.writer/cut-not-applied", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CUT_IN_PROGRESS: Code = Code::new("rtdb/cut-in-progress", Kind::Busy(BusyKind::Busy));
pub const CUT_RETIRED: Code = Code::new(rtdb_value::error::CUT_RETIRED, Kind::NotFound(NotFoundKind::CutRetired));
pub const CUT_UNSEALABLE: Code = Code::new(rtdb_value::error::CUT_UNSEALABLE, Kind::NotFound(NotFoundKind::CutUnsealable));
pub const DERIVED_WAITING_FULL: Code = Code::new("rtdb/derived-waiting-full", Kind::Busy(BusyKind::Busy));
pub const ERASURE_DEADLINE_UNKNOWN: Code =
    Code::new("rtdb.multi/erasure-deadline-unknown", Kind::Fault(FaultKind::Internal));
pub const EXPIRY_SWEEP: Code = Code::new("rtdb.writer/expiry-sweep", Kind::Fault(FaultKind::Internal));
/// A read of a fork family member that has not yet resolved an erase by unit its family's root issued, and has no
/// writer to resolve it: retried once its writer resolves.
pub const FAMILY_ERASE_UNRESOLVED: Code = Code::new("rtdb.multi/family-erase-unresolved", Kind::Busy(BusyKind::Busy));
/// A shard that has not applied the erase whose kept-total confirmation it owes (SHARD-v2 ix-guard, R28): retryable, and
/// the purge waits for it.
pub const KEPT_TOTAL_UNCONFIRMED: Code = Code::new("rtdb.shard/kept-total-unconfirmed", Kind::Busy(BusyKind::Busy));
/// An erase by unit whose shard databases have not all fenced their writes and flush against its committed family mask
/// (SHARD-v2 R52, R53): retryable, and the purge of their storage waits for it.
pub const OWNER_FENCE_PENDING: Code = Code::new("rtdb.shard/owner-fence-pending", Kind::Busy(BusyKind::Busy));
pub const FENCED: Code = Code::new(rtdb_value::error::ADAPTER_FENCED, Kind::Conflict(ConflictKind::Fenced));
pub const STAGING_ROOT_MOVED: Code = Code::new("rtdb.writer/staging-root-moved", Kind::Conflict(ConflictKind::PublicationMoved));
/// A lease-bearing Stage or renewal whose owner's append was granted at or past the lease's cutoff (SHARD-v2 R37, R71): the lease it
/// extends, or the one it installs, lapsed on the keepers' witnessed time before the owner ordered the edit. The part is not
/// staged, or its lease not extended; the same kind as a root that moved, so a caller that repeats on one repeats on both.
pub const STAGE_LEASE_LAPSED: Code = Code::new("rtdb.writer/stage-lease-lapsed", Kind::Conflict(ConflictKind::PublicationMoved));
pub const STAGING_EXHAUSTED: Code = Code::new("rtdb.writer/staging-exhausted", Kind::Busy(BusyKind::StagingExhausted));
/// A history floor raise that a shard did not acknowledge folding within the detection interval (SHARD-v2 A13, §7): the
/// raise is logged and gating, and a repeat finishes it once the shard folded it or its successor did.
pub const FLOOR_UNACKED: Code = Code::new("rtdb.shard/floor-unacked", Kind::Busy(BusyKind::Busy));
pub const FLOOR_PAST_HEAD: Code = Code::new("rtdb.multi/floor-past-head", Kind::Incorrect(IncorrectKind::Invalid));
pub const FLUSH: Code = Code::new("rtdb/flush", Kind::Fault(FaultKind::Internal));
pub const FLUSH_CHAIN: Code = Code::new("rtdb/flush-chain", Kind::Fault(FaultKind::Internal));
pub const FLUSH_IO: Code = Code::new("rtdb.replication/flush-io", Kind::Fault(FaultKind::Internal));
pub const FLUSH_UNSETTLED: Code = Code::new("rtdb/flush-unsettled", Kind::Busy(BusyKind::Busy));
pub const FOLLOWER_UNAVAILABLE: Code =
    Code::new("rtdb/follower-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FORK_BASIS: Code = Code::new("rtdb/fork-basis", Kind::Fault(FaultKind::Internal));
/// A system `Xact` folding the escrow blocks a fork's child inherited (SHARD-v2 R59) answered neither applied nor validated.
pub const INHERITED_FOLD_ANSWER: Code = Code::new("rtdb.writer/inherited-fold-answer", Kind::Fault(FaultKind::Internal));
pub const FORK_CAP_UNCUT: Code = Code::new("rtdb.writer/fork-cap-uncut", Kind::Fault(FaultKind::Internal));
pub const FORK_CATALOG: Code = Code::new("rtdb/fork-catalog", Kind::Fault(FaultKind::Internal));
pub const FORK_CHILD_DISPOSED: Code = Code::new("rtdb/fork-child-disposed", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_CONFLICT: Code = Code::new("rtdb/fork-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const FORK_PARENT: Code = Code::new("rtdb/fork-parent", Kind::Fault(FaultKind::Internal));
pub const FORK_ROOT_BEHIND: Code = Code::new("rtdb/fork-root-behind", Kind::Fault(FaultKind::Internal));
pub const FORK_UNCHECKED: Code = Code::new("rtdb/fork-unchecked", Kind::Conflict(ConflictKind::Conflict));
pub const FORK_UNROOTED: Code = Code::new("rtdb/fork-unrooted", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FRAME_UNAVAILABLE: Code = Code::new("rtdb.adapter/frame-unavailable", Kind::NotFound(NotFoundKind::IncompleteHistory));
pub const FRESH_UNCOMMITTED: Code = Code::new("rtdb/fresh-uncommitted", Kind::Busy(BusyKind::Busy));
pub const FRESH_UNPROBED: Code = Code::new("rtdb/fresh-unprobed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const INCOMPLETE: Code = Code::new("rtdb.shard/incomplete", Kind::Busy(BusyKind::Busy));
pub const INGESTION_INTERRUPTED: Code =
    Code::new("rtdb.writer/ingestion-interrupted", Kind::Interrupted(InterruptedKind::Cancelled));
pub const LOG_FLUSH_PRESSURE: Code = Code::new("rtdb/log-flush-pressure", Kind::Busy(BusyKind::FlushPressure));
pub const MARK_IN_FLIGHT: Code = Code::new("rtdb.shard/mark-in-flight", Kind::Busy(BusyKind::Busy));
pub const MISSING_RECEIPT: Code = Code::new("rtdb/missing-receipt", Kind::Fault(FaultKind::Internal));
pub const NAME_TAKEN: Code = Code::new("rtdb/name-taken", Kind::Conflict(ConflictKind::NameTaken));
pub const NO_ROOT: Code = Code::new("rtdb/no-root", Kind::NotFound(NotFoundKind::NotFound));
pub const OPEN_WRITER: Code = Code::new("rtdb/open-writer", Kind::Conflict(ConflictKind::Conflict));
pub const PARKED: Code = Code::new("rtdb/parked", Kind::Unavailable(UnavailableKind::Unavailable));
pub const PARKED_ROOT_UNAPPLIED: Code =
    Code::new("rtdb.writer/parked-root-unapplied", Kind::Fault(FaultKind::Internal));
pub const PARKING: Code = Code::new("rtdb/parking", Kind::Busy(BusyKind::Busy));
pub const PARK_HEAD: Code = Code::new("rtdb/park-head", Kind::Fault(FaultKind::Internal));
pub const PARK_TAIL_MOVING: Code = Code::new("rtdb/park-tail-moving", Kind::Busy(BusyKind::Busy));
pub const PARK_TAIL_RETAINED: Code = Code::new("rtdb/park-tail-retained", Kind::Busy(BusyKind::Busy));
pub const PARK_UNSETTLED: Code = Code::new("rtdb/park-unsettled", Kind::Busy(BusyKind::ParkUnsettled));
pub const PIN_POSITION: Code = Code::new("rtdb/pin-position", Kind::Fault(FaultKind::Internal));
pub const PIN_UNKNOWN: Code = Code::new("rtdb/pin-unknown", Kind::NotFound(NotFoundKind::NotFound));
pub const PIPELINE_FULL: Code = Code::new("rtdb/pipeline-full", Kind::Busy(BusyKind::Busy));
pub const PUBLISH_UNSETTLED: Code = Code::new("rtdb/publish-unsettled", Kind::Busy(BusyKind::Busy));
pub const READ_FENCE: Code = Code::new("rtdb.census/read-fence", Kind::Conflict(ConflictKind::ReadFenceAdvanced));
pub const RECORDED_CUT: Code = Code::new("rtdb.multi/recorded-cut", Kind::Fault(FaultKind::Internal));
pub const RESTORE_AWAKE: Code = Code::new("rtdb/restore-awake", Kind::Conflict(ConflictKind::Conflict));
pub const RESTORE_CUT: Code = Code::new("rtdb.multi/restore-cut", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_CUT_SEAL: Code = Code::new("rtdb/restore-cut-seal", Kind::Fault(FaultKind::Internal));
pub const RESTORE_EVIDENCE: Code = Code::new("rtdb/restore-evidence", Kind::Fault(FaultKind::Internal));
pub const RESTORE_HEAD_MOVED: Code = Code::new("rtdb/restore-head-moved", Kind::Conflict(ConflictKind::Conflict));
pub const RESTORE_UNFLUSHED: Code = Code::new("rtdb/restore-unflushed", Kind::Busy(BusyKind::Busy));
/// A fork, restore or declared loss of a database of more than one shard (SHARD-v2 R60): the lifecycle runs home's
/// `Forks` over home's root of roots alone, which would silently drop the other shards' data and their in-flight
/// Xacts, so it refuses, finally, until R60 wires the real path.
pub const RESTORE_UNSUPPORTED_SHARDED: Code =
    Code::new("rtdb.shard/restore-unsupported-sharded", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A loss successor's inherited root that this storage domain cannot re-purge (SHARD-v2 R60 RE5(b)): it serves nothing.
pub const REPURGE_UNAVAILABLE: Code = Code::new("rtdb/repurge-unavailable", Kind::Busy(BusyKind::Busy));
pub const RESTORE_UNROOTED: Code = Code::new("rtdb/restore-unrooted", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const RETAINED_ROOT: Code = Code::new("rtdb/retained-root", Kind::Busy(BusyKind::Busy));
pub const ROOT_COVERS_UNFLUSHED: Code = Code::new("rtdb/root-covers-unflushed", Kind::Fault(FaultKind::Internal));
pub const ROOT_OVERTAKEN: Code = Code::new("rtdb/root-overtaken", Kind::Busy(BusyKind::Busy));
pub const ROOT_UNSETTLED: Code = Code::new("rtdb/root-unsettled", Kind::Fault(FaultKind::Internal));
pub const ROW_DEADLINE_EDIT: Code =
    Code::new("rtdb.adapter/row-deadline-edit", Kind::Incorrect(IncorrectKind::Invalid));
/// A row deadline mutation would arm more row deadlines than a row holds.
pub const ROW_DEADLINE_LIMIT: Code =
    Code::new("rtdb.adapter/row-deadline-limit", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowDeadlines)));
pub const ROW_DEADLINE_FRAME: Code = Code::new("rtdb.adapter/row-deadline-frame", Kind::Fault(FaultKind::Internal));
pub const ROW_DEADLINE_TIMER: Code = Code::new("rtdb.cell/row-deadline-timer", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const SEAL_UNAVAILABLE: Code =
    Code::new("rtdb.adapter/seal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SHARD_LATE_NAME: &str = "rtdb.shard/late";
pub const SHARD_LATE: Code = Code::new(SHARD_LATE_NAME, Kind::Conflict(ConflictKind::ShardLate));
pub const SHARD_STALE_NAME: &str = "rtdb.shard/stale";
pub const SHARD_STALE: Code = Code::new(SHARD_STALE_NAME, Kind::Conflict(ConflictKind::ShardStale));
pub const SHARD_UNSUPPORTED_NAME: &str = "rtdb.shard/unsupported";
pub const SHARD_UNSUPPORTED: Code = Code::new(SHARD_UNSUPPORTED_NAME, Kind::Unsupported(UnsupportedKind::Unsupported));
pub const SUBMIT_UNSEALED: Code = Code::new("rtdb.adapter/submit-unsealed", Kind::Fault(FaultKind::Internal));
pub const SUSPENDED: Code = Code::new(rtdb_value::error::SUSPENDED, Kind::Conflict(ConflictKind::Suspended));
/// A record past a suspension's fence commits more than erasure: a bug, which pages through
/// `crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL`. The `position` context names it.
pub const SUSPENSION_NON_ERASE_RECORD: Code =
    Code::new("rtdb.multi/suspension-non-erase-record", Kind::Fault(FaultKind::NonEraseRecord));
pub const TRANSACTION_PENDING: Code = Code::new("rtdb/transaction-pending", Kind::Busy(BusyKind::Busy));
pub const WORKLOAD_GRANT: Code =
    Code::new("rtdb.auth/workload-grant", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const WRITER_EPOCH_STALE: Code =
    Code::new(rtdb_value::error::WRITER_EPOCH_STALE, Kind::Conflict(ConflictKind::WriterEpochStale));
pub const WRITER_EQUIVOCATED: Code = rtdb_log::errors::WRITER_EQUIVOCATED;
pub const WRITER_QUARANTINED: Code =
    Code::new(rtdb_value::error::WRITER_QUARANTINED, Kind::Conflict(ConflictKind::Quarantined));
/// A write whose log append may or may not have landed: the caller resolves it by key before re-running it.
pub const WRITE_OUTCOME_UNKNOWN: Code =
    Code::new("rtdb.writer/write-outcome-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown));
pub const WRITE_PIPELINE_CLOSED: Code =
    Code::new("rtdb/write-pipeline-closed", Kind::Unavailable(UnavailableKind::Unavailable));
