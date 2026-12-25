//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{
    BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind, NotFoundKind,
    UnavailableKind,
};

pub const BIRTH_EVIDENCE_MISSING: Code =
    Code::new("rtdb/birth-evidence-missing", Kind::Unavailable(UnavailableKind::Unavailable));
pub const BOUND_RECLAIM: Code = Code::new("rtdb.writer/bound-reclaim", Kind::Fault(FaultKind::Internal));
pub const BOUND_SEED: Code = Code::new("rtdb.writer/bound-seed", Kind::Fault(FaultKind::Internal));
pub const CUT_NOT_APPLIED: Code =
    Code::new("rtdb.writer/cut-not-applied", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CUT_IN_PROGRESS: Code = Code::new("rtdb/cut-in-progress", Kind::Busy(BusyKind::Busy));
pub const CUT_UNSEALABLE: Code = Code::new(rtdb_value::error::CUT_UNSEALABLE, Kind::NotFound(NotFoundKind::CutUnsealable));
pub const DERIVED_WAITING_FULL: Code = Code::new("rtdb/derived-waiting-full", Kind::Busy(BusyKind::Busy));
pub const ERASURE_DEADLINE_UNKNOWN: Code =
    Code::new("rtdb.multi/erasure-deadline-unknown", Kind::Fault(FaultKind::Internal));
/// Busy and not flush pressure: no cut or roll makes room, only the passing of the oldest retries' horizon.
pub const EVIDENCE_FULL: Code = Code::new("rtdb/evidence-full", Kind::Busy(BusyKind::Busy));
/// One erase reads more than an erase may hold in memory. Nothing of it applied, and the request is not at fault.
pub const ERASE_HISTORY_TOO_LONG: Code = Code::new("rtdb.erasure/history-too-long", Kind::Fault(FaultKind::UnrecordableDecision));
/// A page of a file that an erase has to go through is larger than an erase may hold in memory. Nothing of it applied, and the
/// request is not at fault. A merge of the file cuts the page.
pub const ERASE_PAGE_TOO_LARGE: Code = Code::new("rtdb.erasure/page-too-large", Kind::Fault(FaultKind::UnrecordableDecision));
pub const EXPIRY_SWEEP: Code = Code::new("rtdb.writer/expiry-sweep", Kind::Fault(FaultKind::Internal));
/// The writer has not published an erase of its own log yet, so its masks still show the erased rows. Nothing was decided, and
/// the same request is decided once the erase is published. The writer goes on trying by itself. A seat without a writer refuses
/// its head by the same code.
pub const ERASE_UNFINISHED: Code = Code::new("rtdb/erase-unfinished", Kind::Busy(BusyKind::ErasurePending));
/// A fork family member has not yet resolved an erase by unit that its family's root issued. A write or a flush that met a failed
/// attempt is refused with the code of the cause, and nothing of it applied. A read without a writer to resolve the erase is
/// retried once its writer resolves.
pub const FAMILY_ERASE_UNRESOLVED: Code = Code::new("rtdb.multi/family-erase-unresolved", Kind::Busy(BusyKind::Busy));
pub const FENCED: Code = Code::new(rtdb_value::error::ADAPTER_FENCED, Kind::Conflict(ConflictKind::Fenced));
/// A recovery export names a cut below the database's first root of its own: retried after its first flush.
pub const RECOVERY_UNROOTED: Code = Code::new("rtdb.writer/recovery-unrooted", Kind::Unavailable(UnavailableKind::Unavailable));
/// A recovery export names a cut the keepers have not committed.
pub const RECOVERY_UNCOMMITTED: Code = Code::new("rtdb.writer/recovery-uncommitted", Kind::Unavailable(UnavailableKind::Unavailable));
/// The committed log no longer reaches exactly the recovery cut above its root.
pub const RECOVERY_CUT_UNREACHABLE: Code =
    Code::new("rtdb.writer/recovery-cut-unreachable", Kind::NotFound(NotFoundKind::IncompleteHistory));
/// The record at a recovery cut was written under another writer tenure than the cut names.
pub const RECOVERY_WRITER_EPOCH: Code =
    Code::new("rtdb.writer/recovery-writer-epoch", Kind::Conflict(ConflictKind::Fenced));
/// A recovery image holds an erase in its suffix, or names an open one, that the family head does not hold. Nothing would tell
/// the other databases of the family, which can hold the erased rows too, and below the base root the replacement would serve
/// them itself. So no replacement is born from the image.
pub const RECOVERY_ERASE_UNSEALED: Code =
    Code::new("rtdb.writer/recovery-erase-unsealed", Kind::NotFound(NotFoundKind::IncompleteHistory));
/// A fresh attempt under a key a definite refusal fenced while the placements it freed would still hold: never applied,
/// so no freed placement is recorded by a later retry (RTDB.Core.PinSettlement `freed_placement_never_recorded`).
pub const PIN_REQUEST_REFUSED: Code = Code::new("rtdb.writer/pin-request-refused", Kind::Conflict(ConflictKind::KeyConflict));
/// A fresh attempt under a key a history pin is armed on, whose window does not end by the arm's fence: it could be
/// granted after the register settled the key at that fence (`spec/history.allium` `PinFenceSettlement`), so it is
/// refused, definitely, and its pins settle as that refusal does.
pub const PIN_REQUEST_OUTSIDE_FENCE: Code =
    Code::new("rtdb.writer/pin-request-outside-fence", Kind::Incorrect(IncorrectKind::OutOfWindow));
pub const STAGING_EXHAUSTED: Code = Code::new("rtdb.writer/staging-exhausted", Kind::Busy(BusyKind::StagingExhausted));
pub const FLOOR_PAST_HEAD: Code = Code::new("rtdb.multi/floor-past-head", Kind::Incorrect(IncorrectKind::Invalid));
pub const FLUSH: Code = Code::new("rtdb/flush", Kind::Fault(FaultKind::Internal));
/// A claim's boundary root did not publish, which keeps the sealed segments below it and their keys: it pages through
/// `crate::incidents::BOUNDARY_ROOT_PENDING_TOTAL` until a later flush publishes it.
pub const BOUNDARY_ROOT_PENDING: Code = Code::new("rtdb/boundary-root-pending", Kind::Unavailable(UnavailableKind::LogUnavailable));
/// A sealed segment keeps failing to ship to recovery history. Its writer goes on trying.
pub const RECOVERY_SHIP_STALLED: Code = Code::new("rtdb.writer/recovery-ship-stalled", Kind::Unavailable(UnavailableKind::Unavailable));
/// A writer can not finish its recovery. The incident names the refusal behind it. No request is refused with it.
pub const RECOVERY_REFUSED: Code = Code::new("rtdb.writer/recovery-refused", Kind::Fault(FaultKind::Internal));
/// The log of a database gives no space back. The incident names the refusal behind it. No request is refused with it.
pub const LOG_SPACE_REFUSED: Code = Code::new("rtdb.writer/log-space-refused", Kind::Fault(FaultKind::Internal));
/// A write that a writer refused because it cannot recover, or because its log is full and gives no space back. The context
/// names the refusal behind it. It is no route refusal: the writer is here, and its caller finds none elsewhere.
pub const WRITES_STOPPED: Code = Code::new("rtdb.writer/writes-stopped", Kind::Busy(BusyKind::Busy));
/// The first attempt of a writer to recover has not ended for a while. No request is refused with it.
pub const RECOVERY_UNANSWERED: Code =
    Code::new("rtdb.writer/recovery-unanswered", Kind::Unavailable(UnavailableKind::Unavailable));
/// An act that frees log space has not ended for a while. No request is refused with it.
pub const SPACE_UNANSWERED: Code = Code::new("rtdb.writer/space-unanswered", Kind::Unavailable(UnavailableKind::Unavailable));
/// The last commit of a database has a time that lies far ahead of the keepers' time. No request is refused with it.
pub const COMMIT_TIME_AHEAD: Code = Code::new("rtdb.writer/commit-time-ahead", Kind::Fault(FaultKind::Internal));
/// The control plane does not carry an erase job that a root owes. No request is refused with it.
pub const ERASE_JOB_UNARMED: Code = Code::new("rtdb.writer/erase-job-unarmed", Kind::Unavailable(UnavailableKind::Unavailable));
/// The evidence of a kept count was gone when a fork recorded an ancestor's erase. No request is refused with it.
pub const KEPT_COUNT_LOST: Code = Code::new("rtdb.writer/kept-count-lost", Kind::NotFound(NotFoundKind::IncompleteHistory));
/// The counts of a text index are larger than the first write of a fork or a restored database can record. No request is
/// refused with it.
pub const TEXT_COUNTS_OUTGROWN: Code =
    Code::new("rtdb.writer/text-counts-outgrown", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)));
pub const FLOOR_UNREAD: Code = Code::new("rtdb/floor-unread", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FLUSH_CHAIN: Code = Code::new("rtdb/flush-chain", Kind::Fault(FaultKind::Internal));
pub const FLUSH_IO: Code = Code::new("rtdb.replication/flush-io", Kind::Fault(FaultKind::Internal));
pub const FLUSH_UNSETTLED: Code = Code::new("rtdb/flush-unsettled", Kind::Busy(BusyKind::Busy));
pub const FORK_BASIS: Code = Code::new("rtdb/fork-basis", Kind::Fault(FaultKind::Internal));
pub const FORK_CATALOG: Code = Code::new("rtdb/fork-catalog", Kind::Fault(FaultKind::Internal));
pub const FORK_PARENT: Code = Code::new("rtdb/fork-parent", Kind::Fault(FaultKind::Internal));
pub const FORK_ROOT_BEHIND: Code = Code::new("rtdb/fork-root-behind", Kind::Fault(FaultKind::Internal));
pub const FORK_UNCHECKED: Code = Code::new("rtdb/fork-unchecked", Kind::Conflict(ConflictKind::Conflict));
pub const FORK_UNROOTED: Code = Code::new("rtdb/fork-unrooted", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FRAME_UNAVAILABLE: Code = Code::new("rtdb.adapter/frame-unavailable", Kind::NotFound(NotFoundKind::IncompleteHistory));
pub const FRESH_UNCOMMITTED: Code = Code::new("rtdb/fresh-uncommitted", Kind::Busy(BusyKind::Busy));
pub const FRESH_UNPROBED: Code = Code::new("rtdb/fresh-unprobed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const GENESIS_MISSING: Code = Code::new("rtdb/genesis-missing", Kind::Fault(FaultKind::Internal));
pub const INCOMPLETE: Code = Code::new("rtdb.shard/incomplete", Kind::Busy(BusyKind::Busy));
pub const INGESTION_INTERRUPTED: Code =
    Code::new("rtdb.writer/ingestion-interrupted", Kind::Interrupted(InterruptedKind::Cancelled));
pub const LOG_FLUSH_PRESSURE: Code = Code::new("rtdb/log-flush-pressure", Kind::Busy(BusyKind::FlushPressure));
pub const MISSING_RECEIPT: Code = Code::new("rtdb/missing-receipt", Kind::Fault(FaultKind::Internal));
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
pub const PIPELINE_FULL: Code = Code::new("rtdb/pipeline-full", Kind::Busy(BusyKind::Busy));
pub const PREDECESSOR_UNSIGNED: Code = Code::new("rtdb/predecessor-unsigned", Kind::Fault(FaultKind::Internal));
pub const PUBLISH_UNSETTLED: Code = Code::new("rtdb/publish-unsettled", Kind::Busy(BusyKind::Busy));
pub const RECORDED_CUT: Code = Code::new("rtdb.multi/recorded-cut", Kind::Fault(FaultKind::Internal));
pub const RESTORE_AWAKE: Code = Code::new("rtdb/restore-awake", Kind::Conflict(ConflictKind::Conflict));
pub const RESTORE_CUT: Code = Code::new("rtdb.multi/restore-cut", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_CUT_SEAL: Code = Code::new("rtdb/restore-cut-seal", Kind::Fault(FaultKind::Internal));
pub const RESTORE_EVIDENCE: Code = Code::new("rtdb/restore-evidence", Kind::Fault(FaultKind::Internal));
pub const RESTORE_GIVEN_UP: Code = Code::new("rtdb/restore-given-up", Kind::Conflict(ConflictKind::RestoreGivenUp));
pub const RESTORE_HEAD_MOVED: Code = Code::new("rtdb/restore-head-moved", Kind::Conflict(ConflictKind::Conflict));
pub const RESTORE_UNFLUSHED: Code = Code::new("rtdb/restore-unflushed", Kind::Busy(BusyKind::Busy));
pub const RESTORE_UNROOTED: Code = Code::new("rtdb/restore-unrooted", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const RETAINED_ROOT: Code = Code::new("rtdb/retained-root", Kind::Busy(BusyKind::Busy));
pub const ROOT_COVERS_UNFLUSHED: Code = Code::new("rtdb/root-covers-unflushed", Kind::Fault(FaultKind::Internal));
/// The newest root object of a database, or its birth object, does not open, and no older root with a whole log answers for
/// it. `crate::incidents::ROOT_OBJECT_DAMAGED_TOTAL` counts each open that meets it.
pub const ROOT_DAMAGED: Code = Code::new("rtdb/root-damaged", Kind::Fault(FaultKind::CorruptObject));
pub const ROOT_MISSING: Code = Code::new("rtdb/root-missing", Kind::Fault(FaultKind::Internal));
pub const ROOT_NAMES_UNSTORED: Code = Code::new("rtdb/root-names-unstored", Kind::Fault(FaultKind::Internal));
pub const ROOT_OVERTAKEN: Code = Code::new("rtdb/root-overtaken", Kind::Busy(BusyKind::Busy));
pub const ROOT_UNSETTLED: Code = Code::new("rtdb/root-unsettled", Kind::Fault(FaultKind::Internal));
pub const ROW_DEADLINE_EDIT: Code =
    Code::new("rtdb.adapter/row-deadline-edit", Kind::Incorrect(IncorrectKind::Invalid));
/// A row deadline mutation would arm more row deadlines than a row holds.
pub const ROW_DEADLINE_LIMIT: Code =
    Code::new("rtdb.adapter/row-deadline-limit", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowDeadlines)));
pub const ROW_DEADLINE_FRAME: Code = Code::new("rtdb.adapter/row-deadline-frame", Kind::Fault(FaultKind::Internal));
/// A keyed page or a reaction firing would start at a version whose commit signed no row addresses: one below the cut a
/// fork inherits, or from before the schema was admitted. No later version adds them, so the reader starts again from a new
/// read.
pub const CHANGES_UNSIGNED: Code = Code::new("rtdb/changes-unsigned", Kind::NotFound(NotFoundKind::IncompleteHistory));
/// A reaction firing gives up history, and the writer can name every change of its range. Nothing is lost there, so the caller
/// consumes the range.
pub const NOTHING_LOST: Code = Code::new("rtdb.adapter/nothing-lost", Kind::Incorrect(IncorrectKind::Invalid));
/// The writer has no grant-root observation for its firing gate: every gated reaction arm withholds (fails closed).
pub const FIRING_AUTHORITY: Code = Code::new("rtdb.writer/firing-authority", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROW_DEADLINE_TIMER: Code = Code::new("rtdb.cell/row-deadline-timer", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The keepers have forgotten the segment that a `Hot` head names, so no quorum can fence it and no seal can land. The head is
/// left as it is.
pub const SEGMENT_FORGOTTEN: Code = Code::new("rtdb/segment-forgotten", Kind::Fault(FaultKind::Internal));
pub const SEAL_UNAVAILABLE: Code =
    Code::new("rtdb.adapter/seal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SHARD_LATE_NAME: &str = "rtdb.shard/late";
pub const SHARD_LATE: Code = Code::new(SHARD_LATE_NAME, Kind::Conflict(ConflictKind::ShardLate));
pub const SHARD_UNSUPPORTED_NAME: &str = "rtdb.shard/unsupported";
pub const SHARD_UNSUPPORTED: Code = Code::new(SHARD_UNSUPPORTED_NAME, Kind::Unsupported(UnsupportedKind::Unsupported));
pub const SUBMIT_UNSEALED: Code = Code::new("rtdb.adapter/submit-unsealed", Kind::Fault(FaultKind::Internal));
pub const SUSPENDED: Code = Code::new(rtdb_value::error::SUSPENDED, Kind::Conflict(ConflictKind::Suspended));
/// A record past a suspension's fence commits more than erasure: a bug, which pages through
/// `crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL`. The `position` context names it.
pub const SUSPENSION_NON_ERASE_RECORD: Code =
    Code::new("rtdb.multi/suspension-non-erase-record", Kind::Fault(FaultKind::NonEraseRecord));
/// The outcome under a key is not settled yet. A status only reads, so asking again may never end this: with no writer
/// seated nothing settles the key. Repeating the write under the same key does, since it needs a writer.
pub const TRANSACTION_PENDING: Code = Code::new("rtdb/transaction-pending", Kind::Busy(BusyKind::Busy));
pub const WORKLOAD_GRANT: Code =
    Code::new("rtdb.auth/workload-grant", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const WRITER_EPOCH_STALE: Code =
    Code::new(rtdb_value::error::WRITER_EPOCH_STALE, Kind::Conflict(ConflictKind::WriterEpochStale));
/// `writer_epoch` of `database` in the pool and the cell of `db`.
pub(crate) fn held_scope(db: &logkeeper_contract::DbRef, database: [u8; 16], writer_epoch: u64) -> rtdb_value::error::HeldScope {
    rtdb_value::error::HeldScope { database, writer_epoch, pool: db.pool.name.as_str().to_owned(), cell: db.cell.as_str().to_owned() }
}

/// An order named a writer epoch that does not serve `db`. The refusal carries the scope that does, or the suspended one,
/// so a caller can see what moved. It is definite: the same order is refused again.
pub fn writer_epoch_stale(db: &logkeeper_contract::DbRef, current_epoch: u64, message: String) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(WRITER_EPOCH_STALE, message)
        .with_held_scope(&held_scope(db, *rtdb_log::log_address::database(db).as_bytes(), current_epoch))
}
pub const WRITER_EQUIVOCATED: Code = rtdb_log::errors::WRITER_EQUIVOCATED;
pub const WRITER_QUARANTINED: Code = rtdb_log::errors::WRITER_QUARANTINED;
/// A write whose log append may or may not have landed: the caller resolves it by key before re-running it.
pub const WRITE_OUTCOME_UNKNOWN: Code =
    Code::new("rtdb.writer/write-outcome-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown));
pub const WRITE_PIPELINE_CLOSED: Code =
    Code::new("rtdb/write-pipeline-closed", Kind::Unavailable(UnavailableKind::Unavailable));

pub const STREAM_COORDINATES: Code = Code::new("rtdb.multi/stream-coordinates", Kind::Unavailable(UnavailableKind::Unavailable));
pub const LOSS_DURABLE_PENDING: Code = Code::new("rtdb.multi/loss-durable-pending", Kind::Unavailable(UnavailableKind::Unavailable));
/// A writerless boundary root (Logkeeper SPEC §4 WB1–WB4) could not be derived yet: the sealed predecessor's keepers
/// did not answer every record through its end, or the head left the observed hot segment before an erase the sealed
/// records owe was marked. No root was published; retried.
pub const LOSS_BOUNDARY_PENDING: Code = Code::new("rtdb.multi/loss-boundary-pending", Kind::Unavailable(UnavailableKind::Unavailable));
/// The sealed evidence a writerless boundary root would rest on is ambiguous or foreign: the hot genesis continues no
/// sealed segment, or another one, or its carried fence does not admit the recorded end. Nothing was published.
pub const LOSS_BOUNDARY_AMBIGUOUS: Code = Code::new("rtdb.multi/loss-boundary-ambiguous", Kind::Incorrect(IncorrectKind::Invalid));
