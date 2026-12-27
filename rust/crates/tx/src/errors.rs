//! The error codes this crate raises, each bound to its kind where it is declared.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_w36_step;

use rtdb_value::error::{Anomaly, BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, LimitKind, UnsupportedKind, NotFoundKind};

pub const ALREADY_PRESENT: Code = Code::new("rtdb/already-present", Kind::Conflict(ConflictKind::Conflict));
pub const ANCHOR_UNSUPPORTED: Code =
    Code::new("rtdb.place/anchor-unsupported", Kind::Incorrect(IncorrectKind::Invalid));
pub const ARGUMENT_SCHEMA: Code = Code::new("rtdb.tx/argument-schema", Kind::Incorrect(IncorrectKind::Invalid));
pub const CLOCK_REFUSED: Code = Code::new("rtdb.adapter/clock-refused", Kind::Conflict(ConflictKind::ClockRefused));
pub const INDEX_BUILDING: Code = Code::new("rtdb.adapter/index-building", Kind::Busy(BusyKind::Busy));
pub const SQL_INDEX_BUILDING: Code = Code::new("rtdb.sql/index-building", Kind::Busy(BusyKind::Busy));
pub const CONSTRAINT_EXISTS: Code = Code::new("rtdb/constraint-exists", Kind::Conflict(ConflictKind::Conflict));
pub const DEFINITION_AFTER_ROWS: Code =
    Code::new("rtdb/definition-after-rows", Kind::Incorrect(IncorrectKind::Invalid));
pub const EMPTY_VALID_TIME: Code = Code::new("rtdb/empty-valid-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const ENTRY_METADATA: Code = Code::new("rtdb.tx/entry-metadata", Kind::Fault(FaultKind::Internal));
pub const FEATURE_REQUIRED: Code = Code::new("rtdb/feature-required", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_DEPTH_MISMATCH: Code = Code::new("rtdb/fork-depth-mismatch", Kind::Fault(FaultKind::Internal));
pub const FORK_HEADER: Code = Code::new("rtdb.log/fork-header", Kind::Fault(FaultKind::Internal));
pub const FORWARDED_TRANSACTION: Code =
    Code::new("rtdb/forwarded-transaction", Kind::Incorrect(IncorrectKind::Invalid));
/// The copies that the writer wrote ahead of an erase under a hold are not the ones that the erase keeps. It closes nothing.
pub const HELD_COPIES_UNFINISHED: Code = Code::new("rtdb.adapter/held-copies-unfinished", Kind::Busy(BusyKind::Busy));
pub const IDEMPOTENCY_KEY: Code = Code::new("rtdb/idempotency-key", Kind::Conflict(ConflictKind::KeyConflict));
pub const INCORRECT_SQL_ARG_COUNT: Code =
    Code::new("rtdb.resolve/incorrect-sql-arg-count", Kind::Incorrect(IncorrectKind::Invalid));
pub const INDEX_EXISTS: Code = Code::new("rtdb/index-exists", Kind::Conflict(ConflictKind::Conflict));
pub const INDEX_IN_USE: Code = Code::new("rtdb/index-in-use", Kind::Conflict(ConflictKind::Conflict));
pub const INDEX_KEY: Code = Code::new("rtdb/index-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_CONSTRAINT: Code = Code::new("rtdb/invalid-constraint", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_FAMILY_RECORD: Code = Code::new("rtdb.tx/invalid-family-record", Kind::Fault(FaultKind::Internal));
pub const INVALID_IDEMPOTENCY_KEY: Code =
    Code::new("rtdb/invalid-idempotency-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_INDEX: Code = Code::new("rtdb/invalid-index", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_REQUIREMENT: Code = Code::new("rtdb/invalid-requirement", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_RESOLVED_TRANSACTION: Code =
    Code::new("rtdb/invalid-resolved-transaction", Kind::Fault(FaultKind::Internal));

pub(crate) fn invalid_record() -> Anomaly {
    Anomaly::from_code(INVALID_RESOLVED_TRANSACTION, "The record cannot be applied at the committed position")
}

pub const INVALID_SUBMIT_FRAME: Code = Code::new("rtdb.adapter/invalid-submit-frame", Kind::Fault(FaultKind::Internal));
pub const INVALID_SYSTEM_TIME: Code = Code::new("invalid-system-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TABLE: Code = Code::new("rtdb/invalid-table", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TTL: Code = Code::new("rtdb/invalid-ttl", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_USER_METADATA: Code =
    Code::new("rtdb.tx/invalid-user-metadata", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_VALID_TIME: Code = Code::new("rtdb/invalid-valid-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_WINDOW: Code = Code::new("rtdb/invalid-window", Kind::Incorrect(IncorrectKind::Invalid));
/// A kept event an erase carries names another event, place, owner or ending cut than its sealed record and the applying
/// head give, or carries a digest that is not its own (SHARD-v2 R44): nothing of it is settled.
pub const KEPT_EVENT_FORGED: Code = Code::new("rtdb.shard/kept-event-forged", Kind::Fault(FaultKind::Internal));
pub const KEY_EXPIRED: Code = Code::new("rtdb/key-expired", Kind::NotFound(NotFoundKind::KeyExpired));
pub const KEY_WINDOW_TOO_LONG: Code = Code::new("rtdb/key-window-too-long", Kind::Incorrect(IncorrectKind::Invalid));
pub const LABELLED_TIME: Code = Code::new("rtdb/labelled-time", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const MIXED_ENTRY: Code = Code::new("rtdb.log/mixed-entry", Kind::Incorrect(IncorrectKind::Invalid));
pub const MIXED_WRITE_SCOPES: Code =
    Code::new("rtdb/mixed-write-scopes", Kind::Incorrect(IncorrectKind::Invalid));
pub const MULTI_REPLAY: Code = Code::new("rtdb/multi-replay", Kind::Fault(FaultKind::Internal));
pub const NEED_READS: Code = Code::new("rtdb.tx/need-reads", Kind::Busy(BusyKind::NeedReads));
pub const OVERFLOW: Code = Code::new("rtdb.tx/overflow", Kind::Fault(FaultKind::Internal));
pub const REWIND_EXEMPT_IMMUTABLE: Code = Code::new("rtdb/rewind-exempt-immutable", Kind::Incorrect(IncorrectKind::Invalid));
pub const PLACEMENT_DECLARATION: Code = Code::new("rtdb/placement-declaration", Kind::Fault(FaultKind::Internal));
pub const RECEIPT_ROW: Code = Code::new("rtdb.tx/receipt-row", Kind::Fault(FaultKind::Internal));
pub const RECORD_ENCODING: Code = Code::new("rtdb.tx/record-encoding", Kind::Fault(FaultKind::Internal));
pub const REPLAY: Code = Code::new("rtdb.adapter/replay", Kind::Fault(FaultKind::Internal));
/// Internal ordering signal. The writer parks the request without replying or retaining a refusal.
pub const BINDING_REPLAN: Code = Code::new("rtdb.shard/binding-replan", Kind::Busy(BusyKind::Busy));

pub fn binding_replan() -> Anomaly {
    Anomaly::from_code(BINDING_REPLAN, "The write needs a fresh ordered predecessor")
}

/// The refusal of a Stage whose binding reference at `location` names the closed `unit`.
pub fn staged_binding_closed(location: crate::anchors::StageBindingLocation, unit: Vec<u8>) -> Anomaly {
    Anomaly::erased(unit)
        .with_context("mutation-ordinal", u64::from(location.mutation_ordinal).into())
        .with_context("binding-ref-index", u64::from(location.binding_ref_index).into())
}

/// The binding reference that [`staged_binding_closed`] refused. The refusal of a unit that a row carries names none.
pub fn staged_binding_location(error: &Anomaly) -> Option<crate::anchors::StageBindingLocation> {
    let stated = |key| errors_w36_step::ordinal(error.context.get(key)?.as_u64()?);
    errors_w36_step::reference(error.erased_unit().is_some(), stated("mutation-ordinal"), stated("binding-ref-index"))
        .map(|(mutation_ordinal, binding_ref_index)| crate::anchors::StageBindingLocation { mutation_ordinal, binding_ref_index })
}
/// A submission that yields to an earlier live reservation whose footprint its decision would change (SHARD-v2 R40, K1): it holds
/// no effect and is ordered after that turn ends or lapses, at the instant its context names. Retryable.
pub const RESERVATION_DEFERRED: Code = Code::new("rtdb.tx/reservation-deferred", Kind::Busy(BusyKind::Busy));
/// A redemption that found more ended turns than one redemption records. It recorded some of them and granted nothing. Retryable.
pub const RESERVATION_LAPSES: Code = Code::new("rtdb.tx/reservation-lapses", Kind::Busy(BusyKind::Busy));
/// A reserved attempt whose turn lapsed before its decision (SHARD-v2 R40, K1 point 5): it ends with no effect.
pub const RESERVATION_EXPIRED: Code = Code::new("rtdb.tx/reservation-expired", Kind::Conflict(ConflictKind::Expired));
/// A ticket the ordering owner holds no live turn for, or another principal's (SHARD-v2 R40).
pub const RESERVATION_INVALID: Code = Code::new("rtdb.tx/reservation-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// A deciding conflict whose redemption Home consumed already (SHARD-v2 R40): a ticket is single use, across concurrent requests and
/// across failover, so a second redemption of the same conflict is refused and issues no turn. The first grant stands.
pub const RESERVATION_REDEEMED: Code = Code::new("rtdb.tx/reservation-redeemed", Kind::Conflict(ConflictKind::Conflict));
/// A reservation ticket, turn or deciding conflict from an incarnation an in-place restore ended (SHARD-v2 R60 §3, "Reservation
/// book"): refused naming the restore's marker and cut, at every number of shards, once no retained receipt of the same request
/// replays; a surviving receipt replays first, spending no turn. A new conflict of the restored incarnation redeems fresh. Of the
/// `CutUndone` kind, so the adapter answers it `Undone`.
pub const RESERVATION_RESTORED: Code = Code::new("rtdb/reservation-restored", Kind::Conflict(ConflictKind::CutUndone));
/// A reservation ticket or deciding conflict of a database a new database succeeded, a fork child or a home-loss successor
/// (SHARD-v2 R60 §3): refused at the successor naming it and the cut it was born at. Of the `CutUndone` kind.
pub const RESERVATION_SUCCEEDED: Code = Code::new("rtdb/reservation-succeeded", Kind::Conflict(ConflictKind::CutUndone));
/// A reservation whose footprint is empty or cannot be held (SHARD-v2 R40).
pub const RESERVATION_FOOTPRINT: Code = Code::new("rtdb.tx/reservation-footprint", Kind::Incorrect(IncorrectKind::Invalid));
/// A reservation asked of an owner that takes none (SHARD-v2 R40).
pub const RESERVATION_DISABLED: Code = Code::new("rtdb.tx/reservation-disabled", Kind::Unsupported(UnsupportedKind::ReservationDisabled));
pub const REPLAY_REMOVED: Code = Code::new("rtdb/replay-removed", Kind::Fault(FaultKind::Internal));
pub const REQUIREMENT_FAILED: Code = Code::new("rtdb/requirement-failed", Kind::Conflict(ConflictKind::Conflict));
pub const SCHEMA_HISTORY: Code = Code::new("rtdb/schema-history", Kind::Conflict(ConflictKind::Conflict));
pub const SHARD_FRAME_UNSUPPORTED: Code = rtdb_history::errors::SHARD_FRAME_UNSUPPORTED;
/// A payload that a record carries is not one resolved transaction. The code keeps the string that callers already know.
pub const CARRIED_INVALID: Code = Code::new("rtdb.shard/share-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// The writer did not read something that a decision needs. Nothing is written, and the same request may be sent again.
pub const EVIDENCE_NOT_READ: Code =
    Code::new("rtdb.tx/evidence-not-read", Kind::NotFound(NotFoundKind::IncompleteHistory));
/// The stored rows that a decision needs contradict each other. Nothing is written, and the same request finds the same rows.
pub const STORED_CONTRADICTION: Code =
    Code::new("rtdb.tx/stored-contradiction", Kind::Fault(FaultKind::UnrecordableDecision));
pub const STORED_ROW: Code = Code::new("rtdb.typed/stored-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const SYSTEM_TABLE: Code = Code::new("rtdb/system-table", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const SYSTEM_TIME_LEAD: Code = Code::new("rtdb/system-time-lead", Kind::Incorrect(IncorrectKind::Invalid));
pub const TIME_OVERFLOW: Code = Code::new("rtdb.value/time-overflow", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRANSACTION_ENCODING: Code = Code::new("rtdb/transaction-encoding", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRANSACTION_ROW: Code = Code::new("rtdb/transaction-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNKNOWN_INDEX: Code = Code::new("rtdb/unknown-index", Kind::NotFound(NotFoundKind::NotFound));
pub const UNKNOWN_TABLE: Code = Code::new("rtdb/unknown-table", Kind::NotFound(NotFoundKind::Table));
/// The check before the append refuses the record of a decision that this writer had just made. Nothing is written.
pub const UNRECORDABLE_DECISION: Code =
    Code::new("rtdb.tx/unrecordable-decision", Kind::Fault(FaultKind::UnrecordableDecision));
pub const UNKNOWN_TRANSACTION: Code = Code::new("rtdb/unknown-transaction", Kind::NotFound(NotFoundKind::NotFound));
pub const UNSTABLE_OIDS: Code = Code::new("rtdb.tx/unstable-oids", Kind::Fault(FaultKind::Internal));
pub const VERSION_UNMAPPED: Code = Code::new("rtdb/version-unmapped", Kind::Fault(FaultKind::Internal));
pub const VISIBILITY_COLUMN_REQUIRED: Code =
    Code::new("rtdb.tx/visibility-column-required", Kind::Incorrect(IncorrectKind::Invalid));
pub const VISIBILITY_DECLARATION: Code =
    Code::new("rtdb/visibility-declaration", Kind::Conflict(ConflictKind::Conflict));
pub const SCOPE_LABEL: Code = Code::new("rtdb/scope-label", Kind::Incorrect(IncorrectKind::Invalid));
pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Conflict(ConflictKind::Conflict));
pub const WINDOW_PENDING: Code = Code::new("rtdb/window-pending", Kind::Busy(BusyKind::Busy));
/// An erase whose granted time passed its keeper-witnessed ceiling: non-terminal, retried after the excess on a later
/// witness ([`crate::time_window::erase_stamp`]).
pub const ERASE_STAMP_PENDING: Code = Code::new("rtdb.tx/erase-stamp-pending", Kind::Busy(BusyKind::Busy));
/// An erase decided with no keeper-witnessed ceiling, or below it: the writer did not grant it at a witness.
pub const ERASE_UNWITNESSED: Code = Code::new("rtdb.tx/erase-unwitnessed", Kind::Fault(FaultKind::Internal));
/// An erase whose legal deadline would pass the timestamp range: the one arming rule refuses it
/// ([`crate::time_window::erase_by`]). Only a time near the end of the range produces it, which no keeper-witnessed
/// stamp reaches.
pub const ERASE_BY_UNARMED: Code = Code::new("rtdb.tx/erase-by-unarmed", Kind::Fault(FaultKind::Internal));
pub const WRITE_INTENT_DIGEST: Code = Code::new("rtdb.tx/write-intent-digest", Kind::Fault(FaultKind::Internal));
pub const WRITE_SCOPE: Code = Code::new("rtdb/write-scope", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const WRITTEN_BASIS: Code = Code::new("rtdb/written-basis", Kind::Incorrect(IncorrectKind::Invalid));
