//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Anomaly, BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, LimitKind, UnsupportedKind, NotFoundKind};

pub const ALREADY_PRESENT: Code = Code::new("rtdb/already-present", Kind::Conflict(ConflictKind::Conflict));
pub const ANCHOR_UNSUPPORTED: Code =
    Code::new("rtdb.place/anchor-unsupported", Kind::Incorrect(IncorrectKind::Invalid));
pub const ARGUMENT_SCHEMA: Code = Code::new("rtdb.tx/argument-schema", Kind::Incorrect(IncorrectKind::Invalid));
pub const SLICE_COORDINATE_MALFORMED: Code =
    Code::new("rtdb.place/slice-coordinate-malformed", Kind::Incorrect(IncorrectKind::SliceCoordinateMalformed));
/// A spend of an escrowed bound (SHARD-v2 R59) needs a parent or a block row another shard holds: a borrow, a refill or a reclaim.
/// The deciding writer re-plans the submission as an `Xact` with that shard; nothing is appended.
pub const BOUND_ELSEWHERE: Code = Code::new("rtdb.shard/bound-elsewhere", Kind::Busy(BusyKind::Busy));
/// A borrow or reclaim reached a bound listing an owner whose escrow is moving to home (R87 §2.7.3–§2.7.4).
pub const MERGE_FOLDING: Code = Code::new("rtdb.shard/merge-folding", Kind::Busy(BusyKind::Busy));
/// A writer whose decision visibility does not clear the constraint domain of a table every branch of its request writes
/// (SHARD-v2 R45, Bijection K1 point 6): refused before any hold is taken or any effect held, disclosing no count. The text is
/// the kind's own, as the decision refuses it.
pub const CONSTRAINT_ABOVE_WRITER: Code =
    Code::new("rtdb.error/forbidden-constraint-above-writer", Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter));
pub const CLOCK_REFUSED: Code = Code::new("rtdb.adapter/clock-refused", Kind::Conflict(ConflictKind::ClockRefused));
pub const INDEX_BUILDING: Code = Code::new("rtdb.adapter/index-building", Kind::Busy(BusyKind::Busy));
pub const SQL_INDEX_BUILDING: Code = Code::new("rtdb.sql/index-building", Kind::Busy(BusyKind::Busy));
pub const CONSTRAINT_EXISTS: Code = Code::new("rtdb/constraint-exists", Kind::Conflict(ConflictKind::Conflict));
pub const COPIED_FRAME_AMBIGUOUS: Code =
    Code::new("rtdb.shard/copied-frame-ambiguous", Kind::Incorrect(IncorrectKind::Invalid));
pub const DEFINITION_AFTER_ROWS: Code =
    Code::new("rtdb/definition-after-rows", Kind::Incorrect(IncorrectKind::Invalid));
pub const EMPTY_VALID_TIME: Code = Code::new("rtdb/empty-valid-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const ENTRY_METADATA: Code = Code::new("rtdb.tx/entry-metadata", Kind::Fault(FaultKind::Internal));
pub const FEATURE_REQUIRED: Code = Code::new("rtdb/feature-required", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_DEPTH_MISMATCH: Code = Code::new("rtdb/fork-depth-mismatch", Kind::Fault(FaultKind::Internal));
pub const FORK_HEADER: Code = Code::new("rtdb.log/fork-header", Kind::Fault(FaultKind::Internal));
pub const FORMAT_UNSUPPORTED: Code = Code::new("rtdb/format-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORWARDED_TRANSACTION: Code =
    Code::new("rtdb/forwarded-transaction", Kind::Incorrect(IncorrectKind::Invalid));
/// A global record (V6') mixed with writes at places another shard owns: a definition, a drop or an erase by unit that
/// writes a row, or holds a copy, at a place the deciding shard does not own (SHARD-v2 §5, R33). Refused definitely, with
/// nothing appended: the work is split into one submission per owner.
pub const GLOBAL_MIXED: Code = Code::new("rtdb.shard/global-mixed", Kind::Unsupported(UnsupportedKind::Unsupported));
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
pub const INVALID_SQL_ARGUMENTS: Code =
    Code::new("rtdb.tx/invalid-sql-arguments", Kind::Incorrect(IncorrectKind::Invalid));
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
pub const METADATA_ERASURE_UNIT: Code =
    Code::new("rtdb.tx/metadata-erasure-unit", Kind::Incorrect(IncorrectKind::Invalid));
pub const MIXED_ENTRY: Code = Code::new("rtdb.log/mixed-entry", Kind::Incorrect(IncorrectKind::Invalid));
pub const MIXED_VISIBILITY_LABELS: Code =
    Code::new("rtdb/mixed-visibility-labels", Kind::Incorrect(IncorrectKind::Invalid));
pub const MULTI_REPLAY: Code = Code::new("rtdb/multi-replay", Kind::Fault(FaultKind::Internal));
pub const NEED_READS: Code = Code::new("rtdb.tx/need-reads", Kind::Busy(BusyKind::NeedReads));
pub const OVERFLOW: Code = Code::new("rtdb.tx/overflow", Kind::Fault(FaultKind::Internal));
pub const PLACEMENT_DECLARATION: Code = Code::new("rtdb/placement-declaration", Kind::Fault(FaultKind::Internal));
pub const RECEIPT_DECODING: Code = Code::new("rtdb/receipt-decoding", Kind::Fault(FaultKind::Internal));
pub const RECEIPT_ROW: Code = Code::new("rtdb.tx/receipt-row", Kind::Fault(FaultKind::Internal));
pub const RECORD_ENCODING: Code = Code::new("rtdb.tx/record-encoding", Kind::Fault(FaultKind::Internal));
pub const REPLAY: Code = Code::new("rtdb.adapter/replay", Kind::Fault(FaultKind::Internal));
/// A committed create lost its create-only premise at the binding owner's copy.
pub const BINDING_PREMISE: Code = Code::new("rtdb.shard/binding-premise", Kind::Fault(FaultKind::Internal));
/// Internal role miss. The effects need an Xact with the binding point and anchor owners.
pub const BINDING_PARTICIPANTS: Code = Code::new("rtdb.shard/binding-participants", Kind::Busy(BusyKind::Busy));
/// Internal ordering signal. The writer parks the request without replying or retaining a refusal.
pub const BINDING_REPLAN: Code = Code::new("rtdb.shard/binding-replan", Kind::Busy(BusyKind::Busy));

/// Internal K9 replan for the exact proposed binding incarnation closed before append.
pub const BINDING_CLOSURE: Code = Code::new("rtdb.shard/binding-closure", Kind::Busy(BusyKind::Busy));

pub fn binding_closure(digest: &[u8; 32]) -> Anomaly {
    let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    Anomaly::from_code(BINDING_CLOSURE, "An ordered binding needs a fresh predecessor after closure")
        .with_context("unit-digest", digest.into())
}

pub fn binding_replan() -> Anomaly {
    Anomaly::from_code(BINDING_REPLAN, "The write needs a fresh ordered predecessor")
}

/// A settled Stage closure identifies the request reference without disclosing binding state.
pub fn staged_binding_closed(location: crate::anchors::StageBindingLocation) -> Anomaly {
    Anomaly::from_code(BINDING_CLOSURE, "A sealed binding proposal has closed")
        .with_context("mutation-ordinal", u64::from(location.mutation_ordinal).into())
        .with_context("binding-ref-index", u64::from(location.binding_ref_index).into())
}

/// Read Stage refusal coordinates. A candidate closure replan has no Stage coordinates.
pub fn staged_binding_location(error: &Anomaly) -> Option<crate::anchors::StageBindingLocation> {
    if error.code != BINDING_CLOSURE { return None; }
    let coordinate = |key| u32::try_from(error.context.get(key)?.as_u64()?).ok();
    Some(crate::anchors::StageBindingLocation {
        mutation_ordinal: coordinate("mutation-ordinal")?,
        binding_ref_index: coordinate("binding-ref-index")?,
    })
}
/// A submission that yields to an earlier live reservation whose footprint its decision would change (SHARD-v2 R40, K1): it holds
/// no effect and is ordered after that turn ends or lapses, at the instant its context names. Retryable.
pub const RESERVATION_DEFERRED: Code = Code::new("rtdb.tx/reservation-deferred", Kind::Busy(BusyKind::Busy));
/// A reserved attempt whose turn lapsed before its decision (SHARD-v2 R40, K1 point 5): it ends with no effect.
pub const RESERVATION_EXPIRED: Code = Code::new("rtdb.tx/reservation-expired", Kind::Conflict(ConflictKind::Expired));
/// A ticket the ordering owner holds no live turn for, or another principal's (SHARD-v2 R40).
pub const RESERVATION_INVALID: Code = Code::new("rtdb.tx/reservation-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// A deciding conflict whose redemption Home consumed already (SHARD-v2 R40): a ticket is single use, across concurrent requests and
/// across failover, so a second redemption of the same conflict is refused and issues no turn. The first grant stands.
pub const RESERVATION_REDEEMED: Code = Code::new("rtdb.tx/reservation-redeemed", Kind::Conflict(ConflictKind::Conflict));
/// A reservation ticket, turn or deciding conflict from an incarnation an in-place restore ended (SHARD-v2 R60 §3, "Reservation
/// book"): refused naming the restore's marker and cut, at every number of shards, before any receipt is replayed. A new
/// conflict of the restored incarnation redeems fresh. Of the `CutUndone` kind, so the adapter answers it `Undone`.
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
pub const RETRY_UNVERIFIABLE: Code = Code::new("rtdb/retry-unverifiable", Kind::Conflict(ConflictKind::Conflict));
pub const SCHEMA_HISTORY: Code = Code::new("rtdb/schema-history", Kind::Conflict(ConflictKind::Conflict));
pub const SHARD_FRAME_STALE: Code = Code::new("rtdb/shard-frame-stale", Kind::Fault(FaultKind::Internal));
pub const SHARD_FRAME_UNSUPPORTED: Code = rtdb_history::errors::SHARD_FRAME_UNSUPPORTED;
pub const SHARE_INVALID: Code = Code::new("rtdb.shard/share-invalid", Kind::Incorrect(IncorrectKind::Invalid));
pub const STORED_ROW: Code = Code::new("rtdb.typed/stored-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const STREAM_REGRESSED: Code = Code::new("rtdb/stream-regressed", Kind::Fault(FaultKind::Internal));
pub const SYSTEM_TABLE: Code = Code::new("rtdb/system-table", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const SYSTEM_TIME_LEAD: Code = Code::new("rtdb/system-time-lead", Kind::Incorrect(IncorrectKind::Invalid));
pub const TIME_OVERFLOW: Code = Code::new("rtdb.value/time-overflow", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRANSACTION_ENCODING: Code = Code::new("rtdb/transaction-encoding", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRANSACTION_ROW: Code = Code::new("rtdb/transaction-row", Kind::Incorrect(IncorrectKind::Invalid));
/// Unique-key claims whose bytes are not canonical, or that list an owner twice (SHARD-v2 R45).
pub const UNIQUE_CLAIMS_INVALID: Code = Code::new("rtdb.tx/unique-claims-invalid", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNKNOWN_INDEX: Code = Code::new("rtdb/unknown-index", Kind::NotFound(NotFoundKind::NotFound));
pub const UNKNOWN_TABLE: Code = Code::new("rtdb/unknown-table", Kind::NotFound(NotFoundKind::Table));
pub const UNKNOWN_TRANSACTION: Code = Code::new("rtdb/unknown-transaction", Kind::NotFound(NotFoundKind::NotFound));
pub const UNSTABLE_OIDS: Code = Code::new("rtdb.tx/unstable-oids", Kind::Fault(FaultKind::Internal));
pub const VERSION_UNMAPPED: Code = Code::new("rtdb/version-unmapped", Kind::Fault(FaultKind::Internal));
pub const VISIBILITY_COLUMN_REQUIRED: Code =
    Code::new("rtdb.tx/visibility-column-required", Kind::Incorrect(IncorrectKind::Invalid));
pub const VISIBILITY_DECLARATION: Code =
    Code::new("rtdb/visibility-declaration", Kind::Conflict(ConflictKind::Conflict));
pub const VISIBILITY_LABEL: Code = Code::new("rtdb/visibility-label", Kind::Incorrect(IncorrectKind::Invalid));
pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Conflict(ConflictKind::Conflict));
pub const WINDOW_PENDING: Code = Code::new("rtdb/window-pending", Kind::Busy(BusyKind::Busy));
pub const WRITE_INTENT_DIGEST: Code = Code::new("rtdb.tx/write-intent-digest", Kind::Fault(FaultKind::Internal));
pub const WRITE_SCOPE: Code = Code::new("rtdb/write-scope", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const WRITTEN_BASIS: Code = Code::new("rtdb/written-basis", Kind::Incorrect(IncorrectKind::Invalid));

pub const GLOBAL_WRITE_SCOPE: Code = Code::new("rtdb.tx/global-write-scope", Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
