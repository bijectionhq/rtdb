//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, LimitKind, UnavailableKind, UnsupportedKind, NotFoundKind};

pub const ALREADY_PRESENT: Code = Code::new("rtdb/already-present", Kind::Conflict(ConflictKind::Conflict));
pub const ANCHOR_UNSUPPORTED: Code =
    Code::new("rtdb.place/anchor-unsupported", Kind::Incorrect(IncorrectKind::Invalid));
pub const ARGUMENT_SCHEMA: Code = Code::new("rtdb.tx/argument-schema", Kind::Incorrect(IncorrectKind::Invalid));
pub const CLOCK_REFUSED: Code = Code::new("rtdb.adapter/clock-refused", Kind::Conflict(ConflictKind::ClockRefused));
pub const INDEX_BUILDING: Code = Code::new("rtdb.adapter/index-building", Kind::Busy(BusyKind::Busy));
pub const SQL_INDEX_BUILDING: Code = Code::new("rtdb.sql/index-building", Kind::Busy(BusyKind::Busy));
pub const SQL_INDEX_PLACEMENT: Code = Code::new("rtdb.sql/index-placement", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const CONSTRAINT_EXISTS: Code = Code::new("rtdb/constraint-exists", Kind::Conflict(ConflictKind::Conflict));
pub const COPIED_FRAME_AMBIGUOUS: Code =
    Code::new("rtdb.shard/copied-frame-ambiguous", Kind::Incorrect(IncorrectKind::Invalid));
pub const COUNT_CONSTRAINT: Code = Code::new("rtdb/count-constraint", Kind::Conflict(ConflictKind::Conflict));
pub const DEFINITION_AFTER_ROWS: Code =
    Code::new("rtdb/definition-after-rows", Kind::Incorrect(IncorrectKind::Invalid));
pub const DOCUMENT_SCHEMA: Code = Code::new("rtdb.tx/document-schema", Kind::Incorrect(IncorrectKind::Invalid));
pub const EMPTY_VALID_TIME: Code = Code::new("rtdb/empty-valid-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const ENCODE_ANOMALY: Code = Code::new("rtdb.format/encode-anomaly", Kind::Fault(FaultKind::Internal));
pub const ENTRY_METADATA: Code = Code::new("rtdb.tx/entry-metadata", Kind::Fault(FaultKind::Internal));
pub const FEATURE_REQUIRED: Code = Code::new("rtdb/feature-required", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_DEPTH_MISMATCH: Code = Code::new("rtdb/fork-depth-mismatch", Kind::Fault(FaultKind::Internal));
pub const FORK_HEADER: Code = Code::new("rtdb.log/fork-header", Kind::Fault(FaultKind::Internal));
pub const FORWARDED_TRANSACTION: Code =
    Code::new("rtdb/forwarded-transaction", Kind::Incorrect(IncorrectKind::Invalid));
/// A global record (V6') mixed with writes at places another shard owns: a definition, a drop or an erase by unit that
/// writes a row, or holds a copy, at a place the deciding shard does not own (SHARD-v2 §5, R33). Refused definitely, with
/// nothing appended: the work is split into one submission per owner.
pub const GLOBAL_MIXED: Code = Code::new("rtdb.shard/global-mixed", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const GROUPED_COUNT_CONSTRAINT: Code =
    Code::new("rtdb/grouped-count-constraint", Kind::Conflict(ConflictKind::Conflict));
pub const IDEMPOTENCY_KEY: Code = Code::new("rtdb/idempotency-key", Kind::Conflict(ConflictKind::KeyConflict));
pub const INCORRECT_SQL_ARG_COUNT: Code =
    Code::new("rtdb.resolve/incorrect-sql-arg-count", Kind::Incorrect(IncorrectKind::Invalid));
pub const INDEX_EXISTS: Code = Code::new("rtdb/index-exists", Kind::Conflict(ConflictKind::Conflict));
pub const INDEX_IN_USE: Code = Code::new("rtdb/index-in-use", Kind::Conflict(ConflictKind::Conflict));
pub const INDEX_KEY: Code = Code::new("rtdb/index-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ANOMALY: Code = Code::new("rtdb.format/invalid-anomaly", Kind::Incorrect(IncorrectKind::Invalid));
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
pub const REPLAY_REMOVED: Code = Code::new("rtdb/replay-removed", Kind::Fault(FaultKind::Internal));
pub const REQUIREMENT_FAILED: Code = Code::new("rtdb/requirement-failed", Kind::Conflict(ConflictKind::Conflict));
pub const RETRY_UNVERIFIABLE: Code = Code::new("rtdb/retry-unverifiable", Kind::Conflict(ConflictKind::Conflict));
pub const SCHEMA_HISTORY: Code = Code::new("rtdb/schema-history", Kind::Conflict(ConflictKind::Conflict));
pub const SHARD_FRAME_STALE: Code = Code::new("rtdb/shard-frame-stale", Kind::Fault(FaultKind::Internal));
pub const SHARD_FRAME_UNSUPPORTED: Code = rtdb_log::errors::SHARD_FRAME_UNSUPPORTED;
pub const SHARE_INVALID: Code = Code::new("rtdb.shard/share-invalid", Kind::Incorrect(IncorrectKind::Invalid));
pub const STORED_ROW: Code = Code::new("rtdb.typed/stored-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const STREAM_REGRESSED: Code = Code::new("rtdb/stream-regressed", Kind::Fault(FaultKind::Internal));
pub const SYSTEM_TABLE: Code = Code::new("rtdb/system-table", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const SYSTEM_TIME_LEAD: Code = Code::new("rtdb/system-time-lead", Kind::Incorrect(IncorrectKind::Invalid));
pub const TIME_OVERFLOW: Code = Code::new("rtdb.value/time-overflow", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRANSACTION_ENCODING: Code = Code::new("rtdb/transaction-encoding", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRANSACTION_ROW: Code = Code::new("rtdb/transaction-row", Kind::Incorrect(IncorrectKind::Invalid));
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
