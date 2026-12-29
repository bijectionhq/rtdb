//! The error codes that a caller of a transaction meets, each bound to its kind where it is declared.

use rtdb_value::error::public;
use rtdb_value::error::{Anomaly, Code, BusyKind, ConflictKind, FaultKind, IncorrectKind, Kind, NotFoundKind};

pub const ARGUMENT_SCHEMA: Code = Code::new("rtdb.tx/argument-schema", Kind::Incorrect(IncorrectKind::Invalid));
pub const DEFINITION_AFTER_ROWS: Code =
    Code::new("rtdb/definition-after-rows", Kind::Incorrect(IncorrectKind::Invalid));
pub const INCORRECT_SQL_ARG_COUNT: Code =
    Code::new("rtdb.resolve/incorrect-sql-arg-count", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_RESOLVED_TRANSACTION: Code =
    Code::new("rtdb/invalid-resolved-transaction", Kind::Fault(FaultKind::Internal));

pub const INVALID_USER_METADATA: Code =
    Code::new("rtdb.tx/invalid-user-metadata", Kind::Incorrect(IncorrectKind::Invalid));
pub const OVERFLOW: Code = Code::new("rtdb.tx/overflow", Kind::Fault(FaultKind::Internal));
/// A submission that yields to an earlier live reservation whose footprint its decision would change (SHARD-v2 R40, K1): it holds
/// no effect and is ordered after that turn ends or lapses, at the instant its context names. Retryable.
pub const RESERVATION_DEFERRED: Code = Code::new("rtdb.tx/reservation-deferred", Kind::Busy(BusyKind::Busy));
/// A reserved attempt whose turn lapsed before its decision (SHARD-v2 R40, K1 point 5): it ends with no effect.
pub const RESERVATION_EXPIRED: Code = public::EXPIRED.named("rtdb.tx/reservation-expired");
/// A ticket the ordering owner holds no live turn for, or another principal's (SHARD-v2 R40).
pub const RESERVATION_INVALID: Code = Code::new("rtdb.tx/reservation-invalid", Kind::Incorrect(IncorrectKind::Invalid));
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
pub const RESERVATION_DISABLED: Code = public::RESERVATION_DISABLED.named("rtdb.tx/reservation-disabled");
/// The stored rows that a decision needs contradict each other. Nothing is written, and the same request finds the same rows.
pub const STORED_CONTRADICTION: Code =
    Code::new("rtdb.tx/stored-contradiction", Kind::Fault(FaultKind::UnrecordableDecision));
/// The check before the append refuses the record of a decision that this writer had just made. Nothing is written.
pub const UNRECORDABLE_DECISION: Code =
    Code::new("rtdb.tx/unrecordable-decision", Kind::Fault(FaultKind::UnrecordableDecision));
pub const UNKNOWN_TRANSACTION: Code = Code::new("rtdb/unknown-transaction", Kind::NotFound(NotFoundKind::NotFound));
pub const WRITE_INTENT_DIGEST: Code = Code::new("rtdb.tx/write-intent-digest", Kind::Fault(FaultKind::Internal));

pub fn overflow() -> Anomaly { Anomaly::from_code(OVERFLOW, "Transaction position or allocation exceeded its range") }

pub const ENCODE_ANOMALY: Code = Code::new("rtdb.format/encode-anomaly", Kind::Fault(FaultKind::Internal));

pub const INVALID_ANOMALY: Code = Code::new("rtdb.format/invalid-anomaly", Kind::Incorrect(IncorrectKind::Invalid));
/// The context entry of a refusal that names the position of the record at which a replay stopped.
pub const REFUSED_RECORD: &str = "refused_record";

pub const MULTI_REPLAY: Code = Code::new("rtdb/multi-replay", Kind::Fault(FaultKind::Internal));

pub const INVALID_SYSTEM_TIME: Code = Code::new("invalid-system-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const SYSTEM_TIME_LEAD: Code = Code::new("rtdb/system-time-lead", Kind::Incorrect(IncorrectKind::Invalid));
pub const TIME_OVERFLOW: Code = rtdb_value::errors::TIME_OVERFLOW;

pub const IDEMPOTENCY_KEY: Code = public::KEY_CONFLICT.named("rtdb/idempotency-key");
