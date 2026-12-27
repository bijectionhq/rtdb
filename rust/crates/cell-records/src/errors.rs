//! The error codes `rtdb-cell` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Anomaly, BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, NotFoundKind, RouteRefusal, UnavailableKind};

pub const ACCESS_DENIED: Code = Code::new("rtdb.auth/access-denied", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const ACT_ANSWER: Code = Code::new("rtdb.multi/act-answer", Kind::Fault(FaultKind::Internal));
pub const ACT_OUTCOME: Code = Code::new("rtdb.multi/act-outcome", Kind::Unavailable(UnavailableKind::Unavailable));
/// A read follower was asked to collect or erase its storage domain, which only the writing node does.
pub const READ_ONLY_DOMAIN: Code = Code::new("rtdb.multi/read-only-domain", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const ADVERTISE: Code = Code::new("rtdb.multi/advertise", Kind::Incorrect(IncorrectKind::Invalid));
pub const BELOW_ROOT: Code = Code::new("rtdb.cell-logs/below-root", Kind::NotFound(NotFoundKind::NotFound));
pub const CENSUS_FENCE_CONTENDED: Code = Code::new("rtdb.directory/census-fence-contended", Kind::Busy(BusyKind::Busy));
/// The code of a create that claims a caller's id something already used: a head, a birth root, or a live
/// concurrent claim of it. `Forbidden`: the id is another database's.
pub const CLAIMED_ID_BOUND: Code = Code::new("rtdb.multi/claimed-id-bound", Kind::Forbidden(ForbiddenKind::IdTaken));
/// The code of a create that claims a caller's id something already used: a head, a birth root, or a live
/// concurrent claim of it. `Forbidden`: the id is another database's. The service names this reason only to a caller that
/// reaches the database of that birth.
pub const CLAIMED_ID_TAKEN: Code = Code::new("rtdb.multi/claimed-id-taken", Kind::Forbidden(ForbiddenKind::IdTaken));
pub const STATEMENT_UNRECORDED: Code = Code::new("rtdb.multi/statement-unrecorded", Kind::Fault(FaultKind::Internal));
pub const LINEAGE_POLICY_UNRECORDED: Code = Code::new("rtdb.multi/lineage-policy-unrecorded", Kind::Fault(FaultKind::Internal));
pub const CONFIGURATION: Code = Code::new("rtdb.multi/configuration", Kind::Incorrect(IncorrectKind::Invalid));
pub const CONTROL_CERTIFICATE: Code = Code::new("rtdb.multi/control-certificate", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const CONTROL_POOL: Code = Code::new("rtdb.multi/control-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A drop order whose statement allows the drop of another database.
pub use rtdb_history::errors::DROP_STATEMENT;
/// A drop cannot promise a time outside the keeper's timestamp range.
pub const DROP_DEADLINE: Code = Code::new("rtdb.cell/drop-deadline", Kind::Incorrect(IncorrectKind::Invalid));
/// A drop order whose statement does not name the restore that hides the head, or names one that no longer does.
pub const DROP_RESTORE: Code = Code::new("rtdb.cell/drop-restore", Kind::Incorrect(IncorrectKind::Invalid));
/// A drop order that names no writer epoch.
pub const DROP_WRITER: Code = Code::new("rtdb.cell/drop-writer", Kind::Incorrect(IncorrectKind::Invalid));
/// An operator's drop that does not name the quarantine over which its holds were read, or that names one where none stands.
pub const DROP_QUARANTINE: Code = Code::new("rtdb.cell/drop-quarantine", Kind::Incorrect(IncorrectKind::Invalid));
/// A drop of a whole fork tree met a member whose state its pool cannot tell. Another pool may serve it.
pub const FAMILY_ELSEWHERE: Code = Code::new("rtdb.cell/family-elsewhere", Kind::Busy(BusyKind::Busy));
/// An order for a whole fork tree names a database that an earlier drop ended alone.
pub const DROPPED_ALONE: Code = Code::new("rtdb.cell/dropped-alone", Kind::Incorrect(IncorrectKind::Invalid));
/// The birth or the disposal of a database is under way, so it is not told as gone. The caller asks again.
pub const DATABASE_UNDER_WAY: Code = Code::new("rtdb.multi/database-under-way", Kind::Unavailable(UnavailableKind::Unavailable));
pub const DUE_CONFIG: Code = Code::new("rtdb.multi/due-config", Kind::Incorrect(IncorrectKind::Invalid));
pub const DUE_EXECUTOR: Code = Code::new("rtdb.cell/due-executor", Kind::Fault(FaultKind::Internal));
/// The act of a due did not end within its hard limit and was stopped. The due stays and is tried again.
pub const DUE_STOPPED: Code = Code::new("rtdb.cell/due-stopped", Kind::Unavailable(UnavailableKind::Unavailable));
/// Another act has the turn of the database for longer than this one waits. This one did nothing after it began to wait.
pub const TURN_KEPT: Code = Code::new("rtdb.cell/turn-kept", Kind::Busy(BusyKind::Busy));
pub const DUE_KEY: Code = Code::new("rtdb.directory/due-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const EXTENSION_UNSUPPORTED: Code =
    Code::new("rtdb.cell/extension-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FEED_KEY: Code = Code::new("rtdb.multi/feed-key", Kind::Incorrect(IncorrectKind::Invalid));
/// The bytes of a founder entry are not the canonical body that Control signs.
pub const FOUNDER_DECLARATION: Code = Code::new("rtdb.cell/founder-declaration", Kind::Fault(FaultKind::Internal));
/// A policy of a pool gives a history window that no database can keep.
pub const HISTORY_WINDOW: Code = Code::new("rtdb.multi/history-window", Kind::Incorrect(IncorrectKind::Invalid));
/// The cut that a loss of its region leaves has no durable point yet.
pub const LOSS_DURABLE_PENDING: Code = Code::new("rtdb.multi/loss-durable-pending", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FORK: Code = Code::new("rtdb.multi/fork", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_AT: Code = Code::new("rtdb.cell-logs/fork-at", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_ATTACH_SELECTED: Code = Code::new("rtdb.multi/fork-attach-selected", Kind::Conflict(ConflictKind::ForkAttachSelected));
pub const FORK_BIRTH_PENDING: Code = Code::new("rtdb.multi/fork-birth-pending", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FORK_DISCARD_SELECTED: Code = Code::new("rtdb.multi/fork-discard-selected", Kind::Conflict(ConflictKind::ForkDiscardSelected));
pub const FORK_DISPOSITION_MOVED: Code = Code::new("rtdb.multi/fork-disposition-moved", Kind::Busy(BusyKind::Busy));
pub const FORK_EVIDENCE: Code = Code::new("rtdb.multi/fork-evidence", Kind::Incorrect(IncorrectKind::Invalid));
/// The child id of a fork is spent: no fork exists under it and none ever will. An id that is known to belong to a birth of
/// another origin is refused with [`CLAIMED_ID_TAKEN`].
pub const FORK_ID_SPENT: Code = Code::new("rtdb.multi/fork-id-spent", Kind::Conflict(ConflictKind::ForkIdSpent));
/// The birth that the caller reserved ended unborn, so its id is spent. Only that caller is told, when it repeats its request.
/// Anybody else is refused with [`PLANNED_ENDED`].
pub const BIRTH_ENDED_UNBORN: Code = Code::new("rtdb.multi/birth-ended-unborn", Kind::Conflict(ConflictKind::BirthEndedUnborn));
/// The caller's grant does not cover the pool where an earlier attempt of it reserved the birth or the attach. Only that
/// caller is told, always with an open effect, and no pool is named.
pub const BIRTH_POOL_UNCOVERED: Code = Code::new("rtdb.multi/birth-pool-uncovered", Kind::Conflict(ConflictKind::BirthPoolUncovered));
/// No pool that the caller's grant covers can take the database now. It is the same answer whatever keeps the pools from it.
pub const NO_BIRTH_POOL: Code = Code::new("rtdb.multi/no-birth-pool", Kind::Busy(BusyKind::NoBirthPool));
pub const FORK_RESERVATION_MISSING: Code = Code::new("rtdb.multi/fork-reservation-missing", Kind::Conflict(ConflictKind::ForkReservationMissing));
pub const FORK_RETRY_TIME: Code = Code::new("rtdb.multi/fork-retry-time", Kind::Incorrect(IncorrectKind::Invalid));
/// An Attach whose audience and explicit ceilings have another digest than the one the fork's birth signed.
pub const FORK_AUDIENCE: Code = Code::new("rtdb.multi/fork-audience", Kind::Incorrect(IncorrectKind::Invalid));
/// A fork whose audience and birth statement do not go together: its source's audience under another statement than the
/// source's, or another audience without a statement.
pub const FORK_STATEMENT: Code = Code::new("rtdb.multi/fork-statement", Kind::Incorrect(IncorrectKind::Invalid));
pub const FRAME_SIZE: Code = Code::new("rtdb.peer/frame-size", Kind::Incorrect(IncorrectKind::Invalid));
pub const GENESIS_DATABASE_CONFLICT: Code = Code::new("rtdb.cell/genesis-database-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const GRANT_ROOTS: Code = Code::new("rtdb.directory/grant-roots", Kind::Incorrect(IncorrectKind::Invalid));
pub const GRANT_ROOT_WRITE: Code = Code::new("rtdb.cell/grant-root-write", Kind::Busy(BusyKind::Busy));
pub const HEAD_CHANGING: Code = Code::new("rtdb.census/head-changing", Kind::Busy(BusyKind::Busy));
pub const IO: Code = Code::new("rtdb.peer/io", Kind::Unavailable(UnavailableKind::Unavailable));
/// The code a node refuses a fork, restore, rewind or declared loss of an immutable lineage with.
pub const IMMUTABLE_LINEAGE: Code = Code::new("rtdb.multi/immutable-lineage", Kind::Forbidden(ForbiddenKind::ImmutableLineage));
pub const LIFECYCLE_CONFLICT: Code = Code::new("rtdb.multi/lifecycle-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const LOSS_DURABLE: Code = Code::new("rtdb.multi/loss-durable", Kind::Fault(FaultKind::Internal));
pub const LOSS_EVIDENCE: Code = Code::new("rtdb.multi/loss-evidence", Kind::Incorrect(IncorrectKind::Invalid));
/// A declared loss seals only from `Hot`, over operator evidence of a lost quorum.
pub const LOSS_EVIDENCE_REQUIRED: Code = Code::new("rtdb.multi/loss-evidence-required", Kind::Incorrect(IncorrectKind::Invalid));
pub const LOSS_NOT_HOT: Code = Code::new("rtdb.multi/loss-not-hot", Kind::Incorrect(IncorrectKind::Invalid));
/// The code of a declared loss whose segment a quorum still answers: nothing was lost, the name still binds the
/// database, and it failed over as a takeover does.
pub const LOSS_REFUTED: Code = rtdb_log::errors::LOSS_REFUTED;
/// The code of a declared loss of a database whose loss is recorded with another successor or statement. It is final.
pub const LOSS_DECIDED: Code = Code::new("rtdb.multi/loss-decided", Kind::Conflict(ConflictKind::Conflict));
/// The code of a loss whose newest durable point ends below the end of a segment a quorum sealed (Logkeeper
/// `DurablePoint::covers`): its live keepers still hold those records, so nothing was declared or born.
pub const LOSS_UNCOVERED: Code = Code::new("rtdb.multi/loss-uncovered", Kind::Unavailable(UnavailableKind::Unavailable));
/// A lifecycle retry key does not start with its issue time.
pub const RETRY_KEY_TIME: Code = Code::new("rtdb.multi/retry-key-time", Kind::Incorrect(IncorrectKind::Invalid));
/// A declared loss came under a retry key that does not start with its issue time.
pub const LOSS_RETRY_KEY: Code = Code::new("rtdb.multi/loss-retry-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const LOSS_UNCONFIRMED: Code = Code::new("rtdb.multi/loss-unconfirmed", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const STALE_WORK_BOUND_LOWERED: Code = Code::new("rtdb/stale-work-bound-lowered", Kind::Incorrect(IncorrectKind::StaleWorkBoundLowered));
pub const MASKS_CHANGED: Code = Code::new("rtdb.census/masks-changed", Kind::Busy(BusyKind::Busy));
pub const MEMBERSHIP_CONFIG: Code = Code::new("rtdb.multi/membership-config", Kind::Incorrect(IncorrectKind::Invalid));
pub const MEMBERSHIP_GOSSIP: Code = Code::new("rtdb.multi/membership-gossip", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MEMBERSHIP_LOG: Code = Code::new("rtdb.multi/membership-log", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MEMBER_DISPLACED: Code = Code::new("rtdb.multi/member-displaced", Kind::Conflict(ConflictKind::Conflict));
pub const MOVE: Code = Code::new("rtdb.multi/move", Kind::Incorrect(IncorrectKind::Invalid));
pub const MOVE_CONFLICT: Code = Code::new("rtdb.multi/move-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const MOVE_DOMAIN: Code = Code::new("rtdb.multi/move-domain", Kind::Incorrect(IncorrectKind::Invalid));
/// A database left the addressed pool and its route does not name the destination yet: the move is between its
/// source's end and its route write. Retry shortly; the answer then is `Moved`.
pub const MOVE_IN_FLIGHT: Code = Code::new("rtdb.multi/move-in-flight", Kind::Unavailable(UnavailableKind::Unavailable));
/// A pool move found an owner database of the moving database (an unplaced prepared or a retired shard database) not yet ended.
pub const MOVE_OWNER_UNENDED: Code = Code::new("rtdb.multi/move-owner-unended", Kind::Busy(BusyKind::Busy));
pub const MOVE_TO: Code = Code::new("rtdb.multi/move-to", Kind::Incorrect(IncorrectKind::Invalid));
pub const MOVE_UNBOUND: Code = Code::new("rtdb.multi/move-unbound", Kind::Unavailable(UnavailableKind::Unavailable));
pub const NAME_TAKEN: Code = Code::new("rtdb/name-taken", Kind::Conflict(ConflictKind::NameTaken));
pub const NAME_TRANSITION: Code = Code::new("rtdb.directory/name-transition", Kind::Incorrect(IncorrectKind::Invalid));
pub const NOT_A_NODE: Code = Code::new("rtdb.multi/not-a-node", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const NOT_FORKED_AT: Code = Code::new("rtdb.multi/not-forked-at", Kind::Conflict(ConflictKind::Conflict));
pub const NO_NODE: Code = Code::new("rtdb.multi/no-node", Kind::Unavailable(UnavailableKind::Unavailable));
pub const OPEN: Code = Code::new("rtdb.multi/open", Kind::Fault(FaultKind::Internal));
pub const PARKED_SEAL: Code = Code::new("rtdb.multi/parked-seal", Kind::Fault(FaultKind::Internal));
pub const PARKED_SEAL_MOVED: Code = Code::new("rtdb.multi/parked-seal-moved", Kind::Conflict(ConflictKind::Conflict));
pub const PARK_UNCHECKED: Code = Code::new("rtdb.multi/park-unchecked", Kind::Fault(FaultKind::Internal));
pub const PEER_CACHE: Code = Code::new("rtdb.multi/peer-cache", Kind::Unavailable(UnavailableKind::Unavailable));
pub const PEER_CODEC: Code = Code::new("rtdb.peer/codec", Kind::Fault(FaultKind::Internal));
pub const PEER_IDENTITY: Code = Code::new("rtdb.multi/peer-identity", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const PEER_MALFORMED_FRAME: Code = Code::new("rtdb.peer/malformed-frame", Kind::Incorrect(IncorrectKind::Invalid));
pub const PEER_SCOPE: Code = Code::new("rtdb.multi/peer-scope", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const PENDING_ROW_DUES: Code = Code::new("rtdb.cell/pending-row-dues", Kind::Incorrect(IncorrectKind::Invalid));
/// The code of a planned create or fork whose earlier attempt's head its timer ended before the name bound: that
/// attempt made nothing, so the caller may plan another database.
pub const PLANNED_ENDED: Code = Code::new("rtdb.multi/planned-ended", Kind::Forbidden(ForbiddenKind::IdTaken));
pub const POOL: Code = Code::new("rtdb.multi/pool", Kind::Incorrect(IncorrectKind::Invalid));
pub const POOL_DOMAIN: Code = Code::new("rtdb.directory/pool-domain", Kind::Incorrect(IncorrectKind::Invalid));
pub const POOL_DOMAIN_UNKNOWN: Code = Code::new("rtdb.multi/pool-domain-unknown", Kind::Unavailable(UnavailableKind::Unavailable));
/// A rotation named a KEK generation that is not the pool's newest one, or that no other can follow. It changed nothing,
/// unless the error says that the outcome is unknown: a later rotation then came after its order was recorded.
pub const POOL_KEK_GENERATION: Code = Code::new("rtdb.cell/pool-kek-generation", Kind::Conflict(ConflictKind::Conflict));
/// An operator's statement that a keeper's store is destroyed is empty or too long.
pub const DESTROYED_STORE_STATEMENT: Code = Code::new("rtdb.cell/destroyed-store-statement", Kind::Incorrect(IncorrectKind::Invalid));
pub const POOL_NOT_EMPTY: Code = Code::new("rtdb.cell/pool-not-empty", Kind::Conflict(ConflictKind::PoolNotEmpty));
pub const POOL_CLOSED: Code = Code::new("rtdb.cell/pool-closed", Kind::Conflict(ConflictKind::PoolClosed));
pub const POOL_SCOPE: Code = Code::new("rtdb.auth/pool-scope", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const POOL_SIGNER: Code = Code::new("rtdb.multi/pool-signer", Kind::Unavailable(UnavailableKind::Unavailable));
pub const PROTOCOL_MISMATCH: Code = Code::new("rtdb.peer/protocol-mismatch", Kind::Incorrect(IncorrectKind::Invalid));
/// The code of quarantine evidence that does not decode, or names another database.
pub const QUARANTINE_EVIDENCE: Code = Code::new("rtdb.multi/quarantine-evidence", Kind::Fault(FaultKind::Internal));
/// The code of a quarantine whose head Logkeeper cannot continue from the verified bound with an exact successor.
pub const QUARANTINE_OUTSIDE_BOUND: Code = Code::new("rtdb.multi/quarantine-head-outside-bound", Kind::Fault(FaultKind::Internal));
pub const QUIET_WINDOW: Code = Code::new("rtdb.multi/quiet-window", Kind::Incorrect(IncorrectKind::Invalid));
pub const READ_ANSWER: Code = Code::new("rtdb.multi/read-answer", Kind::Fault(FaultKind::Internal));
pub const RECEIPT_EXPIRED: Code = Code::new("rtdb.multi/receipt-expired", Kind::NotFound(NotFoundKind::KeyExpired));

pub fn receipt_expired() -> Anomaly {
    Anomaly::from_code(RECEIPT_EXPIRED, "Retry key issued_at is at or below the pool's expired_through watermark")
        .with_prior_use_unknown()
}

pub const RECEIPT_SKEW: Code = Code::new("rtdb.multi/receipt-skew", Kind::Incorrect(IncorrectKind::Invalid));

pub fn receipt_skew() -> Anomaly {
    Anomaly::from_code(RECEIPT_SKEW, "Retry key issued_at exceeds allowed clock skew").with_remedy(rtdb_value::error::Remedy::KeyFromFuture)
}

pub const REGISTER_DISPOSAL: Code = Code::new("rtdb.directory/register-disposal", Kind::Incorrect(IncorrectKind::Invalid));
pub const REGISTER_DISPOSAL_NOT_OWNER: Code = Code::new("rtdb.directory/register-disposal-not-owner", Kind::Forbidden(ForbiddenKind::NotOwner));
pub const REGISTER_DISPOSAL_PENDING: Code = Code::new("rtdb.directory/register-disposal-pending", Kind::Busy(BusyKind::Busy));
pub const REGISTER_DISPOSAL_UNAVAILABLE: Code = Code::new("rtdb.directory/register-disposal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const REQUEST_FINGERPRINT: Code = Code::new("rtdb.multi/request-fingerprint", Kind::Fault(FaultKind::Internal));
pub const RESERVED_POOL: Code = Code::new("rtdb.multi/reserved-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const RESTORE_EPOCH: Code = Code::new("rtdb.multi/restore-epoch", Kind::Fault(FaultKind::Internal));
pub const RESTORE_SCOPE: Code = Code::new("rtdb.multi/restore-scope", Kind::Fault(FaultKind::Internal));
/// A restore order whose statement allows the restore of another database.
pub const RESTORE_STATEMENT: Code = Code::new("rtdb.cell/restore-statement", Kind::Incorrect(IncorrectKind::Invalid));
/// A scoped-erase job's owner has work left a later fire does (SHARD-v2 §5.1 R56): a compaction whose erase has not purged yet,
/// a scan that deferred a file, a switch waiting on another owner's scan, or a freeze younger than its bound.
pub const SCOPE_JOB_PENDING: Code = Code::new("rtdb.cell/scope-job-pending", Kind::Busy(BusyKind::Busy));
pub const RESTORE_TARGET: Code = Code::new("rtdb.multi/restore-target", Kind::Incorrect(IncorrectKind::Invalid));
pub const RETIRE_POOL_KEY: Code = Code::new("rtdb.cell/retire-pool-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const RETRY_CONFLICT: Code = Code::new("rtdb.multi/retry-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const ROUTE: Code = Code::new("rtdb.multi/route", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROW_DEADLINE_EARLY: Code = Code::new("rtdb.cell/row-deadline-early", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROW_DEADLINE_PAYLOAD: Code = Code::new("rtdb.cell/row-deadline-payload", Kind::Fault(FaultKind::Internal));
/// Reserved for persisted failures from the retired deadline owner lookup.
pub const ROW_DEADLINE_UNRESOLVED: Code = Code::new("rtdb.cell/row-deadline-unresolved", Kind::Unavailable(UnavailableKind::Unavailable));
/// A row deadline fired at the owner of its row's place, whose database holds no slot of the row, though the place moved to
/// it after the deadline was armed and its slots move with it (SHARD-v2 R12, SHARD-v1 V8): the deadline would never be
/// enforced, so the fire fails loudly and the cell raises an incident. A row genuinely removed ends its slot first, and
/// its due is forgotten, so it never reaches this.
pub const ROW_DEADLINE_SLOT_MISSING: Code = Code::new("rtdb.cell/row-deadline-slot-missing", Kind::Fault(FaultKind::Internal));
/// A member advertised a role its certificate does not name: a pool member cannot advertise a stateless analytical
/// reader, and a reader or follower cannot advertise another role.
pub const MEMBER_CERTIFICATE_ROLE: Code = Code::new("rtdb.cell/member-certificate-role", Kind::Incorrect(IncorrectKind::Invalid));
/// An operator stated the end of a member whose lease is current. A process that still renews has not ended.
pub const MEMBER_CURRENT: Code = Code::new("rtdb.cell/member-current", Kind::Conflict(ConflictKind::Conflict));
/// The statement that a member ended does not say how that is known.
pub const MEMBER_EVIDENCE: Code = Code::new("rtdb.cell/member-evidence", Kind::Incorrect(IncorrectKind::Invalid));
/// No record names the exact process instance an operator asked about. That is no evidence that it ended.
pub const MEMBER_INSTANCE: Code = Code::new("rtdb.cell/member-instance", Kind::Conflict(ConflictKind::Conflict));
pub const ROW_DEADLINE_READ_MOVED: Code = Code::new("rtdb.cell/row-deadline-read-moved", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SEAL: Code = Code::new("rtdb.multi/seal", Kind::Fault(FaultKind::Internal));
pub const SEAL_TERMINAL: Code = Code::new("rtdb.multi/seal-terminal", Kind::Incorrect(IncorrectKind::Invalid));
pub const SEAL_TERMINAL_SPLIT: Code = Code::new("rtdb.multi/seal-terminal-split", Kind::Fault(FaultKind::Internal));
pub const SEAT: Code = Code::new("rtdb.multi/seat", Kind::Fault(FaultKind::Internal));
/// A seat whose seal landed below the epoch the act retires through: the writer could serve nothing.
pub const SEAT_EPOCH: Code = Code::new("rtdb.multi/seat-epoch", Kind::Fault(FaultKind::Internal));
/// A seat refused because the database's `Standing` admits no writer of that kind.
pub const SEAT_REFUSED: Code = Code::new("rtdb.multi/seat-refused", Kind::Conflict(ConflictKind::Conflict));
pub const SHARD_GENERATION: Code = Code::new("rtdb.directory/shard-generation", Kind::Fault(FaultKind::Internal));
pub const SPLIT_CHILD_NOT_RESERVED: Code = Code::new("rtdb.multi/split-child-not-reserved", Kind::Conflict(ConflictKind::Conflict));
pub const SPLIT_CHILD_WRONG_CUT: Code = Code::new("rtdb.multi/split-child-wrong-cut", Kind::Conflict(ConflictKind::Conflict));
pub const SPLIT_CHILD_WRONG_FILTER: Code = Code::new("rtdb.multi/split-child-wrong-filter", Kind::Conflict(ConflictKind::Conflict));
pub const STANDING_STEP: Code = Code::new("rtdb.multi/standing-step", Kind::Fault(FaultKind::Internal));
pub const STORAGE_UNAVAILABLE: Code = Code::new("rtdb.census/storage-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TAKEOVER: Code = Code::new("rtdb.multi/takeover", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_EVIDENCE: Code = Code::new("rtdb.multi/terminal-evidence", Kind::Incorrect(IncorrectKind::Invalid));
/// A `seal_terminal` with one successor over a database that still owes owner counters to their receiver. A fork takes over
/// none, so the seal would lose them. Also an ordered drop of such a database that does not give them up.
pub const TERMINAL_COUNTERS_PENDING: Code = Code::new("rtdb.multi/terminal-counters-pending", Kind::Conflict(ConflictKind::Conflict));
/// The control record that the End of a database names is damaged or gone. Only the exact bytes put back make it readable again,
/// so its kind is not that of a lost object: nothing may be settled for good because of it.
pub const TERMINAL_EVIDENCE_DAMAGED: Code = Code::new("rtdb.multi/terminal-evidence-damaged", Kind::Fault(FaultKind::Internal));
/// A terminal decision's evidence is still settling: its `End` names a successor whose create-only
/// evidence record is not readable yet.
pub const TERMINAL_EVIDENCE_UNSETTLED: Code = Code::new("rtdb.multi/terminal-evidence-unsettled", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_RETENTION: Code = Code::new("rtdb.multi/terminal-retention", Kind::Incorrect(IncorrectKind::Invalid));
pub const TERMINAL_RETENTION_OVERLAP: Code = Code::new("rtdb.multi/terminal-retention-overlap", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_SEAL: Code = Code::new("rtdb/terminal-seal", Kind::Fault(FaultKind::Internal));
/// The code of a `seal_terminal` whose successor this domain's lineage manifests list as a fork child of the sealed
/// database but whose own manifest, the record of its cut, is not here.
pub const TERMINAL_SUCCESSOR_UNRECORDED: Code = Code::new("rtdb.multi/terminal-successor-unrecorded", Kind::Unavailable(UnavailableKind::Unavailable));
pub const UNEXPECTED_ANSWER: Code = Code::new("rtdb.peer/unexpected-answer", Kind::Fault(FaultKind::Internal));
pub const UNKNOWN_DATABASE: Code = Code::new("rtdb.multi/unknown-database", Kind::NotFound(NotFoundKind::NoHead));
pub const UNKNOWN_NAME: Code = Code::new("rtdb.multi/unknown-name", Kind::NotFound(NotFoundKind::Database));
pub const WAKE_ANSWER: Code = Code::new("rtdb.multi/wake-answer", Kind::Fault(FaultKind::Internal));
/// A wake whose head kept moving under it.
pub const WAKE_CONTENDED: Code = Code::new("rtdb.multi/wake-contended", Kind::Unavailable(UnavailableKind::Unavailable));
pub const WITNESS_UNCHECKED: Code = Code::new("rtdb.multi/witness-unchecked", Kind::Unavailable(UnavailableKind::Unavailable));
/// A seal of this node's own `Hot` head that the keepers refused `NotSilent`: some process spoke on the segment
/// within `q`. Its `retry_after` is Logkeeper's `fence_retry_after` of the reported wait.
pub const WRITER_NOT_SILENT: Code = Code::new("rtdb.multi/writer-not-silent", Kind::Unavailable(UnavailableKind::Unavailable));
pub const WRITER_MOVING: Code = Code::new("rtdb.multi/writer-moving", Kind::Unavailable(UnavailableKind::Unavailable));
pub const WRITER_UNLISTED: Code = Code::new("rtdb.multi/writer-unlisted", Kind::Unavailable(UnavailableKind::Unavailable));

pub const ADAPTER_RELAY: Code = Code::new("rtdb.edge/adapter-relay", Kind::Unavailable(UnavailableKind::Unavailable));
/// No live entry of the Control roster admits the sender, or the roster cannot be read. Nothing was done.
pub const CONTROL_UNSEEN: Code = Code::new("rtdb.multi/control-unseen", Kind::Busy(BusyKind::Busy));
pub const CONTROL_ONLY: Code = Code::new("rtdb.edge/control-only", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A read follower was sent a request only a writing node or the control process answers.
pub const FOLLOWER_READS: Code = Code::new("rtdb.edge/follower-reads", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A draining read follower was relayed a read: it takes no new one, and the node relays it elsewhere.
pub const FOLLOWER_DRAINING: Code = Code::new("rtdb.edge/follower-draining", Kind::Unavailable(UnavailableKind::Unavailable));
/// No node of the pool keeps the served claims of a reader that writes nothing, so it serves nothing new.
pub const SERVED_CLAIMS: Code = Code::new("rtdb.multi/served-claims", Kind::Unavailable(UnavailableKind::Unavailable));
pub const NOT_CONTROL: Code = Code::new("rtdb.edge/not-control", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The pool's one cut-view opener already holds its bound of open views, whatever their head selector: the read takes no
/// new one, never queues, and may retry (`CutView` CV4).
pub const ANALYTICAL_VIEWS_FULL: Code = Code::new("rtdb.analytical/views-full", Kind::Busy(BusyKind::Busy));
/// A page of row deadlines lists more fork databases than one page may open. A smaller limit lists fewer, and a retry
/// finds the forks this one opened still followed.
pub const DEADLINE_PAGE_FORKS: Code = Code::new("rtdb.cell/deadline-page-forks", Kind::Busy(BusyKind::Busy));
pub const TAKEOVER_POOL: Code = Code::new("rtdb.edge/takeover-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));

pub const WORKER_UNREACHABLE: Code =
    Code::new("rtdb.jobs/worker-unreachable", Kind::Unavailable(UnavailableKind::Unavailable));
/// No live entry of the pool's membership admits the process that sends a job, or the entry cannot be read. Nothing was built.
pub const WRITER_UNSEEN: Code = Code::new("rtdb.jobs/writer-unseen", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FENCE_ENROLLED_CELL_MOVE: Code = Code::new("rtdb/fence-enrolled-cell-move", Kind::Forbidden(ForbiddenKind::FenceEnrolledCellMove));

/// Whether a scan met one row that does not decode. It says nothing of the other rows of its page.
pub(crate) fn is_of_one_row(error: &rtdb_value::error::Anomaly) -> bool {
    use rtdb_store::errors::{CODEC, FORMAT_UNSUPPORTED, KEY};
    error.code.is_one_of(&[FORMAT_UNSUPPORTED, CODEC, KEY])
}
