//! The error codes `rtdb-cell` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, NotFoundKind, RouteRefusal, UnavailableKind};

pub const ACCESS_DENIED: Code = Code::new("rtdb.auth/access-denied", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const ACT_ANSWER: Code = Code::new("rtdb.multi/act-answer", Kind::Fault(FaultKind::Internal));
pub const ACT_OUTCOME: Code = Code::new("rtdb.multi/act-outcome", Kind::Unavailable(UnavailableKind::Unavailable));
/// A read follower was asked to collect or erase its storage domain, which only the writing node does.
pub const READ_ONLY_DOMAIN: Code = Code::new("rtdb.multi/read-only-domain", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const ADAPTER_ACCESS: Code = Code::new("rtdb.multi/adapter-access", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const ADVERTISE: Code = Code::new("rtdb.multi/advertise", Kind::Incorrect(IncorrectKind::Invalid));
pub const ANCHOR_UNPLACED: Code = Code::new("rtdb.place/anchor-unplaced", Kind::Fault(FaultKind::Internal));
pub const RESTRICTED_PEER_DECISION: Code = Code::new("rtdb.peer/restricted-decision", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const ANSWER_EGRESS: Code = Code::new("rtdb.cell/answer-egress", Kind::Unavailable(UnavailableKind::Unavailable));
pub const BELOW_ROOT: Code = Code::new("rtdb.cell-logs/below-root", Kind::NotFound(NotFoundKind::NotFound));
pub const CANCELLED: Code = Code::new("rtdb.pool_feed/cancelled", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CATALOG_ALLOCATION: Code = Code::new("rtdb.node/catalog-allocation", Kind::Incorrect(IncorrectKind::Invalid));
pub const CENSUS_FENCE_CONTENDED: Code = Code::new("rtdb.directory/census-fence-contended", Kind::Busy(BusyKind::Busy));
/// The code of a create that claims a caller's id something already used: a head, a birth root, or a live
/// concurrent claim of it. `Forbidden`: the id is another database's.
pub const CLAIMED_ID_BOUND: Code = Code::new("rtdb.multi/claimed-id-bound", Kind::Forbidden(ForbiddenKind::OutOfScope));
/// The code of a create that claims a caller's id something already used: a head, a birth root, or a live
/// concurrent claim of it. `Forbidden`: the id is another database's.
pub const CLAIMED_ID_TAKEN: Code = Code::new("rtdb.multi/claimed-id-taken", Kind::Forbidden(ForbiddenKind::OutOfScope));
pub const CONFIGURATION: Code = Code::new("rtdb.multi/configuration", Kind::Incorrect(IncorrectKind::Invalid));
pub const CONTROL_CERTIFICATE: Code = Code::new("rtdb.multi/control-certificate", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const CONTROL_POOL: Code = Code::new("rtdb.multi/control-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const DATABASE_ID: Code = Code::new("rtdb.multi/database_id", Kind::Incorrect(IncorrectKind::Invalid));
pub const DATABASE_NOT_HELD: Code = Code::new("rtdb.node/database-not-held", Kind::Route(RouteRefusal::NotHere { redirect: None }));
pub const DB_EXISTS: Code = Code::new("rtdb.cell/db-exists", Kind::Conflict(ConflictKind::Conflict));
pub const DUE_CONFIG: Code = Code::new("rtdb.multi/due-config", Kind::Incorrect(IncorrectKind::Invalid));
pub const DUE_EXECUTOR: Code = Code::new("rtdb.cell/due-executor", Kind::Fault(FaultKind::Internal));
pub const DUE_KEY: Code = Code::new("rtdb.directory/due-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const FEED_KEY: Code = Code::new("rtdb.multi/feed-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const FOLLOWER_SOURCE: Code = Code::new("rtdb/follower-source", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FOOTPRINT_ROOT: Code = Code::new("rtdb.multi/footprint-root", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FORK: Code = Code::new("rtdb.multi/fork", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_AT: Code = Code::new("rtdb.cell-logs/fork-at", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_ATTACH_SELECTED: Code = Code::new("rtdb.multi/fork-attach-selected", Kind::Conflict(ConflictKind::ForkAttachSelected));
pub const FORK_BIRTH_PENDING: Code = Code::new("rtdb.multi/fork-birth-pending", Kind::Unavailable(UnavailableKind::Unavailable));
pub const FORK_DISCARD_RECEIPT: Code = Code::new("rtdb.multi/fork-discard-receipt", Kind::Fault(FaultKind::Internal));
pub const FORK_DISCARD_SELECTED: Code = Code::new("rtdb.multi/fork-discard-selected", Kind::Conflict(ConflictKind::ForkDiscardSelected));
pub const FORK_DISPOSITION_MOVED: Code = Code::new("rtdb.multi/fork-disposition-moved", Kind::Busy(BusyKind::Busy));
pub const FORK_EVIDENCE: Code = Code::new("rtdb.multi/fork-evidence", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_NEVER_ADMITTED: Code = Code::new("rtdb.multi/fork-never-admitted", Kind::Conflict(ConflictKind::ForkNeverAdmitted));
pub const FORK_RETRY_TIME: Code = Code::new("rtdb.multi/fork-retry-time", Kind::Incorrect(IncorrectKind::Invalid));
pub const SHARD_TOPOLOGY: Code = Code::new("rtdb.multi/shard-topology", Kind::Incorrect(IncorrectKind::Invalid));
pub const FRAME_SIZE: Code = Code::new("rtdb.peer/frame-size", Kind::Incorrect(IncorrectKind::Invalid));
pub const GENESIS_DATABASE_CONFLICT: Code = Code::new("rtdb.cell/genesis-database-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const GRANT_ROOTS: Code = Code::new("rtdb.directory/grant-roots", Kind::Incorrect(IncorrectKind::Invalid));
pub const GRANT_ROOT_WRITE: Code = Code::new("rtdb.cell/grant-root-write", Kind::Busy(BusyKind::Busy));
pub const HANDOFF_SEAL: Code = Code::new("rtdb.multi/handoff-seal", Kind::Unavailable(UnavailableKind::Unavailable));
pub const HANDOFF_SUCCESSOR: Code = Code::new("rtdb.multi/handoff-successor", Kind::Unavailable(UnavailableKind::Unavailable));
pub const HEAD_CHANGING: Code = Code::new("rtdb.census/head-changing", Kind::Busy(BusyKind::Busy));
pub const IO: Code = Code::new("rtdb.peer/io", Kind::Unavailable(UnavailableKind::Unavailable));
/// The code a node refuses a fork, restore, rewind or declared loss of a ledger database with.
pub const LEDGER_CLASS: Code = Code::new("rtdb.multi/ledger-class", Kind::Forbidden(ForbiddenKind::LedgerClass));
pub const LIFECYCLE_CONFLICT: Code = Code::new("rtdb.multi/lifecycle-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const LOSS_DURABLE: Code = Code::new("rtdb.multi/loss-durable", Kind::Fault(FaultKind::Internal));
pub const LOSS_DURABLE_PENDING: Code = Code::new("rtdb.multi/loss-durable-pending", Kind::Unavailable(UnavailableKind::Unavailable));
pub const LOSS_EVIDENCE: Code = Code::new("rtdb.multi/loss-evidence", Kind::Incorrect(IncorrectKind::Invalid));
/// A declared loss seals only from `Hot`, over operator evidence of a lost quorum.
pub const LOSS_EVIDENCE_REQUIRED: Code = Code::new("rtdb.multi/loss-evidence-required", Kind::Incorrect(IncorrectKind::Invalid));
pub const LOSS_NOT_HOT: Code = Code::new("rtdb.multi/loss-not-hot", Kind::Incorrect(IncorrectKind::Invalid));
/// The code of a declared loss whose segment a quorum still answers: nothing was lost, the name still binds the
/// database, and it failed over as a takeover does.
pub const LOSS_REFUTED: Code = Code::new("rtdb.multi/loss-refuted", Kind::Conflict(ConflictKind::LossRefuted));
/// The code of a loss whose prepared successor was ended before the seal: nothing was decided.
pub const LOSS_SUCCESSOR_ENDED: Code = Code::new("rtdb.multi/loss-successor-ended", Kind::Unavailable(UnavailableKind::Unavailable));
pub const LOSS_UNCONFIRMED: Code = Code::new("rtdb.multi/loss-unconfirmed", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const MALFORMED_POSITION: Code = Code::new("rtdb.pool_feed/malformed-position", Kind::Incorrect(IncorrectKind::Invalid));
pub const MASKS_CHANGED: Code = Code::new("rtdb.census/masks-changed", Kind::Busy(BusyKind::Busy));
pub const MEMBERSHIP_CONFIG: Code = Code::new("rtdb.multi/membership-config", Kind::Incorrect(IncorrectKind::Invalid));
pub const MEMBERSHIP_GOSSIP: Code = Code::new("rtdb.multi/membership-gossip", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MEMBERSHIP_LOG: Code = Code::new("rtdb.multi/membership-log", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MEMBER_DISPLACED: Code = Code::new("rtdb.multi/member-displaced", Kind::Conflict(ConflictKind::Conflict));
pub const MOVE: Code = Code::new("rtdb.multi/move", Kind::Incorrect(IncorrectKind::Invalid));
pub const MOVE_CONFLICT: Code = Code::new("rtdb.multi/move-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const MOVE_DOMAIN: Code = Code::new("rtdb.multi/move-domain", Kind::Incorrect(IncorrectKind::Invalid));
pub const MOVE_SEGMENT: Code = Code::new("rtdb.multi/move-segment", Kind::Fault(FaultKind::Internal));
/// A database left the addressed pool and its route does not name the destination yet: the move is between its
/// source's end and its route write. Retry shortly; the answer then is `Moved`.
pub const MOVE_IN_FLIGHT: Code = Code::new("rtdb.multi/move-in-flight", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MOVE_TO: Code = Code::new("rtdb.multi/move-to", Kind::Incorrect(IncorrectKind::Invalid));
pub const MOVE_UNBOUND: Code = Code::new("rtdb.multi/move-unbound", Kind::Unavailable(UnavailableKind::Unavailable));
pub const MULTI_ATTACHMENT: Code = Code::new("rtdb/multi-attachment", Kind::Incorrect(IncorrectKind::Invalid));
pub const MULTI_HEAD_MOVED: Code = Code::new("rtdb.multi/head-moved", Kind::Conflict(ConflictKind::Conflict));
pub const NAME_TRANSITION: Code = Code::new("rtdb.directory/name-transition", Kind::Incorrect(IncorrectKind::Invalid));
pub const NOT_A_NODE: Code = Code::new("rtdb.multi/not-a-node", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const NOT_FORKED_AT: Code = Code::new("rtdb.multi/not-forked-at", Kind::Conflict(ConflictKind::Conflict));
pub const NO_MISSED_ERASE: Code = Code::new("rtdb.index/no-missed-erase", Kind::Fault(FaultKind::Internal));
pub const NO_NODE: Code = Code::new("rtdb.multi/no-node", Kind::Unavailable(UnavailableKind::Unavailable));
pub const NO_SUCH_DB: Code = Code::new("rtdb.cell/no-such-db", Kind::NotFound(NotFoundKind::NotFound));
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
pub const PLANNED_ENDED: Code = Code::new("rtdb.multi/planned-ended", Kind::Conflict(ConflictKind::Conflict));
pub const POOL: Code = Code::new("rtdb.multi/pool", Kind::Incorrect(IncorrectKind::Invalid));
pub const POOL_DOMAIN: Code = Code::new("rtdb.directory/pool-domain", Kind::Incorrect(IncorrectKind::Invalid));
pub const POOL_DOMAIN_UNKNOWN: Code = Code::new("rtdb.multi/pool-domain-unknown", Kind::Unavailable(UnavailableKind::Unavailable));
pub const POOL_FEED_CODEC: Code = Code::new("rtdb.pool_feed/codec", Kind::Fault(FaultKind::Internal));
pub const POOL_FEED_MALFORMED_FRAME: Code = Code::new("rtdb.pool_feed/malformed-frame", Kind::Incorrect(IncorrectKind::Invalid));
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
pub const RECEIPT_EXPIRED: Code = Code::new("rtdb.multi/receipt-expired", Kind::Conflict(ConflictKind::Conflict));
pub const RECEIPT_SKEW: Code = Code::new("rtdb.multi/receipt-skew", Kind::Incorrect(IncorrectKind::Invalid));
pub const REGISTER_DISPOSAL: Code = Code::new("rtdb.directory/register-disposal", Kind::Incorrect(IncorrectKind::Invalid));
pub const REGISTER_DISPOSAL_NOT_OWNER: Code = Code::new("rtdb.directory/register-disposal-not-owner", Kind::Forbidden(ForbiddenKind::NotOwner));
pub const REGISTER_DISPOSAL_PENDING: Code = Code::new("rtdb.directory/register-disposal-pending", Kind::Busy(BusyKind::Busy));
pub const REGISTER_DISPOSAL_UNAVAILABLE: Code = Code::new("rtdb.directory/register-disposal-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const REPLICA_CLOSED: Code = Code::new("rtdb/replica-closed", Kind::Unavailable(UnavailableKind::Unavailable));
pub const REQUEST_FINGERPRINT: Code = Code::new("rtdb.multi/request-fingerprint", Kind::Fault(FaultKind::Internal));
pub const RESERVED_POOL: Code = Code::new("rtdb.multi/reserved-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const RESTORE_EPOCH: Code = Code::new("rtdb.multi/restore-epoch", Kind::Fault(FaultKind::Internal));
pub const RESTORE_SCOPE: Code = Code::new("rtdb.multi/restore-scope", Kind::Fault(FaultKind::Internal));
pub const RESTORE_TARGET: Code = Code::new("rtdb.multi/restore-target", Kind::Incorrect(IncorrectKind::Invalid));
pub const RETIRE_POOL_KEY: Code = Code::new("rtdb.cell/retire-pool-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const RETRY_CONFLICT: Code = Code::new("rtdb.multi/retry-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const ROUTE: Code = Code::new("rtdb.multi/route", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROW_DEADLINE_EARLY: Code = Code::new("rtdb.cell/row-deadline-early", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROW_DEADLINE_PAYLOAD: Code = Code::new("rtdb.cell/row-deadline-payload", Kind::Fault(FaultKind::Internal));
/// A row deadline armed by a shard waits for home's writer to resolve the row's owner (SHARD-v2 R4); the due fires again.
pub const ROW_DEADLINE_UNRESOLVED: Code = Code::new("rtdb.cell/row-deadline-unresolved", Kind::Unavailable(UnavailableKind::Unavailable));
/// A row deadline fired at the owner of its row's place, whose database holds no slot of the row, though the place moved to
/// it after the deadline was armed and its slots move with it (SHARD-v2 R12, SHARD-v1 V8): the deadline would never be
/// enforced, so the fire fails loudly and the cell raises an incident. A row genuinely removed ends its slot first, and
/// its due is forgotten, so it never reaches this.
pub const ROW_DEADLINE_SLOT_MISSING: Code = Code::new("rtdb.cell/row-deadline-slot-missing", Kind::Fault(FaultKind::Internal));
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
pub const SOURCE_COMMAND: Code = Code::new("rtdb/source-command", Kind::Fault(FaultKind::Internal));
pub const SPLIT_CHILD_NOT_RESERVED: Code = Code::new("rtdb.multi/split-child-not-reserved", Kind::Conflict(ConflictKind::Conflict));
pub const SPLIT_CHILD_WRONG_CUT: Code = Code::new("rtdb.multi/split-child-wrong-cut", Kind::Conflict(ConflictKind::Conflict));
pub const SPLIT_CHILD_WRONG_FILTER: Code = Code::new("rtdb.multi/split-child-wrong-filter", Kind::Conflict(ConflictKind::Conflict));
pub const STANDING_NON_ERASE_RECORD: Code = Code::new("rtdb.multi/standing-non-erase-record", Kind::Conflict(ConflictKind::Conflict));
pub const STANDING_STATE: Code = Code::new("rtdb.multi/standing-state", Kind::Conflict(ConflictKind::StandingState));
pub const STANDING_STEP: Code = Code::new("rtdb.multi/standing-step", Kind::Fault(FaultKind::Internal));
pub const STORAGE_UNAVAILABLE: Code = Code::new("rtdb.census/storage-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const STREAM_COORDINATES: Code = Code::new("rtdb.multi/stream-coordinates", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SWEEP_UNWRITTEN: Code = Code::new("rtdb.multi/sweep-unwritten", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TAKEOVER: Code = Code::new("rtdb.multi/takeover", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_EVIDENCE: Code = Code::new("rtdb.multi/terminal-evidence", Kind::Incorrect(IncorrectKind::Invalid));
/// A terminal decision's evidence is still settling: its `End` names a successor whose create-only
/// evidence record is not readable yet.
pub const TERMINAL_EVIDENCE_UNSETTLED: Code = Code::new("rtdb.multi/terminal-evidence-unsettled", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_RETENTION: Code = Code::new("rtdb.multi/terminal-retention", Kind::Incorrect(IncorrectKind::Invalid));
pub const TERMINAL_RETENTION_OVERLAP: Code = Code::new("rtdb.multi/terminal-retention-overlap", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_SEAL: Code = Code::new("rtdb/terminal-seal", Kind::Fault(FaultKind::Internal));
/// The code of a `seal_terminal` whose successor this domain's lineage manifests list as a fork child of the sealed
/// database but whose own manifest, the record of its cut, is not here.
pub const TERMINAL_SUCCESSOR_UNRECORDED: Code = Code::new("rtdb.multi/terminal-successor-unrecorded", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TERMINAL_UNDECIDED: Code = Code::new("rtdb/terminal-undecided", Kind::Unavailable(UnavailableKind::Unavailable));
pub const TIMER: Code = Code::new("rtdb.multi/timer", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNAVAILABLE: Code = Code::new("rtdb.pool_feed/unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const UNEXPECTED_ANSWER: Code = Code::new("rtdb.peer/unexpected-answer", Kind::Fault(FaultKind::Internal));
pub const UNKNOWN_DATABASE: Code = Code::new("rtdb.multi/unknown-database", Kind::NotFound(NotFoundKind::NoHead));
pub const UNKNOWN_DB: Code = Code::new("rtdb.cell/unknown-db", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNKNOWN_ERASURE: Code = Code::new("rtdb.adapter/unknown-erasure", Kind::NotFound(NotFoundKind::NotFound));
pub const UNKNOWN_NAME: Code = Code::new("rtdb.multi/unknown-name", Kind::NotFound(NotFoundKind::NotFound));
pub const WAKE_ANSWER: Code = Code::new("rtdb.multi/wake-answer", Kind::Fault(FaultKind::Internal));
/// A wake whose head kept moving under it.
pub const WAKE_CONTENDED: Code = Code::new("rtdb.multi/wake-contended", Kind::Unavailable(UnavailableKind::Unavailable));
pub const WITNESS_UNCHECKED: Code = Code::new("rtdb.multi/witness-unchecked", Kind::Unavailable(UnavailableKind::Unavailable));
pub const WRITER_MOVING: Code = Code::new("rtdb.multi/writer-moving", Kind::Unavailable(UnavailableKind::Unavailable));
pub const WRITER_UNLISTED: Code = Code::new("rtdb.multi/writer-unlisted", Kind::Unavailable(UnavailableKind::Unavailable));

pub const ADAPTER_RELAY: Code = Code::new("rtdb.edge/adapter-relay", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CONTROL_ONLY: Code = Code::new("rtdb.edge/control-only", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A read follower was sent a request only a writing node or the control process answers.
pub const FOLLOWER_READS: Code = Code::new("rtdb.edge/follower-reads", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A draining read follower was relayed a read: it takes no new one, and the node relays it elsewhere.
pub const FOLLOWER_DRAINING: Code = Code::new("rtdb.edge/follower-draining", Kind::Unavailable(UnavailableKind::Unavailable));
pub const NOT_CONTROL: Code = Code::new("rtdb.edge/not-control", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A shard peer asked a node that holds no home of a database of more than one shard.
pub const SHARD_PORT: Code = Code::new("rtdb.edge/shard-port", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const TAKEOVER_POOL: Code = Code::new("rtdb.edge/takeover-pool", Kind::Forbidden(ForbiddenKind::PermissionDenied));
