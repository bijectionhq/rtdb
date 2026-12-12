//! The error codes the shard runtime raises, each bound to its kind where it is declared.
//!
//! The code texts are the `&str` consts their owning modules still export (they are persisted and on the wire); the
//! kind of each is the category the code was raised under. Other codes the runtime raises are declared by their owning crates.

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind, UnsupportedKind};

const SHARD_STALE_NAME: &str = "rtdb.shard/stale";

/// The code of the definite refusal home gives a grant or a frame whose `(shard, epoch)` or home epoch is no longer
/// current (V9), or a frame whose version is not above the last one appended for its own stream (V1). Nothing it names
/// was appended, so the shard re-admits the work.
pub const SHARD_STALE: Code = Code::new(SHARD_STALE_NAME, Kind::Conflict(ConflictKind::ShardStale));

/// The background turn could not enter the all-owner queue within its patience (R79 S4).
pub const SPAN_BUSY: Code = Code::new("rtdb.shard/span-busy", Kind::Busy(BusyKind::SpanBusy));
/// A versionless or armed placement change intersects the transaction's copy participants (R87 A20-P).
pub const PLACE_DRAINING: Code = Code::new("rtdb.shard/place-draining", Kind::Busy(BusyKind::Busy));
/// A placement move would leave an owner boundary inside a seated tenancy span.
pub const TENANCY_CUT: Code = Code::new("rtdb.shard/tenancy-cut", Kind::Conflict(ConflictKind::TenancyCut));
/// Requested evidence for a placed cut cannot yet be served (R79 §3.5).
pub const CERTIFICATE_REQUIRED: Code = Code::new("rtdb.shard/certificate-required", Kind::Busy(BusyKind::Busy));
/// The shard that owns a row's place has not adopted the `Place` that gave it the place (SHARD-v2 R63): the interval between a
/// committed `Place` and the receiver's durable `Adopted`, in which the giver's slot snapshot is the exact one. Retryable.
pub const DEADLINE_HOLDER_UNADOPTED: Code = Code::new("rtdb.shard/deadline-holder-unadopted", Kind::Busy(BusyKind::Busy));
/// A due inventory continuation not issued for this database and request, or whose coverage its cut no longer yields (SHARD-v2
/// R82): the caller starts the inventory again.
pub const DUE_INVENTORY_CURSOR: Code = Code::new("rtdb.shard/due-inventory-cursor", Kind::Incorrect(IncorrectKind::Invalid));
/// A due inventory page that does not verify (SHARD-v2 R82): its coverage does not tile every cell from home, its certificate does
/// not seal exactly its owners at its cut, or its entries or continuation leave its owner span.
pub const DUE_INVENTORY_INVALID: Code = Code::new("rtdb.shard/due-inventory-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// A restore in place of a database of shards whose reaction custody cannot be adopted exactly at its cut (SHARD-v2 R73 at
/// N > 1, R60 §4): an owner's custody root holds an enrollment applied at or below the cut that no checkpoint there records,
/// the placement trail no longer reaches that checkpoint, or an owner whose custody lies in its own database (or that a handoff to
/// carry again names) runs on no writer here. Refused before the `Restored` record is begun, so no owner keeps custody from above
/// the cut and none is guessed. A `Place` above a checkpoint is no longer refused: the restore carries its custody again.
pub const REACTION_RESTORE_INEXACT: Code = Code::new("rtdb.shard/reaction-restore-inexact", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The giver's deadline slots kept changing under a handoff's snapshot (SHARD-v2 R63): a fire in flight on the giver landed
/// after every snapshot the handoff took, so the receiver's slots were never the giver's final ones. The handoff is run again.
pub const HANDOFF_SLOTS_RACED: Code = Code::new("rtdb.shard/handoff-slots-raced", Kind::Busy(BusyKind::Busy));
/// A split derived the id of a shard database that was disposed of already: one id never names two incarnations.
/// A cursor pin was enrolled under a name another enrollment still holds (SHARD-v2 R62): one name holds one enrollment at a time.
pub const CURSOR_CONFLICT: Code = Code::new(rtdb_value::error::PIN_CONFLICT, Kind::Incorrect(IncorrectKind::PinConflict));
pub const DATABASE_DISPOSED: Code = Code::new("rtdb.shard/database-disposed", Kind::Conflict(ConflictKind::Conflict));
/// A head that kept moving through every attempt to dispose of a shard database. It is not the log's `HEAD_MOVED`, whose
/// leaf carries the head a caller re-reads and retries from: disposal already re-read it each attempt and gave up.
pub const DISPOSE_HEAD_MOVED: Code = Code::new("rtdb.shard/dispose-head-moved", Kind::Conflict(ConflictKind::Conflict));
/// A database's first split that cannot run its registration scan to its end (SHARD-v2 §5.1 X12, R56): a scan run anywhere but
/// at home between the first `Prepare` and the first `Place`, a table home's catalog lists with no registry entry, or a split
/// with no staging ground to read home's staged parts through. The first `Place` does not append; the split is run again.
pub const FIRST_SPLIT_UNSCANNED: Code = Code::new("rtdb.shard/first-split-unscanned", Kind::Busy(BusyKind::Busy));
pub const FORK_UNFLUSHED: Code = Code::new(super::FORK_UNFLUSHED, Kind::Busy(BusyKind::Busy));
/// A merge of a shard whose root home's root of roots does not list at or above the shard's last adopted `Place` (SHARD-v2
/// R60 P1 §3, M0): the merge's `Adopted` composes the giver's files from that root, so it is refused before its `Place`, with
/// nothing durable; the giver flushes, home publishes the root of roots, and the merge is asked again.
pub const MERGE_GIVER_UNROOTED: Code = Code::new("rtdb.shard/merge-giver-unrooted", Kind::Busy(BusyKind::Busy));
/// The declared loss of a home whose durable point is still its birth, while its log past the birth places a cell (SHARD-v2 R60
/// H3): its successor `D′` is composed from a checkpointed root of roots listing every owner, which the split published before its
/// first `Place`, and a durable point at the birth names none. Retryable: the declaration is repeated once the split's root
/// object is the lost database's durable point.
pub const SUCCESSOR_UNROOTED: Code = Code::new("rtdb.shard/successor-unrooted", Kind::Busy(BusyKind::Busy));
pub const GIVER_INCOMPLETE: Code = Code::new(super::GIVER_INCOMPLETE, Kind::Busy(BusyKind::Busy));
pub const HOME_SLOT_HELD: Code = Code::new(crate::multi::home::HOME_SLOT_HELD, Kind::Busy(BusyKind::Busy));
/// A call to home whose reply never arrived, or that the transport refused before home saw it: it may or may not have run,
/// and repeating it with its key is safe (SHARD-v2 §0 R4).
pub const HOME_UNREACHABLE: Code = Code::new("rtdb.shard/home-unreachable", Kind::Unavailable(UnavailableKind::PeerIo));
pub const INVALID_CLAIM: Code = Code::new("rtdb/invalid-claim", Kind::Incorrect(IncorrectKind::Invalid));
pub const LOG_POSITION: Code = Code::new("rtdb/log-position", Kind::Fault(FaultKind::Internal));
/// A Publish carried a reader-scope token (SHARD-v2 R64) that a part held by one of its owners was not staged under: forged or
/// unadmitted at that owner, never accepted. Its absence is the least clearance and is never refused.
pub const READER_SCOPE_NOT_ADMITTED: Code = Code::new("rtdb.shard/reader-scope-not-admitted", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const READ_EMPTY: Code = Code::new("rtdb.shard/read-empty", Kind::Incorrect(IncorrectKind::Invalid));
/// A write while the database is being restored, or a declared loss is being applied (SHARD-v2 R60 §2 L1, §4 A1): no grant, and
/// no owner's client batch above the restore's cut, until the `Restored` record lands. The context names the held cut. Retryable.
pub const RESTORING: Code = Code::new("rtdb.shard/restoring", Kind::Busy(BusyKind::Busy));
/// An owner that did not answer within the detection interval (SHARD-v2 R60 M2): a restore's keyed completion, or a gating global
/// that would wait on an undecided `Xact` naming it, is refused until it answers or is declared lost. The context names the shard.
pub const OWNER_UNREACHABLE: Code = Code::new("rtdb.shard/owner-unreachable", Kind::Busy(BusyKind::Busy));
/// A durable epoch barrier preceded this holder's acknowledgement.
pub(crate) const HOLD_DEAD: Code = Code::new("rtdb.shard/hold-dead", Kind::Conflict(ConflictKind::ShardStale));
/// A client's grant yielded to its owner's pending Xact work.
pub(crate) const HELD_BEHIND: Code = Code::new("rtdb.shard/held-behind", Kind::Busy(BusyKind::Busy));
/// A framed take yielded before reserving any version.
pub(crate) const TAKE_DEFERRED: Code = Code::new("rtdb.shard/take-deferred", Kind::Busy(BusyKind::Busy));

pub(crate) fn is_take_deferred(error: &rtdb_value::error::Anomaly) -> bool {
    error.code == HELD_BEHIND || error.code == TAKE_DEFERRED
}
/// Internal evidence of a newer binding owner or tenure than the attempted grant.
pub(crate) const BINDING_MOVED: Code = Code::new("rtdb.shard/binding-moved", Kind::Busy(BusyKind::Busy));

/// A system `Xact` (SHARD-v2 R59) answered what the escrow's judge never answers a movement of bounds: neither applied, validated
/// nor refused for capacity.
pub const SYSTEM_XACT_ANSWER: Code = Code::new("rtdb.shard/system-xact-answer", Kind::Fault(FaultKind::Internal));
/// A Publish whose decision erases by unit (SHARD-v2 R37, R56 §5.1) in a database of shards never placed, so not yet
/// scoped: its erase is one scoped `Xact` carrying `Xact.scoped` under home's write-ahead `ScopedGrant` (K4, K5), which
/// only a placed database grants. Refused before any owner is held.
pub const PUBLISH_SCOPED_ERASE: Code = Code::new("rtdb.shard/publish-scoped-erase", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The shard runtime was started twice.
/// R79 §3.2 (S2): home registers an owner's segment only from the shard's current epoch and the seat its `Place` recorded, above
/// log position 0: a stale epoch, a zombie seat, home itself or an unplaced shard is refused, and nothing is appended.
pub const SEGMENT_REFUSED: Code = Code::new("rtdb.shard/segment-refused", Kind::Conflict(ConflictKind::Conflict));
pub const RUNTIME_RUNNING: Code = Code::new("rtdb.shard/runtime-running", Kind::Conflict(ConflictKind::Conflict));
pub const SHARD_CROSS_SHARD: Code = Code::new(super::SHARD_CROSS_SHARD, Kind::Unsupported(UnsupportedKind::Unsupported));
/// A single shard's write that attaches a unit whose anchor lies at another shard (SHARD-v2 §5.1 K3): it stages nothing,
/// and its writer re-plans it as an `Xact` with the anchor's owner. Retryable.
pub const ATTACH_ELSEWHERE: Code = Code::new("rtdb.shard/attach-elsewhere", Kind::Busy(BusyKind::Busy));
pub const SHARD_EXACT_ROOT_MISSING: Code = Code::new(super::SHARD_EXACT_ROOT_MISSING, Kind::Fault(FaultKind::Internal));
pub const SHARD_FRESH_BEHIND: Code = Code::new(super::SHARD_FRESH_BEHIND, Kind::Busy(BusyKind::Busy));
pub const SHARD_HOME_ONLY_ANCHOR_ELSEWHERE: Code =
    Code::new(super::SHARD_HOME_ONLY_ANCHOR_ELSEWHERE, Kind::Conflict(ConflictKind::ShardAnchorElsewhere));
pub const SHARD_IMAGE_INCOMPLETE: Code = Code::new("rtdb/shard-image-incomplete", Kind::Busy(BusyKind::Busy));
pub const SHARD_LATE: Code = rtdb_writer::errors::SHARD_LATE;
pub const SHARD_LEASE_DUE: Code = Code::new(super::SHARD_LEASE_DUE, Kind::Busy(BusyKind::Busy));
pub const SHARD_MISROUTED: Code = Code::new(super::SHARD_MISROUTED, Kind::Conflict(ConflictKind::Conflict));
pub const SHARD_MOVED: Code = Code::new(super::SHARD_MOVED, Kind::Conflict(ConflictKind::ShardMoved));
/// No live data-plane node but the failed one can seat a successor (SHARD-v2 §7): the failover waits for the next round.
pub const SEAT_NO_CANDIDATE: Code = Code::new("rtdb.shard/seat-no-candidate", Kind::Busy(BusyKind::Busy));
/// A request the lane could route to no writer here, answered Busy. It is not [`SHARD_MOVED`], which a client reroutes on.
pub const SHARD_MOVED_UNROUTED: Code = Code::new("rtdb.shard/unrouted", Kind::Busy(BusyKind::Busy));
/// A shard's root, published to home, is not yet listed in home's root of roots (SHARD-v2 R4): home lists it at its next
/// publish. A receiver's `Adopted` waits for it, and its node asks again.
pub const SHARD_ROOT_UNLISTED: Code = Code::new("rtdb.shard/root-unlisted", Kind::Busy(BusyKind::Busy));
/// Home's root of roots lists no root of an owner that covers the version a restore, a fork or a declared loss needs, within the
/// caller's patience (SHARD-v2 R60 S3): the flush home owes the owner stays posted, and the caller asks again.
pub const SHARD_ROOT_UNCOVERED: Code = Code::new("rtdb.shard/root-uncovered", Kind::Busy(BusyKind::Busy));
/// A restore in place of a database of shards whose predecessor does not stand (SHARD-v2 R60 §4, L6, engine audit A9): the newest
/// restore home's head folded resolves to no authenticated `Restored` opening at its own home LSN, nor to the first mark of a
/// successor's birth, or home's head folded another restore after the predecessor was authenticated. Refused before the record is
/// begun; a repeat authenticates the predecessor again.
pub const RESTORE_PREDECESSOR: Code = Code::new("rtdb.shard/restore-predecessor", Kind::Busy(BusyKind::Busy));
/// The seat of an owner did not append and acknowledge a staging edit home posted it within the wait (SHARD-v2 R37): the edit stays
/// posted, and the caller repeats the verb, which rebuilds its edit from the owner's durable head.
pub const STAGING_UNDELIVERED: Code = Code::new("rtdb.shard/staging-undelivered", Kind::Busy(BusyKind::Busy));
/// An owner of the database did not take the set of its named history holds into its own stream within the wait (R76): a hold is not
/// admitted, or a release not done, until every owner keeps the set. The set stays posted, and a repeat of the verb finishes it.
pub const FLOOR_UNTAKEN: Code = Code::new("rtdb.shard/floor-untaken", Kind::Busy(BusyKind::Busy));
pub const SHARD_TAIL_BELOW_HEAD: Code = Code::new(super::SHARD_TAIL_BELOW_HEAD, Kind::Busy(BusyKind::Busy));
pub const SHARD_TAIL_OVER_U: Code = Code::new(super::SHARD_TAIL_OVER_U, Kind::Busy(BusyKind::Busy));
pub const SHARD_WRITER_TASK: Code = Code::new("rtdb/shard-writer-task", Kind::Fault(FaultKind::Internal));
/// A split of a place that a `Place` split less than [`MIN_SPLIT_INTERVAL`](crate::multi::topology::MIN_SPLIT_INTERVAL) versions ago (SHARD-v2 R57 §7): the
/// planner's gate, not a rule of the placement map; the caller splits again later.
pub const SPLIT_TOO_SOON: Code = Code::new("rtdb.shard/split-too-soon", Kind::Busy(BusyKind::Busy));
pub const TOPOLOGY_INVALID: Code = Code::new(super::TOPOLOGY_INVALID, Kind::Incorrect(IncorrectKind::Invalid));
/// Home's log answered a raise of the version ceiling (R60 RV2) with a ceiling below the one asked: home writes no lease above
/// it, so a successor of a lost home never reuses a version the lease let a shard take.
pub const VERSION_CEILING_SHORT: Code = Code::new("rtdb.shard/version-ceiling-short", Kind::Fault(FaultKind::Internal));
/// The history floor no longer retains the cut required by an unsettled Xact.
pub const LOSS_CUT_BELOW_FLOOR: Code = Code::new("rtdb.shard/loss-cut-below-floor", Kind::NotFound(NotFoundKind::CutRetired));
/// An unresolved holder's coordinator decision slot is below the retained prefix.
pub const XACT_EVIDENCE_TRIMMED: Code = Code::new("rtdb.shard/xact-evidence-trimmed", Kind::Fault(FaultKind::Internal));
/// A lost coordinator's cut kept an Xact with an unresolved holder.
pub const XACT_EVIDENCE_LINEAGE: Code = Code::new("rtdb.shard/xact-evidence-lineage", Kind::Fault(FaultKind::Internal));
/// A coordinator decision and its durable hold evidence disagree on the transaction digest.
pub const XACT_DIGEST_MISMATCH: Code = Code::new("rtdb.shard/xact-digest-mismatch", Kind::Fault(FaultKind::Internal));

/// The codes of the in-process recorder and workload runtime (test builds only).
#[cfg(test)]
pub mod testkit {
    use super::{Code, FaultKind, IncorrectKind, Kind};

    pub const CLAIM: Code = Code::new("rtdb.shard-testkit/claim", Kind::Incorrect(IncorrectKind::Invalid));
    pub const DECLARE: Code = Code::new("rtdb.shard-testkit/declare", Kind::Fault(FaultKind::Internal));
    pub const FIXTURE_MALFORMED: Code = Code::new("rtdb.shard-testkit/fixture-malformed", Kind::Fault(FaultKind::Internal));
    pub const FIXTURE_MISSING: Code = Code::new("rtdb.shard-testkit/fixture-missing", Kind::Fault(FaultKind::Internal));
    pub const JSON: Code = Code::new("rtdb.shard-testkit/json", Kind::Fault(FaultKind::Internal));
    pub const PORT: Code = Code::new("rtdb.shard-testkit/port", Kind::Fault(FaultKind::Internal));
    pub const UNSTABLE: Code = Code::new("rtdb.shard-testkit/unstable", Kind::Fault(FaultKind::Internal));
    pub const VERSION_UNMAPPED: Code = Code::new("rtdb.shard-testkit/version-unmapped", Kind::Fault(FaultKind::Internal));
}
