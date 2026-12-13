//! The typed operations of the placed runtime.

use rtdb_format::log_record::{TransactionPayloadRef, shard::{PlaceRange, ShardId}};
use rtdb_value::{coord::Version, timestamp::Timestamp, unit_digest::UnitAnchorKey};
use uuid::Uuid;

/// Where a record's state lives once a database has more than one stream (SHARD-v1 §7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordScope {
    /// A record of home's own stream that every shard applies at its version: a keyed row or a definition the whole
    /// database reads.
    Global,
    /// A record of the stream that appended it, which no other shard applies.
    Stream,
}

/// The decision recorded in the coordinator's lineage (SHARD-v2 §4 X3, R87 §2.4-X).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XactOutcome {
    Commit,
    /// The coordinator refused the transaction, including a timed-window refusal.
    Refuse,
    /// The coordinator's predecessor was fenced without writing a decision.
    Void,
}

/// The exact cut and canonical selection a placed history hold keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldSpec {
    pub name: String,
    pub cut: Version,
    pub time: Timestamp,
    pub selection: Vec<u8>,
}

/// The versions Home's take reserved for one holder of a placed `Xact` at `v` (R87 X1-S): its durable `Held` at `held_at`
/// below `v`, and its terminal at `terminal_at` above the decision slot `v + 1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HolderSlots {
    pub held_at: Version,
    pub terminal_at: Version,
}

impl HolderSlots {
    /// Whether the slots lie around a framed decision at `v`: `0 < held_at < v` and `terminal_at > v + 1`.
    pub fn around(self, v: u64) -> bool {
        self.held_at.0 > 0 && self.held_at.0 < v && v.checked_add(1).is_some_and(|decision| self.terminal_at.0 > decision)
    }
}

/// A share's role in its `Xact` (R87 X.37.1): every share of every `Xact` (`Commit`, `Refuse`, `Void`) carries exactly one.
/// Its content class (write, metadata-only, empty, hold) is derived from its fields, never encoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShareKind {
    /// The `Xact`'s coordinator, named exactly once: its share folds once, from the `Xact` itself at `v + 1`.
    Coordinator,
    /// A participant that may write or fold at `v` (§2.11), with the slots Home's take reserved for its `Held` and terminal.
    Holder(HolderSlots),
    /// A named owner that only reads, guards or claims absence (X22): no payload, no sections, no hold, and it writes nothing.
    Guard,
}

/// A participant's writes in a coordinator's `Xact`: its role, and the encoded transaction record of its share, empty for a
/// participant that writes nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Share {
    pub kind: ShareKind,
    pub hold: Option<HoldSpec>,
    pub shard: ShardId,
    pub payload: Vec<u8>,
    pub sections: Vec<rtdb_value::schema::Framed>,
}

impl Share {
    pub fn as_ref(&self) -> TransactionPayloadRef<'_> {
        TransactionPayloadRef { payload: &self.payload, sections: &self.sections }
    }
}

/// The unflushed tail a shard takes over at a `Place`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdoptedTail {
    /// Stage 1: the giver's frames at log positions `first..=last` of the shared log, read in place.
    Reference { first: u64, last: u64 },
    /// Stage 2: the giver's frames, copied, at most `U` bytes of them.
    Copied(Vec<Vec<u8>>),
    /// SHARD-v2 R60 L8: the giver was declared lost after the `Place` and before the receiver adopted it, so none of its frames
    /// above its durable root survives. The receiver's base is the giver's durable root and there is no tail: every version above
    /// that root is undone by the loss's cut. Only a split receiver adopts so; a merge into home whose giver is lost completes
    /// through the giver's successor instead (R60 P1 §3 L-a).
    Lost,
}

/// What a participant's copy of the decision at `v` holds (SHARD-v2 §4 X4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CopyKind {
    /// The `Xact` copy: the participant's share of a committed transaction, empty where it writes nothing.
    Xact { share: Vec<u8>, sections: Vec<rtdb_value::schema::Framed> },
    /// The `Refuse` copy of a refused transaction: it carries no writes.
    Refuse,
    /// The `Void` copy of a voided `v`, which exists only when the coordinator failed before its `Xact` was durable
    /// (X7).
    Void,
}

/// One entry of a home [`ShardRecord::Mark`]: the last version granted to `shard`, at which it owes a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarkGrant {
    pub shard: ShardId,
    pub version: u64,
    /// Set where `version` is one at which `shard` owes the copy of a cross-shard transaction (SHARD-v2 §3, a predicted
    /// participant): the transaction's coordinator. A reseated home reads its open transactions from these entries.
    pub owed: Option<ShardId>,
}

/// One entry of a home [`ShardRecord::Mark`]'s `issued` (SHARD-v2 R60 §1 F1): no version above `version` is one at which
/// `shard`, a shard writing its own database, owes or receives a record (a plain grant, a cross-shard `Xact` that names it, a copy
/// owed it, a `ScopedGrant` membership, a `Place` it receives and its `Adopted`) until a later Mark makes a higher bound durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarkIssued {
    pub shard: ShardId,
    pub version: u64,
}

/// What a [`ShardRecord::Mark`] lists of the shards' last grants (SHARD-v2 §3). A delta lists only the grants that
/// changed since the previous Mark, in order; a full Mark lists the last grant of every shard, and so does the Mark
/// folded into each home root checkpoint, so a reader starting at a root never scans back to genesis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LastGrant {
    Delta(Vec<MarkGrant>),
    Full(Vec<MarkGrant>),
}

impl LastGrant {
    pub fn grants(&self) -> &[MarkGrant] {
        match self {
            Self::Delta(grants) | Self::Full(grants) => grants,
        }
    }

    pub fn is_full(&self) -> bool { matches!(self, Self::Full(_)) }
}

/// The erase by unit a scoped `Xact` carries (SHARD-v2 §5.1, R56): the units it closes, each by its `UnitDigest`, and the
/// plan the coordinator froze their anchors under (`Erasing{U, plan}`, K4). Every participant's copy at `v` folds the
/// units' closure atomically with the transaction's writes (K6), and the anchor owners close their anchors.
///
/// `resolves` names the family erase a fork member's derived erase resolves (K12): the issuer's database id and the
/// erase's position in the issuer's log. `None` for an erase the database issued itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedErase {
    pub units: Vec<rtdb_value::unit_digest::UnitAnchorKey>,
    pub plan: [u8; 32],
    pub resolves: Option<([u8; 16], u64)>,
}

impl ScopedErase {
    pub fn digests(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        self.units.iter().map(|unit| unit.digest().0)
    }
}

/// The operator's evidence is kept verbatim for a retry of the original Keeper request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LossBatchOwner {
    pub shard: ShardId,
    pub epoch: u64,
    pub successor: Uuid,
    pub keepers: Vec<u128>,
    pub statement: Vec<u8>,
}

/// The two Keeper outcomes Home can record durably for an owner in a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LossDecision {
    Sealed,
    Refuted(LossRefutation),
}

/// Why Keeper refuted a roster owner's proposed loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LossRefutation {
    Quorum,
    EvidenceStale,
}

/// A record kind reserved for a database of more than one stream.
/// Every version field is a `Version`, never a log position, except where a field says so.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardRecord {
    /// SHARD-v2 §4 X3: the coordinator's one record of the cross-shard transaction granted `(v, v + 1)`, appended at
    /// `v + 1`. It covers both versions and is the commit point: the record becoming durable decides the transaction
    /// (X7). `coordinator` is the shard whose stream holds it. `writes` names every participant, the coordinator included, with its share (an empty payload where it
    /// writes nothing), so a successor learns the participants from the record.
    /// A `Refuse` carries empty payloads.
    /// R87 §2.4-X places a successor's `Void` above `v + 1` and gives it only empty payloads.
    ///
    /// `scoped` is the erase by unit the transaction carries (SHARD-v2 §5.1, R56): every participant's copy folds its
    /// closure at `v`. `None` for every other transaction.
    Xact { v: u64, transaction: [u8; 32], coordinator: ShardId, outcome: XactOutcome, writes: Vec<Share>, scoped: Option<ScopedErase> },
    /// R87 §2.4-X: the holder's obligation at its reserved hold slot.
    /// The frame version names the hold slot.
    /// The terminal coordinates survive a Keeper takeover that keeps the holder's placement epoch.
    Held {
        v: u64,
        coordinator: ShardId,
        coordinator_epoch: u64,
        transaction: [u8; 32],
        terminal_at: u64,
        terminal_time: Timestamp,
        hold: Option<HoldSpec>,
    },
    /// SHARD-v2 §4 X4: a participant's copy of the decision at `v`, written before any later frame of its stream.
    /// Idempotent, keyed by `v`.
    Copy { v: u64, kind: CopyKind },
    /// From this record's version, `places` belong to `shard` under its epoch `epoch`, and `seat`, the node that holds
    /// the shard's writer, is recorded in the same record (SHARD-v2 R4): the placement map names the node with the
    /// shard's owner, so a node's claim to run a shard is checked against what home's log recorded. A failover is a
    /// `Place` over the same ranges at `epoch + 1` that names the successor's node. `None` for a shard that runs in
    /// home's process (it has no node of its own) and at N = 1, where no `Place` is written.
    Place { places: Vec<PlaceRange>, shard: ShardId, epoch: u64, seat: Option<String> },
    /// The receiving shard takes over `from`'s unflushed tail for the places the `Place` at version `place` moved, and
    /// `root`, the top-page digest of `from`'s catalog root, on a merge. Idempotent, keyed by `place`.
    Adopted {
        place: u64, from: ShardId, root: Option<[u8; 32]>, tail: AdoptedTail,
        /// A merge's final giver dependency from its installed end, absent for an unenrolled giver.
        giver_edep: Option<u64>,
    },
    /// Stage 2: home is about to create `shard`'s own database `database`. The first `Prepare` of a database is its first
    /// split's: from it on every write and stage registers the units it lands (SHARD-v2 §5.1 K3), for good, and home's
    /// registration scan runs before the first `Place` appends.
    Prepare { shard: ShardId, database: Uuid, capacity: u32 },
    /// Above this record's version, `shard`'s versions are in its own database `database`.
    Stream { shard: ShardId, database: Uuid },
    /// SHARD-v2 §3: home's completeness record. `w` is the highest version granted when it was written: every grant at
    /// or below `w` is accounted for in `last_grant`. No version above `lease_v` and no system time above `lease_t`, in
    /// UTC microseconds, is granted to a shard writing its own database until a later Mark makes a later lease durable
    /// (V7). It replaces SHARD-v1's `VersionLease`. No reservation sequence above `lease_r` is issued until a later Mark makes
    /// a later bound durable (SHARD-v2 R40), so a home that takes over resumes the database's reservation sequence above it
    /// and no ticket ever names two reservations; 0 is none (a Mark of a home that issued no reservation, and every older one).
    /// `issued` (SHARD-v2 R60 §1 F1) raises each named shard's issued bound, which never falls: a delta names the shards it
    /// raises, a full Mark names every shard that has one. Empty in every Mark of a home that issued nothing to a shard writing its
    /// own database, and in every older Mark, whose bytes it leaves unchanged.
    ///
    /// R79 §3.1: `home_epoch` is the writer epoch of the home that wrote it, and `fold` the digest of the canonical
    /// `rtdb_history::mark_fold::MarkFold` of home's log at it, which its frame's `HEADER_CONTROL` commitment carries and a
    /// follower recomputes during replay. Every Mark carries both (R79 §8: no placed database predates R79).
    ///
    /// R96: `time_floor` is the latest timed grant's time at or below `w`, when the composer knows it.
    Mark {
        w: u64, lease_v: u64, lease_t: i64, lease_r: u64, last_grant: LastGrant,
        issued: Vec<MarkIssued>, home_epoch: u64, fold: [u8; 32], time_floor: Option<i64>, tenure_from: Option<u64>,
    },
    /// R87 §2.10.7: home's durable version, time and reservation bounds with the owner bounds they authorize.
    Lease { lease_v: u64, lease_t: i64, lease_r: u64, issued: Vec<MarkIssued>, home_epoch: u64, tenure_from: Option<u64> },
    /// SHARD-v2 R63: home's record that `shard`'s durable stream holds the `Adopted` of the `Place` at version `place`.
    /// Home appends it once the receiver's `Adopted` is durable (it learns that as the receiver's batch lands), and the
    /// placement map folds it as the durable adoption evidence a deadline holder is judged by, which no shard's own stream
    /// carries to a reader that holds only home's log. Idempotent, keyed by `(shard, place)`.
    Adoption { place: u64, shard: ShardId },
    /// SHARD-v2 §5.1 K5, R56: home's write-ahead record of the scoped erase granted `(v, v + 1)` to `coordinator`, whose
    /// participants are exactly `participants` (`P`, the coordinator's included). Home appends it as a control record of its
    /// own batch and waits until it is durable before it sends any hold or the grant reply, so a successor home rebuilds
    /// the entries it owes from its log, and never raises the masking mark past a `v` it has not classified (K8).
    ///
    /// `marked` is the database's masking mark home had raised when it wrote the record: every scoped grant at or below it
    /// has its entry written, so the fold forgets them and the record bounds the map it folds into. Idempotent, keyed by `v`;
    /// it gates no grant.
    ScopedGrant { v: u64, coordinator: ShardId, participants: Vec<ShardId>, scope: ScopedErase, marked: u64 },
    /// SHARD-v2 R60 L1: home's record that `shard`, whose stream lived in `lost`, is declared lost and succeeded by `successor`,
    /// a database born from `lost`'s durable checkpoint. `c0` bounds the cut from above: every acknowledgement above it is held
    /// until the cut is fixed. A further declaration appends another record, and the lowest `c0` holds (L7). It gates grants and
    /// never waits on A20, since it decides what A20 waits for. Idempotent, keyed by `shard`.
    ShardLossDeclared { shard: ShardId, lost: Uuid, successor: Uuid, c0: u64, batch: Option<Uuid> },
    /// SHARD-v2 R60 L2: home's record that `shard`'s stream continues in `database` under `epoch` from the cut `cut`. At its own
    /// version every `Xact` above `cut` that names `shard` is decided undone by cut, every grant to `shard` below it is discharged,
    /// and the X9 floor above `cut` is released. It gates grants and never waits on A20. A superseding record lowers `cut` (L7).
    ShardSuccession { shard: ShardId, database: Uuid, epoch: u64, cut: u64 },
    /// R79 §3.2 (S1, S2): home's record that, from log position `base_lsn` of `shard`'s own database under `epoch`, the shard's
    /// frames lie in `segment`, whose genesis digests to `genesis_digest`. The owner's writer sends it after the head CAS that
    /// installed `segment` and before its first append there, and home appends it only for the shard's current epoch and seat.
    /// Within `(shard, epoch)` an entry at the same or a lower `base_lsn` supersedes every earlier entry at or above that base,
    /// so a retried roll leaves one segment per log range. It folds into the segment index a Mark's fold commits to; it is no
    /// trail leaf, since a frame's segment is judged under the judging Mark, never at its own version. Idempotent, keyed by
    /// `(shard, epoch, base_lsn, segment)`; it gates no grant.
    OwnerSegment { shard: ShardId, epoch: u64, segment: [u8; 16], genesis_digest: [u8; 32], base_lsn: u64 },
    /// R87 X.26: Home bars the named owner epoch before asking Keeper to seal.
    FenceIntent { shard: ShardId, epoch: u64, batch: Option<Uuid> },
    /// X.34: the complete Home Control roster precedes any bar for this loss.
    LossBatch { batch: Uuid, owners: Vec<LossBatchOwner> },
    /// X.34.2: Home's observed outcome precedes any declaration or unbar.
    LossOwnerDecided { batch: Uuid, shard: ShardId, outcome: LossDecision },
    /// X.28 Z8's checked marker, at this Home data frame's version and signed time.
    CutoverChecked { time: Timestamp },
    /// R87 §8(b): the first-split scan completed these ranges, and the staged-parts pass has settled.
    ScanCovered { places: Vec<PlaceRange> },
}

impl ShardRecord {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Xact { .. } => "Xact",
            Self::Held { .. } => "Held",
            Self::Copy { .. } => "Copy",
            Self::Place { .. } => "Place",
            Self::Adopted { .. } => "Adopted",
            Self::Prepare { .. } => "Prepare",
            Self::Stream { .. } => "Stream",
            Self::Mark { .. } => "Mark",
            Self::Lease { .. } => "Lease",
            Self::Adoption { .. } => "Adoption",
            Self::ScopedGrant { .. } => "ScopedGrant",
            Self::ShardLossDeclared { .. } => "ShardLossDeclared",
            Self::ShardSuccession { .. } => "ShardSuccession",
            Self::OwnerSegment { .. } => "OwnerSegment",
            Self::FenceIntent { .. } => "FenceIntent",
            Self::LossBatch { .. } => "LossBatch",
            Self::LossOwnerDecided { .. } => "LossOwnerDecided",
            Self::CutoverChecked { .. } => "CutoverChecked",
            Self::ScanCovered { .. } => "ScanCovered",
        }
    }

    /// Placement, the stream move and the Mark are home's global records; the cross-shard protocol and the
    /// adopted tail belong to the stream that appends them.
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Place { .. } | Self::Prepare { .. } | Self::Stream { .. } | Self::Mark { .. } | Self::Adoption { .. }
            | Self::Lease { .. } | Self::ScopedGrant { .. } | Self::ShardLossDeclared { .. } | Self::ShardSuccession { .. } | Self::OwnerSegment { .. } | Self::FenceIntent { .. } | Self::ScanCovered { .. } => RecordScope::Global,
            Self::CutoverChecked { .. } | Self::LossBatch { .. } | Self::LossOwnerDecided { .. } => RecordScope::Global,
            Self::Xact { .. } | Self::Held { .. } | Self::Copy { .. } | Self::Adopted { .. } => RecordScope::Stream,
        }
    }

    /// The records placement replay may read from the dedicated Control stream.
    pub fn is_control_entry(&self) -> bool {
        matches!(self, Self::Mark { .. } | Self::Lease { .. } | Self::ScopedGrant { .. } | Self::OwnerSegment { .. } | Self::FenceIntent { .. }
            | Self::LossBatch { .. } | Self::LossOwnerDecided { .. })
    }

    /// The share of a cross-shard transaction this record folds on the stream that holds it, and the version it folds at: a
    /// committed `Xact` folds its coordinator's own share (it lies on the coordinator's stream), and an `Xact` copy the participant's, each at `v`, the
    /// transaction's one serialization point on every participant. `None` for a record that folds no share: a refused
    /// or voided decision, and a participant that writes nothing.
    pub fn share_of(&self) -> Option<(u64, TransactionPayloadRef<'_>)> {
        match self {
            Self::Copy { v, kind: CopyKind::Xact { share, sections } } if !share.is_empty() => Some((*v, TransactionPayloadRef { payload: share, sections })),
            Self::Xact { v, outcome: XactOutcome::Commit, coordinator, writes, .. } => writes.iter()
                .find(|share| share.shard == *coordinator && !share.payload.is_empty())
                .map(|share| (*v, share.as_ref())),
            _ => None,
        }
    }

    /// The refusal a database of one stream gives this record, wherever it would write, replay or fold it.
    pub fn unsupported(&self) -> rtdb_value::error::Anomaly {
        rtdb_format::log_record::extension_unsupported()
    }
}
