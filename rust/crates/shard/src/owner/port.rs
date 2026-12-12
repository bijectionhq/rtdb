//! The port between a shard writer and home (SHARD-v1 §3, stage 1): grants, frame submission and the forwarding of
//! committed frames. Its one implementation today is home in the same process ([`super::Home`]); the same calls can go
//! over the network later.

use std::num::NonZeroU64;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::ShardId};
use rtdb_value::coord::WriterEpoch;
use rtdb_tx::{system_time::TimeReq, time_window::{TimeWindow, WindowFit}, transact::{Frame, GrantedTime}};
use rtdb_value::{error::{Anomaly, ConflictKind, Kind, NotFoundKind, Result, UnsupportedKind}, coord::Version, timestamp::Timestamp};
use rtdb_fold_persisted::row_deadlines::ExpiryDeadline;
use rtdb_writer::writer::row_deadlines::{AutomaticExpiryEdits, GuardedElsewhere};

/// A scoped coordinator's passive reader of a hold instance's descendant and undone versions (§2.10-H.2.1). It is injected
/// into the coordinator's lane as [`crate::PeerReads`] is, at `Lane::spawn`: `WriterCore::family_capture` of the database's
/// writer in its process, and the seated reader core's on a seat of another node, which reads each member under that member's
/// own record protection and keeps no per-member state (H.15.9).
#[async_trait::async_trait]
pub trait HoldCapturePort: Send + Sync {
    /// Where the hold's instances live: the family's one fence slot (H.17), and the issuing database.
    fn hold_slot(&self) -> HoldSlot;

    /// Settles every strict descendant of the issuer for `instance` and captures its held versions at its settled cut, and the
    /// issuer's undone intervals at `issuer`, its head; the instance moves Arming → Capturing → Captured (H.2.2, HC5′). A capture
    /// that cannot complete answers retryably (H.2.6), never a partial capture.
    async fn settle_and_capture_descendants(
        &self,
        fence: &rtdb_unit_store::crypt::lineage::hold_fence::HoldFence,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
        issuer: &rtdb_fold_persisted::head::HeadState,
        units: &std::collections::BTreeSet<Vec<u8>>,
    ) -> Result<Vec<rtdb_typed::submit::FamilyHoldVersion>>;

    /// The issuer log's record limit, read at a hold run's start: `HOLD_INLINE_BYTES` is half of it (§2.10-H.15.7, H.15.11).
    /// `None` while the log names none.
    fn record_limit(&self) -> Option<usize>;
}

/// The fence slot of an issuer's family (§2.10-H.17, H.19.0): the unit store it lives in, the family lineage that keys it, and
/// the issuing database, whose instances its coordinator adds.
#[derive(Clone)]
pub struct HoldSlot {
    pub store: std::sync::Arc<rtdb_unit_store::unit_store::UnitStore>,
    pub family: uuid::Uuid,
    pub issuer: uuid::Uuid,
    pub wall: std::sync::Arc<dyn rtdb_effects::WallClock>,
}

#[async_trait::async_trait]
impl HoldCapturePort for rtdb_writer::erasure::FamilyCapture {
    fn hold_slot(&self) -> HoldSlot {
        HoldSlot {
            store: std::sync::Arc::clone(self.store()),
            family: self.family(),
            issuer: self.database(),
            wall: std::sync::Arc::clone(self.wall()),
        }
    }

    async fn settle_and_capture_descendants(
        &self,
        fence: &rtdb_unit_store::crypt::lineage::hold_fence::HoldFence,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
        issuer: &rtdb_fold_persisted::head::HeadState,
        units: &std::collections::BTreeSet<Vec<u8>>,
    ) -> Result<Vec<rtdb_typed::submit::FamilyHoldVersion>> {
        self.capture_descendants(fence, instance, issuer, units).await
    }

    fn record_limit(&self) -> Option<usize> {
        rtdb_writer::erasure::FamilyCapture::record_limit(self)
    }
}

/// The code of the definite refusal home gives a grant or a frame whose `(shard, epoch)` or home epoch is no longer
/// current (V9), or a frame whose version is not above the last one appended for its own stream (V1). Nothing it names
/// was appended, so the shard re-admits the work.
pub const SHARD_STALE: &str = rtdb_writer::errors::SHARD_STALE_NAME;
/// The code of the refusal a shard gives work for a place it does not own: its context names the placement map's
/// version and the shard that owns the place.
pub const SHARD_MOVED: &str = "rtdb.shard/moved";
/// The code of the refusal a stage-1 shard writer gives work it does not run yet: a validation or a scoped write.
pub const SHARD_UNSUPPORTED: &str = rtdb_writer::errors::SHARD_UNSUPPORTED_NAME;
/// The code of the definite refusal home gives a submission whose admission deadline the keepers' witnessed lower bound
/// has already reached.
pub const SHARD_LATE: &str = rtdb_writer::errors::SHARD_LATE_NAME;
/// The code of the definite refusal a shard writer gives a request whose anchor place it owns and one of whose rows
/// lies at a place another shard owns: routed by its anchor alone it would come back to the same writer, so it is not
/// routed again. Its context names the placement map's version and the shard that owns the row's place.
pub const SHARD_MISROUTED: &str = "rtdb.shard/misrouted";

/// The code of the definite refusal home gives a home-only write (a definition, custody change or other operation only
/// home runs) whose anchor lies at a place another shard owns: home runs it, yet routed by its anchor it would bounce
/// home, owner, home without end. It is refused at home, without a reroute. Its context names the placement map's
/// version and the shard that owns the anchor's place.
pub const SHARD_HOME_ONLY_ANCHOR_ELSEWHERE: &str = "rtdb.shard/home-only-anchor-elsewhere";

pub(crate) fn stale(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::SHARD_STALE, message.to_owned())
}

pub(crate) fn moved(placement: Version, owner: ShardId) -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_MOVED, "The place belongs to another shard")
        .with_context("placement", placement.0.into())
        .with_context("shard", owner.0.into())
}

pub(crate) fn misrouted(placement: Version, owner: ShardId) -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_MISROUTED, "A row of the request lies at a place another shard owns")
        .with_context("placement", placement.0.into())
        .with_context("shard", owner.0.into())
}

pub(crate) fn home_only_anchor_elsewhere(placement: Version, owner: ShardId) -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_HOME_ONLY_ANCHOR_ELSEWHERE,
        "A write only home runs is anchored at a place another shard owns")
        .with_context("placement", placement.0.into())
        .with_context("shard", owner.0.into())
}

pub(crate) fn late() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::SHARD_LATE, "The batch missed its admission deadline")
}

/// Whether `error` is home's definite [`SHARD_STALE`] refusal.
pub fn is_stale(error: &Anomaly) -> bool { error.is(&Kind::Conflict(ConflictKind::ShardStale)) }

/// Whether `error` is a shard writer's [`SHARD_MOVED`] refusal: the place belongs to another shard or seat epoch. It may arrive from the
/// seated node, another process, so it is read by its kind alone.
pub fn is_moved(error: &Anomaly) -> bool { error.is(&Kind::Conflict(ConflictKind::ShardMoved)) }

/// Whether `error` is a refusal of a submission that appended none of it, now or later, and released its versions:
/// home's [`SHARD_STALE`] or home's [`SHARD_LATE`] refusal of a decision the
/// keepers' witness shows late at its append. Any other failure of a submission leaves its outcome unknown.
pub fn is_definite(error: &Anomaly) -> bool {
    is_stale(error)
        || error.is(&Kind::Conflict(ConflictKind::ShardLate))
        || is_hold_gate_refusal(error)
        || error.is(&Kind::Conflict(ConflictKind::ShardAnchorElsewhere))
}

/// A legal-hold gate refusal is decided before any data frame is sent.
pub(crate) fn is_hold_gate_refusal(error: &Anomaly) -> bool {
    matches!(
        error.kind,
        Kind::Conflict(ConflictKind::HoldGated | ConflictKind::UnitErasedSinceDecision)
            | Kind::Busy(rtdb_value::error::BusyKind::ErasureFenced)
    )
}

/// The coordinator keeps its terminal grant and can append a Refuse there.
pub(crate) fn hold_gate_releases(batch: &FrameBatch) -> Vec<Version> {
    use rtdb_format::log_record::shard::{ShardRecord, XactOutcome};
    batch.frames.iter().filter_map(|frame| {
        (!matches!(frame.record, Record::Shard(ShardRecord::Xact { outcome: XactOutcome::Commit, .. })))
            .then_some(frame.version)
    }).chain(batch.released.iter().copied()).collect()
}

/// Whether `error` is the log's fenced-writer refusal: the seat's epoch is past. It arrives from the log service, which is
/// another process, so it is read by its kind alone (a decoded anomaly keeps nothing else).
pub fn is_fenced(error: &Anomaly) -> bool { error.is(&Kind::Conflict(ConflictKind::Fenced)) }

/// Whether `error` is a log's refusal to read a stream back, answered by a log whose service may be another process.
pub fn is_unsupported(error: &Anomaly) -> bool { error.is(&Kind::Unsupported(UnsupportedKind::Unsupported)) }

/// Whether `error` is the log service's answer that the database it was asked to dispose is not there (unknown, or already
/// ended): disposing it again has nothing left to do.
pub fn is_database_gone(error: &Anomaly) -> bool { error.is(&Kind::NotFound(NotFoundKind::NotFound)) }

/// One arrived transaction's ask (SHARD-v1 §3 step 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ask {
    /// The time its system time may not fall below: the shard's ordering clock sample.
    pub floor: Timestamp,
    pub time: TimeReq,
    /// The admitted window the transaction's instant must fall in (SHARD-v2 §6, R55): home's sequencer assigns the
    /// instant at grant and judges it against this window ([`ShardGrant::fit`]).
    pub window: TimeWindow,
    /// Whether home's own transaction may write a global record of the visible class (V6), which gates the grants
    /// of every other shard until it commits or is released. Only home's asks carry it.
    pub global: bool,
}

/// A shard's grant request for its whole arrived batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantAsk {
    pub shard: ShardId,
    pub epoch: u64,
    pub home_epoch: WriterEpoch,
    /// The highest global record the shard has applied: home ships every later one with the grant.
    pub globals_through: Version,
    /// The highest version of the shard's own stream it has applied: home forwards nothing at or below it again.
    pub applied_through: Version,
    pub asks: Vec<Ask>,
    pub vector_seen: u64,
    pub adopt_place: Option<Version>,
}

/// Home's enrollment at the point it issued a grant (R84 Appendix F).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FenceGrant {
    #[default]
    Pending,
    Unavailable,
    FoldedAt(NonZeroU64),
}

impl FenceGrant {
    /// An owner may use the grant only after folding the enrollment below its decision.
    pub(crate) fn folded_before(self, through: Version, decision: Version) -> bool {
        matches!(self, Self::FoldedAt(vf) if vf.get() <= through.0 && vf.get() < decision.0)
    }
}

/// One transaction's grant: `(v, v + 1?, t, shard, epoch, home epoch)` (V9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardGrant {
    pub version: Version,
    pub terminal: Option<Version>,
    pub time: GrantedTime,
    /// Where the granted time sits against the ask's window (R55). Anything but `Inside` is the typed refusal the
    /// decision gives, and a coordinator ends its transaction on it without reading a peer.
    pub fit: WindowFit,
    /// The keeper-witnessed commit time recorded for the batch.
    pub commit_ts: Timestamp,
    /// The lower bound of the keepers' witness of the round that gave `commit_ts`, never below any an earlier append
    /// witnessed. A decision judges a request's `not_before` on it, as today's writer judges it on the witnessed lower
    /// bound (Pass E-window): a write never commits while it is below `not_before`. Only the decision reads it: a shard
    /// writer other than home folds no witness into its fold metadata.
    pub witnessed_lo: Timestamp,
    pub shard: ShardId,
    pub epoch: u64,
    pub home_epoch: WriterEpoch,
    pub fence_enrollment: FenceGrant,
}

impl ShardGrant {
    /// The frame the transaction is decided in.
    pub fn frame(self) -> Frame {
        Frame::at(self.version).granted(self.time).with_witnessed_lower(self.witnessed_lo).with_commit_ts(self.commit_ts)
    }
}

impl Ask {
    /// The ask of `request`, sampled at `floor`: every transaction asks the observed time, within its own window.
    pub fn of(request: &rtdb_tx::transact::GuardedWrite, floor: Timestamp, global: bool) -> Self {
        Self { floor, time: TimeReq::Observed(floor.0), window: TimeWindow::of(request), global }
    }
}

/// A committed global record of home's stream at `version` (V6), which every shard applies before any later version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalRecord {
    pub version: Version,
    pub record: Record,
    pub sections: rtdb_history::Entry,
}

impl GlobalRecord {
    pub fn record(version: Version, record: Record) -> Self {
        Self { version, record, sections: rtdb_history::Entry::default() }
    }
}

/// A live grant vector update from one home epoch. A zero base replaces the whole vector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantVector {
    pub home_epoch: WriterEpoch,
    pub from: u64,
    pub to: u64,
    pub top: Version,
    pub changed: std::collections::BTreeMap<ShardId, Version>,
    pub time_floor: Option<Timestamp>,
}

/// R87 X.37.5: a grant a coordinator took for a framed decision at `v` whose `Xact` its own stream does not hold, with each
/// holder's slots as Home's take reserved them ([`Granted::holders`]). A coordinator's V9′ answer lists every one, read after
/// its in-flight settlement; a resumed home cross-checks them with the holders' `Held` listings (X.37.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UndecidedGrant {
    pub v: Version,
    pub holders: std::collections::BTreeMap<ShardId, rtdb_format::log_record::shard::HolderSlots>,
}

/// A grant, with every global record committed since the shard's `globals_through`, in version order, and the frames
/// home appended on the shard's own stream on its behalf (SHARD-v2 §4: its cross-shard copies) above
/// its `applied_through`, which it folds before it decides at the grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Granted {
    pub grants: Vec<ShardGrant>,
    pub globals: Vec<GlobalRecord>,
    pub stream: Vec<CommittedFrame>,
    /// The grant's mark (SHARD-v2 §5.1 K9): the newest entry of the database's own erase ledger home knows the masking mark
    /// passed, `Version(0)` for none; `None` where home does not know it (a reseated home before it learned it, or a home that
    /// does not say). A decision made under an older read of the ledger is checked again at its append. Only a database that
    /// scopes its erases reads it.
    pub erased_through: Option<Version>,
    pub vector: Option<GrantVector>,
    /// The slots Home's take reserved for each holder of the framed decision this reply grants (R87 X1-S), carried from
    /// Home's take to the coordinator, which writes them into its `Xact`'s Holder shares (X.37.1). Empty for a reply that
    /// grants no framed decision: a plain grant, or a deferred erase's joined writes.
    pub holders: std::collections::BTreeMap<ShardId, rtdb_format::log_record::shard::HolderSlots>,
}

/// A frame a shard decided at its granted version.
///
/// In process the record travels as plaintext, and home seals it at its append under its version-line address
/// `(database, stream, version, ordinal)` (SHARD-v1 §3 step 4), which names no log position, so the sealed bytes are
/// those the shard would have sealed itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardFrame {
    pub version: Version,
    pub record: Record,
    pub sections: rtdb_history::Entry,
    /// The automatic-expiry delta the deciding owner's staging derived for the frame (SHARD-v2 R69), which its own append
    /// stages under that append's reservation. In process only: `rtdb.shard.v1` never carries it, so a frame decoded from
    /// the wire (a copy home mails a participant) holds none, and the participant publishes its share's delta as it folds it.
    pub expiries: AutomaticExpiryEdits,
    /// The cursor advances of the owner's own decision whose pending firing a held participant's custody slot holds
    /// (SHARD-v2 R73): its own append covers its slot of each instead of guarding it. In process only, as `expiries`: a frame
    /// decoded from the wire holds none, and its owner's append guards every advance at its own slot (fails closed).
    pub guarded: GuardedElsewhere,
    /// The table OIDs after a home transaction changes its placement declarations (R79 §3.1).
    /// The declarations themselves are in the transaction's sections. Only the local home writer sets this projection.
    pub(crate) placed_tables: Option<std::collections::BTreeSet<u32>>,
    /// A home-local approval for a lineage mutation, checked again by the ordered appender.
    pub(crate) fence_read: Option<(rtdb_typed::fence::FenceNamespace, u64)>,
    pub(crate) hold_mask: Option<rtdb_fold_core::erasure::LedgerMark>,
    /// R87 X.19, XT-TIME: the time Home granted this frame's reserved slot, for a Held or a holder terminal only. The appender
    /// seals it in the frame header instead of the record's own time.
    pub time: Option<Timestamp>,
}

impl ShardFrame {
    pub fn record(version: Version, record: Record) -> Self {
        Self { version, record, sections: rtdb_history::Entry::default(), expiries: AutomaticExpiryEdits::default(), guarded: GuardedElsewhere::default(), placed_tables: None, fence_read: None, hold_mask: None, time: None }
    }

    pub fn sections(version: Version, sections: rtdb_history::Entry) -> Self {
        Self { version, record: Record::Beacon, sections, expiries: AutomaticExpiryEdits::default(), guarded: GuardedElsewhere::default(), placed_tables: None, fence_read: None, hold_mask: None, time: None }
    }

    /// This frame, its owner's append covering instead of guarding the advances `guarded` names (SHARD-v2 R73).
    pub fn with_guarded(self, guarded: GuardedElsewhere) -> Self { Self { guarded, ..self } }

    /// This frame, sealed at its reserved slot's granted time (R87 X.19, XT-TIME).
    pub fn with_time(self, time: Option<Timestamp>) -> Self { Self { time, ..self } }

    /// This frame, carrying `sections`.
    pub fn with_sections(self, sections: rtdb_history::Entry) -> Self { Self { sections, ..self } }

    /// This frame, carrying the automatic-expiry delta its owner's staging derived (SHARD-v2 R69).
    pub fn with_expiries(self, expiries: AutomaticExpiryEdits) -> Self { Self { expiries, ..self } }
}

/// A shard's frames for one submission, in version order, and the versions it was granted and leaves unwritten: holes,
/// which release home's global gate where they were home's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameBatch {
    pub shard: ShardId,
    pub epoch: u64,
    pub home_epoch: WriterEpoch,
    pub frames: Vec<ShardFrame>,
    pub released: Vec<Version>,
    /// What the append that holds the frames must meet besides their epochs and versions.
    pub terms: AppendTerms,
}

/// The checks that stay with the appender (SHARD-v1 §5): home applies them at the append that holds a batch's frames,
/// as today's writer applies them at its own append.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppendTerms {
    /// The keepers' newest witnessed lower bound must lie below this at the append: a decision due before it that
    /// witnessed time already shows late is refused, appending nothing, as today's append refuses it (`admit_before`).
    pub admit_before: Option<Timestamp>,
}

/// Where home appended a submission: the log position of its last frame, home's committed seal for the append that
/// held it, the version of its last frame, and `upper`, the keepers' witness `hi` at that append
/// ([`HomeAppended`](super::HomeAppended)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bound {
    pub lsn: Lsn,
    pub seal: [u8; 32],
    pub through: Version,
    pub upper: Timestamp,
}

/// A committed frame of one shard's stream, at its version and its log position in home's log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedFrame {
    pub version: Version,
    pub lsn: Lsn,
    pub record: Record,
    pub sections: rtdb_history::Entry,
}

impl CommittedFrame {
    /// The version at which a share folds, independent of the frame that made it durable.
    pub(crate) fn fold_version(&self) -> Version {
        match &self.record {
            Record::Shard(record) => record.share_of().map_or(self.version, |(v, _)| Version(v)),
            _ => self.version,
        }
    }

    pub fn record(version: Version, lsn: Lsn, record: Record) -> Self {
        Self { version, lsn, record, sections: rtdb_history::Entry::default() }
    }
}

/// What home forwards one shard: its own committed frames and the global records, never another shard's frames.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Forwarded {
    pub frames: Vec<CommittedFrame>,
    pub globals: Vec<GlobalRecord>,
}

/// What home answers a fresh read's round on one shard's stream (SHARD-v1 §4), sent after the read began: the last
/// version appended for the stream, `None` while it holds none. Home refuses the round [`SHARD_STALE`] when the shard's
/// `(shard, epoch)` or home epoch is no longer current, so only a current writer answers a fresh read (V9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamRound {
    pub head: Option<Version>,
}

/// What home answers a writer that reopens its stream ([`OwnerPort::reopen`]): its epoch from now on, and the frames of
/// its stream above the version it named that home's log holds, read where they lie, in version order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reopened {
    /// The fence's epoch for a shard other than home; home's writer epoch, unchanged, for home.
    pub epoch: u64,
    pub landed: Vec<CommittedFrame>,
}

/// An owner's ask of home's reservation book for one decision that carries a turn (SHARD-v2 R40, [`OwnerPort::order_turn`]):
/// the attempt and the standing it presents, its principal on `database`, the ordering instant, and the decision's candidate
/// changes and index delta at its granted version.
#[derive(Clone, Copy)]
pub struct TurnAsk<'a> {
    pub database: [u8; 16],
    pub principal: [u8; 32],
    pub turn: &'a rtdb_typed::reservation::Turn,
    pub now: Timestamp,
    pub changes: &'a std::collections::BTreeMap<rtdb_typed::model::TableName, rtdb_typed::submit::TableChanges>,
    pub delta: &'a rtdb_index::section::IndexDelta,
}

/// An owner's ask of home's reservation book for what it needs to order one decision that carries a turn (SHARD-v2 R40,
/// [`HomeSide::check_turn`](super::HomeSide::check_turn)): the attempt and the standing it presents, never the decision's rows. Home
/// answers the earlier live turns those classes hold, which the owner judges its decision against.
#[derive(Clone, Copy)]
pub struct TurnCheckAsk<'a> {
    pub database: [u8; 16],
    pub principal: [u8; 32],
    pub turn: &'a rtdb_typed::reservation::Turn,
    pub now: Timestamp,
}

impl<'a> TurnAsk<'a> {
    /// The part of the ask home's book answers.
    pub fn check(&self) -> TurnCheckAsk<'a> {
        TurnCheckAsk { database: self.database, principal: self.principal, turn: self.turn, now: self.now }
    }
}

/// A caller's ask for the next turn of the database's one reservation sequence (SHARD-v2 R40, K1 point 3): the evidence that its
/// attempt conflicted, the opaque requirement the turn holds, the caller's effects-port time and the latest instant it wants the turn to
/// last. Not idempotent: each answered ask issues a turn, which a lost reply leaves to lapse.
pub struct ReserveAsk {
    pub conflict: rtdb_typed::reservation::AfterConflict,
    pub requirement: rtdb_typed::reservation::Requirement,
    pub now: Timestamp,
    pub deadline: Timestamp,
}

fn no_book() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port reaches no reservation book")
}

/// Where a shard's staged publication parts are edited (SHARD-v2 R37, R57 §7): supplied by the writer for each operation that
/// edits them ([`rtdb_writer::plane::Plane::publication`]) and handed to the shard writers that run it.
pub use rtdb_writer::publication::StagingGround;

/// The ordered log and reservation calls every owner writer needs.
#[async_trait::async_trait]
pub trait OwnerPort: Send + Sync {
    fn hold_gate(&self) -> Option<std::sync::Arc<rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>> { None }

    /// Grants `ask`'s batch, or refuses it [`SHARD_STALE`] when its epochs are not current. A grant to a shard other
    /// than home waits while a global record of the visible class is uncommitted (V6).
    async fn grant(&self, ask: GrantAsk) -> Result<Granted>;

    /// Appends `batch`'s frames, possibly in one append with other shards' frames, and answers where they landed;
    /// `None` when the batch only released versions. A refusal [`SHARD_STALE`] appended none of them.
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>>;

    /// `shard`'s committed frames above `after`, and every global record above `globals_after`.
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded>;

    /// The round of a fresh read on `shard`'s stream (SHARD-v1 §4), or [`SHARD_STALE`] when `(shard, epoch)` or
    /// `home_epoch` is no longer current.
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound>;

    /// Confirms the physical Home log before its local named-global projection answers.
    async fn confirm_home_read(&self) -> Result<()> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no serving Home log"))
    }

    /// The keepers' newest witnessed lower bound at home's appends (SHARD-v1 §5: the appender's witness in stage 1): a
    /// decision due before `T` is known late once it reaches `T`. `Timestamp::MIN` from a port that witnesses nothing.
    fn witnessed_lower(&self) -> Timestamp { Timestamp::MIN }

    /// The newest keeper-witnessed lower bound any frame of home's log carries, which a replay of it folds into home's
    /// fold metadata: keeper witnesses are physical facts about the log, and in stage 1 home owns the one multiplexed
    /// log, so home's writer folds them on every frame of it, from every stream. A shard writer other than home folds
    /// none. In stage 2 each own-log shard's witnesses belong to its own log, and home folds only its own log's, which
    /// is the log this answers for. `None` from a port that carries none.
    fn carried_witness(&self) -> Option<Timestamp> { None }

    /// Publishes `erased`, in order, to the reaction custody of the database this port appends to, by one head CAS (SHARD-v2
    /// R73): the rows an erase ended at this owner that no row effect of its frame names (a scoped erase's closure, an
    /// inherited family mask), which wake the interests whose selection holds one at the erase's version, their wakes
    /// naming `shard` as their hint (R4). A port that appends to no database of its own holds no custody, and takes none.
    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        let _ = (shard, erased);
        Ok(())
    }

    /// Publishes `edits`, in order, to the automatic-expiry index of the database this port appends to, by one head CAS
    /// (SHARD-v2 R69): the delta of a share the owner folds rather than appends (a participant's copy, a coordinator's own
    /// `Xact` share, a frame its replay folds), a global record's dropped tables, or a validated page's nominations retired.
    /// A port that appends to no database of its own holds no index, and takes none.
    async fn stage_automatic_expiries(&self, edits: Vec<AutomaticExpiryEdits>) -> Result<()> {
        let _ = edits;
        Ok(())
    }

    /// The first `limit` automatic expiries due at or before `through`, in time order, from the index of the database this
    /// port appends to: the owner's next sweep page (SHARD-v2 R69, R48). None from a port that holds no index.
    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>> {
        let _ = (through, limit, after);
        Ok(Vec::new())
    }

    /// The earliest automatic expiry the index of the database this port appends to holds, due or not: the minimum the owner
    /// arms its sweep at (SHARD-v2 R69). None from a port that holds no index.
    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { Ok(None) }

    /// The keepers' witnessed lower bound on now, taken from a fresh keeper round of the log this port appends to: the bound
    /// an owner's sweep nominates through, as the single owner's does (SHARD-v2 R69, §6). A port without a keeper round
    /// answers its newest witnessed lower bound.
    async fn keeper_lower(&self) -> Result<Timestamp> { Ok(self.witnessed_lower()) }

    /// The event of the pending firing the custody slot of the cursor of `interest` at the member place `place` holds in
    /// `custodian`, an owner database of this port's pool (`None`: home's), at its head now (SHARD-v2 R73, `HomeLog::custody_firing`):
    /// what the coordinator of a reaction `Xact` reads of each held participant, to place the advance's guard at the one
    /// custody slot holding its firing. A port that reads no custody refuses, and the guard stays at the coordinator's own
    /// slot (fails closed).
    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        let _ = (custodian, interest, place);
        Err(rtdb_value::error::Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port reads no owner's reaction custody"))
    }

    /// The system time of the one version line at `cut` (SHARD-v2 ix-interface 2, R36): the time home granted the last timed version at
    /// or below it. Every pinned read at `cut` takes this one time, whichever owners it touches, so two reads of one cut judge a row's
    /// expiry at one instant. Asked once the cut is complete, when no later grant can fall at or below it. `None` from a port,
    /// or a home, that does not hold it: the reader then takes the greatest batch time its owners record.
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> {
        let _ = cut;
        Ok(None)
    }

    /// Orders one decision that carries a reservation turn by home's book, the database's one FIFO sequence (SHARD-v2 R40): the
    /// attempt is admitted (a lapsed one refused `Expired`), and a submission whose candidate changes would change an earlier
    /// live turn it yields to is answered with the instant to order it again. Idempotent: a repeat after a lost reply answers
    /// the same. A port that reaches no book refuses [`SHARD_UNSUPPORTED`], and a decision that carries a turn is refused.
    async fn order_turn(&self, ask: TurnAsk<'_>) -> Result<crate::TurnOrder> {
        let _ = ask;
        Err(no_book())
    }

    /// What home's book answers one decision that carries a reservation turn (SHARD-v2 R40, R81): the attempt admitted at its own
    /// turn and the earlier live turns it yields to, with their footprints, which the decision's owner judges its candidate against
    /// with the certified predecessor occupancy it gathers ([`rtdb_typed::reservation::Check::defer_with_occupancy`]). The same
    /// book read [`Self::order_turn`] makes, without the judgement. A port that reaches no book refuses [`SHARD_UNSUPPORTED`],
    /// and its owner orders through [`Self::order_turn`] instead, without occupancy evidence.
    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> {
        let _ = ask;
        Err(no_book())
    }

    /// Ends the turn `ticket` names once its attempt settled (SHARD-v2 R40). Idempotent. A port that reaches no book refuses
    /// [`SHARD_UNSUPPORTED`], and the turn ends when it lapses.
    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> {
        let _ = ticket;
        Err(no_book())
    }

    /// Reserves the next turn of the database's one sequence for a caller whose attempt conflicted (SHARD-v2 R40, K1 point 3), durable
    /// in home's log before the ticket is answered. A port that reaches no book refuses [`SHARD_UNSUPPORTED`].
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> {
        let _ = ask;
        Err(no_book())
    }

    /// Reopens `shard`'s stream after a submission whose outcome its writer does not know, or whose versions home
    /// released (SHARD-v1 §3, V9), as today's writer re-reads the log after an `Unknown`: home fences `(shard, epoch)`
    /// with a `Place`, so nothing of the old epoch lands after it (home's own stream needs no fence, home being the one
    /// appender), reads the stream's frames above `after` where they lie, and grants `shard` again each version of
    /// `owed` that did not land. Refused [`SHARD_STALE`] when `(shard, epoch)` or `home_epoch` is no longer current. A
    /// port that cannot reopen a stream refuses [`SHARD_UNSUPPORTED`], and the writer stays as the failure left it.
    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        let _ = (shard, epoch, home_epoch, after, owed);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port reopens no shard stream"))
    }
}

#[cfg(test)]
#[test]
fn hold_gate_preserves_the_coordinators_terminal_while_releasing_earlier_writes() {
    use rtdb_format::log_record::shard::{Share, ShareKind, ShardRecord, XactOutcome};
    let coordinator = ShardId::HOME;
    let pending = Record::Shard(ShardRecord::Xact {
        v: 5, transaction: [0; 32], coordinator, outcome: XactOutcome::Commit, scoped: None,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: coordinator, payload: Vec::new(), sections: Vec::new() }],
    });
    let batch = FrameBatch {
        shard: coordinator, epoch: 1, home_epoch: WriterEpoch(1),
        frames: vec![ShardFrame::record(Version(4), Record::Beacon), ShardFrame::record(Version(6), pending)],
        released: vec![Version(3)], terms: AppendTerms::default(),
    };
    assert_eq!(hold_gate_releases(&batch), vec![Version(4), Version(3)]);
}
