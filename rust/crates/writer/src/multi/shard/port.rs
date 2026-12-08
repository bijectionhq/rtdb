//! The port between a shard writer and home (SHARD-v1 §3, stage 1): grants, frame submission and the forwarding of
//! committed frames. Its one implementation today is home in the same process ([`super::Home`]); the same calls can go
//! over the network later.

use std::collections::BTreeMap;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{Hold, ShardId}};
use rtdb_value::coord::WriterEpoch;
use rtdb_tx::{system_time::TimeReq, transact::{Frame, GrantedTime}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Version, timestamp::Timestamp};

/// The code of the definite refusal home gives a grant or a frame whose `(shard, epoch)` or home epoch is no longer
/// current (V9), or a frame whose version is not above the last one appended for its own stream (V1). Nothing it names
/// was appended, so the shard re-admits the work.
pub const SHARD_STALE: &str = "rtdb.shard/stale";
/// The code of the definite refusal of a shard's batch of more bytes than `MAX_BATCH_BYTES` ([`TrimLedger::max_batch_bytes`]),
/// which no admitted batch reaches: each request of one is admitted against the shard's `U` ([`UnpublishedBudget`]).
pub const SHARD_BATCH_TOO_LARGE: &str = "rtdb.shard/batch-too-large";
/// The code of the refusal a shard gives work for a place it does not own: its context names the placement map's
/// version and the shard that owns the place.
pub const SHARD_MOVED: &str = "rtdb.shard/moved";
/// The code of the refusal a stage-1 shard writer gives work it does not run yet: a validation or a scoped write.
pub const SHARD_UNSUPPORTED: &str = "rtdb.shard/unsupported";
/// The code of the definite refusal home gives a submission whose admission deadline the keepers' witnessed lower bound
/// has already reached.
pub const SHARD_LATE: &str = "rtdb.shard/late";
/// The code of the definite refusal a shard writer gives a request whose anchor place it owns and one of whose rows
/// lies at a place another shard owns: routed by its anchor alone it would come back to the same writer, so it is not
/// routed again. Its context names the placement map's version and the shard that owns the row's place.
pub const SHARD_MISROUTED: &str = "rtdb.shard/misrouted";

/// The code of the definite refusal home gives a home-only write (a definition, custody change or other operation only
/// home runs) whose anchor lies at a place another shard owns: home runs it, yet routed by its anchor it would bounce
/// home, owner, home without end. It is refused at home, without a reroute. Its context names the placement map's
/// version and the shard that owns the anchor's place.
pub const SHARD_HOME_ONLY_ANCHOR_ELSEWHERE: &str = "rtdb.shard/home-only-anchor-elsewhere";

pub(super) fn stale(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, SHARD_STALE, message.to_owned())
}

pub(super) fn moved(placement: u64, owner: ShardId) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, SHARD_MOVED, "The place belongs to another shard")
        .with_context("placement", placement.into())
        .with_context("shard", owner.0.into())
}

pub(super) fn misrouted(placement: u64, owner: ShardId) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, SHARD_MISROUTED, "A row of the request lies at a place another shard owns")
        .with_context("placement", placement.into())
        .with_context("shard", owner.0.into())
}

pub(super) fn home_only_anchor_elsewhere(placement: u64, owner: ShardId) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, SHARD_HOME_ONLY_ANCHOR_ELSEWHERE,
        "A write only home runs is anchored at a place another shard owns")
        .with_context("placement", placement.into())
        .with_context("shard", owner.0.into())
}

pub(crate) fn late() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, SHARD_LATE, "The batch missed its admission deadline")
}

/// Whether `error` is home's definite [`SHARD_STALE`] refusal.
pub fn is_stale(error: &Anomaly) -> bool { error.code == SHARD_STALE }

/// Whether `error` is a refusal of a submission that appended none of it, now or later, and released its versions:
/// home's [`SHARD_STALE`], the trim gate's `Overloaded` past `2U`, or home's [`SHARD_LATE`] refusal of a decision the
/// keepers' witness shows late at its append. Any other failure of a submission leaves its outcome unknown.
pub fn is_definite(error: &Anomaly) -> bool {
    is_stale(error)
        || error.overload() == Some(rtdb_value::error::Overload::UnpublishedBytes)
        || error.code == SHARD_LATE
        || error.code == SHARD_BATCH_TOO_LARGE
        || error.code == SHARD_HOME_ONLY_ANCHOR_ELSEWHERE
}

/// One arrived transaction's ask (SHARD-v1 §3 step 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ask {
    /// The time its system time may not fall below: the shard's ordering clock sample.
    pub floor: Timestamp,
    pub time: TimeReq,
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
}

/// One transaction's grant: `(v, v + 1?, t, shard, epoch, home epoch)` (V9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardGrant {
    pub version: Version,
    pub terminal: Option<Version>,
    pub time: GrantedTime,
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
}

impl ShardGrant {
    /// The frame the transaction is decided in.
    pub fn frame(self) -> Frame {
        Frame::at(self.version).granted(self.time).with_commit_ts(self.commit_ts)
    }
}

impl Ask {
    /// The ask of `request`, sampled at `floor`: every transaction asks the observed time.
    pub fn of(_request: &rtdb_tx::transact::GuardedWrite, floor: Timestamp, global: bool) -> Self {
        Self { floor, time: TimeReq::Observed(floor.0), global }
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

/// A grant, with every global record committed since the shard's `globals_through`, in version order, and the frames
/// home appended on the shard's own stream on its behalf (SHARD-v1 §6.8: its cross-shard Slots and their endings) above
/// its `applied_through`, which it folds before it decides at the grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Granted {
    pub grants: Vec<ShardGrant>,
    pub globals: Vec<GlobalRecord>,
    pub stream: Vec<CommittedFrame>,
}

/// A coordinator's ask for a cross-shard transaction's grant (SHARD-v1 §6.3 step 1): a framed grant `(v, v + 1)`, `v`
/// the transaction's and `v + 1` its `Settle`'s, before which home owes each participant its `Slot` at `v`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotAsk {
    pub shard: ShardId,
    pub epoch: u64,
    pub home_epoch: WriterEpoch,
    pub globals_through: Version,
    pub applied_through: Version,
    /// The transaction's own ask; a slot is always framed `(v, v + 1)`, whatever the ask says: no batch grant is framed.
    pub ask: Ask,
    pub transaction: [u8; 32],
    /// Each predicted participant's footprint `Ĥ_p`, the coordinator's included.
    pub participants: BTreeMap<ShardId, Hold>,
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
}

impl ShardFrame {
    pub fn record(version: Version, record: Record) -> Self {
        Self { version, record, sections: rtdb_history::Entry::default() }
    }

    pub fn sections(version: Version, sections: rtdb_history::Entry) -> Self {
        Self { version, record: Record::Beacon, sections }
    }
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
    /// The batch's frames end one append of their own, which no other batch shares: an adapter submission, whose
    /// Exact seal is the seal of the append that ends at its frame, as today's adapter submit is its own append.
    pub alone: bool,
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

/// What home answers a writer that reopens its stream ([`ShardPort::reopen`]): its epoch from now on, and the frames of
/// its stream above the version it named that home's log holds, read where they lie, in version order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reopened {
    /// The fence's epoch for a shard other than home; home's writer epoch, unchanged, for home.
    pub epoch: u64,
    pub landed: Vec<CommittedFrame>,
}

/// The calls a shard writer makes on home.
#[async_trait::async_trait]
pub trait ShardPort: Send + Sync {
    /// Makes the port enter every frame it appends to home's shared log in `ledger` as it appends it, those of home's
    /// own control paths included, and answers whether it does: a [`TrimGate`](super::TrimGate) over it then admits
    /// frames but does not count them (SHARD-v1 §8 "Trim, stage 1"). A port that appends elsewhere answers `false`.
    fn count_into(&self, ledger: std::sync::Arc<std::sync::Mutex<super::TrimLedger>>) -> bool {
        let _ = ledger;
        false
    }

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

    /// Whether `shard` is complete through `through` (V5): its stream holds a frame at or above `through`, or every
    /// version at or below `through` home granted it is in its stream or voided by an epoch fence, and no later grant
    /// can fall at or below `through`. The sequencer's side of completeness: one query.
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool>;

    /// The keepers' newest witnessed lower bound at home's appends (SHARD-v1 §5: the appender's witness in stage 1): a
    /// decision due before `T` is known late once it reaches `T`. `Timestamp::MIN` from a port that witnesses nothing.
    fn witnessed_lower(&self) -> Timestamp { Timestamp::MIN }

    /// The newest keeper-witnessed lower bound any frame of home's log carries, which a replay of it folds into home's
    /// fold metadata: keeper witnesses are physical facts about the log, and in stage 1 home owns the one multiplexed
    /// log, so home's writer folds them on every frame of it, from every stream. A shard writer other than home folds
    /// none. In stage 2 each own-log shard's witnesses belong to its own log, and home folds only its own log's, which
    /// is the log this answers for. `None` from a port that carries none.
    fn carried_witness(&self) -> Option<Timestamp> { None }

    /// Whether `shard`'s stream lies below a frame home appended, of any stream, that is more than a marker (V5). A
    /// follower sees only the log, so it proves `shard` complete through a version only by a frame of `shard`'s stream
    /// at or above it; an idle writer whose stream lags covers it with a marker frame
    /// ([`ShardWriter::mark_idle`](super::ShardWriter::mark_idle)). `false` from a port that tracks no stream.
    fn lags(&self, shard: ShardId) -> bool {
        let _ = shard;
        false
    }

    /// Whether `version` is the version of a marker frame home appended (SHARD-v1 §13 A7): it folds nothing and names no
    /// state of its own, so no version a client sees is a marker's. `false` from a port that tracks no frame, and for a
    /// marker home no longer remembers.
    fn is_marker(&self, version: Version) -> bool {
        let _ = version;
        false
    }

    /// Reopens `shard`'s stream after a submission whose outcome its writer does not know, or whose versions home
    /// released (SHARD-v1 §3, V9), as today's writer re-reads the log after an `Unknown`: home fences `(shard, epoch)`
    /// with a `Place`, so nothing of the old epoch lands after it (home's own stream needs no fence, home being the one
    /// appender), reads the stream's frames above `after` where they lie, and grants `shard` again each version of
    /// `owed` that did not land. Refused [`SHARD_STALE`] when `(shard, epoch)` or `home_epoch` is no longer current. A
    /// port that cannot reopen a stream refuses [`SHARD_UNSUPPORTED`], and the writer stays as the failure left it.
    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        let _ = (shard, epoch, home_epoch, after, owed);
        Err(Anomaly::unsupported(SHARD_UNSUPPORTED, "This port reopens no shard stream"))
    }

    /// Grants a cross-shard transaction `(v, v + 1)` and opens its slot at `v` (SHARD-v1 §6.3 step 1): home owes each
    /// participant its `Slot`. Refused [`SHARD_STALE`] when the coordinator's or a participant's epoch is not current.
    /// The grant waits while the coordinator is a participant of an open slot, and on the V6 gate as any grant does.
    async fn grant_slot(&self, ask: SlotAsk) -> Result<Granted> {
        let _ = ask;
        Err(Anomaly::unsupported(SHARD_UNSUPPORTED, "This port runs no cross-shard transaction"))
    }

    /// Waits until every participant's `Slot` of `slot` is durable (§6.3 step 5; in stage 1, in home's log), or
    /// refuses [`SHARD_STALE`] once one never will be.
    async fn slot_durable(&self, slot: Version) -> Result<()> {
        let _ = slot;
        Err(Anomaly::unsupported(SHARD_UNSUPPORTED, "This port runs no cross-shard transaction"))
    }

    /// Waits for the definite end of `slot` (§6.6): its coordinator's `Settle`, or the installed end (O-M2).
    async fn slot_end(&self, slot: Version) -> Result<super::SlotEnd> {
        let _ = slot;
        Err(Anomaly::unsupported(SHARD_UNSUPPORTED, "This port runs no cross-shard transaction"))
    }
}
