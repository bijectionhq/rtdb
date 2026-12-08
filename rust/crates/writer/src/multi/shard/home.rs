//! Home in stage 1 (SHARD-v1 §0, §3, V6, V9): the sequencer for every shard, the global records, the placement map,
//! and the one appender of home's log.
//!
//! Home is a Monitor Object: its state sits behind one lock that no `await` holds, and an append runs outside it. The
//! submission that finds no append running leads one: it takes every queued submission, of every shard, checks each
//! batch's epochs, and appends every accepted frame as one group, then answers each batch (group commit). Later
//! submissions queue behind it and the leader drains them too.
//!
//! Home's log carries the shard streams in arrival order (§0, stage 1): versions strictly increase along each stream
//! (V1), not along the log. A frame is appended when its `(shard, epoch)` and home epoch are current (V9) and its
//! version lies above the last one appended for its stream; otherwise its batch is refused
//! [`SHARD_STALE`](super::SHARD_STALE) and appends nothing. Arrival order across streams is free, so a slow shard's
//! frame is never refused for another shard's later version, and a single-shard transaction never aborts (§3). A
//! frame granted early and appended late lands above its version, so its header carries a negative offset (§11 F2).
//! Within one group the frames are appended in version order, which keeps each stream's order and puts a fencing
//! `Place` after every frame of the epoch it fences.
//!
//! Home's own stream has two submitters: home's writer and the global records home begins itself. Home's writer
//! speculates past an uncommitted global record (V6), so its batch above one waits in home until that record is
//! appended or released, and home's stream stays in version order.
//!
//! V6: a grant to a shard other than home waits while any global record of the visible class is uncommitted: one home
//! began itself ([`Home::begin_global`]), or a version granted to home's own transaction that may write one. Home's own
//! grants never wait. Each committed global record is shipped with the next grant to every shard.
//!
//! V9: a grant or a frame whose `(shard, epoch)` is not the placement map's current one, or whose home epoch is not
//! home's, is refused [`SHARD_STALE`](super::SHARD_STALE). A shard's failover is a unilateral `Place` that bumps its
//! epoch ([`Home::fence`]); the old epoch's unwritten versions are holes that need no record.
//!
//! V5: a batch home refuses releases its versions at once, so `last_grant` and completeness go on past them. A
//! submission whose outcome its shard did not learn keeps its versions outstanding until the shard's next frame lands
//! above them, or a fence.
//!
//! Stage 2 (`home/own.rs`): a shard whose stream lives in its own database appends its own frames; home admits each of
//! its batches before the append and records what landed, grants it versions and times only below a version lease
//! durable in home's log (V7), and delivers to its writer the frames it would append on its behalf in stage 1.

use std::{collections::{BTreeMap, BTreeSet}, future::Future, num::NonZeroU32, sync::{Arc, Mutex, Weak}};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{AdoptedTail, PlaceRange, ShardId, ShardRecord}};
use rtdb_fold_persisted::meta::FoldMeta;
use rtdb_fold_persisted::history::{PlaceOwner, PlacedRange, ShardPlacement, place_effect};
use rtdb_value::coord::WriterEpoch;
use rtdb_log::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::Place, coord::Version, timestamp::Timestamp};
use tokio::sync::{Notify, oneshot, watch};

use super::super::sequencer::{GlobalGate, GrantRequest, Predecessor, Seat, Sequencer, Slots};
use super::home_log::{HomeAppended, HomeLog, LoggedFrame};
use super::port::{
    Bound, CommittedFrame, FrameBatch, Forwarded, GlobalRecord, GrantAsk, Granted, Reopened, ShardFrame, ShardGrant, ShardPort, SlotAsk,
    StreamRound, stale,
};
use super::slots::{Behalf, SlotEnd, SlotLedger};

mod own;

pub use own::{LEASE_MICROS, LEASE_VERSIONS, SHARD_LEASE_DUE};

/// Home's runtime for one database: shard 0, the owner of `HOME` and of every global record.
pub struct Home {
    /// Home itself, for the port's calls that begin a global record ([`ShardPort::reopen`]'s fence).
    this: Weak<Home>,
    log: Arc<dyn HomeLog>,
    stream: FrameCoordinates,
    state: Mutex<HomeState>,
    /// The trim ledger that counts every frame this home appends ([`ShardPort::count_into`]): its own control frames, the
    /// endings it appends for a participant and the root group among them, and never refuses one.
    ledger: Mutex<Option<Arc<Mutex<super::TrimLedger>>>>,
    /// The number of global records committed, which a gated grant waits on.
    globals_committed: watch::Sender<u64>,
    /// Woken whenever no append is running, for home's own group that must hold the log to itself
    /// ([`Home::append_exclusive`]).
    idle: Notify,
    /// The number of frames home appended on a shard's behalf (SHARD-v1 §6.8), which an idle shard writer folds.
    pushed: watch::Sender<u64>,
}

struct HomeState {
    sequencer: Sequencer,
    /// The time of the last grant handed out: the database-wide predecessor (SHARD-v1 §5).
    previous: Option<Timestamp>,
    /// The highest keeper-witnessed commit timestamp granted or observed across shards.
    commit_ts: Timestamp,
    /// The fold metadata home keeps of its own global records: the placement map.
    meta: FoldMeta,
    /// The highest version appended to home's log, of any stream.
    appended: Version,
    /// The highest version of a frame appended to home's log, of any stream, that is more than a marker `Beacon`: a
    /// stream below it lags (V5), and its idle writer covers it with a marker ([`ShardPort::lags`]). Markers never
    /// raise it, so covering a stream asks no other stream to cover itself again.
    content: Version,
    /// The versions of the newest idle marker frames appended, those holding the `IdleMarker` section (SHARD-v1 §13 A7):
    /// no version a client sees is one.
    markers: BTreeSet<Version>,
    /// Each stream's last marker, kept however many newer markers other streams append: no stream's current marker is
    /// ever evicted.
    last_markers: BTreeMap<ShardId, Version>,
    /// The last version appended for each stream: the next frame of a stream lies above it (V1).
    streams: BTreeMap<ShardId, Version>,
    /// Versions granted and neither appended nor released, by shard.
    outstanding: BTreeMap<ShardId, BTreeSet<Version>>,
    /// Home's versions that hold a global record, or may, and have not committed: the V6 gate.
    armed: BTreeSet<Version>,
    /// The global records home began itself ([`Home::begin_global`]) and has not yet appended or released: home's
    /// writer's batches above one of them wait in `deferred`.
    begun: BTreeSet<Version>,
    /// Home's own armed frames whose append's outcome was lost, by version: each stays armed (the gate stays shut) until
    /// home reads its stream back and learns whether the frame landed ([`Home::recover_lost`], V6).
    lost_globals: BTreeMap<Version, LostGlobal>,
    /// Committed global records, in version order, until every shard has applied them.
    globals: Vec<GlobalRecord>,
    /// The highest global record each shard has applied, as its last grant ask said.
    globals_applied: BTreeMap<ShardId, Version>,
    /// Each shard's committed frames that it has not yet said it applied.
    forwarded: BTreeMap<ShardId, Vec<CommittedFrame>>,
    /// Submissions waiting for the next group.
    queue: Vec<Queued>,
    /// Home's own submissions that wait for a global record below them, in arrival order.
    deferred: Vec<Queued>,
    appending: bool,
    /// The cross-shard transactions in flight (SHARD-v1 §6).
    slots: SlotLedger,
    /// Stage 2: the version lease, and what home owes the shards that write their own logs (V7, §6.8).
    own: own::OwnStreams,
}

/// How many of the newest marker frames home remembers.
const MARKERS_KEPT: usize = 4096;

/// A restore or placement record refused because home is a participant of an open slot: it lands after the slot's
/// ending, never inside the slot ([`Home::begin_global_after_slot`]).
pub const HOME_SLOT_HELD: &str = "rtdb.shard/home-slot-held";

/// Whether `error` is [`HOME_SLOT_HELD`].
fn is_home_slot_held(error: &Anomaly) -> bool { error.code == HOME_SLOT_HELD }

fn home_slot_held() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, HOME_SLOT_HELD, "A restore or placement change waits for the ending of the open slot that holds home")
}

impl HomeState {
    /// Records that the frame of `shard`'s stream at `version` is an idle marker (SHARD-v1 §13 A7). The newest
    /// `MARKERS_KEPT` markers are kept, and each stream's last besides.
    fn mark(&mut self, shard: ShardId, version: Version) {
        self.markers.insert(version);
        while self.markers.len() > MARKERS_KEPT {
            self.markers.pop_first();
        }
        let last = self.last_markers.entry(shard).or_insert(version);
        *last = (*last).max(version);
    }

    /// Forgets home's versions that will not be appended now: the gate and the begun records no longer wait on them.
    /// Returns whether a begun record left, so that a deferred submission may go on.
    fn settle_home(&mut self, versions: impl IntoIterator<Item = Version>) -> bool {
        let begun = self.begun.len();
        for version in versions {
            self.armed.remove(&version);
            self.begun.remove(&version);
        }
        self.begun.len() != begun
    }

    /// Forgets the begun records at `versions` and leaves the gate as it is: a begun record whose append's outcome was
    /// lost no longer defers home's own batches above it, but stays armed until home learns whether it landed
    /// ([`Self::recovered_global`]). Returns whether a begun record left.
    fn settle_begun(&mut self, versions: impl IntoIterator<Item = Version>) -> bool {
        let begun = self.begun.len();
        for version in versions {
            self.begun.remove(&version);
        }
        self.begun.len() != begun
    }

    /// Folds what a frame of home's own stream changes in home's metadata once it landed: the schema admission it
    /// carries, a `Place` into the placement map, stage 2's records and the version lease, and a restore's cap into the
    /// predecessor. Returns whether it is a stage-2 record, which wakes a waiting grant.
    fn fold_home_meta(&mut self, version: Version, record: &Record, sections: &rtdb_history::Entry) -> bool {
        match admit_lazy_schemas(self.meta.clone(), sections) {
            Ok(meta) => self.meta = meta,
            Err(error) => tracing::error!(%error, "Home's log holds a schema admission its inventory refuses"),
        }
        if let Record::Shard(ShardRecord::Place { places, shard, epoch }) = record {
            match self.meta.apply(place_effect(places, *shard, *epoch, version.0)) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a Place its placement map refuses"),
            }
        }
        // Stage 2's records (SHARD-v1 §9, V7): where a shard's stream lives, and the version lease, which a waiting
        // grant asks again on.
        let mut stage_2_record = false;
        if let Record::Shard(stage_2 @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })) = record {
            match rtdb_tx::replay::stage_2_effect(stage_2, version).and_then(|effect| self.meta.apply(effect)) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a stage-2 record its placement map refuses"),
            }
            if let ShardRecord::VersionLease { through_version, through_micros } = stage_2 {
                self.own.leased(Version(*through_version), Timestamp(*through_micros));
            }
            stage_2_record = true;
        }
        if let Ok(Some(cap)) = restored_cap(sections) {
            self.previous = Some(self.previous.map_or(cap, |previous| previous.max(cap)));
        }
        stage_2_record
    }

    /// Home learned the outcome of its lost frame at `version` ([`Home::recover_lost`]): `landed` is the frame read
    /// back, or `None` where it never landed. A landed one is folded as an appended frame is and, when it ships, joins
    /// the shipped list in version order; either way the version leaves the gate (V6).
    fn recovered_global(&mut self, version: Version, landed: Option<CommittedFrame>) {
        if self.lost_globals.remove(&version).is_none() {
            return;
        }
        if let Some(frame) = landed {
            self.fold_home_meta(version, &frame.record, &frame.sections);
            if ships_to_shards(&frame.record, &frame.sections) && !self.globals.iter().any(|global| global.version == version) {
                let at = self.globals.partition_point(|global| global.version < version);
                self.globals.insert(at, GlobalRecord { version, record: frame.record, sections: frame.sections });
            }
        }
        self.settle_home([version]);
    }

    /// Records that `shard`'s stream holds a frame at `version`: that version is written, and every lower version the
    /// shard was granted and left unwritten is a hole, since home appends a stream's frames only above its last (V1).
    /// A submission whose outcome its shard did not learn keeps its versions outstanding until then, or until a fence.
    /// Returns whether a begun record of home's left, so that a deferred submission may go on.
    fn passed(&mut self, shard: ShardId, version: Version) -> bool {
        let Some(outstanding) = self.outstanding.get_mut(&shard) else { return false };
        let above = outstanding.split_off(&Version(version.0.saturating_add(1)));
        let holes = std::mem::replace(outstanding, above);
        shard == ShardId::HOME && self.settle_home(holes.into_iter().filter(|hole| *hole < version))
    }

    /// Moves every deferred submission back to the head of the queue, to be checked again by the next group.
    fn requeue_deferred(&mut self) {
        if !self.deferred.is_empty() {
            let queued = std::mem::take(&mut self.queue);
            self.queue = std::mem::take(&mut self.deferred);
            self.queue.extend(queued);
        }
    }
}

/// A frame of home's own stream that may gate and whose append's outcome was lost: where home reads it back from.
struct LostGlobal {
    /// The head of home's stream before the group that held the frame: the read back starts above it.
    after: Version,
}

struct Queued {
    batch: FrameBatch,
    reply: oneshot::Sender<Result<Option<Bound>>>,
    /// Home appends the batch on its shard's behalf (SHARD-v1 §6.8): a cross-shard Slot or its ending.
    on_behalf: bool,
}

/// A global record home began and has not yet appended: until [`PendingGlobal::commit`] or a drop, no grant to
/// another shard passes its version (V6).
pub struct PendingGlobal {
    home: Arc<Home>,
    version: Version,
    record: Option<Record>,
    sections: rtdb_history::Entry,
}

impl PendingGlobal {
    pub fn version(&self) -> Version { self.version }

    /// Appends the record at its version and ships it to every shard with their next grant.
    pub async fn commit(mut self) -> Result<Bound> {
        let record = self.record.take().ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A global record commits once"))?;
        let sections = std::mem::take(&mut self.sections);
        let epoch = self.home.home_epoch();
        let batch = FrameBatch { terms: Default::default(),
            shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch,
            frames: vec![super::port::ShardFrame { version: self.version, record, sections }], released: Vec::new(),
        };
        self.home.submit(batch).await?
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A global record's submission appends it"))
    }
}

impl Drop for PendingGlobal {
    fn drop(&mut self) {
        if self.record.is_some() {
            self.home.release(ShardId::HOME, &[self.version]);
        }
    }
}

/// Where a new or reseated home resumes over a log that already holds frames (SHARD-v1 §5 "After home failover", §9
/// "Home dies", V1, V6): above the maximum `(v, t)` the log holds, each stream after its last version, and with the
/// global records of home's stream that a shard may not have applied yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HomeResume {
    /// The highest version the log holds, of any stream.
    pub last: Version,
    /// The highest system time a transaction of the log took, of any stream: every later grant's time lies above it.
    pub last_time: Option<Timestamp>,
    /// The highest keeper-witnessed commit timestamp a transaction of the log recorded.
    pub last_commit_ts: Timestamp,
    /// The last version each stream holds; a stream it does not name holds none.
    pub streams: BTreeMap<ShardId, Version>,
    /// The committed global records of home's stream, in version order, which home ships to every shard whose
    /// `globals_through` lies below them.
    pub globals: Vec<GlobalRecord>,
    /// The highest home epoch a shard frame of the log names, 0 for none: a resuming home runs under a later one, or
    /// this one where the same seat resumes.
    pub home_epoch: u64,
    /// The cross-shard transactions the log leaves open, each decided and its endings owed (SHARD-v1 §6.6).
    pub(super) slots: SlotLedger,
}

impl HomeResume {
    /// A home over a log that holds nothing above `last`, whose last transaction took `last_time`.
    pub fn after(last: Version, last_time: Option<Timestamp>) -> Self {
        Self {
            last, last_time, last_commit_ts: Timestamp::MIN, streams: BTreeMap::new(), globals: Vec::new(), home_epoch: 0,
            slots: SlotLedger::default(),
        }
    }

    /// Where a home over `frames`, every frame of its log at its log position, resumes, and the placement map their
    /// `Place` records leave over `meta`, applied in version order.
    pub fn of_frames(frames: &[(Lsn, LoggedFrame)], meta: FoldMeta) -> Result<(Self, FoldMeta)> {
        let mut resume = Self::after(Version(0), None);
        let mut home_frames = Vec::new();
        let mut cross = Vec::new();
        for (lsn, frame) in frames {
            let version = frame.version(*lsn)?;
            resume.last = resume.last.max(version);
            let shard = super::stream_shard(frame.coordinates.stream);
            if let FrameStream::Shard { home_epoch, .. } = frame.coordinates.stream {
                resume.home_epoch = resume.home_epoch.max(home_epoch);
            }
            let head = resume.streams.entry(shard).or_insert(version);
            *head = (*head).max(version);
            resume.observe(&frame.record, &frame.sections)?;
            if let Record::Shard(ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. }) = &frame.record {
                cross.push((version, shard, frame.record.clone()));
            }
            if shard == ShardId::HOME {
                home_frames.push((version, frame.record.clone(), frame.sections.clone()));
            }
        }
        home_frames.sort_by_key(|(version, ..)| *version);
        let mut meta = meta;
        for (version, record, sections) in &home_frames {
            meta = admit_lazy_schemas(meta, sections)?;
            match record {
                Record::Shard(ShardRecord::Place { places, shard, epoch }) => {
                    meta = meta.apply(place_effect(places, *shard, *epoch, version.0))?;
                }
                Record::Shard(stage_2 @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })) => {
                    meta = meta.apply(rtdb_tx::replay::stage_2_effect(stage_2, *version)?)?;
                }
                _ => {}
            }
        }
        for (version, record, sections) in &home_frames {
            if ships_to_shards(record, sections) {
                resume.globals.push(GlobalRecord { version: *version, record: record.clone(), sections: sections.clone() });
            }
        }
        cross.sort_by_key(|(version, ..)| *version);
        resume.slots = SlotLedger::resumed(&cross);
        Ok((resume, meta))
    }

    /// Raises `last_time` and `last_commit_ts` to the timestamps `record` / `sections` took, where it is a
    /// transaction, share, or restore cap.
    fn observe(&mut self, record: &Record, sections: &rtdb_history::Entry) -> Result<()> {
        // Stage 2: a merged shard's frames lie in its own log, copied into the `Adopted` that took them back (SHARD-v1
        // §8 step 2), so the time they took is read from the copies: home resumes above a merged shard's last frame.
        if let Record::Shard(ShardRecord::Adopted { tail: AdoptedTail::Copied(copied), .. }) = record {
            for bytes in copied {
                let (_, copied_record, copied_sections) = rtdb_tx::log_entry::decode_copied(bytes)?;
                self.observe(&copied_record, &copied_sections)?;
            }
        }
        if let Some(cap) = restored_cap(sections)? {
            self.last_time = Some(self.last_time.map_or(cap, |last| last.max(cap)));
            return Ok(());
        }
        // A transaction is its entry's `TxBatch` section (Pass B); a cross-shard share is an `Apply`'s.
        let tx = match (rtdb_tx::transact::TransactionRecord::from_entry(sections)?, record) {
            (Some(rtdb_tx::transact::TransactionRecord::Tx(tx)), _) => Some(tx),
            (None, Record::Shard(ShardRecord::Apply { share, .. })) => match rtdb_tx::log_entry::share_transaction(share)? {
                rtdb_tx::transact::TransactionRecord::Tx(tx) => Some(tx),
            },
            _ => None,
        };
        if let Some(tx) = tx {
            let time = tx.receipt().system_time;
            self.last_time = Some(self.last_time.map_or(time, |last| last.max(time)));
            self.last_commit_ts = self.last_commit_ts.max(tx.commit_ts());
        }
        Ok(())
    }
}

/// `meta` with the schema admission `sections` carry folded in, as a replay folds it; `meta` itself where they carry none.
fn admit_lazy_schemas(meta: FoldMeta, sections: &rtdb_history::Entry) -> Result<FoldMeta> {
    match sections.decode_section::<rtdb_history::admission::SchemaAdmitted>()? {
        Some(admission) => meta.admit_schemas(admission, &rtdb_fold_persisted::catalog::roots::host_inventory()),
        None => Ok(meta),
    }
}

/// `sections` with the chain of the `RootPublish` it carries set to `sealed`, as home seals a closing root; any other
/// entry is kept as it is.
fn sealed_root(sections: rtdb_history::Entry, sealed: [u8; 32]) -> Result<rtdb_history::Entry> {
    match sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>()? {
        Some(rtdb_fold_persisted::sections::RootPublish(mut publish)) => {
            publish.chain = sealed;
            rtdb_history::Entry::single(&rtdb_fold_persisted::sections::RootPublish(publish))
        }
        None => Ok(sections),
    }
}

/// Decodes the restore timestamp cap from a Pass B `Restored` section, if present.
pub(super) fn restored_cap(sections: &rtdb_history::Entry) -> Result<Option<Timestamp>> {
    let Some(section) = sections.section(<rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME) else {
        return Ok(None);
    };
    let restored: rtdb_history::lineage::Restored = section.decode()?;
    Ok(Some(Timestamp(restored.cap)))
}

/// Whether home's record `record` / `sections` is one every shard folds (V6): a record that gates other shards' grants
/// ([`rtdb_tx::log_entry::gates_shard_grants`]), a transaction a shard's replay folds without its gating a grant, such
/// as a retention-only one ([`rtdb_tx::log_entry::folds_on_shards`]), so a live shard folds exactly what its replay
/// folds, or one of stage 2's `Prepare`, `Stream` and `VersionLease`, which every replay of home's log folds into the
/// placement map, whatever its scope (SHARD-v1 §9, V7), so a writer's root names the map a replay of it rebuilds.
pub(super) fn ships_to_shards(record: &Record, sections: &rtdb_history::Entry) -> bool {
    if matches!(record, Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })) {
        return true;
    }
    let entry = rtdb_log::segment_log::Entry {
        epoch: WriterEpoch(1),
        record: record.clone(),
        fork: None,
        sections: sections.clone(),
        witnessed: Vec::new(),
        coordinates: FrameCoordinates::default(),
    };
    rtdb_tx::log_entry::gates_shard_grants(&entry).unwrap_or(true) || rtdb_tx::log_entry::folds_on_shards(&entry).unwrap_or(true)
}

/// Whether a frame of `record` and `sections` on home's log is one of home's control frames, which the trim ledger
/// counts and never refuses ([`super::TrimLedger::control_appended`]): a shard record, or one that ships to the shards.
/// The count at the append ([`Home::count_appended`]) and the trim gate's reading of a batch ([`super::flush::is_control_batch`])
/// are this one definition.
pub(super) fn is_control_frame(record: &Record, sections: &rtdb_history::Entry) -> bool {
    matches!(record, Record::Shard(_)) || ships_to_shards(record, sections)
}

impl Home {
    /// Home over `log` under the writer epoch `home_epoch`, after the version `last` its log already holds, with the
    /// fold metadata `meta` of its head (its placement map) and its stream map `stream`: a home whose log holds no frame
    /// of another stream and no transaction above `last`.
    pub fn new(log: Arc<dyn HomeLog>, stream: FrameCoordinates, home_epoch: WriterEpoch, last: Version, meta: FoldMeta) -> Arc<Self> {
        Self::open(log, stream, home_epoch, meta, HomeResume::after(last, None))
    }

    /// A new or reseated home over a log that already holds frames (SHARD-v1 §9 "Home dies", stage 1): its sequencer
    /// resumes above the maximum `(v, t)` of `resume`, each stream after its last version, and it ships `resume`'s
    /// global records to every shard that has not applied them. `home_epoch` must be at least every home epoch the log
    /// names, and above them for a home that takes over from another, so that every grant and frame of the old home is
    /// refused (V9); [`HomeResume::home_epoch`] is the highest the log names.
    pub fn resuming(log: Arc<dyn HomeLog>, stream: FrameCoordinates, home_epoch: WriterEpoch, meta: FoldMeta, resume: HomeResume) -> Result<Arc<Self>> {
        if home_epoch.0 < resume.home_epoch {
            return Err(Anomaly::fault("rtdb/transaction-order", format!(
                "Home resumes under home epoch {}, below the home epoch {} its log names", home_epoch.0, resume.home_epoch,
            )));
        }
        Ok(Self::open(log, stream, home_epoch, meta, resume))
    }

    fn open(log: Arc<dyn HomeLog>, stream: FrameCoordinates, home_epoch: WriterEpoch, meta: FoldMeta, resume: HomeResume) -> Arc<Self> {
        let HomeResume { last, last_time, last_commit_ts, streams, globals, slots, .. } = resume;
        // V7: a home over a log that holds a version lease resumes above both its bounds, since a shard writing its own
        // log may hold any version and time below them, and takes no such shard as complete through the old lease
        // until its stream holds a frame above it. It writes a lease of its own before granting any such shard.
        let lease = meta.shard_placement().lease();
        let last = lease.map_or(last, |lease| last.max(Version(lease.through_version)));
        let last_time = match lease {
            Some(lease) => Some(last_time.map_or(Timestamp(lease.through_micros), |time| time.max(Timestamp(lease.through_micros)))),
            None => last_time,
        };
        let commit_ts = meta.census_fold().moment_time().max(last_commit_ts);
        let unknown_through = match lease {
            Some(lease) => meta.shard_placement().own_streams().map(|(shard, _)| (shard, Version(lease.through_version))).collect(),
            None => BTreeMap::new(),
        };
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            log,
            stream,
            state: Mutex::new(HomeState {
                sequencer: Sequencer::home(home_epoch, last),
                previous: last_time,
                commit_ts,
                meta,
                appended: last,
                content: last,
                markers: BTreeSet::new(),
                last_markers: BTreeMap::new(),
                streams,
                outstanding: BTreeMap::new(),
                armed: BTreeSet::new(),
                begun: BTreeSet::new(),
                lost_globals: BTreeMap::new(),
                globals,
                globals_applied: BTreeMap::new(),
                forwarded: BTreeMap::new(),
                queue: Vec::new(),
                deferred: Vec::new(),
                appending: false,
                slots,
                own: own::OwnStreams { unknown_through, ..Default::default() },
            }),
            ledger: Mutex::new(None),
            globals_committed: watch::channel(0).0,
            idle: Notify::new(),
            pushed: watch::channel(0).0,
        })
    }

    pub fn home_epoch(&self) -> WriterEpoch { self.lock().sequencer.home_epoch() }

    /// Raises the database-wide predecessor to `time`, a time a stream of the log took that home's own state did not
    /// see: every later grant's time lies above it (V1, SHARD-v1 §5). A shard opened from its root after home resumed
    /// reports its own last time here.
    pub fn raise_time(&self, time: Timestamp) {
        let mut state = self.lock();
        state.previous = Some(state.previous.map_or(time, |previous| previous.max(time)));
    }

    /// Raises the database-wide keeper-witnessed commit timestamp floor so every later grant is at or above `time`.
    pub fn raise_commit_ts(&self, time: Timestamp) {
        let mut state = self.lock();
        state.commit_ts = state.commit_ts.max(time);
    }

    /// Reads the database's durable census read fence from home's log.
    pub(super) async fn census_fence(&self) -> Result<Option<Timestamp>> {
        self.log.census_fence().await
    }

    /// The placement map as of home's committed global records.
    pub fn placement(&self) -> ShardPlacement { self.lock().meta.shard_placement().clone() }

    /// The shard that owns `place` and its epoch: the edge routes by it (SHARD-v1 §3 step 1).
    pub fn route(&self, place: Place) -> PlaceOwner { self.lock().meta.shard_placement().owner(place) }

    /// The last version appended for `shard`'s stream.
    pub fn stream_head(&self, shard: ShardId) -> Option<Version> { self.lock().streams.get(&shard).copied() }

    /// Takes the next version for a global record of home's own stream, and gates every other shard's grants on it
    /// until it commits.
    pub fn begin_global(self: &Arc<Self>, record: Record) -> Result<PendingGlobal> {
        self.begin_record(record, rtdb_history::Entry::default(), true, true)
    }

    /// Takes the next version for a Pass B section entry on home's own stream, and gates every other shard's grants on
    /// it until it commits.
    pub fn begin_global_sections(self: &Arc<Self>, sections: rtdb_history::Entry) -> Result<PendingGlobal> {
        self.begin_record(Record::Beacon, sections, true, true)
    }

    /// [`Self::begin_global_sections`], waiting while home is a participant of an open slot when `sections` carry a
    /// `Restored` (SHARD-v1 §6: no version above an open slot until its ending lands, as every other shard waits).
    pub async fn begin_global_after_slot(self: &Arc<Self>, sections: rtdb_history::Entry) -> Result<PendingGlobal> {
        self.begin_waiting(Record::Beacon, sections, true, true).await
    }

    /// Takes the next version for `record` / `sections` as [`Self::begin_record`] does, waiting for the ending of an
    /// open slot that holds home where the record is refused for it: the slot's landing wakes the wait.
    async fn begin_waiting(self: &Arc<Self>, record: Record, sections: rtdb_history::Entry, gate: bool, after_slot: bool) -> Result<PendingGlobal> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            match self.begin_record(record.clone(), sections.clone(), gate, after_slot) {
                Err(error) if is_home_slot_held(&error) => {
                    if committed.changed().await.is_err() {
                        return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a restore or placement waited on a slot"));
                    }
                }
                begun => return begun,
            }
        }
    }

    /// Takes the next version for `record` / `sections`, a frame of home's own stream; a global record of the visible
    /// class (`gate`) gates every other shard's grants until it commits, and any other, such as a `VersionLease`, gates
    /// none.
    ///
    /// A `Restored` section or a `Place` changes what a slot's `Apply` at `v` would fold its effects against, so with
    /// `after_slot` it lands only once no open slot holds home (`SlotLedger::holds`): it is refused [`HOME_SLOT_HELD`]
    /// until then. Census sections, markers and a `RootPublish` change no fold state and take their version at once.
    fn begin_record(
        self: &Arc<Self>, record: Record, sections: rtdb_history::Entry, gate: bool, after_slot: bool,
    ) -> Result<PendingGlobal> {
        debug_assert!(sections.is_empty() || record == Record::Beacon, "a frame carries a record or sections, never both");
        let mut state = self.lock();
        if after_slot && matches!(record, Record::Shard(ShardRecord::Place { .. })) && state.slots.holds(ShardId::HOME) {
            return Err(home_slot_held());
        }
        if after_slot && restored_cap(&sections)?.is_some() && state.slots.holds(ShardId::HOME) {
            return Err(home_slot_held());
        }
        let epoch = state.sequencer.home_epoch();
        let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
        let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        // A control record takes a version but no time (SHARD-v1 §5).
        let version = self.take(&mut state, seat, GlobalGate::Owner, &ask, false)?[0].version;
        if gate {
            state.armed.insert(version);
        }
        state.begun.insert(version);
        Ok(PendingGlobal { home: Arc::clone(self), version, record: Some(record), sections })
    }

    /// Gives `places` to `shard` under `epoch` with a global `Place` record (SHARD-v1 §9 step 3). The first `Place` of a
    /// database, the one that first runs a shard, is preceded by the admission of the lazy schema families
    /// ([`Self::admit_shard_schemas`]), so a database that never places keeps its bytes.
    ///
    /// A `Place` waits while home is a participant of an open slot, until its ending lands: the slot's `Apply` at `v`
    /// folds effects decided against the placement the slot began under.
    pub async fn place(self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64) -> Result<Bound> {
        self.place_record(places, shard, epoch, true).await
    }

    async fn place_record(self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64, after_slot: bool) -> Result<Bound> {
        self.admit_shard_schemas().await?;
        self.begin_waiting(Record::Shard(ShardRecord::Place { places, shard, epoch }), rtdb_history::Entry::default(), true, after_slot).await?.commit().await
    }

    /// Appends the `SchemaAdmitted` of the lazy families this build writes ( `rtdb.fold.IdleMarker`) the first time the
    /// database runs a shard, before any marker can be written, and never again: home's metadata holds the admission
    /// from its landing on, and from a resume's frames. A database of one stream never places, so never admits it.
    async fn admit_shard_schemas(self: &Arc<Self>) -> Result<()> {
        let admission = {
            let state = self.lock();
            state.meta.admitted_schemas().lazy_admissions(&rtdb_fold_persisted::catalog::roots::host_inventory())?
        };
        let Some(admission) = admission else { return Ok(()) };
        let sections = rtdb_history::Entry::new(vec![rtdb_format::schema::Framed::encode(&admission)?.into_untyped()])?;
        self.begin_record(Record::Beacon, sections, false, false)?.commit().await.map(drop)
    }

    /// Fences `shard` after its writer died (SHARD-v1 §9, stage 1): a unilateral `Place` of every place it owns to the
    /// same shard under `epoch + 1`. From its commit home refuses the old epoch's frames, and the old epoch's unwritten
    /// versions are holes. Returns the new epoch.
    pub async fn fence(self: &Arc<Self>, shard: ShardId) -> Result<u64> {
        let (places, epoch) = {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            let epoch = placement.epoch(shard).filter(|_| shard != ShardId::HOME)
                .ok_or_else(|| Anomaly::incorrect(rtdb_fold_persisted::history::PLACEMENT_INVALID, "Only a placed shard other than home is fenced"))?;
            (placement.ranges_of(shard), epoch)
        };
        let next = epoch.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A shard's epoch is exhausted"))?;
        let places = places.iter().map(place_range).collect();
        // Not held behind a slot: a slot its dead coordinator never settled is voided by this very fence
        // ([`Self::install_end`]), and the fence moves no place, only the epoch.
        let fenced = self.place_record(places, shard, next, false).await?;
        // Every version granted to the old epoch is below the fence, since the gate held the shard's grants while the
        // `Place` was in flight: each is a hole now, which completeness no longer waits for (V5).
        if let Some(outstanding) = self.lock().outstanding.get_mut(&shard) {
            outstanding.retain(|version| *version > fenced.through);
        }
        self.install_end(shard, next).await?;
        Ok(next)
    }

    /// The installed end of `coordinator`'s epochs below `epoch` (SHARD-v1 §6.6, O-M2, stage 1), once home's `Place`
    /// that bumped them is in the log: no `Settle` of theirs lands after it, so a `Settle` the log holds before it
    /// commits its slot, read back from the log where an append's outcome was lost, and every other slot they
    /// coordinate is voided. Each participant's ending is then owed.
    async fn install_end(self: &Arc<Self>, coordinator: ShardId, epoch: u64) -> Result<()> {
        let undecided = self.lock().slots.undecided_of(coordinator);
        if let Some(first) = undecided {
            // Stage 2: the coordinator's own log, whose end its failover fixed (§6.6, the successor's segment end).
            match self.stream_log(coordinator).stream_end(coordinator, Version(first.0.saturating_sub(1))).await {
                Ok(frames) => {
                    let mut state = self.lock();
                    for frame in frames.iter().filter(|frame| matches!(frame.record, Record::Shard(ShardRecord::Settle { .. }))) {
                        state.slots.landed(coordinator, &frame.record);
                    }
                }
                // A log that reads no stream back loses no append's outcome to read: what home holds is the log.
                Err(error) if error.code == super::SHARD_UNSUPPORTED => {}
                Err(error) => return Err(error),
            }
        }
        let lead = {
            let mut state = self.lock();
            state.slots.installed(coordinator, epoch);
            self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if lead {
            self.lead().await;
        }
        Ok(())
    }

    /// Appends a marker frame on home's own stream, with the log to itself, and returns where it landed: a `Beacon` holding
    /// the `IdleMarker` section, which folds no row, takes no time and is no version a client sees. Home is the one
    /// appender of its log, so once a later append of its own commits, an earlier one whose outcome was lost has landed
    /// or never will: the marker settles home's end. Its two callers are [`Self::recover_lost`] and home's reopen of its
    /// own writer ([`ShardPort::reopen`]), and no other path of home writes the section.
    pub(super) async fn append_marker(self: &Arc<Self>) -> Result<Bound> {
        self.append_exclusive(1, None, |_| async { Ok((vec![rtdb_fold_persisted::sections::idle_marker()], ())) }).await.map(|(bound, (), _)| bound)
    }

    /// Recovers the endings whose append's outcome home lost (SHARD-v1 §6.3 step 6, §6.6), as a shard writer recovers a
    /// lost append ([`ShardPort::reopen`]), without waiting for a reseat. Home is the one appender of its log, so once a
    /// later append of its own commits, the lost one has landed or never will: home appends an idle marker ([`Self::append_marker`]) on its own
    /// stream, which folds no row and takes no time, then reads each participant's stream back above its head before
    /// the lost append. An ending found there ends its slot on that participant, and the participant folds it; one not
    /// found is owed again at a fresh version. A participant whose ending is lost takes no version meanwhile, so nothing
    /// of its stream lands between. A failure leaves the endings lost: the next lost append, or a reseat, retries.
    pub(super) async fn recover_lost(self: Arc<Self>) {
        let nothing_lost = {
            let state = self.lock();
            state.slots.lost().is_empty() && state.lost_globals.is_empty()
        };
        if nothing_lost {
            return;
        }
        if let Err(error) = self.append_marker().await {
            tracing::warn!(%error, "Home could not settle its log's end after losing a cross-shard ending's append");
            return;
        }
        let mut pushed = false;
        let lost = self.lock().slots.lost();
        for (shard, slot, after) in lost {
            let read = self.log.stream_end(shard, after).await;
            let mut state = self.lock();
            match read {
                Ok(frames) => {
                    let ended = frames.into_iter().find(|frame| matches!(&frame.record,
                        Record::Shard(ShardRecord::Apply { slot: at, .. } | ShardRecord::Void { slot: at }) if *at == slot.0));
                    match ended {
                        Some(frame) => {
                            state.slots.landed(shard, &frame.record);
                            let head = state.streams.entry(shard).or_insert(frame.version);
                            *head = (*head).max(frame.version);
                            state.forwarded.entry(shard).or_default().push(frame);
                            pushed = true;
                        }
                        None => state.slots.not_landed(shard, slot),
                    }
                }
                // A log that reads no stream back holds only what its appends answered: the lost one did not land.
                Err(error) if error.code == super::SHARD_UNSUPPORTED => state.slots.not_landed(shard, slot),
                Err(error) => tracing::warn!(%error, shard = shard.0, "Home could not read back a participant's lost ending"),
            }
        }
        // V6: home's own frames that may gate, whose append's outcome was lost, are read back the same way: one found is
        // folded and shipped, one not found never landed, and either leaves the gate.
        let lost_globals: Vec<(Version, Version)> = self.lock().lost_globals.iter().map(|(version, lost)| (*version, lost.after)).collect();
        for (version, after) in lost_globals {
            let read = self.log.stream_end(ShardId::HOME, after).await;
            let mut state = self.lock();
            match read {
                Ok(frames) => state.recovered_global(version, frames.into_iter().find(|frame| frame.version == version)),
                // A log that reads no stream back holds only what its appends answered: the lost one did not land.
                Err(error) if error.code == super::SHARD_UNSUPPORTED => state.recovered_global(version, None),
                Err(error) => tracing::warn!(%error, version = version.0, "Home could not read back its own lost global record"),
            }
        }
        let lead = {
            let mut state = self.lock();
            self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if pushed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if lead {
            self.lead().await;
        }
    }

    /// Appends `count` records of home's own stream as one group with the log to itself (SHARD-v1 §8 "Flush"): once no
    /// append runs and no global record home began is in flight, home takes `count` versions, which take no time, and
    /// the log positions they will land at, consecutive from the log's next; `build` makes the records from those
    /// `(version, log position)` slots, and they are appended alone, so nothing of another stream lies between them.
    /// Home's root publication needs that: its `RootPublish` names the log position of the record before it, which a
    /// group shared with other shards would not fix. Every other submission waits behind it and is drained after.
    /// Returns where the group landed, and what `build` returned beside the records.
    ///
    /// With `chain`, `(chain, from)`, the chain of the newest root and the log position after the record it covers, a
    /// group closing with a `RootPublish` appends it on its own once the records before it are durable, carrying
    /// `chain` linked over every frame from `from` through the record it covers, as today's flush links it
    /// (`FlushRead::chain_at`); the chain sealed is returned. Without one, the records' chains are appended as built.
    pub async fn append_exclusive<T, F, Fut>(
        self: &Arc<Self>, count: usize, chain: Option<([u8; 32], Lsn)>, build: F,
    ) -> Result<(Bound, T, Option<[u8; 32]>)>
    where
        F: FnOnce(Vec<(Version, Lsn)>) -> Fut,
        Fut: Future<Output = Result<(Vec<rtdb_history::Entry>, T)>>,
    {
        if count == 0 {
            return Err(Anomaly::fault("rtdb/transaction-order", "Home appends no empty group"));
        }
        if count as u64 > super::flush::MAX_GROUP_FRAMES {
            return Err(Anomaly::fault("rtdb/transaction-order", "Home's exclusive group holds more frames than a group may"));
        }
        let (versions, first) = loop {
            let mut idle = std::pin::pin!(self.idle.notified());
            idle.as_mut().enable();
            {
                let mut state = self.lock();
                if !state.appending && state.begun.is_empty() {
                    state.appending = true;
                    let epoch = state.sequencer.home_epoch();
                    let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
                    let floor = state.previous.unwrap_or(Timestamp::MIN);
                    let asks = vec![GrantRequest::observed(floor, false); count];
                    match self.take(&mut state, seat, GlobalGate::Owner, &asks, false) {
                        Ok(grants) => break (grants.iter().map(|grant| grant.version).collect::<Vec<_>>(), self.log.next()),
                        Err(error) => {
                            state.appending = false;
                            self.idle.notify_waiters();
                            return Err(error);
                        }
                    }
                }
            }
            idle.await;
        };
        let slots: Vec<(Version, Lsn)> = versions.iter().enumerate().map(|(offset, version)| (*version, Lsn(first.0 + offset as u64))).collect();
        let built = build(slots.clone()).await;
        let appended = match built {
            Ok((mut records, value)) if records.len() == count => {
                let epoch = self.home_epoch();
                let batch = FrameBatch { terms: Default::default(), shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch, frames: Vec::new(), released: Vec::new() };
                // Each entry is a frame of section families (Pass B); an empty one is a `Beacon`.
                let logged = slots.iter().zip(records.iter()).map(|((version, at), sections)| {
                    coordinates(&batch, *version, *at).map(|coordinates| LoggedFrame::sections(coordinates, sections.clone()))
                }).collect::<Result<Vec<_>>>();
                match logged {
                    Ok(logged) => match self.append_rooted(logged, chain).await {
                        Ok((appended, Some(sealed))) => match records.pop().map(|last| sealed_root(last, sealed)).transpose() {
                            Ok(last) => {
                                records.extend(last);
                                Ok((appended, records, value, Some(sealed)))
                            }
                            Err(error) => Err(error),
                        },
                        Ok((appended, None)) => Ok((appended, records, value, None)),
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                }
            }
            Ok(_) => Err(Anomaly::fault("rtdb/transaction-order", "Home's exclusive group builds one record per slot")),
            Err(error) => {
                // Nothing was appended: every version is a hole.
                self.release(ShardId::HOME, &versions);
                self.lead().await;
                return Err(error);
            }
        };
        let result = {
            let mut state = self.lock();
            let last = versions[count - 1];
            state.appended = state.appended.max(last);
            let stream = state.streams.entry(ShardId::HOME).or_insert(last);
            *stream = (*stream).max(last);
            if let Some(outstanding) = state.outstanding.get_mut(&ShardId::HOME) {
                for version in &versions {
                    outstanding.remove(version);
                }
            }
            if let Ok((_, records, _, _)) = &appended {
                // A marker names no version a client sees, and raises no content, as one a stream appends.
                for (at, sections) in versions.iter().zip(records) {
                    if rtdb_fold_persisted::sections::is_idle_marker(&Record::Beacon, sections) {
                        state.mark(ShardId::HOME, *at);
                    }
                }
            }
            if appended.is_ok() {
                // No begun record is in flight while the group holds the log, so none resumes here.
                let armed = state.armed.len();
                state.passed(ShardId::HOME, last);
                if state.armed.len() != armed {
                    self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                }
            }
            match appended {
                Ok((HomeAppended { seal, upper }, records, value, sealed)) => {
                    self.count_appended(slots.iter().zip(records.iter()).map(|((_, lsn), sections)| {
                        (ShardId::HOME, lsn.0, super::flush::frame_bytes(&Record::Beacon, sections), true)
                    }));
                    for ((version, lsn), sections) in slots.iter().zip(records) {
                        state.forwarded.entry(ShardId::HOME).or_default()
                            .push(CommittedFrame { version: *version, lsn: *lsn, record: Record::Beacon, sections });
                    }
                    Ok((Bound { lsn: slots[count - 1].1, seal, through: last, upper }, value, sealed))
                }
                // Any of the group may be appended: home's stream goes on above its versions.
                Err(error) => Err(error),
            }
        };
        // Drains what queued meanwhile, and leaves the log idle.
        self.lead().await;
        result
    }

    /// The newest keeper-witnessed lower bound a frame of home's log carries ([`ShardPort::carried_witness`]).
    pub(crate) fn carried_witness(&self) -> Option<Timestamp> { self.log.carried_witness() }

    /// The newest lower bound the next frame home appends carries. Read inside [`Self::append_exclusive`]'s build, with the
    /// log to the group, it is what the group's first frame carries.
    pub(crate) fn pending_witness(&self) -> Option<Timestamp> { self.log.pending_witness() }

    /// Appends `logged`, home's exclusive group. With `chain`, a closing `RootPublish` that covers the record right
    /// before it is appended alone after the rest, its chain linked through that record; the group holds the log, so
    /// nothing lands between the two appends. Returns the last append's commit and the chain sealed.
    async fn append_rooted(
        &self, mut logged: Vec<LoggedFrame>, chain: Option<([u8; 32], Lsn)>,
    ) -> Result<(HomeAppended, Option<[u8; 32]>)> {
        // A `RootPublish` is a catalog section (Pass B).
        let closes = logged.len() > 1
            && logged.last().is_some_and(|frame| frame.sections.section(<rtdb_fold_persisted::sections::RootPublish as rtdb_format::schema::Schema>::NAME).is_some());
        let (Some((seed, from)), true) = (chain, closes) else {
            return self.log.append(logged).await.map(|appended| (appended, None));
        };
        let Some(mut root) = logged.pop() else { unreachable!("a closing RootPublish") };
        let Some(rtdb_fold_persisted::sections::RootPublish(publish)) = root.sections.decode_section()? else {
            unreachable!("a closing RootPublish")
        };
        let at = self.log.next().0 + logged.len() as u64;
        if publish.through.0.checked_add(1) != Some(at) || from.0 > at {
            return Err(Anomaly::fault("rtdb/flush-chain", "Home's RootPublish covers another record than the one before it"));
        }
        self.log.append(logged).await?;
        let sealed = self.log.chain(seed, from, Lsn(publish.through.0)).await?;
        root.sections = sealed_root(std::mem::take(&mut root.sections), sealed)?;
        let appended = self.log.append(vec![root]).await?;
        Ok((appended, Some(sealed)))
    }

    /// Whether `shard` is complete through `v` (V5): no version at or below `v` it was granted is still unwritten and
    /// unreleased, so every frame it will write at or below `v` is in home's log.
    pub fn complete_through(&self, shard: ShardId, v: Version) -> bool {
        let state = self.lock();
        !state.outstanding.get(&shard).is_some_and(|outstanding| outstanding.range(..=v).next().is_some())
            && !state.slots.open_through(shard, v)
            && !Self::below_lost_lease(&state, shard, v)
            && !state.own.lost_through(shard, v)
    }

    /// V7: whether home took over from a home whose lease may have granted `shard`, a shard writing its own log, a
    /// version at or below `v` its stream does not show yet: until the shard's beacon, or any frame above the old
    /// lease, lands, home cannot tell a hole from a frame still to land.
    fn below_lost_lease(state: &HomeState, shard: ShardId, v: Version) -> bool {
        state.own.unknown_through.get(&shard).is_some_and(|floor| v <= *floor)
            && !state.streams.get(&shard).is_some_and(|head| *head >= v)
    }

    /// What a shard writer watches to fold the frames home appended on its stream on its behalf while it is idle
    /// (SHARD-v1 §6.8).
    pub(crate) fn pushed(&self) -> watch::Receiver<u64> { self.pushed.subscribe() }

    /// The frames home owes participants of the cross-shard transactions in flight (SHARD-v1 §6.8), each queued once it
    /// is due: a participant's `Slot` once no lower version of its stream is outstanding (V1), and its ending once its
    /// stream has nothing outstanding, its lower slots have ended on it, and, for a shard other than home, no global
    /// record of the visible class is uncommitted (V6), at a fresh version that takes no time. Returns whether one was
    /// queued; a caller outside the leader then leads.
    fn queue_due(&self, state: &mut HomeState) -> bool {
        let mut queued = false;
        let mut mailed = false;
        for behalf in state.slots.take_waiting() {
            match self.behalf_batch(state, behalf) {
                // Stage 2: the participant's log is its own, which only its writer appends; its port delivers it.
                Ok(Some(batch)) if state.meta.shard_placement().stream_of(batch.shard).is_some() => {
                    state.own.mail.entry(batch.shard).or_default().push(batch);
                    mailed = true;
                }
                Ok(Some(batch)) => {
                    let (reply, _) = oneshot::channel();
                    state.queue.push(Queued { batch, reply, on_behalf: true });
                    queued = true;
                }
                Ok(None) => state.slots.owe(behalf),
                // V7: the participant's ending waits for the lease, whose landing owes it again.
                Err(error) if own::is_lease_due(&error) => state.slots.owe(behalf),
                Err(error) => {
                    tracing::error!(%error, shard = behalf.shard().0, "Home could not build a frame it owes a cross-shard participant");
                    state.slots.owe(behalf);
                }
            }
        }
        if mailed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        queued
    }

    /// The batch of `behalf` if it is due now, under its shard's current epoch.
    fn behalf_batch(&self, state: &mut HomeState, behalf: Behalf) -> Result<Option<FrameBatch>> {
        let shard = behalf.shard();
        let home_epoch = state.sequencer.home_epoch();
        let epoch = if shard == ShardId::HOME {
            home_epoch.0
        } else {
            match state.meta.shard_placement().epoch(shard) {
                Some(epoch) => epoch,
                None => return Ok(None),
            }
        };
        let outstanding = state.outstanding.get(&shard);
        let version = match behalf {
            Behalf::Slot { slot, .. } => {
                if outstanding.is_some_and(|outstanding| outstanding.range(..slot).next().is_some()) {
                    return Ok(None);
                }
                slot
            }
            Behalf::End { slot, .. } => {
                if outstanding.is_some_and(|outstanding| !outstanding.is_empty()) || !state.slots.may_end(shard, slot)
                    || (shard != ShardId::HOME && !state.armed.is_empty())
                {
                    return Ok(None);
                }
                let seat = Seat { shard, epoch };
                let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
                self.take(state, seat, GlobalGate::Owner, &ask, false)?[0].version
            }
        };
        let record = state.slots.record(behalf)?;
        Ok(Some(FrameBatch {
            terms: Default::default(), shard, epoch, home_epoch, frames: vec![ShardFrame::record(version, record)], released: Vec::new(),
        }))
    }

    /// Enters in the trim ledger, if one counts this home's log, each frame appended: its stream's shard (home for
    /// control frames and the endings it appends on a participant's behalf), its log position and its bytes. Counted,
    /// never refused (SHARD-v1 §8 "Trim, stage 1").
    fn count_appended(&self, frames: impl IntoIterator<Item = (ShardId, u64, u64, bool)>) {
        let Some(ledger) = self.ledger.lock().unwrap_or_else(|error| error.into_inner()).clone() else { return };
        let mut ledger = ledger.lock().unwrap_or_else(|error| error.into_inner());
        let frames: Vec<_> = frames.into_iter().collect();
        debug_assert!(frames.iter().filter(|(.., control)| *control).count() as u64 <= super::flush::MAX_GROUP_FRAMES,
            "a group's control frames are within the group cap");
        for (shard, lsn, bytes, control) in frames {
            let lsn = rtdb_value::coord::Lsn(lsn);
            if control { ledger.control_appended(shard, lsn, bytes) } else { ledger.appended(shard, lsn, bytes) }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HomeState> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Whether `(shard, epoch)` and `home_epoch` are current (V9) under the placement map of `meta`.
    fn current(state: &HomeState, meta: &FoldMeta, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> bool {
        let home = state.sequencer.home_epoch();
        home_epoch == home && if shard == ShardId::HOME {
            epoch == home.0
        } else {
            meta.shard_placement().epoch(shard) == Some(epoch)
        }
    }

    /// Grants `asks` to `seat` and takes the grant at once, so no other shard is granted the same versions (V1).
    /// A grant that assigns no time (a control record's) leaves the database-wide predecessor where it was.
    fn take(&self, state: &mut HomeState, seat: Seat, gate: GlobalGate, asks: &[GrantRequest], timed: bool)
        -> Result<Vec<super::super::sequencer::Grant>>
    {
        let after = Predecessor { next_lsn: self.log.next(), time: state.previous };
        let grants = state.sequencer.grant_to(seat, self.stream, after, gate, asks)?;
        // V7: a shard writing its own log takes nothing past home's version lease.
        if state.meta.shard_placement().stream_of(seat.shard).is_some() {
            self.check_lease(state, &grants)?;
        }
        if let Some(last) = grants.last() {
            state.sequencer.took(last.last());
        }
        if let Some(time) = grants.iter().rev().find_map(|grant| grant.time.ok()).filter(|_| timed) {
            state.previous = Some(time);
        }
        let outstanding = state.outstanding.entry(seat.shard).or_default();
        for grant in &grants {
            outstanding.insert(grant.version);
            outstanding.extend(grant.terminal);
        }
        Ok(grants)
    }

    /// Releases versions `shard` was granted and leaves unwritten; a released global version opens the gate, and a
    /// released begun record lets home's deferred submissions go on.
    fn release(self: &Arc<Self>, shard: ShardId, versions: &[Version]) {
        let (opened, lead) = {
            let mut state = self.lock();
            if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                for version in versions {
                    outstanding.remove(version);
                }
            }
            let before = state.armed.len();
            let resumed = shard == ShardId::HOME && state.settle_home(versions.iter().copied());
            let opened = state.armed.len() != before;
            let mut lead = false;
            if resumed && !state.deferred.is_empty() {
                state.requeue_deferred();
                lead = !std::mem::replace(&mut state.appending, true);
            }
            // A released version may be the last one a cross-shard participant's owed frame waited on.
            if self.queue_due(&mut state) {
                lead |= !std::mem::replace(&mut state.appending, true);
            }
            (opened, lead)
        };
        if opened {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if lead {
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    let home = Arc::clone(self);
                    drop(runtime.spawn(async move { home.lead().await }));
                }
                // With no runtime to drain it, the queue waits for the next submission, which leads.
                Err(_) => self.lock().appending = false,
            }
        }
    }

    /// Drains the submission queue, one group at a time, until it is empty ([`take_group`]).
    async fn lead(&self) {
        loop {
            let queued = {
                let mut state = self.lock();
                if state.queue.is_empty() {
                    state.appending = false;
                    self.idle.notify_waiters();
                    return;
                }
                take_group(&mut state.queue)
            };
            self.append_group(queued).await;
        }
    }

    /// Checks each queued batch in arrival order, appends every accepted frame as one group in version order, and
    /// answers each batch. Home's own batch that lies above a begun global record outside the group is deferred.
    // Boxed: `lead` spawns itself through here, and the boxed future's `Send` breaks the cycle in that proof.
    fn append_group(&self, queued: Vec<Queued>) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
        let mut accepted = Vec::with_capacity(queued.len());
        // Whether each accepted batch is one home appends on its shard's behalf (SHARD-v1 §6.8).
        let mut behalf: Vec<bool> = Vec::with_capacity(queued.len());
        let mut frames = Vec::new();
        let mut resumed = false;
        // Whether an ending home appends on a participant's behalf was refused and is retried in the next group.
        let mut retry = false;
        // Read once before the group is checked, right before its append, as today's append reads it (SHARD-v1 §5).
        let lower = self.log.witnessed_lower();
        let fence = self.log.census_fence().await;
        {
            let mut state = self.lock();
            if let Ok(Some(fence)) = fence {
                state.commit_ts = state.commit_ts.max(fence);
            }
            // The versions of home's stream this group settles: a begun record among them does not defer the rest.
            let in_group: BTreeSet<Version> = queued.iter().filter(|queued| queued.batch.shard == ShardId::HOME)
                .flat_map(|queued| queued.batch.frames.iter().map(|frame| frame.version).chain(queued.batch.released.iter().copied()))
                .collect();
            // The placement map as the group's own `Place` records leave it, which later batches of the group are
            // checked against, so a fenced epoch's frame queued after its fence is refused.
            let mut group_meta: Option<FoldMeta> = None;
            for Queued { batch, reply, on_behalf } in queued {
                if batch.shard == ShardId::HOME
                    && let Some(first) = batch.frames.first()
                    && state.begun.range(..first.version).any(|begun| !in_group.contains(begun))
                {
                    state.deferred.push(Queued { batch, reply, on_behalf });
                    continue;
                }
                let fence_verdict = match &fence {
                    Ok(Some(fence)) if !on_behalf && batch.frames.iter().any(|frame| {
                        super::super::writer::record_min_commit_ts(&frame.record).is_some_and(|ts| ts < *fence)
                    }) => Err(stale("The census read fence advanced past the grant's commit time")),
                    Ok(_) => Ok(()),
                    Err(error) => Err(error.clone()),
                };
                let verdict = fence_verdict
                    .and_then(|()| Self::admit_batch(&state, group_meta.as_ref().unwrap_or(&state.meta), &batch))
                    .and_then(|()| Self::in_home_log(group_meta.as_ref().unwrap_or(&state.meta), &batch))
                    .and_then(|()| admit_terms(&batch, lower))
                    // The cross-shard records (SHARD-v1 §6): a writer appends only its coordinator's `Settle`.
                    .and_then(|()| if on_behalf {
                        Ok(())
                    } else {
                        batch.frames.iter().try_for_each(|frame| state.slots.admit(batch.shard, batch.epoch, frame.version, &frame.record))
                    });
                if let Err(error) = verdict {
                    if on_behalf {
                        for frame in &batch.frames {
                            retry |= state.slots.refused(batch.shard, &frame.record, None);
                        }
                    }
                    // A refusal is definite: nothing of the batch is appended, now or later, so its versions are
                    // holes at once and `last_grant` and completeness (V5) go on past them.
                    let refused: Vec<Version> = batch.frames.iter().map(|frame| frame.version).chain(batch.released.iter().copied()).collect();
                    if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                        for version in &refused {
                            outstanding.remove(version);
                        }
                    }
                    if batch.shard == ShardId::HOME {
                        resumed |= state.settle_home(refused);
                    }
                    drop(reply.send(Err(error)));
                    continue;
                }
                if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                    for version in &batch.released {
                        outstanding.remove(version);
                    }
                }
                if batch.shard == ShardId::HOME {
                    resumed |= state.settle_home(batch.released.iter().copied());
                    for frame in &batch.frames {
                        if let Record::Shard(ShardRecord::Place { places, shard, epoch }) = &frame.record {
                            let meta = group_meta.as_ref().unwrap_or(&state.meta);
                            if let Ok(next) = meta.apply(place_effect(places, *shard, *epoch, frame.version.0)) {
                                group_meta = Some(next);
                            }
                        }
                    }
                }
                if batch.frames.is_empty() {
                    drop(reply.send(Ok(None)));
                    continue;
                }
                let index = accepted.len();
                for frame in &batch.frames {
                    frames.push((frame.version, index, frame.record.clone(), frame.sections.clone()));
                }
                accepted.push((batch, reply));
                behalf.push(on_behalf);
            }
            // A refused ending is owed again under its participant's epoch then, and goes in the leader's next group
            // rather than waiting for the next landing, release or grant (SHARD-v1 §6.3 step 6).
            if retry {
                self.queue_due(&mut state);
            }
        }
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if frames.is_empty() {
            self.resume_deferred(resumed);
            return;
        }
        frames.sort_by_key(|(version, ..)| *version);
        let first = self.log.next();
        let logged = frames.iter().enumerate().map(|(offset, (version, index, record, sections))| {
            let at = Lsn(first.0 + offset as u64);
            let (batch, _) = &accepted[*index];
            coordinates(batch, *version, at).map(|coordinates| LoggedFrame { coordinates, record: record.clone(), sections: sections.clone() })
        }).collect::<Result<Vec<_>>>();
        let appended = match logged {
            Ok(logged) => self.log.append(logged).await,
            Err(error) => Err(error),
        };
        let HomeAppended { seal, upper } = match appended {
            Ok(appended) => {
                self.count_appended(frames.iter().enumerate().map(|(offset, (_, index, record, sections))| {
                    let shard = if behalf[*index] { ShardId::HOME } else { accepted[*index].0.shard };
                    let control = shard == ShardId::HOME && is_control_frame(record, sections);
                    (shard, first.0 + offset as u64, super::flush::frame_bytes(record, sections), control)
                }));
                appended
            }
            Err(error) => {
                // Nothing of the group is known appended, and any of it may be: every batch learns the outcome is
                // unknown, and each stream goes on above the group's versions so no later frame lands below one.
                let mut lost = false;
                {
                    let mut state = self.lock();
                    // Each stream's head before the group: where home reads a lost ending back from.
                    let before: BTreeMap<ShardId, Version> = accepted.iter()
                        .map(|(batch, _)| (batch.shard, state.streams.get(&batch.shard).copied().unwrap_or(Version(0)))).collect();
                    for (version, index, record, sections) in &frames {
                        let shard = accepted[*index].0.shard;
                        if behalf[*index] {
                            state.slots.refused(shard, record, before.get(&shard).copied());
                            lost |= matches!(record, Record::Shard(ShardRecord::Apply { .. } | ShardRecord::Void { .. }));
                        }
                        let last = state.streams.entry(shard).or_insert(*version);
                        *last = (*last).max(*version);
                        state.appended = state.appended.max(*version);
                        // It may have landed: every other stream covers it as if it had.
                        if rtdb_fold_persisted::sections::is_idle_marker(record, sections) {
                            state.mark(shard, *version);
                        } else {
                            state.content = state.content.max(*version);
                        }
                        if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                            outstanding.remove(version);
                        }
                        if shard == ShardId::HOME {
                            // V6: an armed frame may have landed, so it keeps the gate shut until home reads it back
                            // ([`Home::recover_lost`]); a frame that gates nothing settles at once.
                            if state.armed.contains(version) {
                                let after = before.get(&shard).copied().unwrap_or(Version(0));
                                state.lost_globals.insert(*version, LostGlobal { after });
                                lost = true;
                            }
                            resumed |= state.settle_begun([*version]);
                        }
                    }
                }
                for (_, reply) in accepted {
                    drop(reply.send(Err(error.clone())));
                }
                self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                self.resume_deferred(resumed);
                // A lost ending holds its participant until home learns whether it landed, without waiting for a
                // reseat: once no append runs, home recovers it as a shard writer recovers a lost append.
                if lost
                    && let Some(home) = self.this.upgrade()
                    && let Ok(runtime) = tokio::runtime::Handle::try_current()
                {
                    drop(runtime.spawn(async move { home.recover_lost().await }));
                }
                return;
            }
        };
        let mut bounds: Vec<Option<Bound>> = vec![None; accepted.len()];
        let mut committed_globals = false;
        let mut pushed = false;
        {
            let mut state = self.lock();
            let armed_before = state.armed.len();
            for (offset, (version, index, record, sections)) in frames.into_iter().enumerate() {
                let lsn = Lsn(first.0 + offset as u64);
                let shard = accepted[index].0.shard;
                state.appended = state.appended.max(version);
                if rtdb_fold_persisted::sections::is_idle_marker(&record, &sections) {
                    state.mark(shard, version);
                } else {
                    state.content = state.content.max(version);
                }
                state.streams.insert(shard, version);
                resumed |= state.passed(shard, version);
                if shard == ShardId::HOME {
                    let armed = state.armed.contains(&version);
                    resumed |= state.settle_home([version]);
                    committed_globals |= state.fold_home_meta(version, &record, &sections);
                    let ships = ships_to_shards(&record, &sections);
                    committed_globals |= armed || ships;
                    if ships {
                        state.globals.push(GlobalRecord { version, record: record.clone(), sections: sections.clone() });
                    }
                }
                // A cross-shard record (SHARD-v1 §6) wakes whoever waits on its slot: a coordinator on its Slots, a
                // participant's grant on its ending.
                if let Record::Shard(ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. }) = &record {
                    state.slots.landed(shard, &record);
                    committed_globals = true;
                }
                pushed |= behalf[index];
                state.forwarded.entry(shard).or_default().push(CommittedFrame { version, lsn, record, sections });
                bounds[index] = Some(Bound { lsn, seal, through: version, upper });
            }
            // A hole of home's below one of its frames that may have held a global record opens the gate too.
            committed_globals |= state.armed.len() != armed_before;
            // What this group landed may be what an owed frame waited on; the leader drains it with the next group.
            self.queue_due(&mut state);
        }
        if committed_globals {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if pushed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        for ((_, reply), bound) in accepted.into_iter().zip(bounds) {
            drop(reply.send(Ok(bound)));
        }
        self.resume_deferred(resumed);
    })
    }

    /// Requeues home's deferred submissions once a begun global record they waited on was appended or released; the
    /// leader drains them with the next group.
    fn resume_deferred(&self, resumed: bool) {
        if resumed {
            self.lock().requeue_deferred();
        }
    }

    /// Stage 2: home's log holds no frame of a shard's stream above the `Stream` record that moved it to its own
    /// database (SHARD-v1 §9); its writer appends those there ([`super::OwnLogPort`]).
    fn in_home_log(meta: &FoldMeta, batch: &FrameBatch) -> Result<()> {
        match meta.shard_placement().stream_of(batch.shard) {
            Some(own) if batch.frames.iter().any(|frame| frame.version.0 > own.since) => {
                Err(stale("The shard's stream lives in its own database above this version"))
            }
            _ => Ok(()),
        }
    }

    /// V9 and V1: a batch is appended only while its epochs are current under `meta`, every frame holds a version its
    /// shard was granted and has not written, in version order, and above the last version appended for its stream.
    /// Another stream's versions do not bound it.
    fn admit_batch(state: &HomeState, meta: &FoldMeta, batch: &FrameBatch) -> Result<()> {
        if !Self::current(state, meta, batch.shard, batch.epoch, batch.home_epoch) {
            return Err(stale("The frame's shard epoch or home epoch is no longer current"));
        }
        let outstanding = state.outstanding.get(&batch.shard);
        let mut previous = state.streams.get(&batch.shard).copied();
        for frame in &batch.frames {
            if previous.is_some_and(|previous| frame.version <= previous) {
                return Err(stale("The frame's version is not above the last one appended for its stream"));
            }
            previous = Some(frame.version);
            if !outstanding.is_some_and(|outstanding| outstanding.contains(&frame.version)) {
                return Err(stale("The frame's version was not granted to its shard, or was released"));
            }
            if rtdb_fold_persisted::sections::is_marker_with_data(&frame.record, &frame.sections) {
                return Err(Anomaly::fault("rtdb/transaction-order", "A frame holding the IdleMarker section carries nothing else"));
            }
        }
        Ok(())
    }
}

/// The most frames one group appends, as today's group commit holds at most `CAPACITY` transactions.
pub(super) const GROUP_FRAMES: usize = 64;

/// The next group of `queue`, in arrival order: batches up to [`GROUP_FRAMES`] frames, the first always, and a batch
/// whose terms ask it ([`AppendTerms::alone`]) on its own, so its frames end an append no other batch shares. Every
/// stream has at most one submission in flight, so splitting the queue reorders no stream (V1).
fn take_group(queue: &mut Vec<Queued>) -> Vec<Queued> {
    let mut taken = 0;
    let mut frames = 0;
    for queued in queue.iter() {
        let alone = queued.batch.terms.alone;
        if taken > 0 && (alone || frames + queued.batch.frames.len() > GROUP_FRAMES) {
            break;
        }
        taken += 1;
        frames += queued.batch.frames.len();
        if alone {
            break;
        }
    }
    queue.drain(..taken).collect()
}

/// The checks that stay with the appender (SHARD-v1 §5): a batch whose decision is due before `admit_before` is refused
/// once the keepers' witnessed `lower` has reached it, appending nothing.
pub(super) fn admit_terms(batch: &FrameBatch, lower: Timestamp) -> Result<()> {
    if !batch.frames.is_empty() && batch.terms.admit_before.is_some_and(|cutoff| lower >= cutoff) {
        return Err(super::port::late());
    }
    Ok(())
}

/// The coordinates of `batch`'s frame at `version`, landing at `at`: home's stream, or the shard with its epochs, and
/// the version as a signed offset from `at`.
pub(super) fn coordinates(batch: &FrameBatch, version: Version, at: Lsn) -> Result<FrameCoordinates> {
    let stream = match NonZeroU32::new(batch.shard.0) {
        None => FrameStream::Home,
        Some(shard) => FrameStream::Shard { shard, epoch: batch.epoch, home_epoch: batch.home_epoch.0 },
    };
    let offset = i64::try_from(i128::from(version.0) - i128::from(at.0)).map_err(|_| Anomaly::fault("rtdb/stream-misaligned",
        format!("A frame at version {} lies too far from its log position {}", version.0, at.0)))?;
    Ok(FrameCoordinates { stream, offset, ordinal: 0 })
}

/// The frames of `shard`'s stream home appended on its behalf above `after` (SHARD-v1 §6.8), which it folds before it
/// decides at a grant.
fn pushed_frames(state: &HomeState, shard: ShardId, after: Version) -> Vec<CommittedFrame> {
    state.forwarded.get(&shard).into_iter().flatten()
        .filter(|frame| frame.version > after
            && matches!(frame.record, Record::Shard(ShardRecord::Slot { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. })))
        .cloned().collect()
}

/// The record's form of a placement map range.
fn place_range(range: &PlacedRange) -> PlaceRange {
    match *range {
        PlacedRange::Home => PlaceRange::Home,
        PlacedRange::Prefixes { start, end } => PlaceRange::Prefixes { start: start.to_be_bytes(), end: end.map(u32::to_be_bytes) },
    }
}

impl Home {
    /// Grants `ask`'s batch ([`ShardPort::grant`]). For a shard writing its own log (`own`, stage 2) it answers `None`
    /// rather than wait while home owes that shard a frame its own writer appends (§6.8, V7's beacon): the shard's
    /// port appends it and asks again, since a participant's grant may wait on its own ending.
    pub(crate) async fn grant_for(&self, ask: GrantAsk, own: bool) -> Result<Option<Granted>> {
        let fallback = ask.asks.iter().map(|ask| ask.floor).max().unwrap_or(Timestamp::MIN);
        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;
        let requests = ask.asks.iter().map(|ask| GrantRequest {
            floor: if ask.floor == Timestamp::MIN { witnessed } else { ask.floor },
            time: ask.time, slots: Slots::One,
        }).collect::<Vec<_>>();
        let mut committed = self.globals_committed.subscribe();
        loop {
            let kick = 'step: {
                let mut state = self.lock();
                if !Self::current(&state, &state.meta, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                if own && state.own.owes(ask.shard) {
                    return Ok(None);
                }
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.first().copied() }
                };
                // SHARD-v1 §6: a participant takes no version above an open slot until its ending lands, which folds
                // below every later decision of its; the wait kicks the frames the slot owes.
                let held = state.slots.holds(ask.shard);
                if !held && (gate == GlobalGate::Owner || state.armed.is_empty()) {
                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                    let grants = match self.take(&mut state, seat, gate, &requests, true) {
                        Ok(grants) => grants,
                        // V7: the lease is being renewed; its landing wakes the wait below.
                        Err(error) if own::is_lease_due(&error) => break 'step false,
                        Err(error) => return Err(error),
                    };
                    if ask.shard == ShardId::HOME {
                        for (grant, ask) in grants.iter().zip(&ask.asks) {
                            if ask.global {
                                // A global write's effects take hold when it commits: the gate stays shut through its version.
                                state.armed.insert(grant.version);
                            }
                        }
                    }
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    // A global record stays until every placed shard other than home has applied it; with none,
                    // nothing is left to ship it to.
                    let oldest = state.meta.shard_placement().shards()
                        .map(|shard| state.globals_applied.get(&shard).copied().unwrap_or(Version(0)))
                        .min().unwrap_or(state.appended);
                    state.globals.retain(|global| global.version > oldest);
                    let commit_ts = witnessed.max(state.commit_ts);
                    state.commit_ts = commit_ts;
                    let grants = grants.into_iter().map(|grant| ShardGrant {
                        version: grant.version, terminal: grant.terminal, time: grant.time,
                        commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch: grant.home_epoch,
                    }).collect();
                    let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                    return Ok(Some(Granted { grants, globals, stream }));
                }
                let kick = held && self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                // Stage 2: the wait may have made a frame due that only this shard's own writer appends.
                if !kick && own && state.own.owes(ask.shard) {
                    return Ok(None);
                }
                kick
            };
            if kick {
                self.lead().await;
                continue;
            }
            // V6: wait for the gate's global records to commit or be released; §6: for the slot's ending to land.
            if committed.changed().await.is_err() {
                return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a grant waited on a global record"));
            }
        }
    }

    /// Grants a cross-shard transaction and opens its slot ([`ShardPort::grant_slot`]); `own` as for
    /// [`Home::grant_for`].
    pub(crate) async fn grant_slot_for(&self, ask: SlotAsk, own: bool) -> Result<Option<Granted>> {
        let (witnessed_lo, witnessed) = self.log.commit_window(ask.ask.floor).await?;
        let request = [GrantRequest {
            floor: if ask.ask.floor == Timestamp::MIN { witnessed } else { ask.ask.floor },
            time: ask.ask.time, slots: Slots::Framed,
        }];
        let mut committed = self.globals_committed.subscribe();
        loop {
            let (granted, kick) = 'step: {
                let mut state = self.lock();
                if !Self::current(&state, &state.meta, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                // Each participant is granted against the epoch its Slot will name (§6.6 "Foreign epochs").
                let home_epoch = state.sequencer.home_epoch();
                for &participant in ask.participants.keys() {
                    let placed = participant == ShardId::HOME || state.meta.shard_placement().epoch(participant).is_some();
                    if !placed {
                        return Err(stale("A participant of the cross-shard transaction is not a placed shard"));
                    }
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                if own && state.own.owes(ask.shard) {
                    return Ok(None);
                }
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.first().copied() }
                };
                let held = state.slots.holds(ask.shard);
                if !held && (gate == GlobalGate::Owner || state.armed.is_empty()) {
                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                    let grant = match self.take(&mut state, seat, gate, &request, true) {
                        Ok(grants) => grants[0],
                        // V7: the lease is being renewed; its landing wakes the wait below.
                        Err(error) if own::is_lease_due(&error) => break 'step (None, false),
                        Err(error) => return Err(error),
                    };
                    // V7: `v` is a version of every participant's stream, so a participant writing its own log takes it
                    // only within the lease too. Past it, the grant's versions are the coordinator's holes, and the
                    // grant waits for the renewal.
                    let own_participant = ask.participants.keys()
                        .any(|participant| state.meta.shard_placement().stream_of(*participant).is_some());
                    if own_participant
                        && let Err(error) = self.check_lease(&mut state, &[grant])
                    {
                        if let Some(outstanding) = state.outstanding.get_mut(&ask.shard) {
                            outstanding.remove(&grant.version);
                            if let Some(terminal) = grant.terminal {
                                outstanding.remove(&terminal);
                            }
                        }
                        if own::is_lease_due(&error) {
                            break 'step (None, false);
                        }
                        return Err(error);
                    }
                    // Each other participant owes its `Slot` at `v`; the coordinator holds `v` already, and `v + 1`
                    // for its `Settle`.
                    for &participant in ask.participants.keys().filter(|participant| **participant != ask.shard) {
                        state.outstanding.entry(participant).or_default().insert(grant.version);
                    }
                    let opened = state.slots.open(grant.version, ask.transaction, ask.shard, ask.epoch, ask.participants.clone());
                    if let Err(error) = opened {
                        let versions: Vec<Version> = std::iter::once(grant.version).chain(grant.terminal).collect();
                        for (shard, outstanding) in state.outstanding.iter_mut() {
                            if ask.participants.contains_key(shard) {
                                for version in &versions {
                                    outstanding.remove(version);
                                }
                            }
                        }
                        return Err(error);
                    }
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                    let lead = self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                    let commit_ts = witnessed.max(state.commit_ts);
                    state.commit_ts = commit_ts;
                    let granted = Granted {
                        grants: vec![ShardGrant {
                            version: grant.version, terminal: grant.terminal, time: grant.time,
                            commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch,
                        }],
                        globals, stream,
                    };
                    (Some(granted), lead)
                } else {
                    let kick = held && self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                    // Stage 2: the wait may have made a frame due that only this shard's own writer appends.
                    if !kick && own && state.own.owes(ask.shard) {
                        return Ok(None);
                    }
                    (None, kick)
                }
            };
            if kick {
                self.lead().await;
            }
            if let Some(granted) = granted {
                return Ok(Some(granted));
            }
            if kick {
                continue;
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a cross-shard grant waited"));
            }
        }
    }
}

#[async_trait::async_trait]
impl ShardPort for Home {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        self.grant_for(ask, false).await?
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A grant through home's log answers every ask"))
    }

    async fn grant_slot(&self, ask: SlotAsk) -> Result<Granted> {
        self.grant_slot_for(ask, false).await?
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A grant through home's log answers every ask"))
    }

    async fn slot_durable(&self, slot: Version) -> Result<()> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            if let Some(durable) = self.lock().slots.durable(slot) {
                return durable;
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a coordinator waited on its Slots"));
            }
        }
    }

    async fn slot_end(&self, slot: Version) -> Result<SlotEnd> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            if let Some(end) = self.lock().slots.end(slot) {
                return Ok(end);
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a slot waited on its end"));
            }
        }
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let (reply, answer) = oneshot::channel();
        let lead = {
            let mut state = self.lock();
            state.queue.push(Queued { batch, reply, on_behalf: false });
            !std::mem::replace(&mut state.appending, true)
        };
        if lead {
            self.lead().await;
        }
        answer.await.map_err(|_| Anomaly::fault("rtdb/transaction-order", "Home dropped a submission it queued"))?
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        let state = self.lock();
        let frames = state.forwarded.get(&shard).into_iter().flatten().filter(|frame| frame.version > after).cloned().collect();
        let globals = state.globals.iter().filter(|global| global.version > globals_after).cloned().collect();
        Ok(Forwarded { frames, globals })
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        let state = self.lock();
        if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {
            return Err(stale("The read's shard epoch or home epoch is no longer current"));
        }
        Ok(StreamRound { head: state.streams.get(&shard).copied() })
    }

    fn witnessed_lower(&self) -> Timestamp { self.log.witnessed_lower() }

    fn carried_witness(&self) -> Option<Timestamp> { self.log.carried_witness() }

    fn count_into(&self, ledger: Arc<Mutex<super::TrimLedger>>) -> bool {
        *self.ledger.lock().unwrap_or_else(|error| error.into_inner()) = Some(ledger);
        true
    }

    fn lags(&self, shard: ShardId) -> bool {
        let state = self.lock();
        state.streams.get(&shard).copied().unwrap_or(Version(0)) < state.content
    }

    fn is_marker(&self, version: Version) -> bool {
        let state = self.lock();
        state.markers.contains(&version) || state.last_markers.values().any(|&last| last == version)
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> {
        let state = self.lock();
        // A frame at or above `through` makes every lower version of the stream final: home appends a stream's frames
        // only above its last (V1), so an unwritten lower grant can only be a hole.
        let streamed = state.streams.get(&shard).is_some_and(|head| *head >= through);
        let unwritten = state.outstanding.get(&shard).is_some_and(|outstanding| outstanding.range(..=through).next().is_some());
        // A participant of a slot at or below `through` is complete through it only once its ending lands (§6.3 step 6).
        let slotted = state.slots.open_through(shard, through);
        // Stage 2: an append to the shard's own log whose outcome was lost may still land until it is resolved.
        if Self::below_lost_lease(&state, shard, through) || state.own.lost_through(shard, through) {
            return Ok(false);
        }
        // A version not yet taken may still be granted at or below `through`.
        Ok(!slotted && (streamed || (through <= state.sequencer.last() && !unwritten)))
    }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        {
            let state = self.lock();
            if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {
                return Err(stale("The reopened stream's shard epoch or home epoch is no longer current"));
            }
        }
        let epoch = if shard == ShardId::HOME {
            // Home's own writer: its log is home's, appended by home alone, so a lost append of its stream is final only
            // once a later append of home's commits. Home appends a marker, as `recover_lost` does, and every version
            // the writer was granted and did not land, below it, is a hole: it leaves the outstanding set.
            let home = self.this.upgrade().ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "Home stopped while its writer reopened"))?;
            let marker = home.append_marker().await?;
            let unlanded: Vec<Version> = self.lock().outstanding.get(&ShardId::HOME)
                .map(|outstanding| outstanding.range(..=marker.through).copied().collect()).unwrap_or_default();
            home.release(ShardId::HOME, &unlanded);
            epoch
        } else {
            let home = self.this.upgrade().ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "Home stopped while a shard reopened"))?;
            // From the fence's commit no frame of the old epoch is appended, so the log's end is final for it.
            home.fence(shard).await?
        };
        let landed = self.log.stream_end(shard, after).await?;
        let mut state = self.lock();
        // The stream's true last version: an append whose outcome was unknown moved it past its frames, landed or not.
        let last = landed.last().map_or(after, |frame| frame.version.max(after));
        if !landed.is_empty() || state.streams.contains_key(&shard) {
            state.streams.insert(shard, last);
        }
        let outstanding = state.outstanding.entry(shard).or_default();
        for version in owed.into_iter().filter(|version| *version > last) {
            outstanding.insert(version);
        }
        Ok(Reopened { epoch, landed })
    }
}

#[cfg(test)]
mod group_tests {
    use rtdb_format::log_record::{Record, shard::ShardId};
    use rtdb_value::coord::WriterEpoch;
    use rtdb_value::coord::Version;
    use tokio::sync::oneshot;

    use super::super::{AppendTerms, FrameBatch, ShardFrame};
    use super::{GROUP_FRAMES, Queued, take_group};

    fn queued(shard: u32, frames: usize, alone: bool) -> Queued {
        let frames = (0..frames).map(|offset| ShardFrame::record(Version(offset as u64 + 1), Record::Beacon)).collect();
        let batch = FrameBatch {
            shard: ShardId(shard), epoch: 1, home_epoch: WriterEpoch(7), frames, released: Vec::new(),
            terms: AppendTerms { admit_before: None, alone },
        };
        Queued { batch, reply: oneshot::channel().0, on_behalf: false }
    }

    fn shards(group: &[Queued]) -> Vec<u32> { group.iter().map(|queued| queued.batch.shard.0).collect() }

    /// Home's group commit takes the queue in arrival order across shards, up to today's group size, and appends an
    /// adapter submission's batch on its own, so its Exact seal is its own append's.
    #[test]
    fn a_group_takes_the_queue_in_arrival_order_up_to_its_size_and_an_alone_batch_by_itself() {
        let mut queue = vec![queued(1, 2, false), queued(2, 1, false), queued(0, 1, true), queued(3, 1, false)];
        assert_eq!(shards(&take_group(&mut queue)), vec![1, 2], "the group ends before the batch that must be alone");
        assert_eq!(shards(&take_group(&mut queue)), vec![0], "that batch is a group of its own");
        assert_eq!(shards(&take_group(&mut queue)), vec![3]);
        assert!(queue.is_empty());

        let mut queue = vec![queued(1, GROUP_FRAMES - 1, false), queued(2, 2, false), queued(3, 1, false)];
        assert_eq!(shards(&take_group(&mut queue)), vec![1], "a batch that would pass the group size waits for the next");
        assert_eq!(shards(&take_group(&mut queue)), vec![2, 3]);

        let mut queue = vec![queued(1, GROUP_FRAMES + 5, false), queued(2, 1, false)];
        assert_eq!(shards(&take_group(&mut queue)), vec![1], "the first batch is taken whatever its size");
    }
}

#[cfg(test)]
mod marker_tests {
    use std::sync::Arc;

    use logkeeper_contract::Lsn;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_fold_persisted::meta::FoldMeta;
    use rtdb_log::frame_header::FrameCoordinates;
    use rtdb_value::coord::{Version, WriterEpoch};

    use super::super::home_log::{HomeLog, MemoryHomeLog};
    use super::super::port::ShardPort;
    use super::{Home, MARKERS_KEPT};

    /// A shard that is fenced stops marking while the others go on: its last marker is not evicted, however many newer
    /// markers other streams append, and `is_marker` still answers true for it. A marker that is no stream's last and
    /// has left the newest `MARKERS_KEPT` is forgotten.
    #[test]
    fn home_keeps_a_fenced_shards_last_marker_after_more_than_the_window_of_newer_markers() {
        let log = Arc::new(MemoryHomeLog::starting_at(Lsn(1)));
        let home = Home::new(log as Arc<dyn HomeLog>, FrameCoordinates::default(), WriterEpoch(7), Version(0), FoldMeta::new([1; 16]));
        let fenced = Version(5);
        let newer = u64::try_from(MARKERS_KEPT).unwrap() + 10;
        {
            let mut state = home.lock();
            state.mark(ShardId(1), fenced);
            // Shard 2 and home go on marking, more than the window holds.
            for version in 6..6 + newer {
                state.mark(if version % 2 == 0 { ShardId(2) } else { ShardId::HOME }, Version(version));
            }
            assert!(!state.markers.contains(&fenced), "the window alone no longer holds it");
            assert!(state.markers.len() <= MARKERS_KEPT);
        }
        assert!(home.is_marker(fenced), "the fenced shard's last marker is not evicted");
        assert!(home.is_marker(Version(5 + newer)), "the newest marker is held");
        assert!(!home.is_marker(Version(6)), "a marker that is no stream's last and is past the window is forgotten");
        assert!(!home.is_marker(Version(4)), "a version no marker holds is no marker");
    }
}
