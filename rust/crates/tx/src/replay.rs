//! Apply a verified retained log prefix to transaction and catalog state.

use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::Arc};

use futures::StreamExt;

use rtdb_format::log_record::{Record, shard::{AdoptedTail, ShardId, ShardRecord}};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogEvent, FoldImage};
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::meta::{FoldMeta, FoldMetaEffect};
use rtdb_fold_persisted::history::{KeptFork, Restore};
use rtdb_history::lineage::fork_pins::PinnedRoot;
use logkeeper_contract::Lsn;
use rtdb_log::SegmentLogError;
use rtdb_value::coord::WriterEpoch;
use crate::transact::{Effect, Receipt, TransactState, TransactionRecord};
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::Version, position::TransactionKey},
    rtdb_budget::kernel::{RootPublish, Cut, ForkEdge, ObjectRef},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_fold_persisted::catalog::roots::{Catalogs, ForkPin};
use rtdb_log::segment_log::{Entry, Retained};
use rtdb_log::frame_header::{FrameCoordinates, FrameStream, SHARD_FRAME_UNSUPPORTED};
use crate::log_entry::{AppliedLogHead, RecordLog};
use rtdb_log::segment_log::{SegmentLog, ScanError, segment_log_error, log_head_regressed, log_record_regressed, log_regressed, next, replay_order};

/// The code of the definite refusal replay gives a frame of another shard whose `(shard, epoch)` or home epoch was not
/// current where home's log holds it (V9): home appends no such frame, so a log holding one is not home's.
pub const SHARD_FRAME_STALE: &str = "rtdb/shard-frame-stale";

/// Which streams of a multiplexed log a replay folds (SHARD-v1 §0, §8, stage 1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FoldScope {
    /// Home's state: every frame of home's own stream, global records included. Home's replay reads every stream, and
    /// the root of roots names each other shard's state, which that shard's own replay folds.
    #[default]
    Home,
    /// One other shard's state: its own stream's frames, and home's global records (V6), which every shard applies
    /// before any later version. Another shard's frames, and home's own rows, are not its.
    Shard(ShardId),
}

/// What a replay of one scope folds of one frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Folds {
    /// Every effect: a frame of the scope's own stream.
    All,
    /// Only what a global record of home's changes for every shard: its placement and its metadata effects that
    /// address no table.
    Global,
    /// Nothing: another stream's frame. Its position is still applied.
    Nothing,
}

/// The code of the fault a stream's frame gives when it does not follow the stream's last frame in both its log
/// position and its version (V1).
pub const STREAM_REGRESSED: &str = "rtdb/stream-regressed";

/// One stream's map on a log that multiplexes several (stage 1, SHARD-v1 §0): home appends every shard's frames in
/// arrival order, so versions strictly increase along each stream (V1) but not along the log, and no one offset maps
/// the stream's log positions to its versions. The index holds the stream's frames in log order, which is also their
/// version order, so either coordinate finds the other.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamIndex {
    frames: Vec<(Lsn, Version)>,
}

impl StreamIndex {
    /// The stream's last frame: its log position and its version.
    pub fn last(&self) -> Option<(Lsn, Version)> {
        self.frames.last().copied()
    }

    /// Records the stream's frame at `lsn`, holding `version`: both lie above the stream's last frame.
    pub fn push(&mut self, lsn: Lsn, version: Version) -> Result<()> {
        if let Some((at, last)) = self.last().filter(|&(at, last)| lsn <= at || version <= last) {
            return Err(Anomaly::fault(STREAM_REGRESSED, format!(
                "A stream's frame at log position {} holds version {}, not above its last frame's {} at {}",
                lsn.0, version.0, last.0, at.0,
            )));
        }
        self.frames.push((lsn, version));
        Ok(())
    }

    /// The log position of the stream's frame at `version`, or `None` when no frame of this stream holds it: a hole,
    /// another stream's version, or one below the trim floor.
    pub fn lsn(&self, version: Version) -> Option<Lsn> {
        self.frames.binary_search_by_key(&version, |&(_, held)| held).ok().map(|found| self.frames[found].0)
    }

    /// The log position of `version`, which a frame of this stream holds. A version the stream does not hold is a
    /// fault.
    pub fn own_lsn(&self, version: Version) -> Result<Lsn> {
        self.lsn(version).ok_or_else(|| Anomaly::fault("rtdb/version-unmapped", "A version names no record of this stream"))
    }

    /// The version of the stream's frame at `lsn`, or `None` when another stream's frame is there.
    pub fn version(&self, lsn: Lsn) -> Option<Version> {
        self.frames.binary_search_by_key(&lsn, |&(at, _)| at).ok().map(|found| self.frames[found].1)
    }

    /// The stream's frames whose versions lie in `(after, through]`, in log order, which is also their version order:
    /// the suffix an exact read at `through` adds to a root covering `after` (SHARD-v1 §4).
    pub fn frames_in(&self, after: Version, through: Version) -> &[(Lsn, Version)] {
        let start = self.frames.partition_point(|&(_, held)| held <= after);
        let end = self.frames.partition_point(|&(_, held)| held <= through).max(start);
        &self.frames[start..end]
    }

    /// Forgets the frames below `floor`, the log's trim floor. The last frame is kept, so the stream's order still
    /// holds for the frames above it.
    pub fn trim_below(&mut self, floor: Lsn) {
        let below = self.frames.partition_point(|&(at, _)| at < floor).min(self.frames.len().saturating_sub(1));
        self.frames.drain(..below);
    }

    /// The version of the stream's last frame below `version` that is not one of `markers`.
    fn real_below(&self, version: Version, markers: &BTreeSet<Version>) -> Option<Version> {
        let end = self.frames.partition_point(|&(_, held)| held < version);
        self.frames[..end].iter().rev().map(|&(_, held)| held).find(|held| !markers.contains(held))
    }
}

/// How many of a stream's newest marker frames a [`MarkerMap`] remembers.
const MARKERS_KEPT: usize = 4096;

/// The last real (non-marker) version at or below each recent idle marker's version (SHARD-v1 §13 A7). A marker is a
/// frame an idle shard's writer appends so a follower can prove it complete (V5); it folds nothing and names no state
/// of its own, so no version a client sees is a marker's: a basis at one reads at the real version below it, and a
/// version a read would answer at, if a marker's, answers at that. A version no marker holds maps to itself, and so
/// does a marker the map no longer remembers or whose lower frames the log trimmed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarkerMap {
    below: BTreeMap<Version, Version>,
}

impl MarkerMap {
    /// The map of the markers `below` pairs with the last real version below each.
    pub fn new(below: impl IntoIterator<Item = (Version, Version)>) -> Self {
        Self { below: below.into_iter().collect() }
    }

    /// The last real version at or below `version`: `version` itself unless it is a marker's.
    pub fn real(&self, version: Version) -> Version {
        self.below.get(&version).copied().unwrap_or(version)
    }

    /// Whether `version` is the version of a marker this map remembers.
    pub fn is_marker(&self, version: Version) -> bool {
        self.below.contains_key(&version)
    }
}

/// The per-stream maps of a multiplexed log, by stream ordinal (0 for home).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamIndexes {
    streams: BTreeMap<u32, StreamIndex>,
    /// The versions of the newest idle marker frames (those holding the `IdleMarker` section) any stream holds.
    markers: BTreeSet<Version>,
    /// Each stream's last idle marker, by stream ordinal, kept however many newer markers other streams append: no
    /// stream's current marker is ever evicted (a fenced shard stops marking while the others go on).
    last_markers: BTreeMap<u32, Version>,
}

impl StreamIndexes {
    /// Records the frame at `lsn` on its stream's map and returns its version, which lies above its stream's last
    /// whatever the other streams hold. A second frame at one version (a nonzero ordinal) is not built yet.
    pub fn push(&mut self, lsn: Lsn, coordinates: &FrameCoordinates) -> Result<Version> {
        if coordinates.ordinal != 0 {
            return Err(Anomaly::unsupported(SHARD_FRAME_UNSUPPORTED, "A second frame at one version is not supported"));
        }
        let version = coordinates.version(lsn)?;
        self.streams.entry(coordinates.stream.ordinal()).or_default().push(lsn, version)?;
        Ok(version)
    }

    /// Records that the frame at `version`, already pushed, is an idle marker (SHARD-v1 §13 A7, `is_idle_marker`).
    pub fn mark(&mut self, version: Version) {
        self.markers.insert(version);
        while self.markers.len() > MARKERS_KEPT {
            self.markers.pop_first();
        }
        if let Some((&ordinal, _)) = self.streams.iter().find(|(_, stream)| stream.lsn(version).is_some()) {
            let last = self.last_markers.entry(ordinal).or_insert(version);
            *last = (*last).max(version);
        }
    }

    /// The last real version below each marker this index remembers: the newest `MARKERS_KEPT` and each stream's last.
    pub fn marker_map(&self) -> MarkerMap {
        let remembered: BTreeSet<Version> = self.markers.iter().chain(self.last_markers.values()).copied().collect();
        let below = remembered.iter().map(|&marker| {
            let real = self.streams.values().filter_map(|stream| stream.real_below(marker, &remembered)).max();
            (marker, real.unwrap_or(Version(0)))
        }).collect();
        MarkerMap { below }
    }

    /// The map of the stream with `ordinal`, once it has a frame.
    pub fn stream(&self, ordinal: u32) -> Option<&StreamIndex> {
        self.streams.get(&ordinal)
    }

    /// The version of the frame at `lsn`, whichever stream holds it, or `None` below the trim floor.
    pub fn version(&self, lsn: Lsn) -> Option<Version> {
        self.streams.values().find_map(|stream| stream.version(lsn))
    }

    /// The log position of the frame at `version`, whichever stream holds it: versions are unique per database (V1),
    /// so at most one stream does. `None` below the trim floor, or for a version no frame holds.
    pub fn lsn(&self, version: Version) -> Option<Lsn> {
        self.streams.values().find_map(|stream| stream.lsn(version))
    }

    /// The last version each stream holds, by stream ordinal: where home resumes each stream (V1).
    pub fn heads(&self) -> impl Iterator<Item = (u32, Version)> + '_ {
        self.streams.iter().filter_map(|(&ordinal, stream)| stream.last().map(|(_, version)| (ordinal, version)))
    }

    /// Forgets every stream's frames below `floor`.
    pub fn trim_below(&mut self, floor: Lsn) {
        for stream in self.streams.values_mut() {
            stream.trim_below(floor);
        }
    }
}

/// An applied `RootPublish` and its log position.
#[derive(Clone)]
pub struct RootPublished {
    pub at: Lsn,
    pub root_publish: RootPublish,
    /// The top page the publication names.
    pub root: ObjectRef,
}

impl RootPublished {
    /// Whether `publish` names this root again: a root is its `through` and its digest together, and an equal image
    /// published at a later `through` is another root.
    fn names_root_of(&self, root_publish: &RootPublish) -> bool {
        (self.root_publish.through, self.root_publish.root) == (root_publish.through, root_publish.root)
    }
}

/// Why a replay stopped short of the position it was asked to reach.
pub enum ReplayError {
    /// The log moved backwards (`rtdb/log-regressed`): it ends below
    /// what this process applied, or holds another record at an applied position.
    Regressed(Anomaly),
    /// `resume` is the longest prefix replay had fully applied, which a later
    /// replay continues from instead of starting over.
    Failed { error: Anomaly, resume: Option<Box<Committed>> },
}

impl ReplayError {
    fn failed(error: Anomaly, resume: Option<Committed>) -> Self {
        // A state with no records and no cold root was never seeded from the log.
        let resume = resume.filter(|state| !state.records.is_empty() || state.root.is_some()).map(Box::new);
        Self::Failed { error, resume }
    }
}

fn replay_scan_failure(error: ScanError, resume: Option<Committed>) -> ReplayError {
    match error {
        ScanError::Trimmed { floor } => ReplayError::failed(segment_log_error(SegmentLogError::Trimmed { base: floor }), resume),
        ScanError::Gap => ReplayError::failed(segment_log_error(SegmentLogError::Unavailable), resume),
        ScanError::Regressed => ReplayError::Regressed(log_regressed("the retained history moved backwards during replay")),
        ScanError::Read(error) => ReplayError::failed(segment_log_error(error), resume),
    }
}

/// The folded writer state through `head`: the transaction state over the head (live index, bounded catalog, fold metadata) and the control state of the retained log.
/// Its memory is bounded by the unpublished budget: the live index holds only rows above the newest absorb, and `records` only the log above the trim floor, which trails the newest `RootPublish` by at most one flush cut.
pub struct Committed {
    pub transactions: TransactState,
    prepared_census: Option<(Version, rtdb_fold_persisted::census::CensusFold)>,
    pub floor: Lsn,
    pub log_floor: Lsn,
    pub head: Lsn,
    pub epoch: WriterEpoch,
    /// The parent root this database id was forked from, when its first record is `Forked`.
    pub forked: Option<(Uuid, ForkPin)>,
    expected_fork_filter_digest: Option<[u8; 32]>,
    pub records: Vec<Record>,
    pub entry_sections: Vec<rtdb_history::Entry>,
    record_charges: VecDeque<u64>,
    retained_bytes: u64,
    retained_bytes_complete: bool,
    pub stream: FrameCoordinates,
    /// Whether a root or an applied frame has fixed `stream`.
    stream_fixed: bool,
    /// Whether the log is home's multiplexed log (stage 1, N > 1): each frame's version is read from its own header,
    /// along its own stream, rather than from `stream`'s one offset.
    multiplexed: bool,
    /// The first log position a multiplexed replay reads as such: a frame at or above it was appended by a writer of
    /// shards, which folds no keeper witness into its fold metadata, so its witnesses fold into none here either. `None`
    /// where the replay reads the log aligned throughout and folds every witness, as at N = 1.
    multiplexed_from: Option<Lsn>,
    /// The per-stream maps of a multiplexed log.
    pub streams: StreamIndexes,
    /// The streams this replay folds.
    scope: FoldScope,
    /// The version frontier of the shard root a [`FoldScope::Shard`] replay opened from: its frames at or below it are
    /// in the root already.
    shard_frontier: Option<Version>,
    /// The `RootPublish` this state was opened from, whose `through` bounds the records replay skipped.
    pub root: Option<RootPublished>,
    /// The previous and the newest applied `RootPublish`: the two recovery roots (K = 2).
    pub root_publishes: Option<(Option<RootPublished>, RootPublished)>,
    /// The flush cut whose `FlushCut` is applied and whose `RootPublish` is not.
    pub cut: Option<PendingCut>,
    /// The catalog the newest root names: the base the next cut writes its page delta against.
    pub root_catalog: Option<Arc<BoundedCatalog>>,
    /// Opened from a flush root object at its cut's tip, whose `RootPublish` has not been applied: the cut's `FlushCut`
    /// and the publications before that `RootPublish` are already in the root. Cleared by a later `FlushCut` or the
    /// `RootPublish`.
    opened_before_publish: bool,
    /// The newest keeper-witnessed interval an applied entry's header folded, from which a writer seated on this
    /// state resumes its time.
    pub witnessed: Option<logkeeper_contract::TimeWitness>,
    /// The folded witnesses by the last position of the append each witnessed, kept while a before-T write is pending
    /// so its record is judged by its own append's witness; otherwise only the newest.
    witnesses: std::collections::BTreeMap<Lsn, logkeeper_contract::TimeWitness>,
    /// The digest of the log bytes at `head`, when this state read them.
    tail: Option<[u8; 32]>,
    archived_frames: BTreeMap<Lsn, bytes::BytesMut>,
}

/// A flush cut between its `FlushCut` and its `RootPublish`: the live rows through `hi` are frozen in their own segment, and
/// the root the cut publishes is the catalog with the cut's publications and `meta`, the fold metadata at the tip the
/// `FlushCut` record at `at` follows.
#[derive(Clone)]
pub struct PendingCut {
    pub at: u64,
    pub hi: TransactionKey,
    pub meta: Arc<FoldMeta>,
    /// The cutting writer's committed seal over the tip: what any later writer builds the root's checkpoint from.
    pub seal: logkeeper_contract::BatchSeal,
}

impl PendingCut {
    /// The committed tip `T` the cut's root covers: the record its `FlushCut` follows.
    pub fn through(&self) -> u64 { self.at - 1 }
}


impl Committed {
    /// Folds a Store hold change into the head's fold metadata, where a root carries it.
    /// The replayable upper bound for a publication's horizon.
    /// The serving writer also checks the leases in its epoch before appending.
    pub fn compaction_horizon(&self) -> Timestamp {
        let head = self.transactions.head();
        [Some(head.catalog().fold().read_floor()), head.meta.oldest_scoped_hold_floor(), head.meta.oldest_pin()]
            .into_iter().flatten().min().unwrap_or(Timestamp::MIN)
    }

    /// Whether the head's catalog is still the newest root's, with that root's own publication folded.
    pub fn names_newest_root(&self) -> Result<bool> {
        let (Some((_, newest)), Some(root)) = (&self.root_publishes, &self.root_catalog) else { return Ok(false) };
        Ok(root.top_digest()? == newest.root_publish.root && self.transactions.head().image()?.is_unchanged_since(root))
    }

    /// Certify an unchanged complete prefix without moving it into replay.
    pub async fn verify_unchanged_head(&self, db_log: &SegmentLog) -> Result<bool> {
        if !self.retained_bytes_complete || self.tail.is_none() {
            return Ok(false);
        }
        let head = db_log.head().await.map_err(segment_log_error)?;
        if head < self.head {
            return Err(log_head_regressed(head, self.head));
        }
        if head > self.head {
            return Ok(false);
        }
        let Some(bytes) = db_log.unchanged_tail(self.head, self.log_floor).await? else { return Ok(false); };
        if !self.replayed(db_log, self.head, &bytes).await? {
            return Err(log_record_regressed(self.head));
        }
        Ok(true)
    }

    /// A state over `head`, with no log record applied yet.
    fn over(head: HeadState, catalogs: &Catalogs, receipt_retention: std::time::Duration, floor: Lsn, root: Option<RootPublished>) -> Result<Self> {
        let root_publishes = root.clone().map(|root| (None, root));
        let root_catalog = root.as_ref().map(|_| Arc::clone(head.catalog()));
        // A root fixes the stream's offset; over no root, the first frame applied does (SHARD-v1 §11 F2).
        let fixed = root.as_ref().filter(|root| root.root_publish.frontier.0 >= root.root_publish.through.0)
            .map(|root| FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier))
            .transpose()?;
        Ok(Self {
            transactions: TransactState::new(head, Arc::clone(&catalogs.memory))
                .with_adapter_receipt_retention(receipt_retention),
            prepared_census: None,
            floor,
            log_floor: floor,
            head: Lsn(floor.0 - 1),
            epoch: WriterEpoch(0),
            forked: None,
            expected_fork_filter_digest: None,
            records: Vec::new(),
            entry_sections: Vec::new(),
            record_charges: VecDeque::new(),
            retained_bytes: 0,
            retained_bytes_complete: true,
            stream: fixed.unwrap_or_default(),
            stream_fixed: fixed.is_some(),
            multiplexed: false,
            multiplexed_from: None,
            streams: StreamIndexes::default(),
            scope: FoldScope::Home,
            shard_frontier: None,
            root,
            root_publishes,
            cut: None,
            root_catalog,
            opened_before_publish: false,
            witnessed: None,
            witnesses: std::collections::BTreeMap::new(),
            tail: None,
            archived_frames: BTreeMap::new(),
        })
    }

    /// The state a `Cold` head's root opens to, with no record of the log applied yet: the database's position is the
    /// root's `through`, and replay continues above it.
    pub async fn from_cold(database: Uuid, catalogs: &Catalogs, receipt_retention: std::time::Duration, cold: &rtdb_fold_persisted::placed_roots::ColdRoot) -> Result<Self> {
        use rtdb_fold_persisted::placed_roots::ColdRoot;
        match cold {
            ColdRoot::Empty { window, lost, census, .. } => {
                let mut head = rtdb_fold_persisted::catalog::roots::empty(database, catalogs);
                let mut meta = FoldMeta::clone(&head.meta).with_census_register(census.clone());
                if let Some(lost) = lost {
                    meta = meta.succeeding_loss(*lost.as_bytes());
                }
                head.meta = Arc::new(meta);
                let mut state = Self::over(head, catalogs, receipt_retention, Lsn(1), None)?;
                state.born_with_window(*window)?;
                Ok(state)
            }
            ColdRoot::Root(root) => {
                let object = rtdb_fold_persisted::catalog::roots::root(database, &root.root_publish);
                let head = rtdb_fold_persisted::catalog::roots::open(object, &root.root_publish, catalogs).await?;
                let root_published = RootPublished { at: root.through, root_publish: root.root_publish.clone(), root: object };
                let mut state = Self::over(head, catalogs, receipt_retention, next(root.through)?, Some(root_published))?;
                // As `open` folds the `RootPublish` it opened from.
                let head = state.transactions.head().clone();
                let catalog = Arc::new(head.catalog().with_published(root.root_publish.t_through, head.meta.readable_window(), head.meta.oldest_pin()));
                state.transactions.rebase(head.with_catalog(catalog))?;
                state.require_depth(cold)?;
                state.opened_before_publish = true;
                state.read_multiplexed_if_sharded();
                Ok(state)
            }
            ColdRoot::Fork(fork) => {
                let mut head = rtdb_fold_persisted::catalog::roots::open_fork_birth(database, fork, catalogs).await?;
                if let rtdb_fold_persisted::placed_roots::ForkCut::DeclaredLoss { lost } = fork.cut {
                    head.meta = Arc::new(FoldMeta::clone(&head.meta).succeeding_loss(*lost.as_bytes()));
                }
                let mut state = Self::over(head, catalogs, receipt_retention, next(Lsn(fork.at))?, None)?;
                state.expected_fork_filter_digest = fork.filtered_child(fork.parent, database).map(|image| image.filter_digest);
                // The child's window is the one its fork root names, not the parent's its fold copied.
                state.born_with_window(fork.window)?;
                state.root_catalog = Some(Arc::clone(state.transactions.head().catalog()));
                state.require_depth(cold)?;
                Ok(state)
            }
        }
    }

    /// Folds the window a database is born with, ahead of its first record, so its first cut's floor trails by it.
    fn born_with_window(&mut self, window: std::time::Duration) -> Result<()> {
        let micros = u64::try_from(window.as_micros())
            .map_err(|_| Anomaly::incorrect("rtdb.multi/history-window", "A history window exceeds the microsecond range"))?;
        self.transactions.fold_control(FoldMetaEffect::SetHistoryWindow { micros })
    }

    /// The root and fold agree on the depth of shared ancestry.
    fn require_depth(&self, cold: &rtdb_fold_persisted::placed_roots::ColdRoot) -> Result<()> {
        if self.transactions.head().meta.fork_depth() != cold.depth() {
            return Err(Anomaly::fault("rtdb/fork-depth-mismatch", "A root's fork depth is not the one its fold carries"));
        }
        Ok(())
    }

    pub async fn read_through(
        db_log: &SegmentLog,
        catalogs: &Catalogs, receipt_retention: std::time::Duration,
        end: Lsn,
        previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        Self::read_prefix(db_log, catalogs, receipt_retention, end, previous).await
    }

    pub async fn read_head(
        db_log: &SegmentLog, catalogs: &Catalogs, receipt_retention: std::time::Duration, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        let end = match db_log.head().await {
            Ok(end) => end,
            Err(error) => return Err(ReplayError::failed(segment_log_error(error), previous)),
        };
        Self::read_prefix(db_log, catalogs, receipt_retention, end, previous).await
    }

    /// Continues `previous` to `end`, or opens per §2.9 when there is none: the newest `RootPublish` at or below `end`, `BoundedCatalog::install` of its root, then the retained records above it.
    async fn read_prefix(
        db_log: &SegmentLog,
        catalogs: &Catalogs, receipt_retention: std::time::Duration,
        end: Lsn,
        mut previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        if let Some(state) = previous.as_ref().filter(|state| state.head > end) {
            return Err(ReplayError::Regressed(log_head_regressed(end, state.head)));
        }
        let Some(mut state) = previous.take() else {
            return Self::open(db_log, catalogs, receipt_retention, end).await;
        };
        let mut verify = (!state.records.is_empty()).then_some(state.head);
        let mut from = match verify {
            Some(head) => head,
            None if state.head == end => return Ok(state),
            None => next(state.head).map_err(|error| ReplayError::failed(error, None))?,
        };
        'rescan: loop {
            let mut records = db_log.records(from..=end);
            while let Some(record) = records.next().await {
                let (lsn, bytes) = match record {
                    Ok(record) => record,
                    Err(ScanError::Trimmed { floor }) => {
                        let unread = match verify {
                            Some(at) => at,
                            None => next(state.head).map_err(|error| ReplayError::failed(error, None))?,
                        };
                        match replay_order::after_trim(unread.0, verify.map(|at| at.0), end.0, floor.0) {
                            replay_order::TrimProgress::RetainPrefix => {
                                verify = None;
                                from = floor;
                                state.trim_to(floor);
                                continue 'rescan;
                            }
                            replay_order::TrimProgress::Restart => return Self::open(db_log, catalogs, receipt_retention, end).await,
                            replay_order::TrimProgress::Unavailable => return Err(replay_scan_failure(ScanError::Trimmed { floor }, Some(state))),
                        }
                    }
                    Err(error) => return Err(replay_scan_failure(error, Some(state))),
                };
                if let Some(floor) = records.floor() {
                    if floor > state.floor {
                        state.trim_to(floor);
                    }
                    state.log_floor = floor;
                }
                if let Some(at) = verify.take() {
                    match state.replayed(db_log, lsn, &bytes).await {
                        Ok(true) => state.tail = Some(Sha256::digest(&bytes).into()),
                        Ok(false) => return Err(ReplayError::Regressed(log_record_regressed(at))),
                        Err(error) => return Err(ReplayError::failed(error, Some(state))),
                    }
                    continue;
                }
                let (entry, charge) = match db_log.decode_charged(lsn, &bytes) {
                    Ok(entry) => entry,
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                };
                if let Err(error) = state.make_resident(lsn, &entry).await {
                    return Err(ReplayError::failed(error, Some(state)));
                }
                // A failed entry may have applied part of itself, so the state
                // is no longer a prefix of the log.
                let stored = Sha256::digest(&bytes).into();
                let exact = rtdb_log::segment_log::commitment::frame_evidence(&bytes)
                    .map_err(|error| ReplayError::failed(error, None))?.0;
                state.apply(lsn, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
                state.read_back(stored, exact);
            }
            return Ok(state);
        }
    }

    /// Opens at `end` (§2.9).
    /// The retained suffix is at most one flush cut plus the unpublished budget, so reading all of it before choosing the root is bounded by configuration.
    async fn open(db_log: &SegmentLog, catalogs: &Catalogs, receipt_retention: std::time::Duration, end: Lsn) -> std::result::Result<Self, ReplayError> {
        let (floor, decoded) = db_log.read_retained(end, |lsn, bytes| {
            let (entry, charge) = db_log.decode_charged(lsn, bytes)?;
            Ok((entry, charge, rtdb_log::segment_log::commitment::frame_evidence(bytes)?.0))
        }).await
            .map_err(|error| ReplayError::failed(error, None))?;
        let root = decoded.iter().rev().find_map(|decoded| {
            decoded.entry.0.sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>()
                .transpose()
                .map(|result| result.map(|root_publish| RootPublished {
                    at: decoded.at,
                    root: rtdb_fold_persisted::catalog::roots::root(db_log.database, &root_publish.0),
                    root_publish: root_publish.0,
                }))
        }).transpose().map_err(|error| ReplayError::failed(error, None))?;
        // A fork child with no root of its own opens from the parent root its first record pins: its log starts right
        // after that root's position.
        let forked = decoded.first().filter(|first| first.at == floor).and_then(|first| first.entry.0.fork)
            .filter(|fork| fork.catalog().through.0.checked_add(1) == Some(floor.0))
            .map(|fork| (Uuid::from(fork.parent()), ForkPin {
                at: fork.catalog().through.0, root: fork.catalog().root, cap: fork.catalog().cap_time.map(Timestamp), exact: None,
            }));
        if root.is_none() && forked.is_none() && floor != Lsn(1) {
            return Err(ReplayError::failed(invalid("The retained log names no published catalog root"), None));
        }
        let (head, expected_fork_filter_digest) = match (&root, forked) {
            (Some(root), _) => (rtdb_fold_persisted::catalog::roots::open(root.root, &root.root_publish, catalogs).await
                .map_err(|error| ReplayError::failed(error, None))?, None),
            (None, Some((parent, pin))) => {
                let cold = rtdb_fold_persisted::placed_roots::object_at(catalogs.store.as_ref(), db_log.database, Lsn(0)).await
                    .and_then(|image| image.decode()).map_err(|error| ReplayError::failed(error, None))?;
                if !matches!(&cold, rtdb_fold_persisted::placed_roots::ColdRoot::Fork(fork)
                    if fork.parent == parent && fork.at == pin.at && fork.root == pin.root && fork.as_of() == pin.cap)
                {
                    return Err(ReplayError::failed(invalid("The first fork record names another birth root"), None));
                }
                let birth = Self::from_cold(db_log.database, catalogs, receipt_retention, &cold).await
                    .map_err(|error| ReplayError::failed(error, None))?;
                (birth.transactions.head().clone(), birth.expected_fork_filter_digest)
            }
            (None, None) => (rtdb_fold_persisted::catalog::roots::empty(db_log.database, catalogs), None),
        };
        let mut state = Self::over(head, catalogs, receipt_retention, floor, root)
            .map_err(|error| ReplayError::failed(error, None))?;
        state.expected_fork_filter_digest = expected_fork_filter_digest;
        // A log home appended for more than one shard reads as home's multiplexed log, whatever shard count the node is
        // configured with: its root lists the other shards' roots, or it retains another shard's frame (SHARD-v1 §8).
        // A log of one stream reads as it always did.
        state.read_multiplexed_if_sharded();
        if !state.multiplexed
            && let Some(first) = decoded.iter().find(|decoded| multiplexes(&decoded.entry.0))
        {
            state.multiplexed_from = Some(first.at);
            state.read_multiplexed(FoldScope::Home);
        }
        if let Some(root) = &state.root {
            // The opened root's own `RootPublish` is rooted, so it is folded here, as the writer folded it on applying it.
            let head = state.transactions.head().clone();
            let catalog = Arc::new(head.catalog().with_published(root.root_publish.t_through, head.meta.readable_window(), head.meta.oldest_pin()));
            state.transactions.rebase(head.with_catalog(catalog)).map_err(|error| ReplayError::failed(error, None))?;
        }
        if state.root.is_none() && forked.is_some() {
            // The child's first cut writes its pages as a delta over the inherited catalog.
            state.root_catalog = Some(Arc::clone(state.transactions.head().catalog()));
        }
        for Retained { at, entry: (entry, charge, exact), digest } in decoded {
            state.make_resident(at, &entry).await.map_err(|error| ReplayError::failed(error, None))?;
            state.apply(at, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
            state.read_back(digest, exact);
        }
        if state.head < end {
            return Err(ReplayError::failed(segment_log_error(SegmentLogError::Unavailable), Some(state)));
        }
        Ok(state)
    }

    /// Opens shard `shard`'s state over home's multiplexed log at `end` (SHARD-v1 §8, stage 1), where `home` is home's
    /// head: the shard's root as home's root of roots lists it, then every retained frame in log order, folding the
    /// shard's own stream and home's global records ([`FoldScope::Shard`]); its frames at or below the root's frontier
    /// are in the root already. A shard no root lists has never flushed, and opens from the empty state of its catalog
    /// over a log retained from its first record. Refused where the log is trimmed above the shard's replay start.
    pub async fn open_shard(
        db_log: &SegmentLog, catalogs: &Catalogs, receipt_retention: std::time::Duration, end: Lsn, home: &HeadState, shard: ShardId,
    ) -> std::result::Result<Self, ReplayError> {
        if shard == ShardId::HOME {
            return Err(ReplayError::failed(invalid("Home's state opens from home's root"), None));
        }
        let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard).cloned();
        let head = match &listed {
            Some(root) => home.shard_root_head(root).await.map_err(|error| ReplayError::failed(error, None))?,
            None => {
                let empty = rtdb_fold_persisted::catalog::roots::empty(db_log.database, catalogs);
                let catalog = empty.catalog().with_catalog_id(rtdb_fold_persisted::catalog::shard_catalog_id(home.catalog().database_id(), shard));
                empty.with_catalog(Arc::new(catalog))
            }
        };
        let (floor, decoded) = db_log.read_retained(end, |lsn, bytes| {
            let (entry, charge) = db_log.decode_charged(lsn, bytes)?;
            Ok((entry, charge, rtdb_log::segment_log::commitment::frame_evidence(bytes)?.0))
        }).await
            .map_err(|error| ReplayError::failed(error, None))?;
        let replay_start = listed.as_ref().map_or(Lsn(1), |root| Lsn(root.through.0.saturating_add(1)));
        if floor > replay_start {
            return Err(ReplayError::failed(segment_log_error(SegmentLogError::Trimmed { base: floor }), None));
        }
        let mut state = Self::over(head, catalogs, receipt_retention, floor, None)
            .map_err(|error| ReplayError::failed(error, None))?;
        state.shard_frontier = listed.as_ref().map(|root| root.frontier);
        state.read_multiplexed(FoldScope::Shard(shard));
        for Retained { at, entry: (entry, charge, exact), digest } in decoded {
            state.make_resident(at, &entry).await.map_err(|error| ReplayError::failed(error, None))?;
            state.apply(at, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
            state.read_back(digest, exact);
        }
        if state.head < end {
            return Err(ReplayError::failed(segment_log_error(SegmentLogError::Unavailable), Some(state)));
        }
        Ok(state)
    }

    /// The streams this replay folds.
    pub fn scope(&self) -> FoldScope { self.scope }

    /// Whether this replay reads home's multiplexed log.
    pub fn multiplexed(&self) -> bool { self.multiplexed }

    /// Drops the records a trim below `floor` removed.
    fn trim_to(&mut self, floor: Lsn) {
        let removed = usize::try_from(floor.0.saturating_sub(self.floor.0)).unwrap_or(usize::MAX).min(self.records.len());
        self.records.drain(..removed);
        self.entry_sections.drain(..removed);
        self.record_charges.drain(..removed);
        self.retained_bytes = self.record_charges.iter().sum();
        self.retained_bytes_complete = true;
        self.floor = floor;
        self.log_floor = floor;
        self.streams.trim_below(floor);
        let older = std::mem::take(&mut self.archived_frames);
        for (first, mut bytes) in older {
            let records = floor.0.saturating_sub(first.0);
            if records >= (bytes.len() / 32) as u64 { continue; }
            let _retired = bytes.split_to(records as usize * 32);
            self.archived_frames.insert(first.max(floor), bytes);
        }
        if let Some((previous, _)) = self.root_publishes.as_mut()
            && previous.as_ref().is_some_and(|previous| previous.at < floor)
        {
            *previous = None;
        }
    }

    /// The newest root the head reflects: the newest applied `RootPublish`, else the one this state was opened from.
    /// Leases and jobs name it; `root` stays the boundary of what replay skipped.
    pub fn newest_root(&self) -> Option<&RootPublished> {
        self.root_publishes.as_ref().map(|(_, newest)| newest).or(self.root.as_ref())
    }

    /// The position through which the opened root already holds every record's effect.
    fn rooted_through(&self) -> Option<u64> {
        self.root.as_ref().map(|root| root.root_publish.frontier.0).or(self.shard_frontier.map(|frontier| frontier.0))
    }

    pub fn retained_bytes(&self) -> Option<u64> {
        self.retained_bytes_complete.then_some(self.retained_bytes)
    }

    /// Records the digest of the log bytes of the record just applied at the head.
    pub fn read_back(&mut self, stored: [u8; 32], exact: [u8; 32]) {
        self.tail = Some(stored);
        self.index_frame(self.head, exact);
    }

    pub fn index_frame(&mut self, at: Lsn, digest: [u8; 32]) {
        if let Some((first, bytes)) = self.archived_frames.last_entry().map(|entry| (*entry.key(), entry.into_mut()))
            && first.0 + (bytes.len() / 32) as u64 == at.0
        {
            bytes.extend_from_slice(&digest);
        } else {
            self.archived_frames.insert(at, bytes::BytesMut::from(digest.as_slice()));
        }
    }

    pub fn frame_digests(&self, first: Lsn, last: Lsn) -> Option<&[u8]> {
        let (base, bytes) = self.archived_frames.range(..=first).next_back()?;
        let start = (first.0 - base.0).checked_mul(32)?;
        let end = (last.0 - base.0).checked_add(1)?.checked_mul(32)?;
        bytes.get(usize::try_from(start).ok()?..usize::try_from(end).ok()?)
    }

    /// Whether `bytes` at `lsn`, the head, are the record this state applied there.
    async fn replayed(&self, db_log: &SegmentLog, lsn: Lsn, bytes: &[u8]) -> Result<bool> {
        self.applied_log_head().matches(db_log, lsn, bytes)
    }

    fn applied_log_head(&self) -> AppliedLogHead<'_> {
        AppliedLogHead {
            at: self.head,
            epoch: self.epoch,
            record: self.records.last(),
            sections: self.entry_sections.last(),
            digest: self.tail,
        }
    }

    /// Whether a transaction or control record at `version` is already folded into the opened root.
    fn rooted(&self, version: Version) -> bool {
        self.rooted_through().is_some_and(|through| version.0 <= through)
    }

    /// Reads the log as home's multiplexed log (stage 1, SHARD-v1 §0), folding the streams `scope` names: a node runs
    /// this only for a database configured with more than one shard. Every frame's version is then read from its own
    /// header along its own stream, and another shard's frame is admitted under its epochs (V9). Called before any
    /// frame is applied; at N = 1 nothing calls it and every frame stays at the stream's one offset.
    pub fn read_multiplexed(&mut self, scope: FoldScope) {
        self.multiplexed = true;
        self.multiplexed_from.get_or_insert(Lsn(0));
        self.scope = scope;
    }

    /// Reads the log as home's multiplexed log when the state it opened from is a database of shards (SHARD-v1 §8): its
    /// root lists other shards' roots, or its placement map names a shard's own database (stage 2). A root of one
    /// stream leaves the replay aligned, as it always was.
    pub fn read_multiplexed_if_sharded(&mut self) {
        let head = self.transactions.head();
        if !head.catalog().shard_roots().is_empty() || head.meta.shard_placement().own_streams().next().is_some() {
            self.read_multiplexed(FoldScope::Home);
        }
    }

    /// Turns an aligned home replay into a multiplexed one at `lsn`, the first frame only a multiplexed log holds
    /// (SHARD-v1 §0, §9, [`multiplexes`]): a split's `Place` or `Adopted`, another shard's frame, a cross-shard record,
    /// or stage 2's `Prepare`, `Stream` or `VersionLease`. A replay that opened on the log before its database ran
    /// shards, a follower's or a writer's catching up, meets them in its tail. Every frame applied so far sat at the one
    /// aligned offset, so each is recorded on home's stream at the version that offset gave it, and the replay goes on
    /// as one opened multiplexed would; the witnesses of the frames below `lsn` folded as today's writer folded them.
    fn begin_multiplexed(&mut self, lsn: Lsn) -> Result<()> {
        let count = u64::try_from(self.records.len()).unwrap_or(u64::MAX);
        let first = self.head.0.saturating_add(1).saturating_sub(count).max(1);
        let stream = self.stream;
        for at in first..=self.head.0 {
            self.streams.push(Lsn(at), &stream)?;
        }
        self.multiplexed_from = Some(lsn);
        self.read_multiplexed(FoldScope::Home);
        Ok(())
    }

    /// The version of the frame `entry` at `lsn`.
    fn version_of(&self, lsn: Lsn, entry: &Entry<Record>) -> Result<Version> {
        if self.multiplexed { entry.coordinates.version(lsn) } else { self.stream.version(lsn) }
    }

    /// The version of the applied frame at `lsn`.
    fn version_at(&self, lsn: Lsn) -> Result<Version> {
        if !self.multiplexed {
            return self.stream.version(lsn);
        }
        self.streams.version(lsn)
            .ok_or_else(|| Anomaly::fault("rtdb/version-unmapped", "A log position names no applied frame of any stream"))
    }

    /// The log position of the frame of the stream `ordinal` at `version`.
    fn own_lsn(&self, ordinal: u32, version: Version) -> Result<Lsn> {
        if !self.multiplexed {
            return self.stream.own_lsn(version);
        }
        self.streams.stream(ordinal)
            .ok_or_else(|| Anomaly::fault("rtdb/version-unmapped", "A version names no record of this stream"))?
            .own_lsn(version)
    }

    /// What this replay folds of a frame of `stream`.
    fn folds(&self, stream: FrameStream) -> Folds {
        folds(self.multiplexed, self.scope, stream)
    }

    /// Folds what home's global record at `version` changes for another shard (V6): a `Place` into its placement map,
    /// a transaction's metadata effects that address no table (definitions, custody) at the time home's record took
    /// and the placement classes it declares, and a `Restored` into the shard's own restore ([`HeadState::restored_shard`]), as its live writer applies them.
    /// Home's rows are home's; a retention-only transaction folds here too, as home ships it to every shard without
    /// its gating a grant ([`crate::log_entry::folds_on_shards`]). An erase-ledger record or another masking record
    /// is an ordering point only, until the erasure of shards is built. A timed global transaction is one record: it folds at
    /// its own version, as home ships it to a live shard; there is no `Settle` or `Refuse` of it.
    fn fold_global(&mut self, version: Version, record: &Record, sections: &rtdb_history::Entry) -> Result<()> {
        if self.rooted(version) {
            return Ok(());
        }
        for section in sections.sections() {
            match section.family() {
                <rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_format::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                    self.install_edited_census(version)?;
                }
                <rtdb_fold_persisted::sections::LineageMask as rtdb_format::schema::Schema>::NAME => {
                    let mask: rtdb_fold_persisted::sections::LineageMask = section.decode()?;
                    let erases: Vec<([u8; 16], u64)> = mask.erases.iter().map(|(id, pos)| (id.0, pos.0)).collect();
                    self.install_masked_census(version, &erases)?;
                }
                <rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME => {
                    let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                    let restore = Restore {
                        position: position.0, cap: Timestamp(cap), at: version.0, through: at.0, root,
                        kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                        scope_change,
                        previous_marker: previous_marker.map(|marker| marker.0),
                    };
                    let restored = self.transactions.head().restored_shard(restore)?;
                    self.install_restore_census(version, restored)?;
                }
                <rtdb_fold_persisted::sections::TxBatch as rtdb_format::schema::Schema>::NAME => {
                    let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(sections)? else {
                        return Err(invalid("A transaction batch decodes to no transaction"));
                    };
                    self.fold_global_effects(version, &tx)?;
                }
                _ => {}
            }
        }
        match record {
            Record::Shard(ShardRecord::Place { places, shard, epoch }) => {
                let own = match self.scope { FoldScope::Home => ShardId::HOME, FoldScope::Shard(shard) => shard };
                self.transactions.fold_place(rtdb_fold_persisted::history::place_effect(places, *shard, *epoch, version.0), own)?;
            }
            Record::Shard(record @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })) => {
                self.transactions.fold_control(stage_2_effect(record, version)?)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Folds home's transaction `tx`'s metadata effects that address no table at home's cut, the
    /// global record's `version` and the time it took, and the placement classes it declares, as a shard applies a
    /// global record.
    fn fold_global_effects(&mut self, version: Version, tx: &crate::transact::ResolvedTransact) -> Result<()> {
        let time = tx.receipt().system_time;
        for effect in tx.effects() {
            if let Effect::Meta(change) = effect
                && change.addressed_table().is_none()
            {
                self.transactions.fold_global(change.clone(), version.0, time)?;
            }
        }
        self.transactions.fold_declared_placements(tx)?;
        Ok(())
    }

    /// Folds an `Adopted` of this scope's own stream (SHARD-v1 §8 step 2, §9 step 5, V8): the giver `from`'s frames
    /// that the stage-1 reference names, read where they lie in the retained log, each at a version at or below the
    /// `Place` at `place` and above what this state holds, restricted to the places this scope owns once the `Place`
    /// applied, in version order. The `Place` precedes the `Adopted` on the version line, so its scope already folded
    /// it. A merge (`merged`: the record names the giver's root) re-admitted the giver's files ahead of this in
    /// [`Committed::make_resident`], and the giver's entry then leaves the root of roots. A copied tail (stage 2: the
    /// giver's frames lie in its own log) carries each frame with its version ([`crate::log_entry::copied_frame`]).
    fn fold_adopted(&mut self, place: Version, from: ShardId, merged: bool, tail: &AdoptedTail) -> Result<()> {
        let own = match self.scope {
            FoldScope::Home => ShardId::HOME,
            FoldScope::Shard(shard) => shard,
        };
        let mut frames = Vec::new();
        match tail {
            AdoptedTail::Reference { first, last } => {
                if let Some(giver) = self.streams.stream(from.0) {
                    for at in *first..=*last {
                        let Some(held) = giver.version(Lsn(at)).filter(|held| *held <= place) else { continue };
                        let index = at.checked_sub(self.floor.0).and_then(|index| usize::try_from(index).ok())
                            .filter(|&index| index < self.records.len())
                            .ok_or_else(|| invalid("An Adopted names a frame below the retained log"))?;
                        frames.extend(adopted_frame(held, &self.records[index], &self.entry_sections[index])?);
                    }
                }
            }
            AdoptedTail::Copied(copied) => {
                for bytes in copied {
                    let (held, record, sections) = crate::log_entry::decode_copied(bytes)?;
                    if held <= place {
                        frames.extend(adopted_frame(held, &record, &sections)?);
                    }
                }
            }
        }
        for (held, at, record) in frames {
            if self.rooted(held) || at.0 <= self.transactions.head().cut().basis.position() {
                continue;
            }
            let TransactionRecord::Tx(tx) = record;
            let head = self.transactions.head().clone();
            let placement = head.meta.shard_placement().clone();
            let retained = tx.retaining_places(&head, |at| placement.owner(at).shard == own)?;
            self.transactions.apply(at.0, TransactionRecord::Tx(retained))?;
        }
        if merged {
            let head = self.transactions.head().clone();
            if head.catalog().shard_roots().iter().any(|root| root.shard == from) {
                let roots = head.catalog().shard_roots().iter().filter(|root| root.shard != from).cloned().collect();
                let catalog = head.catalog().with_shard_roots(roots)?;
                self.transactions.rebase(head.with_catalog(Arc::new(catalog)))?;
            }
        } else if own != ShardId::HOME
            && (from == ShardId::HOME || !self.transactions.head().meta.shard_placement().ranges_of(from).is_empty())
        {
            let head = self.transactions.head().with_zero_census_moments();
            self.transactions.rebase(head)?;
        }
        Ok(())
    }

    /// Moves the applied position past the record at `lsn`.
    fn advance(&mut self, lsn: Lsn, epoch: WriterEpoch, record: Record, sections: rtdb_history::Entry, charge: u64) {
        self.epoch = epoch;
        self.head = lsn;
        self.tail = None;
        self.records.push(record);
        self.entry_sections.push(sections);
        self.record_charges.push_back(charge);
        self.retained_bytes += charge;
    }

    /// Whether a catalog record at `lsn` is already folded into the opened root.
    fn rooted_catalog(&self, lsn: Lsn) -> bool {
        self.root.as_ref().is_some_and(|root| lsn <= root.at)
    }

    /// Whether `event` at `lsn` is a catalog record the root object this state opened from already folds. A flush
    /// root's object covers the tip its `FlushCut` follows, and the flush's own records follow that cut before its
    /// `RootPublish`: the
    /// catalog decides a folded publication `AlreadyApplied`, which stepping again would refuse, and a folded removal
    /// names no lifetime it still holds, which stepping again would only move the catalog's position for. A later
    /// writer's record is never already folded, so a root object that was never published skips nothing of its
    /// successor's.
    fn folded_into_opened_root(&self, version: Version, event: &CatalogEvent) -> Result<bool> {
        if !self.opened_before_publish {
            return Ok(false);
        }
        let catalog = self.transactions.head().catalog();
        Ok(match event {
            CatalogEvent::Removed(names) => !catalog.names_any_life(names)
                .map_err(|refusal| Anomaly::fault("rtdb/replay-removed", format!("The catalog refused a removal: {:?}", refusal.0)))?,
            // A drop the root folded records its own position on each table it named that holds statistics.
            CatalogEvent::DropSketches(tables) => {
                let at = version;
                let registry = catalog.table_catalog();
                tables.iter().all(|dropped| registry.table_of(dropped.oid).and_then(|table| registry.metadata(table))
                    .is_none_or(|meta| meta.sketches_dropped.is_some_and(|drop| drop.at >= at)))
            }
            _ => matches!(catalog.step(version, event),
                Err(rtdb_fold_persisted::catalog::CatalogRefusal(rtdb_fold_persisted::catalog::Decision::AlreadyApplied))),
        })
    }

    /// Loads the catalog leaves the entry at `lsn` folds, ahead of the synchronous `apply` that steps them.
    /// Ahead of an `RootPublish`, a head naming a sketch page it does not hold as stored takes the page the published root
    /// names, since only the writer that stored it knows its digest.
    pub async fn make_resident(&mut self, lsn: Lsn, entry: &Entry<Record>) -> Result<()> {
        // A frame only a multiplexed log holds turns an aligned home replay multiplexed before anything of it is read
        // ahead or applied ([`Committed::begin_multiplexed`]).
        if !self.multiplexed && self.scope == FoldScope::Home && multiplexes(entry) {
            self.begin_multiplexed(lsn)?;
        }
        if let Some(section) = entry.sections.section(<rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME)
            && self.folds(entry.coordinates.stream) != Folds::Nothing
        {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = entry.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as rtdb_format::schema::Schema>::NAME)
                    .ok_or_else(|| Anomaly::fault("rtdb.census/missing-snapshot", "The restore entry carries no persisted census snapshot"))?
                    .decode()?;
                let restore = Restore {
                    position: position.0, cap: Timestamp(cap), at: version.0, through: at.0, root,
                    kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                    scope_change,
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let head = self.transactions.head();
                let restored = match self.scope {
                    FoldScope::Home => head.restored(restore.clone())?,
                    FoldScope::Shard(_) => head.restored_shard(restore.clone())?,
                };
                let shard = match self.scope {
                    FoldScope::Home => self.multiplexed.then_some(ShardId::HOME),
                    FoldScope::Shard(shard) => Some(shard),
                };
                let census = restored.load_restore_census(&restore, &snapshot.entries, shard).await?;
                self.prepared_census = Some((version, census));
            }
        }
        if let Some(section) = entry.sections.section(<rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_format::schema::Schema>::NAME)
            && self.folds(entry.coordinates.stream) != Folds::Nothing
        {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let edit: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = entry.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as rtdb_format::schema::Schema>::NAME)
                    .ok_or_else(|| Anomaly::fault("rtdb.census/missing-snapshot", "The census register edit carries no persisted census snapshot"))?
                    .decode()?;
                let shard = match self.scope {
                    FoldScope::Home => self.multiplexed.then_some(ShardId::HOME),
                    FoldScope::Shard(shard) => Some(shard),
                };
                let census = self.transactions.head().load_edited_census(edit.previous, &edit.declaration, &snapshot.entries, shard).await?;
                self.prepared_census = Some((version, census));
            }
        }
        if entry.sections.section(<rtdb_fold_persisted::sections::LineageMask as rtdb_format::schema::Schema>::NAME).is_some()
            && self.folds(entry.coordinates.stream) != Folds::Nothing
        {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = entry.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as rtdb_format::schema::Schema>::NAME)
                    .ok_or_else(|| Anomaly::fault("rtdb.census/missing-snapshot", "The lineage mask carries no persisted census snapshot"))?
                    .decode()?;
                let shard = match self.scope { FoldScope::Home => ShardId::HOME, FoldScope::Shard(shard) => shard };
                let census = self.transactions.head().load_lineage_mask_census(&snapshot.entries, shard).await?;
                self.prepared_census = Some((version, census));
            }
        }
        if let Some(event) = rtdb_fold_persisted::catalog::roots::catalog_event(&entry.sections)? {
            let head = self.transactions.head();
            let resident = head.make_event_resident(&event).await?;
            self.transactions.rebase(resident)?;
        }
        if let Some(section) = entry.sections.section(<rtdb_history::lineage::ForkMaterialized as rtdb_format::schema::Schema>::NAME)
            && !self.rooted(self.version_of(lsn, entry)?)
        {
            let materialized: rtdb_history::lineage::ForkMaterialized = section.decode()?;
            let head = self.transactions.head();
            if head.meta.fork_edge().is_some_and(|edge| edge.predecessor.through.0 <= materialized.at.0)
                && head.meta.fork_caps().iter().all(|cap| cap.at <= materialized.at.0)
            {
                let localized = head.localize_fork_pages().await?;
                self.transactions.rebase(localized)?;
            }
        }
        let root_publish = entry.sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>()?;
        // Home's root on its multiplexed log is the root of roots: the other shards' roots it lists were written by those
        // shards and never folded from home's stream, so they are read from the published top page ahead of the
        // synchronous apply, which then checks the whole image against it (SHARD-v1 §8 "Root of roots").
        if self.multiplexed
            && let Some(root_publish) = root_publish.as_ref()
            && self.folds(entry.coordinates.stream) == Folds::All
            && !self.rooted_catalog(lsn)
        {
            let head = self.transactions.head().clone();
            let published = ObjectRef {
                name: rtdb_fold_persisted::catalog::root_name(head.catalog().database_id(), root_publish.0.through), digest: root_publish.0.root,
            };
            let listed = head.catalog().install_listed(published).await?;
            if listed.shard_roots() != head.catalog().shard_roots() {
                let catalog = head.catalog().with_shard_roots(listed.shard_roots().to_vec())?;
                self.transactions.rebase(head.with_catalog(Arc::new(catalog)))?;
            }
        }
        // A merge's catalog-only re-admission of the giver's files (SHARD-v1 §8 step 3), read ahead of the synchronous
        // apply: the giver's root as the root of roots lists it, every live file of which becomes this catalog's own at
        // the `Adopted`'s version.
        if self.multiplexed
            && let Record::Shard(ShardRecord::Adopted { from, root: Some(digest), .. }) = &entry.record
            && self.folds(entry.coordinates.stream) == Folds::All
        {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let head = self.transactions.head().clone();
                let listed = head.catalog().shard_roots().iter().find(|root| root.shard == *from && root.root.digest == *digest).cloned()
                    .ok_or_else(|| invalid("An Adopted names a merged shard's root the root of roots does not list"))?;
                let giver = head.shard_root_head(&listed).await?;
                let readmitted = head.readmitted(version, &giver).await?;
                self.transactions.rebase(readmitted)?;
            }
        }
        if let Some(root_publish) = root_publish.as_ref() && self.transactions.head().catalog().adopts_sketches() {
            let head = self.transactions.head();
            let root = ObjectRef { name: rtdb_fold_persisted::catalog::root_name(head.catalog().database_id(), root_publish.0.through), digest: root_publish.0.root };
            let adopted = head.with_adopted_sketches(root).await?;
            self.transactions.rebase(adopted)?;
        }
        Ok(())
    }

    fn install_restore_census(&mut self, version: Version, restored: HeadState) -> Result<()> {
        let (_, census) = self.prepared_census.take().filter(|(prepared, _)| *prepared == version)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))?;
        self.transactions.rebase(restored.with_census(census))
    }

    fn install_edited_census(&mut self, version: Version) -> Result<()> {
        let (_, census) = self.prepared_census.take().filter(|(prepared, _)| *prepared == version)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))?;
        self.transactions.rebase(self.transactions.head().clone().with_edited_census(version.0, census))
    }

    fn install_masked_census(&mut self, version: Version, erases: &[([u8; 16], u64)]) -> Result<()> {
        let (_, census) = self.prepared_census.take().filter(|(prepared, _)| *prepared == version)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))?;
        let head = self.transactions.head().clone().with_folded_lineage_mask(erases, census);
        self.transactions.rebase(head)
    }

    /// Steps the catalog, whose touched tables `make_resident` already loaded.
    fn step_catalog(&mut self, version: Version, event: CatalogEvent) -> Result<()> {
        let stepped = self.transactions.head().step(version, &event)?;
        self.transactions.rebase(stepped)
    }

    /// Builds the stream map from the frames (SHARD-v1 §11 F2) and returns the frame's version. Aligned: the first frame
    /// applied over no root fixes the offset, and every later frame, like every frame above a root, must sit at it.
    /// Multiplexed: the frame's version is its own header's and lies above its stream's last (V1), and another shard's
    /// frame names that shard's current epoch, as home's placement map holds it here, and home's epoch (V9). A home-scope
    /// replay also keeps `stream` at the aligned map the park hand-back resumes on (SHARD-v1 §9): offset
    /// `d = v − lsn` of the frame holding the log's highest version `v`, so the single-stream writer's next frame, of
    /// stream 0 at ordinal 0, holds `v + 1` at the next log position, above every version any stream holds (V1).
    fn read_stream(&mut self, lsn: Lsn, entry: &Entry<Record>) -> Result<Version> {
        let coordinates = &entry.coordinates;
        if self.multiplexed {
            // A frame the opened root covers was checked by the replay that built the root, against the placement map
            // of its own time, which a shard root's newer map no longer holds.
            if !self.rooted(coordinates.version(lsn)?) {
                check_epochs(self.transactions.head().meta.shard_placement(), entry.epoch, lsn, coordinates)?;
            }
            let hand_back = if self.scope == FoldScope::Home {
                let version = coordinates.version(lsn)?;
                let top = self.streams.heads().map(|(_, held)| held).max().unwrap_or(version).max(version);
                let aligned = if top.0 < lsn.0 {
                    FrameCoordinates::default()
                } else {
                    FrameCoordinates::aligned_at(lsn, top)?
                };
                Some(aligned)
            } else {
                None
            };
            let version = self.streams.push(lsn, coordinates)?;
            if rtdb_fold_persisted::sections::is_idle_marker(&entry.record, &entry.sections) {
                self.streams.mark(version);
            }
            if let Some(aligned) = hand_back {
                self.stream = aligned;
            }
            return Ok(version);
        }
        let stream = coordinates.require_aligned()?;
        let version = stream.version(lsn)?;
        if self.stream_fixed {
            self.stream.check_aligned(lsn, version)?;
        } else {
            self.stream = stream;
            self.stream_fixed = true;
        }
        Ok(version)
    }

    pub fn apply(&mut self, lsn: Lsn, entry: Entry<Record>, charge: u64) -> Result<Option<Receipt>> {
        if !replay_order::admits_entry(next(self.head)?.0, lsn.0, self.epoch.0, entry.epoch.0) {
            return Err(invalid("The log records are out of order"));
        }
        // Refused before its header's witness folds, so a refused record leaves the replay as it was. A `Place` folds
        // into the placement map and an `Adopted` names a tail already in the log, neither of which a database of one
        // shard ever writes (SHARD-v1 §8, §9). The cross-shard protocol's records (§6) are read only from home's
        // multiplexed log.
        if let Record::Shard(record) = &entry.record
            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })
            && !(self.multiplexed && (cross_shard(record) || stage_2(record)))
        {
            return Err(record.unsupported());
        }
        let frame_version = self.read_stream(lsn, &entry)?;
        for rtdb_log::FoldedWitness { through, witness } in &entry.witnessed {
            // The lower bound never falls, as the writer that folded it kept it.
            let lo = self.witnessed.as_ref().map_or(witness.lo, |folded| folded.lo.max(witness.lo));
            self.witnessed = Some(logkeeper_contract::TimeWitness { lo, ..witness.clone() });
            self.witnesses.insert(*through, witness.clone());
            // Keeper witnesses are physical facts about the log. In stage 1 home owns the one multiplexed log, and its
            // writer folds the witnesses of every frame of it, from every stream, before and after a split, as the
            // single writer does; so does a replay of it, byte for byte. A writer of another shard folds none, and
            // its replay folds none. In stage 2 each own-log shard's witnesses belong to its own log, and home's log
            // holds only home's frames, so home folds only its own log's.
            if self.scope == FoldScope::Home {
                self.transactions.fold_control(FoldMetaEffect::Witnessed { lo: Timestamp(witness.lo) })?;
            }
        }
        if self.witnesses.len() > 1 {
            let newest = self.witnesses.pop_last();
            self.witnesses.clear();
            self.witnesses.extend(newest);
        }
        match self.folds(entry.coordinates.stream) {
            Folds::All => {}
            Folds::Global => {
                self.fold_global(frame_version, &entry.record, &entry.sections)?;
                self.advance(lsn, entry.epoch, entry.record, entry.sections, charge);
                return Ok(None);
            }
            Folds::Nothing => {
                self.advance(lsn, entry.epoch, entry.record, entry.sections, charge);
                return Ok(None);
            }
        }
        if let Some(fork) = entry.fork {
            let parent = Uuid::from(fork.parent());
            let catalog = fork.catalog();
            let expected = ForkEdge {
                predecessor: Cut {
                    database_id: rtdb_fold_persisted::catalog::database_id(parent),
                    through: Version(catalog.through.0),
                },
                evidence: catalog.root,
            };
            if self.root.is_some() || Some(frame_version.0) != catalog.through.0.checked_add(1)
                || self.head.0.checked_add(1) != Some(lsn.0)
                || self.transactions.head().meta.birth_edge() != Some(expected)
            {
                return Err(invalid("A fork child's genesis must name its inherited catalog"));
            }
            if fork.filter().map(|digest| digest.0) != self.expected_fork_filter_digest {
                return Err(invalid("The genesis opens another filter than its birth root"));
            }
            self.expected_fork_filter_digest = None;
            self.forked = Some((parent, ForkPin { at: catalog.through.0, root: catalog.root, cap: catalog.cap_time.map(Timestamp), exact: None }));
        }
        let mut receipt = None;
        for section in entry.sections.sections() {
            match section.family() {
                <rtdb_history::admission::SchemaAdmitted as rtdb_format::schema::Schema>::NAME => {
                    let admission: rtdb_history::admission::SchemaAdmitted = section.decode()?;
                    let mut head = self.transactions.head().clone();
                    head.meta = Arc::new(head.meta.admit_schemas(admission, &rtdb_fold_persisted::catalog::roots::host_inventory())?);
                    self.transactions.rebase(head)?;
                }
                <rtdb_history::lineage::ForkPinned as rtdb_format::schema::Schema>::NAME => {
                    let pinned: rtdb_history::lineage::ForkPinned = section.decode()?;
                    if !self.rooted(frame_version) {
                        let pin = PinnedRoot { at: pinned.at.0, root: pinned.root };
                        self.transactions.fold_control(FoldMetaEffect::ForkPinned { child: pinned.child.0, pin })?;
                    }
                }
                <rtdb_history::lineage::ForkReleased as rtdb_format::schema::Schema>::NAME => {
                    let released: rtdb_history::lineage::ForkReleased = section.decode()?;
                    if !self.rooted(frame_version) {
                        self.transactions.fold_control(FoldMetaEffect::ForkReleased { child: released.child.0 })?;
                    }
                }
                <rtdb_history::lineage::ForkMaterialized as rtdb_format::schema::Schema>::NAME => {
                    let materialized: rtdb_history::lineage::ForkMaterialized = section.decode()?;
                    if !self.rooted(frame_version) {
                        self.transactions.fold_control(FoldMetaEffect::ForkMaterialized { at: materialized.at.0 })?;
                    }
                }
                <rtdb_fold_persisted::sections::HistoryPin as rtdb_format::schema::Schema>::NAME => {
                    let pin: rtdb_fold_persisted::sections::HistoryPin = section.decode()?;
                    if !self.rooted(frame_version) {
                        let (after, original_at) = (pin.after.map(|after| after.0), pin.original_at.map(|at| at.0));
                        let position = frame_version.0;
                        if original_at.is_some_and(|at| at >= position || after.is_some_and(|cursor| at <= cursor)) {
                            return Err(invalid("A history pin renewal names an invalid original position"));
                        }
                        let effect = FoldMetaEffect::Pin {
                            name: pin.name, time: Timestamp(pin.time), expires: Timestamp(pin.expires),
                            at: Some(original_at.unwrap_or(position)), after,
                        };
                        self.transactions.fold_control(effect)?;
                    }
                }
                <rtdb_fold_persisted::sections::HistoryPinReleased as rtdb_format::schema::Schema>::NAME => {
                    let released: rtdb_fold_persisted::sections::HistoryPinReleased = section.decode()?;
                    if !self.rooted(frame_version) {
                        self.transactions.fold_control(FoldMetaEffect::ReleasePin { name: released.name })?;
                    }
                }
                <rtdb_fold_persisted::sections::HistoryWindow as rtdb_format::schema::Schema>::NAME => {
                    let window: rtdb_fold_persisted::sections::HistoryWindow = section.decode()?;
                    if !self.rooted(frame_version) {
                        self.transactions.fold_control(FoldMetaEffect::SetHistoryWindow { micros: window.micros })?;
                    }
                }
                <rtdb_fold_persisted::sections::Punctured as rtdb_format::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::Punctured = section.decode()?;
                }
                <rtdb_fold_persisted::sections::LineageMask as rtdb_format::schema::Schema>::NAME => {
                    let mask: rtdb_fold_persisted::sections::LineageMask = section.decode()?;
                    if !self.rooted(frame_version) {
                        let erases: Vec<([u8; 16], u64)> = mask.erases.iter().map(|(id, pos)| (id.0, pos.0)).collect();
                        self.install_masked_census(frame_version, &erases)?;
                    }
                }
                <rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_format::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                    if !self.rooted(frame_version) {
                        self.install_edited_census(frame_version)?;
                    }
                }
                <rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME => {
                    let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                    if !self.rooted(frame_version) {
                        if let Some(scope) = &scope_change {
                            use rtdb_history::lineage::restore::RestoreCutProof;

                            let marker = frame_version.0;
                            let proof = scope.proof.as_ref().ok_or_else(|| invalid("A restore frame has no receipt for its surviving cut"))?;
                            let meta = &self.transactions.head().meta;
                            let matches_basis = match proof {
                                RestoreCutProof::ForkBirth(_) => meta.succeeds_loss().is_none()
                                    && meta.birth_edge().is_some_and(|edge| position.0 <= edge.predecessor.through.0),
                                RestoreCutProof::DeclaredLoss => meta.succeeds_loss().is_some()
                                    && position.0 == meta.birth_edge().map_or(0, |edge| edge.predecessor.through.0),
                                _ => true,
                            };
                            if scope.database != self.transactions.head().cut().basis.database_id()
                                || scope.successor_epoch != entry.epoch.0 || at.0.checked_add(1) != Some(marker)
                                || scope.cut_time_micros.map_or(
                                    cap != i64::MIN && !matches!(proof, RestoreCutProof::ForkBirth(_)),
                                    |time| time != cap,
                                )
                                || !matches_basis || !crate::restore_proof::authenticates_restore(proof, scope.database, position.0, scope.cut_time_micros)
                            {
                                return Err(invalid("A restore frame disagrees with its scope or cut"));
                            }
                        }
                        let restore = Restore {
                            position: position.0, cap: Timestamp(cap), at: frame_version.0, through: at.0, root,
                            kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                            scope_change,
                            previous_marker: previous_marker.map(|marker| marker.0),
                        };
                        let restored = self.transactions.head().restored(restore)?;
                        self.install_restore_census(frame_version, restored)?;
                    }
                }
                <rtdb_fold_persisted::sections::CensusSnapshot as rtdb_format::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::CensusSnapshot = section.decode()?;
                }
                <rtdb_fold_persisted::sections::CatalogPublish as rtdb_format::schema::Schema>::NAME => {
                    let publication = section.decode::<rtdb_fold_persisted::sections::CatalogPublish>()?.0;
                    if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &CatalogEvent::Publish(publication.clone()))? {
                        if publication.publication().horizon.is_some_and(|horizon| horizon > self.compaction_horizon()) {
                            return Err(invalid("A publication drops versions a hold or the history floor still keeps"));
                        }
                        self.step_catalog(frame_version, CatalogEvent::Publish(publication))?;
                    }
                }
                <rtdb_fold_persisted::sections::Removed as rtdb_format::schema::Schema>::NAME => {
                    let removed: rtdb_fold_persisted::sections::Removed = section.decode()?;
                    let event = CatalogEvent::Removed(removed.names);
                    if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &event)? {
                        self.step_catalog(frame_version, event)?;
                    }
                }
                <rtdb_fold_persisted::sections::SketchesDropped as rtdb_format::schema::Schema>::NAME => {
                    let dropped: rtdb_fold_persisted::sections::SketchesDropped = section.decode()?;
                    let event = CatalogEvent::DropSketches(dropped.tables);
                    if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &event)? {
                        self.step_catalog(frame_version, event)?;
                    }
                }
                <rtdb_fold_persisted::sections::FlushCut as rtdb_format::schema::Schema>::NAME => {
                    let rtdb_fold_persisted::sections::FlushCut { through_tx, seal } = section.decode()?;
                    let position = frame_version.0;
                    // The opened flush root's own cut, whose root covers the tip this record follows.
                    let own = self.opened_before_publish && self.rooted_through().is_some_and(|through| through + 1 == position);
                    self.opened_before_publish &= own;
                    if !own && !self.rooted(frame_version) {
                        let hi = self.transactions.head().live().latest_completed_tx()
                            .filter(|hi| u64::try_from(hi.tx_id.0).ok() == Some(through_tx.0))
                            .ok_or_else(|| invalid("A flush cut must freeze the live head"))?;
                        if self.cut.is_some() {
                            return Err(invalid("A flush cut begins while another is unpublished"));
                        }
                        let seal = logkeeper_contract::BatchSeal::decode(&seal).ok_or_else(|| invalid("A flush cut's seal does not decode"))?;
                        if next(seal.last)? != lsn {
                            return Err(invalid("A flush cut's seal is not over the tip it follows"));
                        }
                        let head = self.transactions.head().seal_live();
                        self.cut = Some(PendingCut { at: position, hi, meta: Arc::clone(&head.meta), seal });
                        self.transactions.rebase(head)?;
                    }
                }
                <rtdb_fold_persisted::sections::RootPublish as rtdb_format::schema::Schema>::NAME => {
                    let root_publish = section.decode::<rtdb_fold_persisted::sections::RootPublish>()?.0;
                    // The opened flush root's own `RootPublish` is folded into the state it opened.
                    let own = std::mem::take(&mut self.opened_before_publish)
                        && self.root.as_ref().is_some_and(|root| root.names_root_of(&root_publish));
                    if !self.rooted_catalog(lsn) && !own {
                        // A re-publication names the newest root again, whose own publication the head has since folded.
                        let republished = self.root_publishes.as_ref().is_some_and(|(_, newest)| newest.names_root_of(&root_publish));
                        // A data root is the state at its cut's tip: the catalog with the cut's publications, and the fold
                        // metadata frozen there. A catalog-only root is the state after the record before its publication.
                        let cut = self.cut.as_ref().filter(|cut| !republished && root_publish.frontier.0 == cut.through()).cloned();
                        if !republished && cut.is_none() && root_publish.through.0 != lsn.0 - 1 {
                            return Err(invalid("The publication names a position other than the one its root covers"));
                        }
                        if root_publish.frontier != self.version_at(Lsn(root_publish.through.0))? {
                            return Err(invalid("The publication's frontier is not the version of the record its root covers"));
                        }
                        // The floor trails the root by the window its own image folded, which is what a replica opening
                        // from it reads.
                        let (mut image, window) = match (self.root_catalog.as_ref().filter(|_| republished), &cut) {
                            (Some(root), _) if self.names_newest_root()? => {
                                let meta = root.fold_meta::<FoldMeta>()?.ok_or_else(|| invalid("The re-published root records no fold metadata"))?;
                                ((**root).clone(), meta.readable_window())
                            }
                            (Some(_), _) => return Err(invalid("The re-published root is not the applied catalog")),
                            (None, cut) => {
                                let head = self.transactions.head();
                                let meta = cut.as_ref().map_or(head.meta.as_ref(), |cut| cut.meta.as_ref())
                                    .compact_writer_history(root_publish.writer_history_floor)?;
                                (head.catalog().with_fold_meta(&meta)?, meta.readable_window())
                            }
                        };
                        // An image naming a sketch page the root does not name as it does has no digest, and differs.
                        if image.top_digest().ok() != Some(root_publish.root) || image.fold_digest().ok() != Some(root_publish.fold) {
                            return Err(invalid("The publication names a catalog root other than the applied one"));
                        }
                        if let Some((_, newest)) = self.root_publishes.as_ref().filter(|_| republished)
                            && (newest.root_publish.t_through != root_publish.t_through
                                || newest.root_publish.reader_lease_floor != root_publish.reader_lease_floor
                                || newest.root_publish.writer_history_floor != root_publish.writer_history_floor)
                        {
                            return Err(invalid("The re-publication changes its root’s system time or reader lease floor"));
                        }
                        if !self.transactions.head().live().tables_through(rtdb_value::position::TxId(i64::try_from(root_publish.frontier.0)
                            .map_err(|_| invalid("A published position exceeds the transaction id range"))?)).is_empty()
                        {
                            return Err(invalid("The published root covers live rows no file it names holds"));
                        }
                        if cut.is_some() {
                            self.cut = None;
                        }
                        let newest = RootPublished {
                            at: lsn,
                            root: ObjectRef { name: rtdb_fold_persisted::catalog::root_name(image.database_id(), root_publish.through), digest: root_publish.root },
                            root_publish: root_publish.clone(),
                        };
                        // The head goes on from the published image, so the pages it names next follow the ones this root wrote,
                        // with the root's own publication folded into it.
                        // The floor goes on from the head's, which a re-published root's own image may trail.
                        image.release_stored_bodies();
                        let image = Arc::new(image);
                        let head = self.transactions.head().clone();
                        let floor = FoldImage { readable_from: head.catalog().fold().readable_from, ..image.fold().clone() };
                        let mut unpinned = floor.clone();
                        unpinned.fold_publish(root_publish.t_through, window, None);
                        if root_publish.reader_lease_floor > unpinned.read_floor() {
                            return Err(invalid("The published reader lease floor exceeds the history floor"));
                        }
                        let catalog = image.with_fold(floor).with_published(root_publish.t_through, window, head.meta.oldest_pin());
                        let meta = Arc::new(head.meta.compact_writer_history(root_publish.writer_history_floor)?);
                        self.transactions.rebase(head.with_catalog(Arc::new(catalog)).with_meta(meta))?;
                        self.root_catalog = Some(image);
                        self.root_publishes = Some(match self.root_publishes.take() {
                            Some((_, current)) => (Some(current), newest),
                            None => (None, newest),
                        });
                    }
                }
                // A transaction: its batch with its metadata sections spliced back ahead of the batch's effects, which
                // staging it again must build alike.
                <rtdb_fold_persisted::sections::TxBatch as rtdb_format::schema::Schema>::NAME => {
                    let record = TransactionRecord::from_entry(&entry.sections)?.ok_or_else(|| invalid("A transaction batch decodes to no transaction"))?;
                    if !self.rooted(frame_version) {
                        receipt = self.transactions.apply(frame_version.0, record)?;
                    }
                }
                // A transaction's definitions and scoped hold, which fold with its batch.
                <rtdb_fold_persisted::history::TableDefinitions as rtdb_format::schema::Schema>::NAME
                | <rtdb_fold_persisted::history::ScopedHoldEdit as rtdb_format::schema::Schema>::NAME => {
                    if entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_format::schema::Schema>::NAME).is_none() {
                        return Err(invalid("A definitions or scoped hold section is carried only by a transaction"));
                    }
                }
                // A restore's rewind of the source (Pass F X7-r), which the entry's `Restored` already folded through
                // the head's restore; every other source step is a transaction's, which folds with its batch.
                rtdb_source_state::SOURCE_SECTION_FAMILY => {
                    let carrier = match section.decode()? {
                        rtdb_source_state::SourceSection::Rewind => <rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME,
                        rtdb_source_state::SourceSection::ForkInherit => return Err(invalid("A fork's source inheritance is never a log section")),
                        _ => <rtdb_fold_persisted::sections::TxBatch as rtdb_format::schema::Schema>::NAME,
                    };
                    if entry.sections.section(carrier).is_none() {
                        return Err(invalid("A source rewind is carried only by a restore, and a source step only by a transaction"));
                    }
                }
                family => return Err(invalid(&format!("Unclaimed section family {family}"))),
            }
        }
        match &entry.record {
            Record::Shard(ShardRecord::Place { places, shard, epoch }) => {
                if !self.rooted(frame_version) {
                    let own = match self.scope { FoldScope::Home => ShardId::HOME, FoldScope::Shard(shard) => shard };
                    self.transactions.fold_place(rtdb_fold_persisted::history::place_effect(places, *shard, *epoch, frame_version.0), own)?;
                }
            }
            // Stage 2's records (SHARD-v1 §9, V7): where a shard's stream lives, and the version lease. Only home's
            // multiplexed log holds one, which the guard above checks.
            Record::Shard(record @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })) => {
                if !self.rooted(frame_version) {
                    self.transactions.fold_control(stage_2_effect(record, frame_version)?)?;
                }
            }
            // The adopted frames are in the log already, read where they lie (SHARD-v1 §9 step 2). A database of one
            // stream never writes one.
            Record::Shard(ShardRecord::Adopted { place, from, root, tail }) => {
                if self.multiplexed && !self.rooted(frame_version) {
                    self.fold_adopted(Version(*place), *from, root.is_some(), tail)?;
                }
            }
            // The cross-shard protocol (SHARD-v1 §6): a slot installs a hold, which is its writer's; the coordinator's
            // settle is the commit point, whose shares the participants' applies carry; a void releases the hold. Only
            // an apply folds: its share, at the slot's version, the transaction's one serialization point on every
            // participant. Its frame's own version says whether a root already holds it.
            Record::Shard(ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Void { .. }) => {}
            Record::Shard(ShardRecord::Apply { slot, share }) => {
                if !self.rooted(frame_version) {
                    let own = match self.scope {
                        FoldScope::Home => ShardId::HOME,
                        FoldScope::Shard(shard) => shard,
                    };
                    let record = crate::log_entry::share_for(share, self.transactions.head(), own)?;
                    receipt = self.transactions.apply(*slot, record)?;
                }
            }
            // Its header's witness is all it carries, folded above.
            Record::Beacon => {}
        }
        self.advance(lsn, entry.epoch, entry.record, entry.sections, charge);
        Ok(receipt)
    }
}

/// Whether `record` is one of the cross-shard protocol's (SHARD-v1 §6), which only home's multiplexed log holds.
fn cross_shard(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. })
}

/// Whether `entry` is a frame only home's multiplexed log holds: another shard's, a split's `Place` or `Adopted`, which
/// the writer of shards appends and no database of one shard writes (§8), a cross-shard record (§6), or one of stage 2's
/// global records (§9, V7).
fn multiplexes(entry: &Entry<Record>) -> bool {
    entry.coordinates.stream != FrameStream::Home
        || matches!(&entry.record, Record::Shard(record)
            if matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. }) || cross_shard(record) || stage_2(record))
}

/// Whether `record` is one of stage 2's global records (SHARD-v1 §9, V7), which only home's multiplexed log holds.
fn stage_2(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })
}

/// The placement map's fold of stage 2's global record `record` at `version`.
pub fn stage_2_effect(record: &ShardRecord, version: Version) -> Result<FoldMetaEffect> {
    use rtdb_fold_persisted::history::{lease_effect, prepare_effect, stream_effect};
    Ok(match record {
        ShardRecord::Prepare { shard, database } => prepare_effect(*shard, *database, version.0),
        ShardRecord::Stream { shard, database } => stream_effect(*shard, *database, version.0),
        ShardRecord::VersionLease { through_version, through_micros } => lease_effect(*through_version, *through_micros),
        record => return Err(record.unsupported()),
    })
}

/// What an adopted giver frame at `held` folds, and at which version: a transaction at its own, a cross-shard share at
/// its slot's, whose frame's version says whether a root holds it; nothing for any other record.
fn adopted_frame(held: Version, record: &Record, sections: &rtdb_history::Entry) -> Result<Option<(Version, Version, TransactionRecord)>> {
    if let Some(transaction) = TransactionRecord::from_entry(sections)? {
        return Ok(Some((held, held, transaction)));
    }
    Ok(match record {
        Record::Shard(ShardRecord::Apply { slot, share }) => Some((held, Version(*slot), crate::log_entry::share_transaction(share)?)),
        _ => None,
    })
}

/// What a replay of `scope` folds of a frame of `stream`: everything while the log is not multiplexed (N = 1).
fn folds(multiplexed: bool, scope: FoldScope, stream: FrameStream) -> Folds {
    match (multiplexed, scope, stream) {
        (false, ..) | (true, FoldScope::Home, FrameStream::Home) => Folds::All,
        (true, FoldScope::Shard(_), FrameStream::Home) => Folds::Global,
        (true, FoldScope::Shard(own), FrameStream::Shard { shard, .. }) if own.0 == shard.get() => Folds::All,
        (true, ..) => Folds::Nothing,
    }
}

/// V9 on home's multiplexed log: a frame of another shard at `lsn` names that shard's epoch in `placement`, the
/// placement map as the frames before it leave it, and home's writer epoch `home`, which its entry carries.
fn check_epochs(
    placement: &rtdb_fold_persisted::history::ShardPlacement, home: WriterEpoch, lsn: Lsn, coordinates: &FrameCoordinates,
) -> Result<()> {
    let FrameStream::Shard { shard, epoch, home_epoch } = coordinates.stream else { return Ok(()) };
    let current = placement.epoch(ShardId(shard.get()));
    if home_epoch == home.0 && current == Some(epoch) {
        return Ok(());
    }
    Err(Anomaly::fault(SHARD_FRAME_STALE, format!(
        "A frame of shard {} at log position {} names epochs ({epoch}, {home_epoch}), not the current ({current:?}, {})",
        shard.get(), lsn.0, home.0,
    )))
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}

#[cfg(test)]
mod schema_admission_tests {
    use rtdb_format::schema::{Framed, SchemaId};
    use rtdb_history::admission::SchemaAdmitted;

    #[test]
    fn folding_an_unreadable_schema_admission_refuses_behind_schema() {
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let unknown = SchemaAdmitted::from_single("rtdb.test.UnknownFamily", SchemaId([0xaa; 32]));
        let section = Framed::encode(&unknown).unwrap().into_untyped();
        let decoded: SchemaAdmitted = section.decode().unwrap();
        let meta = rtdb_fold_persisted::meta::FoldMeta::new([1; 16]);
        assert_eq!(meta.admit_schemas(decoded, &inventory).unwrap_err().code, rtdb_format::BEHIND_SCHEMA);
    }
}

#[cfg(test)]
mod stage_2_tests {
    use super::*;

    #[test]
    fn stage_2_s_records_fold_into_the_placement_map() {
        use rtdb_fold_persisted::history::{OwnStream, VersionLease};
        let database = Uuid::from_u128(5);
        let records = [
            ShardRecord::Prepare { shard: ShardId(1), database },
            ShardRecord::Stream { shard: ShardId(1), database },
            ShardRecord::VersionLease { through_version: 90, through_micros: 7 },
        ];
        let mut meta = FoldMeta::new([1; 16]);
        for (offset, record) in records.iter().enumerate() {
            assert!(stage_2(record));
            meta = meta.apply(stage_2_effect(record, Version(4 + offset as u64)).unwrap()).unwrap();
        }
        let placement = meta.shard_placement();
        assert_eq!(placement.stream_of(ShardId(1)), Some(OwnStream { database: database.into_bytes(), since: 5 }));
        assert_eq!(placement.prepared().count(), 0);
        assert_eq!(placement.lease(), Some(VersionLease { through_version: 90, through_micros: 7 }));
        assert!(!stage_2(&ShardRecord::Void { slot: 1 }));
        assert_eq!(stage_2_effect(&ShardRecord::Void { slot: 1 }, Version(1)).unwrap_err().code,
            rtdb_format::log_record::shard::SHARD_RECORD_UNSUPPORTED);
    }
}

#[cfg(test)]
mod scan_tests {
    use super::*;

    #[test]
    fn record_scan_replay_distinguishes_retryable_gaps_from_regression() {
        let ReplayError::Regressed(error) = replay_scan_failure(ScanError::Regressed, None) else {
            panic!("a backward read withdraws the writer");
        };
        assert_eq!(error.code, "rtdb/log-regressed");
        for (error, code) in [
            (ScanError::Gap, "rtdb/log-unavailable"),
            (ScanError::Trimmed { floor: Lsn(3) }, rtdb_value::error::HISTORY_WINDOW),
            (ScanError::Read(SegmentLogError::Corrupted), "rtdb/log-corrupted"),
        ] {
            let ReplayError::Failed { error, resume: None } = replay_scan_failure(error, None) else {
                panic!("the failed replay has no sealed prefix to resume");
            };
            assert_eq!(error.code, code);
        }
    }
}

#[cfg(test)]
mod stream_index_tests {
    use super::*;

    #[test]
    fn a_scope_folds_its_own_stream_and_a_shard_takes_only_home_s_global_records() {
        use rtdb_log::frame_header::FrameStream;
        let shard = |ordinal| FrameStream::Shard { shard: std::num::NonZeroU32::new(ordinal).unwrap(), epoch: 1, home_epoch: 7 };
        for stream in [FrameStream::Home, shard(1)] {
            assert_eq!(folds(false, FoldScope::Home, stream), Folds::All, "N = 1 folds every frame");
        }
        assert_eq!(folds(true, FoldScope::Home, FrameStream::Home), Folds::All);
        assert_eq!(folds(true, FoldScope::Home, shard(1)), Folds::Nothing, "another shard's rows are its own state's");
        assert_eq!(folds(true, FoldScope::Shard(ShardId(1)), shard(1)), Folds::All);
        assert_eq!(folds(true, FoldScope::Shard(ShardId(1)), FrameStream::Home), Folds::Global);
        assert_eq!(folds(true, FoldScope::Shard(ShardId(1)), shard(2)), Folds::Nothing);
    }

    #[test]
    fn a_shard_s_frame_on_home_s_log_names_its_current_epoch_and_home_s() {
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_fold_persisted::meta::FoldMeta;
        use rtdb_fold_persisted::history::place_effect;
        use rtdb_log::frame_header::FrameStream;
        let place = |meta: &FoldMeta, epoch, at| meta.apply(place_effect(
            &[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), epoch, at,
        )).unwrap();
        let meta = place(&FoldMeta::new([1; 16]), 1, 1);
        let frame = |epoch, home_epoch| FrameCoordinates {
            stream: FrameStream::Shard { shard: std::num::NonZeroU32::new(1).unwrap(), epoch, home_epoch }, offset: -1, ordinal: 0,
        };
        check_epochs(meta.shard_placement(), WriterEpoch(7), Lsn(4), &frame(1, 7)).unwrap();
        check_epochs(meta.shard_placement(), WriterEpoch(7), Lsn(4), &FrameCoordinates::aligned(0)).unwrap();
        assert_eq!(check_epochs(meta.shard_placement(), WriterEpoch(8), Lsn(4), &frame(1, 7)).unwrap_err().code, SHARD_FRAME_STALE);
        let fenced = place(&meta, 2, 2);
        assert_eq!(check_epochs(fenced.shard_placement(), WriterEpoch(7), Lsn(5), &frame(1, 7)).unwrap_err().code, SHARD_FRAME_STALE);
        let unplaced = FrameCoordinates {
            stream: FrameStream::Shard { shard: std::num::NonZeroU32::new(2).unwrap(), epoch: 1, home_epoch: 7 }, offset: 0, ordinal: 0,
        };
        assert_eq!(check_epochs(meta.shard_placement(), WriterEpoch(7), Lsn(5), &unplaced).unwrap_err().code, SHARD_FRAME_STALE);
    }

    #[test]
    fn a_multiplexed_log_maps_each_stream_on_its_own_while_versions_fall_across_streams() {
        use rtdb_log::frame_header::FrameStream;
        let shard = |ordinal| FrameStream::Shard { shard: std::num::NonZeroU32::new(ordinal).unwrap(), epoch: 1, home_epoch: 7 };
        // Arrival order: home's version 9 at log position 4, then shard 1's version 6 at 5, home's 10 at 6, shard 1's
        // 8 at 7, and shard 2's 7 at 8.
        let frames = [(4, FrameStream::Home, 9), (5, shard(1), 6), (6, FrameStream::Home, 10), (7, shard(1), 8), (8, shard(2), 7)];
        let mut streams = StreamIndexes::default();
        for (at, stream, version) in frames {
            let offset = i64::try_from(version).unwrap() - i64::try_from(at).unwrap();
            let coordinates = FrameCoordinates { stream, offset, ordinal: 0 };
            assert_eq!(streams.push(Lsn(at), &coordinates).unwrap(), Version(version));
        }
        let one = streams.stream(1).unwrap();
        assert_eq!((one.lsn(Version(6)), one.lsn(Version(8)), one.lsn(Version(7))), (Some(Lsn(5)), Some(Lsn(7)), None));
        assert_eq!(one.version(Lsn(7)), Some(Version(8)));
        assert_eq!(one.version(Lsn(6)), None, "home's frame is there");
        assert_eq!(streams.stream(0).unwrap().own_lsn(Version(10)).unwrap(), Lsn(6));
        assert_eq!(streams.stream(2).unwrap().own_lsn(Version(6)).unwrap_err().code, "rtdb/version-unmapped");
        // Whichever stream holds a version, the log position home appended it at: no one offset gives them.
        assert_eq!([6, 7, 8, 9, 10].map(|version| streams.lsn(Version(version))),
            [Some(Lsn(5)), Some(Lsn(8)), Some(Lsn(7)), Some(Lsn(4)), Some(Lsn(6))]);
        assert_eq!(streams.lsn(Version(5)), None, "no frame holds version 5");

        // A stream's own regression is refused, whatever the other streams hold.
        let regressed = FrameCoordinates { stream: shard(1), offset: 7 - 9, ordinal: 0 };
        assert_eq!(streams.push(Lsn(9), &regressed).unwrap_err().code, STREAM_REGRESSED);
        let second = FrameCoordinates { stream: shard(2), offset: 0, ordinal: 1 };
        assert_eq!(streams.push(Lsn(9), &second).unwrap_err().code, SHARD_FRAME_UNSUPPORTED);

        streams.trim_below(Lsn(7));
        assert_eq!(streams.stream(1).unwrap().lsn(Version(6)), None);
        assert_eq!(streams.stream(0).unwrap().last(), Some((Lsn(6), Version(10))), "a stream keeps its last frame");
    }

    #[test]
    fn an_idle_marker_maps_down_to_the_last_real_version_below_it() {
        use rtdb_log::frame_header::FrameStream;
        let shard = |ordinal| FrameStream::Shard { shard: std::num::NonZeroU32::new(ordinal).unwrap(), epoch: 1, home_epoch: 7 };
        let frames = [(4, FrameStream::Home, 9), (5, shard(1), 6), (6, FrameStream::Home, 10), (7, shard(1), 8), (8, shard(2), 7)];
        let mut streams = StreamIndexes::default();
        for (at, stream, version) in frames {
            let offset = i64::try_from(version).unwrap() - i64::try_from(at).unwrap();
            streams.push(Lsn(at), &FrameCoordinates { stream, offset, ordinal: 0 }).unwrap();
        }
        assert_eq!(streams.marker_map(), MarkerMap::default(), "no marker, so every version is its own");
        // Home's frames 9 and 10 are idle markers: the last real frame below either is shard 1's 8.
        streams.mark(Version(9));
        streams.mark(Version(10));
        let map = streams.marker_map();
        assert_eq!([10, 9, 8, 7, 6].map(|version| map.real(Version(version))), [Version(8), Version(8), Version(8), Version(7), Version(6)]);
        assert!(map.is_marker(Version(10)) && map.is_marker(Version(9)) && !map.is_marker(Version(8)));
        assert_eq!(map.real(Version(11)), Version(11), "a version no marker holds maps to itself");
        // A marker above every real frame of the others maps below the real frame under it.
        streams.mark(Version(8));
        assert_eq!(streams.marker_map().real(Version(10)), Version(7), "shard 1's 8 is a marker now, shard 2's 7 the last real frame");
    }

    #[test]
    fn a_fenced_streams_last_marker_survives_later_markers_of_other_streams() {
        use rtdb_log::frame_header::FrameStream;
        let shard = |ordinal| FrameStream::Shard { shard: std::num::NonZeroU32::new(ordinal).unwrap(), epoch: 1, home_epoch: 7 };
        let mut streams = StreamIndexes::default();
        let push = |streams: &mut StreamIndexes, stream, version: u64| {
            let coordinates = FrameCoordinates { stream, offset: 0, ordinal: 0 };
            streams.push(Lsn(version), &coordinates).unwrap();
        };
        // Shard 1's real frame 5, then its last marker 6: it is fenced and marks no more.
        push(&mut streams, shard(1), 5);
        push(&mut streams, shard(1), 6);
        streams.mark(Version(6));
        // Home marks more than the window holds.
        let later = u64::try_from(MARKERS_KEPT).unwrap() + 10;
        for version in 7..7 + later {
            push(&mut streams, FrameStream::Home, version);
            streams.mark(Version(version));
        }
        let map = streams.marker_map();
        assert!(map.is_marker(Version(6)), "shard 1's last marker is not evicted");
        assert_eq!(map.real(Version(6)), Version(5), "it maps down to the last real version below it");
        assert!(!map.is_marker(Version(7)), "a marker that is no stream's last and is past the window is evicted");
    }

    #[test]
    fn only_the_idle_marker_section_makes_a_frame_a_marker_never_the_beacon_shape() {
        use rtdb_fold_persisted::sections::{TxBatch, idle_marker, is_idle_marker};
        let batch = rtdb_history::Entry::single(&TxBatch { payload: vec![1], objects: Vec::new() }).unwrap();
        assert!(is_idle_marker(&Record::Beacon, &idle_marker()));
        assert!(!is_idle_marker(&Record::Beacon, &rtdb_history::Entry::default()), "the park, tip-seal and lease beacons are bare Beacons");
        assert!(!is_idle_marker(&Record::Beacon, &batch), "a transaction batch is a sections-only Beacon frame");
    }
}
