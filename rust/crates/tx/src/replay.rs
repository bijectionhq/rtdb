//! Apply a verified retained log prefix to transaction and catalog state.

use std::{collections::{BTreeMap, VecDeque}, sync::Arc};

use futures::StreamExt;

use rtdb_format::log_record::{ContinuingRecord as Record, shard::ShardId};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogEvent, FoldImage};
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::history::{KeptFork, Restore};
use logkeeper_contract::Lsn;
use rtdb_log::SegmentLogError;
use rtdb_value::coord::WriterEpoch;
use crate::transact::{Receipt, TransactState, TransactionRecord};
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::Version, position::TransactionKey},
    rtdb_value::object::ObjectRef, rtdb_fold_persisted::catalog::publish::{ForkEdge, RootPublish},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_fold_persisted::catalog::roots::{Catalogs, ForkPin};
use rtdb_log::segment_log::{Entry, Retained, RetainedEnd};
use rtdb_history::{admission::{SchemaAdmitted, SchemaInventory}, frame_header::{FrameCoordinates, FrameStream}};
use crate::log_entry::{AppliedLogHead, RecordLog};
use rtdb_log::segment_log::{SegmentLog, ScanError, segment_log_error, log_head_regressed, log_record_regressed, log_regressed, next, replay_order};

mod placed;
pub use placed::PlacedReplay;

/// The code of the definite refusal replay gives a frame of another shard that lies in home's log (SHARD-v2 §2): every
/// shard other than home writes its own database, so home appends no such frame and a log holding one is not home's.
pub const SHARD_FRAME_STALE: &str = "rtdb/shard-frame-stale";

/// The code of the fault a stream's frame gives when it does not follow the stream's last frame in both its log
/// position and its version (V1).
pub const STREAM_REGRESSED: &str = "rtdb/stream-regressed";

/// One stream's map on a log of a database of shards (SHARD-v1 §0, SHARD-v2 §2): home's stream holds the versions home
/// took, which are not consecutive, so no one offset maps the stream's log positions to its versions. The index holds
/// the stream's frames in log order, which is also their version order, so either coordinate finds the other.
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
            return Err(Anomaly::from_code(crate::errors::STREAM_REGRESSED, format!(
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

    /// The log position of the stream's last frame at or below `version`, or `None` where the index holds none: the
    /// physical boundary of a cut at `version`, since every frame of the stream at or below it lies at or below that
    /// position and every one above it after.
    pub fn lsn_at_or_below(&self, version: Version) -> Option<Lsn> {
        let found = self.frames.partition_point(|&(_, held)| held <= version);
        found.checked_sub(1).map(|index| self.frames[index].0)
    }

    /// The log position of `version`, which a frame of this stream holds. A version the stream does not hold is a
    /// fault.
    pub fn own_lsn(&self, version: Version) -> Result<Lsn> {
        self.lsn(version).ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A version names no record of this stream"))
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

    /// Records the frame at `lsn` on home's stream and returns its version, which lies above the stream's last. A second
    /// frame at one version (a nonzero ordinal) is not built yet.
    pub fn push_frame(&mut self, lsn: Lsn, coordinates: &FrameCoordinates) -> Result<Version> {
        if coordinates.ordinal != 0 {
            return Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, "A second frame at one version is not supported"));
        }
        let version = coordinates.version(lsn)?;
        self.push(lsn, version)?;
        Ok(version)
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
    Extension { at: Lsn, through: Lsn, kind: rtdb_log::segment_log::ExtensionKind, resume: Box<Committed> },
    /// The log moved backwards (`rtdb/log-regressed`): it ends below
    /// what this process applied, or holds another record at an applied position.
    Regressed(Anomaly),
    /// `resume` is the longest prefix replay had fully applied, which a later
    /// replay continues from instead of starting over.
    Failed { error: Anomaly, resume: Option<Box<Committed>> },
}

impl ReplayError {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Regressed(error) | Self::Failed { error, .. } => error,
            Self::Extension { kind, .. } => kind.anomaly(),
        }
    }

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

/// The buffers those reads go through.
const INDEX_READ_BUFFER_BYTES: usize = 4 << 20;

/// Selects the replay interpreter from the checked catalog at the point it is needed.
pub trait SelectPlacedReplay: Send + Sync {
    fn placed_replay(&self, head: &DbHead) -> Option<&'static dyn PlacedReplay>;
}

/// The folded writer state through `head`: the transaction state over the head (live index, bounded catalog, fold metadata) and the control state of the retained log.
/// Its memory is bounded by the unpublished budget: the live index holds only rows above the newest absorb, and `records` only the log above the trim floor, which trails the newest `RootPublish` by at most one flush cut.
pub struct Committed {
    pub transactions: TransactState,
    frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    placed_replay: Option<Arc<dyn SelectPlacedReplay>>,
    head_extension: &'static dyn rtdb_fold_persisted::HeadExtension,
    readable_schemas: SchemaInventory,
    prepared_census: Option<(Version, rtdb_fold_persisted::census::CensusFold)>,
    /// The buffers the reads a record derives its index entries from are prefetched through
    /// ([`Committed::prepare_index_reads`]).
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub floor: Lsn,
    pub log_floor: Lsn,
    pub head: Lsn,
    pub epoch: WriterEpoch,
    /// The parent root this database id was forked from, when its first record is `Forked`.
    pub forked: Option<(Uuid, ForkPin)>,
    expected_fork_filter_digest: Option<[u8; 32]>,
    expected_composed_birth: Option<[u8; 32]>,
    pub records: Vec<Record>,
    pub entry_sections: Vec<rtdb_history::Entry>,
    record_charges: VecDeque<u64>,
    retained_bytes: u64,
    retained_bytes_complete: bool,
    pub stream: FrameCoordinates,
    /// Whether a root or an applied frame has fixed `stream`.
    stream_fixed: bool,
    /// Whether the log is home's log of a database of shards (N > 1), which holds home's stream alone: each frame's
    /// version is read from its own header rather than from `stream`'s one offset, since the versions home's stream
    /// holds are not consecutive.
    sharded: bool,
    /// The map of versioned Home frames. Control positions are outside this index (R87 HC2).
    pub home: StreamIndex,
    /// Physical positions and independently ordered addresses of retained Control frames.
    control: Vec<(Lsn, (Version, u32))>,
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
    pub meta: Arc<DbHead>,
    /// The cutting writer's committed seal over the tip: what any later writer builds the root's checkpoint from.
    pub seal: logkeeper_contract::BatchSeal,
}

impl PendingCut {
    /// The committed tip `T` the cut's root covers: the record its `FlushCut` follows.
    pub fn through(&self) -> u64 { self.at - 1 }
}


/// A single-owner publication records its history readers, including the durable lane hold, at this root.
fn root_reader_pin(
    head: &rtdb_fold_persisted::head::HeadState, root: &RootPublish,
    codec: &dyn rtdb_fold_persisted::HeadExtension,
) -> Option<Timestamp> {
    let lease = codec.carries_reader_lease(&head.meta).then_some(root.reader_lease_floor);
    head.meta.oldest_pin().into_iter().chain(lease).min()
}

impl Committed {
    pub fn with_placed_replay(mut self, replay: Option<Arc<dyn SelectPlacedReplay>>) -> Self {
        self.set_placed_replay(replay);
        self
    }

    fn set_placed_replay(&mut self, replay: Option<Arc<dyn SelectPlacedReplay>>) {
        self.placed_replay = replay;
        self.install_receipt_replay();
    }

    fn install_receipt_replay(&mut self) {
        let receipt_replay = self.admitted_placed_replay().map_or(
            &crate::transact::AlignedReceiptReplay, PlacedReplay::receipt_replay,
        );
        self.transactions.set_receipt_replay(receipt_replay);
    }

    fn admitted_placed_replay(&self) -> Option<&'static dyn PlacedReplay> {
        self.placed_replay.as_ref()?.placed_replay(&self.transactions.head().meta)
    }

    fn placed_replay_for(&self, entry: &Entry<Record>) -> Result<Option<&'static dyn PlacedReplay>> {
        let placed = self.admitted_placed_replay();
        if placed.is_none() && (matches!(entry.record, Record::Extension(_)) || entry.coordinates.stream != FrameStream::Home) {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        Ok(placed)
    }

    pub fn with_frame_facts(mut self, facts: &'static dyn rtdb_history::frame_facts::FrameFacts) -> Self {
        self.frame_facts = facts;
        self
    }

    /// Folds a Store hold change into the head's fold metadata, where a root carries it.
    /// The replayable upper bound for a publication's horizon.
    /// The serving writer also checks the leases in its epoch before appending.
    pub fn compaction_horizon(&self) -> Timestamp {
        let head = self.transactions.head();
        [Some(head.catalog().fold().read_floor()), head.meta.oldest_scoped_hold_floor(), head.meta.oldest_pin()]
            .into_iter().flatten().min().unwrap_or(Timestamp::MIN)
    }

    fn checkpoint_image(
        &self, catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, head: &DbHead,
    ) -> Result<rtdb_fold_persisted::catalog::BoundedCatalog> {
        catalog.with_head_image_with(head, self.head_extension, &self.readable_schemas)
    }

    /// Whether the head's catalog is still the newest root's, with that root's own publication folded.
    pub fn names_newest_root(&self) -> Result<bool> {
        let (Some((_, newest)), Some(root)) = (&self.root_publishes, &self.root_catalog) else { return Ok(false) };
        let head = self.transactions.head();
        Ok(root.top_digest(newest.root_publish.through)? == newest.root_publish.root && self.checkpoint_image(head.catalog(), &head.meta)?.is_unchanged_since(root))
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
    pub async fn over(head: HeadState, catalogs: &Catalogs, receipt_retention: std::time::Duration, floor: Lsn, root: Option<RootPublished>) -> Result<Self> {
        let root_publishes = root.clone().map(|root| (None, root));
        let root_catalog = root.as_ref().map(|_| Arc::clone(head.catalog()));
        // A root fixes the stream's offset; over no root, the first frame applied does (SHARD-v1 §11 F2).
        let fixed = root.as_ref().filter(|root| root.root_publish.frontier.0 >= root.root_publish.through.0)
            .map(|root| FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier))
            .transpose()?;
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&catalogs.store), INDEX_READ_BUFFER_BYTES, Arc::clone(&catalogs.monotonic),
        ));
        crate::typed::bound_places::check_opening_bounds(&head, &buffers, &catalogs.memory).await?;
        Ok(Self {
            transactions: TransactState::new(head, Arc::clone(&catalogs.memory))
                .with_adapter_receipt_retention(receipt_retention),
            frame_facts: &rtdb_history::frame_facts::AlignedFacts,
            placed_replay: None,
            head_extension: catalogs.head_extension,
            readable_schemas: catalogs.schemas()?,
            prepared_census: None,
            buffers,
            floor,
            log_floor: floor,
            head: Lsn(floor.0 - 1),
            epoch: WriterEpoch(0),
            forked: None,
            expected_fork_filter_digest: None,
            expected_composed_birth: None,
            records: Vec::new(),
            entry_sections: Vec::new(),
            record_charges: VecDeque::new(),
            retained_bytes: 0,
            retained_bytes_complete: true,
            stream: fixed.unwrap_or_default(),
            stream_fixed: fixed.is_some(),
            sharded: false,
            home: StreamIndex::default(),
            control: Vec::new(),
            root,
            root_publishes,
            cut: None,
            root_catalog,
            opened_before_publish: false,
            witnessed: None,
            tail: None,
            archived_frames: BTreeMap::new(),
        })
    }

    /// The state a `Cold` head's root opens to, with no record of the log applied yet: the database's position is the
    /// root's `through`, and replay continues above it.
    pub async fn from_cold(database: Uuid, catalogs: &Catalogs, receipt_retention: std::time::Duration, cold: &rtdb_fold_persisted::durable_roots::ColdRoot) -> Result<Self> {
        use rtdb_fold_persisted::durable_roots::ColdRoot;
        match cold {
            ColdRoot::Empty { window, lost, census, custody_edep } => {
                let mut head = rtdb_fold_persisted::catalog::roots::empty(database, catalogs);
                let mut meta = DbHead::clone(&head.meta).with_census_register(census.clone());
                if let Some(lost) = lost {
                    meta = meta.succeeding_loss(*lost.as_bytes());
                }
                head.meta = Arc::new(meta.with_edep_at(Version(1), *custody_edep)?);
                let mut state = Self::over(head, catalogs, receipt_retention, Lsn(1), None).await?;
                state.born_with_window(*window)?;
                Ok(state)
            }
            ColdRoot::Root(root) => {
                let object = rtdb_fold_persisted::catalog::roots::root(database, &root.root_publish);
                let head = rtdb_fold_persisted::catalog::roots::open(object, &root.root_publish, catalogs).await?;
                let root_published = RootPublished { at: root.through, root_publish: root.root_publish.clone(), root: object };
                let mut state = Self::over(head, catalogs, receipt_retention, next(root.through)?, Some(root_published)).await?;
                // As `open` folds the `RootPublish` it opened from.
                let head = state.transactions.head().clone();
                let catalog = Arc::new(head.catalog().with_published(root.root_publish.t_through, head.meta.readable_window(), root_reader_pin(&head, &root.root_publish, state.head_extension)));
                state.transactions.rebase(head.with_catalog(catalog))?;
                state.require_depth(cold)?;
                state.opened_before_publish = true;
                if state.head_extension.reads_multiplexed_home(state.transactions.head()) {
                    state.read_sharded();
                }
                Ok(state)
            }
            ColdRoot::Fork(fork) => {
                let birth = rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth::require(
                    catalogs.store.as_ref(), database, fork,
                ).await?;
                let mut head = rtdb_fold_persisted::catalog::roots::open_fork_birth(&birth, catalogs).await?;
                if let rtdb_fold_persisted::durable_roots::ForkCut::DeclaredLoss { lost } = fork.cut {
                    head.meta = Arc::new(DbHead::clone(&head.meta).succeeding_loss(*lost.as_bytes()));
                }
                let succession = head.meta.birth_succession();
                if succession.is_some() && (!head.meta.placed() || fork.shared.is_none()
                    || !matches!(fork.cut, rtdb_fold_persisted::durable_roots::ForkCut::DeclaredLoss { .. }))
                {
                    return Err(invalid("The fork catalog does not admit a composed loss successor"));
                }
                let first_lsn = next(birth.image().through)?;
                let mut state = Self::over(head, catalogs, receipt_retention, first_lsn, None).await?;
                // SHARD-v2 R60 RV2: the successor `D′` of a lost home of shards places its first frame at `F′`, through the aligned
                // offset its birth fixes (A6), above every version the lost line used. Other shared forks must start
                // above their inherited cut and caps, including a one-stream fork of a parent with an aligned offset.
                if let Some(first) = succession.or_else(|| state.transactions.head().meta.fork_line_start(rtdb_value::coord::Lsn(first_lsn.0))) {
                    state.stream = FrameCoordinates::aligned_at(first_lsn, first)?;
                    state.stream_fixed = true;
                }
                let first = state.stream.version(first_lsn)?;
                state.transactions.fold_control(|head| head.with_edep_at(first, fork.custody_edep))?;
                state.expected_fork_filter_digest = fork.filtered_child(fork.parent, database).map(|image| image.filter_digest);
                state.expected_composed_birth = succession.map(|_| fork.catalog_root().digest);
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
            .map_err(|_| Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, "A history window exceeds the microsecond range"))?;
        let window = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros })?.into_untyped();
        self.transactions.fold_control(|meta| meta.fold_control(&window, meta.head().basis.position()))
    }

    /// The root and fold agree on the depth of shared ancestry.
    fn require_depth(&self, cold: &rtdb_fold_persisted::durable_roots::ColdRoot) -> Result<()> {
        if self.transactions.head().meta.fork_depth() != cold.depth() {
            return Err(Anomaly::from_code(crate::errors::FORK_DEPTH_MISMATCH, "A root's fork depth is not the one its fold carries"));
        }
        Ok(())
    }

    pub async fn read_through(
        db_log: &SegmentLog,
        catalogs: &Catalogs, receipt_retention: std::time::Duration,
        end: Lsn,
        previous: Option<Self>,
        placed_replay: Option<Arc<dyn SelectPlacedReplay>>,
    ) -> std::result::Result<Self, ReplayError> {
        Self::read_prefix(db_log, catalogs, receipt_retention, end, previous, placed_replay).await
    }

    pub async fn read_head(
        db_log: &SegmentLog, catalogs: &Catalogs, receipt_retention: std::time::Duration, previous: Option<Self>,
        placed_replay: Option<Arc<dyn SelectPlacedReplay>>,
    ) -> std::result::Result<Self, ReplayError> {
        let end = match db_log.head().await {
            Ok(end) => end,
            Err(error) => return Err(ReplayError::failed(segment_log_error(error), previous)),
        };
        Self::read_prefix(db_log, catalogs, receipt_retention, end, previous, placed_replay).await
    }

    /// Continues `previous` to `end`, or opens per §2.9 when there is none: the newest `RootPublish` at or below `end`, `BoundedCatalog::install` of its root, then the retained records above it.
    async fn read_prefix(
        db_log: &SegmentLog,
        catalogs: &Catalogs, receipt_retention: std::time::Duration,
        end: Lsn,
        mut previous: Option<Self>,
        placed_replay: Option<Arc<dyn SelectPlacedReplay>>,
    ) -> std::result::Result<Self, ReplayError> {
        if let Some(state) = previous.as_ref().filter(|state| state.head > end) {
            return Err(ReplayError::Regressed(log_head_regressed(end, state.head)));
        }
        let Some(mut state) = previous.take() else {
            return Self::open(db_log, catalogs, receipt_retention, end, placed_replay).await;
        };
        state.frame_facts = db_log.facts();
        state.set_placed_replay(placed_replay.clone());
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
                            replay_order::TrimProgress::Restart => return Self::open(db_log, catalogs, receipt_retention, end, placed_replay).await,
                            replay_order::TrimProgress::Unavailable => return Err(replay_scan_failure(ScanError::Trimmed { floor }, Some(state))),
                        }
                    }
                    Err(ScanError::Read(SegmentLogError::Extension { at, kind })) =>
                        return Err(ReplayError::Extension { at, through: end, kind, resume: Box::new(state) }),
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
                    Err(error) => match rtdb_log::segment_log::ExtensionKind::from_anomaly(&error) {
                        Some(kind) => return Err(ReplayError::Extension { at: lsn, through: end, kind, resume: Box::new(state) }),
                        None => return Err(ReplayError::failed(error, Some(state))),
                    },
                };
                if let Err(error) = state.make_resident(lsn, &entry).await {
                    if let Some(kind) = rtdb_log::segment_log::ExtensionKind::from_anomaly(&error) {
                        return Err(ReplayError::Extension { at: lsn, through: end, kind, resume: Box::new(state) });
                    }
                    return Err(ReplayError::failed(error, Some(state)));
                }
                // A failed entry may have applied part of itself, so the state
                // is no longer a prefix of the log.
                let stored = Sha256::digest(&bytes).into();
                let exact = rtdb_log::segment_log::commitment::frame_digest(&bytes)
                    .map_err(|error| ReplayError::failed(error, None))?;
                state.apply_log(db_log, lsn, entry, charge).await.map_err(|error| ReplayError::failed(error, None))?;
                state.read_back(stored, exact);
            }
            return Ok(state);
        }
    }

    /// Opens at `end` (§2.9).
    /// The retained suffix is at most one flush cut plus the unpublished budget, so reading all of it before choosing the root is bounded by configuration.
    async fn open(
        db_log: &SegmentLog, catalogs: &Catalogs, receipt_retention: std::time::Duration, end: Lsn,
        placed_replay: Option<Arc<dyn SelectPlacedReplay>>,
    ) -> std::result::Result<Self, ReplayError> {
        let (floor, decoded, retained_end) = db_log.read_retained_prefix(end, |lsn, bytes| {
            let (entry, charge) = db_log.decode_charged(lsn, bytes)?;
            Ok((entry, charge, rtdb_log::segment_log::commitment::frame_digest(bytes)?))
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
                root_lsn: fork.catalog().through, root: fork.catalog().root, cap: fork.catalog().cap_time.map(Timestamp), exact: None,
            }));
        if root.is_none() && forked.is_none() && floor != Lsn(1) {
            if let RetainedEnd::Extension { at, kind } = retained_end {
                return Err(ReplayError::failed(segment_log_error(SegmentLogError::Extension { at, kind }), None));
            }
            return Err(ReplayError::failed(invalid("The retained log names no published catalog root"), None));
        }
        let (head, expected_fork_filter_digest, expected_composed_birth) = match (&root, forked) {
            (Some(root), _) => (rtdb_fold_persisted::catalog::roots::open(root.root, &root.root_publish, catalogs).await
                .map_err(|error| ReplayError::failed(error, None))?, None, None),
            (None, Some((parent, pin))) => {
                let cold = rtdb_fold_persisted::durable_roots::object_at(catalogs.store.as_ref(), db_log.database, Lsn(0)).await
                    .and_then(|image| image.decode()).map_err(|error| ReplayError::failed(error, None))?;
                if !matches!(&cold, rtdb_fold_persisted::durable_roots::ColdRoot::Fork(fork)
                    if fork.parent == parent && rtdb_value::coord::Lsn(fork.at) == pin.root_lsn && fork.root == pin.root && fork.as_of() == pin.cap)
                {
                    return Err(ReplayError::failed(invalid("The first fork record names another birth root"), None));
                }
                let birth = Self::from_cold(db_log.database, catalogs, receipt_retention, &cold).await
                    .map_err(|error| ReplayError::failed(error, None))?;
                (birth.transactions.head().clone(), birth.expected_fork_filter_digest, birth.expected_composed_birth)
            }
            (None, None) => (rtdb_fold_persisted::catalog::roots::empty(db_log.database, catalogs), None, None),
        };
        let mut state = Self::over(head, catalogs, receipt_retention, floor, root).await
            .map_err(|error| ReplayError::failed(error, None))?;
        state.frame_facts = db_log.facts();
        state.set_placed_replay(placed_replay);
        state.expected_fork_filter_digest = expected_fork_filter_digest;
        state.expected_composed_birth = expected_composed_birth;
        // Home's log of a database of shards reads with its versions from its headers, whatever shard count the node is
        // configured with: its root lists the other shards' roots, or it retains a record only shards write
        // (SHARD-v1 §8). A log of one stream reads as it always did.
        if state.head_extension.reads_multiplexed_home(state.transactions.head()) {
            state.read_sharded();
        }
        if let Some(replay) = state.admitted_placed_replay()
            && !state.sharded
            && decoded.iter().any(|decoded| replay.only_placed(&decoded.entry.0))
        {
            state.read_sharded();
        }
        if let Some(root) = &state.root {
            // The opened root's own `RootPublish` is rooted, so it is folded here, as the writer folded it on applying it.
            let head = state.transactions.head().clone();
            let catalog = Arc::new(head.catalog().with_published(root.root_publish.t_through, head.meta.readable_window(), root_reader_pin(&head, &root.root_publish, state.head_extension)));
            state.transactions.rebase(head.with_catalog(catalog)).map_err(|error| ReplayError::failed(error, None))?;
        }
        if state.root.is_none() && forked.is_some() {
            // The child's first cut writes its pages as a delta over the inherited catalog.
            state.root_catalog = Some(Arc::clone(state.transactions.head().catalog()));
        }
        for Retained { at, entry: (entry, charge, exact), digest } in decoded {
            if let Err(error) = state.make_resident(at, &entry).await {
                if let Some(kind) = rtdb_log::segment_log::ExtensionKind::from_anomaly(&error) {
                    return Err(ReplayError::Extension { at, through: end, kind, resume: Box::new(state) });
                }
                return Err(ReplayError::failed(error, None));
            }
            state.apply_log(db_log, at, entry, charge).await.map_err(|error| ReplayError::failed(error, None))?;
            state.read_back(digest, exact);
        }
        if let RetainedEnd::Extension { at, kind } = retained_end {
            return Err(ReplayError::Extension { at, through: end, kind, resume: Box::new(state) });
        }
        if state.head < end {
            return Err(ReplayError::failed(segment_log_error(SegmentLogError::Unavailable), Some(state)));
        }
        Ok(state)
    }

    /// Whether this replay reads home's log of a database of shards, whose frame versions come from their headers.
    pub fn sharded(&self) -> bool { self.sharded }

    /// The log position a restorable floor at `version` lies at in this database's own log (engine audit A9): the physical
    /// boundary a raise of the floor is judged at ([`rtdb_log::DatabaseLog::raise_restorable_floor`]). Home's log of a
    /// database of shards holds home's frames at versions no one offset maps, so it is home's last frame at or below the
    /// floor; at one stream it is the version's own position. The floor at the line's start lies at position 0.
    pub fn floor_lsn(&self, version: Version) -> Result<Lsn> {
        if version == Version(0) {
            return Ok(Lsn(0));
        }
        if self.sharded {
            return self.home.lsn_at_or_below(version)
                .ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A floor's version lies below every frame home's log holds"));
        }
        self.stream.own_lsn(version)
    }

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
        self.home.trim_below(floor);
        let older = self.control.partition_point(|(at, _)| *at < floor).min(self.control.len().saturating_sub(1));
        self.control.drain(..older);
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
        self.root.as_ref().map(|root| root.root_publish.frontier.0)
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
    pub fn rooted(&self, version: Version) -> bool {
        self.rooted_through().is_some_and(|through| version.0 <= through)
    }

    /// The version of the frame `entry` at `lsn`.
    pub fn version_of(&self, lsn: Lsn, entry: &Entry<Record>) -> Result<Version> {
        if self.sharded { entry.coordinates.version(lsn) } else { self.stream.version(lsn) }
    }

    /// The greatest header version held by either stream of a sharded home.
    pub fn stream_top(&self) -> Option<Version> {
        self.home.last().map(|(_, version)| version)
            .into_iter().chain(self.control.last().map(|(_, (version, _))| *version)).max()
    }

    /// Applies a copied transaction after the installed runtime has restricted it to the receiving owner.
    pub async fn apply_copied(&mut self, version: Version, record: TransactionRecord) -> Result<()> {
        self.transactions.apply_prefetched(&self.buffers, version.0, record).await.map(drop)
    }

    /// The version of the applied frame at `lsn`.
    pub fn version_at(&self, lsn: Lsn) -> Result<Version> {
        if !self.sharded {
            return self.stream.version(lsn);
        }
        self.home.version(lsn).or_else(|| {
            self.control.binary_search_by_key(&lsn, |(at, _)| *at).ok().map(|index| self.control[index].1.0)
        }).ok_or_else(|| Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A log position names no applied frame of any stream"))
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
                .map_err(|refusal| Anomaly::from_code(crate::errors::REPLAY_REMOVED, format!("The catalog refused a removal: {:?}", refusal.0)))?,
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
        let placed_replay = self.placed_replay_for(entry)?;
        if let Some(replay) = placed_replay {
            replay.begin(self, entry)?;
        }
        let control = entry.coordinates.stream == FrameStream::Control;
        if control {
            return Ok(());
        }
        if let Some(section) = entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME) {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = entry.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as rtdb_value::schema::Schema>::NAME)
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The restore entry carries no persisted census snapshot"))?
                    .decode()?;
                let restore = Restore {
                    position: position.0, cap: Timestamp(cap), at: version.0, through: at.0, root,
                    kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                    scope_change,
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let restored = self.transactions.head().restored(restore.clone())?;
                let shard = self.sharded.then_some(ShardId::HOME);
                let census = restored.load_restore_census(&restore, &snapshot.entries, shard).await?;
                self.prepared_census = Some((version, census));
            }
        }
        if let Some(section) = entry.sections.section(<rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_value::schema::Schema>::NAME) {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let edit: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = entry.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as rtdb_value::schema::Schema>::NAME)
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The census register edit carries no persisted census snapshot"))?
                    .decode()?;
                let shard = self.sharded.then_some(ShardId::HOME);
                let census = self.transactions.head().load_edited_census(edit.previous, &edit.declaration, &snapshot.entries, shard).await?;
                self.prepared_census = Some((version, census));
            }
        }
        if entry.sections.section(<rtdb_fold_persisted::sections::LineageMask as rtdb_value::schema::Schema>::NAME).is_some() {
            let version = self.version_of(lsn, entry)?;
            if !self.rooted(version) {
                let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = entry.sections
                    .section(<rtdb_fold_persisted::sections::CensusSnapshot as rtdb_value::schema::Schema>::NAME)
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The lineage mask carries no persisted census snapshot"))?
                    .decode()?;
                let census = self.transactions.head().load_lineage_mask_census(&snapshot.entries, ShardId::HOME).await?;
                self.prepared_census = Some((version, census));
            }
        }
        if let Some(event) = rtdb_fold_persisted::catalog::roots::catalog_event(&entry.sections)? {
            let head = self.transactions.head();
            let resident = head.make_event_resident(&event).await?;
            self.transactions.rebase(resident)?;
        }
        if let Some(section) = entry.sections.section(<rtdb_history::lineage::ForkMaterialized as rtdb_value::schema::Schema>::NAME)
            && !self.rooted(self.version_of(lsn, entry)?)
        {
            let materialized: rtdb_history::lineage::ForkMaterialized = section.decode()?;
            let head = self.transactions.head();
            if head.meta.fork_edge().is_some_and(|edge| edge.through.0 <= materialized.at.0)
                && head.meta.fork_caps().iter().all(|cap| cap.at <= materialized.at.0)
            {
                let localized = head.localize_fork_pages().await?;
                self.transactions.rebase(localized)?;
            }
        }
        let root_publish = entry.sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>()?;
        // Home's root of a database of shards is the root of roots: the other shards' roots it lists were written by those
        // shards and never folded from home's stream, so they are read from the published top page ahead of the
        // synchronous apply, which then checks the whole image against it (SHARD-v1 §8 "Root of roots").
        if self.sharded
            && let Some(root_publish) = root_publish.as_ref()
            && !self.rooted_catalog(lsn)
        {
            let replay = placed_replay.ok_or_else(rtdb_format::log_record::extension_unsupported)?;
            replay.install_root_listing(self, &root_publish.0).await?;
        }
        if let Some(replay) = placed_replay {
            replay.compose_adopted(self, lsn, entry).await?;
        }
        if let Some(root_publish) = root_publish.as_ref() && self.transactions.head().catalog().adopts_sketches() {
            let head = self.transactions.head();
            let root = ObjectRef { name: rtdb_fold_persisted::catalog::root_name(head.catalog().database_id(), root_publish.0.through), digest: root_publish.0.root };
            let adopted = head.with_adopted_sketches(root).await?;
            self.transactions.rebase(adopted)?;
        }
        // Last, at the head the record applies to: the reads its index entries derive from (wave 46 I1).
        if entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some()
            && !self.rooted(self.version_of(lsn, entry)?)
            && let Some(record) = TransactionRecord::from_entry(&entry.sections, self.transactions.record_facts())?
        {
            let TransactionRecord::Tx(tx) = &record;
            crate::typed::bound_places::check_replay_bounds(self.transactions.head(), tx)?;
            self.prepare_index_reads(&record).await?;
        }
        if let Some(replay) = placed_replay {
            replay.prepare_share(self, lsn, entry).await?;
        }
        Ok(())
    }

    /// Prefetches at the head the reads `record` derives its index entries from ([`TransactState::index_reads`]) and
    /// hands them to the synchronous apply: a replica derives the entries the leader derived from the same log, and
    /// nothing derived is logged.
    pub async fn prepare_index_reads(&mut self, record: &TransactionRecord) -> Result<()> {
        self.transactions.prefetch_index_reads(&self.buffers, record).await
    }

    async fn install_restore_census(&mut self, version: Version, restored: HeadState) -> Result<()> {
        let (_, census) = self.prepared_census.take().filter(|(prepared, _)| *prepared == version)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))?;
        let restored = restored.with_census(census);
        self.transactions.rebase(restored)
    }

    fn install_edited_census(&mut self, version: Version) -> Result<()> {
        let (_, census) = self.prepared_census.take().filter(|(prepared, _)| *prepared == version)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))?;
        self.transactions.rebase(self.transactions.head().clone().with_edited_census(version.0, census))
    }

    fn install_lineage_mask(
        &mut self, version: Version, erases: &[([u8; 16], u64)],
        correction: Option<rtdb_fold_persisted::sections::TextEraseCorrections>,
    ) -> Result<()> {
        let (_, census) = self.prepared_census.take().filter(|(prepared, _)| *prepared == version)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))?;
        let head = self.transactions.head().clone();
        let head = if let Some(evidence) = correction {
            let meta = head.meta.with_corrected_lineage_mask(version, erases, evidence)?.with_census_fold(census);
            head.with_meta(Arc::new(meta))
        } else {
            head.with_folded_lineage_mask(version, erases, census)
        };
        self.transactions.rebase(head)
    }

    /// Steps the catalog, whose touched tables `make_resident` already loaded.
    fn step_catalog(&mut self, version: Version, event: CatalogEvent) -> Result<()> {
        let stepped = self.transactions.head().step(version, &event)?;
        self.transactions.rebase(stepped)
    }

    /// Builds the stream map from the frames (SHARD-v1 §11 F2) and returns the frame's version. Aligned: the first frame
    /// applied over no root fixes the offset, and every later frame, like every frame above a root, must sit at it.
    /// Home's log of a database of shards: the frame's version is its own header's and lies above the stream's last (V1),
    /// and a frame of another stream is refused (SHARD-v2 §2). The replay also keeps `stream` at the aligned map the park
    /// hand-back resumes on (SHARD-v1 §9): offset `d = v − lsn` of the frame holding the log's highest version `v`, so
    /// the single-stream writer's next frame, of stream 0 at ordinal 0, holds `v + 1` at the next log position, above
    /// every version the log holds (V1).
    fn read_stream(&mut self, lsn: Lsn, entry: &Entry<Record>) -> Result<Version> {
        let coordinates = &entry.coordinates;
        if self.sharded {
            let version = coordinates.version(lsn)?;
            let top = self.stream_top().map_or(version, |held| held.max(version));
            let aligned = if top.0 < lsn.0 {
                FrameCoordinates::default()
            } else {
                FrameCoordinates::aligned_at(lsn, top)?
            };
            match coordinates.stream {
                FrameStream::Home => {
                    self.home.push_frame(lsn, coordinates)?;
                }
                FrameStream::Control => {
                    let address = (version, coordinates.ordinal);
                    if self.control.last().is_some_and(|(_, previous)| address <= *previous) {
                        return Err(Anomaly::from_code(crate::errors::STREAM_REGRESSED, "Control frames must advance in version and ordinal order"));
                    }
                    self.control.push((lsn, address));
                }
                FrameStream::Shard { .. } => return Err(Anomaly::from_code(crate::errors::SHARD_FRAME_STALE, format!(
                    "A shard frame lies in home's log at log position {}: each other shard writes its own database", lsn.0,
                ))),
            }
            self.stream = aligned;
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

    pub async fn apply(&mut self, lsn: Lsn, entry: Entry<Record>, charge: u64) -> Result<Option<Receipt>> {
        self.apply_with_version(lsn, entry, charge, None, Self::read_stream).await
    }

    /// Applies a frame through its log and checks recorded trust-only batches against the log's cell.
    pub async fn apply_log(
        &mut self, log: &SegmentLog, lsn: Lsn, entry: Entry<Record>, charge: u64,
    ) -> Result<Option<Receipt>> {
        let scope = log.seat().map(|seat| seat.log.scope());
        let cell = scope.as_ref().map(|scope| scope.cell.as_str());
        self.apply_with_version(lsn, entry, charge, cell, Self::read_stream).await
    }

    /// Applies a record at the version already authenticated and ordered by the caller's stream.
    pub async fn apply_at(
        &mut self, lsn: Lsn, version: Version, entry: Entry<Record>, charge: u64,
    ) -> Result<Option<Receipt>> {
        self.apply_with_version(lsn, entry, charge, None, |_, _, _| Ok(version)).await
    }

    async fn apply_with_version(
        &mut self, lsn: Lsn, entry: Entry<Record>, charge: u64,
        cell: Option<&str>,
        resolve_version: impl FnOnce(&mut Self, Lsn, &Entry<Record>) -> Result<Version> + Send,
    ) -> Result<Option<Receipt>> {
        if !replay_order::admits_entry(next(self.head)?.0, lsn.0, self.epoch.0, entry.epoch.0) {
            return Err(invalid("The log records are out of order"));
        }
        let mut admission = entry.sections.decode_section::<SchemaAdmitted>()?;
        if let Some(admission) = &admission {
            self.readable_schemas.require_reads(admission)?;
        }
        let placed_replay = self.placed_replay_for(&entry)?;
        if let Some(replay) = placed_replay {
            replay.admit(self, lsn, &entry)?;
        }
        let frame_version = resolve_version(self, lsn, &entry)?;
        for folded in &entry.witnessed {
            let witness = folded.interval();
            // The lower bound never falls, as the writer that folded it kept it.
            let lo = self.witnessed.as_ref().map_or(witness.lo, |folded| folded.lo.max(witness.lo));
            self.witnessed = Some(logkeeper_contract::TimeWitness { lo, ..witness });
            // Keeper witnesses are physical facts about the log. Each shard's witnesses belong to its own database's log,
            // and home's log holds home's frames alone, so home folds only its own log's, as the single writer does.
            self.transactions.fold_control(|meta| Ok(meta.witnessed(Timestamp(witness.lo))))?;
        }
        if entry.coordinates.stream == FrameStream::Control {
            let covered = self.root.as_ref().is_some_and(|root| lsn.0 <= root.root_publish.through.0);
            if !covered {
                placed_replay.expect("authorised control entry").fold_control(self, &entry.record, frame_version)?;
            }
            self.advance(lsn, entry.epoch, entry.record, entry.sections, charge);
            return Ok(None);
        }
        let is_unwritten_birth = self.root.is_none() && lsn == self.log_floor;
        if is_unwritten_birth && self.expected_composed_birth.is_some() && entry.fork.is_none() {
            return Err(invalid("The composed birth has no signed successor genesis"));
        }
        if let Some(fork) = entry.fork {
            let parent = Uuid::from(fork.parent());
            let catalog = fork.catalog();
            let expected = ForkEdge {
                predecessor: rtdb_fold_persisted::catalog::database_id(parent),
                through: catalog.through,
                evidence: catalog.root,
            };
            let meta = &self.transactions.head().meta;
            if self.root.is_some() || next(Lsn(catalog.through.0)).ok() != Some(lsn)
                || self.head.0.checked_add(1) != Some(lsn.0)
                || meta.birth_edge() != Some(expected)
                || meta.inherited_birth_version() != Some(fork.selected_version())
            {
                return Err(invalid("A fork child's genesis must name its inherited catalog"));
            }
            if fork.composed_root() != self.expected_composed_birth
                || self.expected_composed_birth.is_some() && meta.birth_succession() != Some(frame_version)
            {
                return Err(invalid("The genesis does not bind the registered composed birth root and first version"));
            }
            if fork.filter().map(|digest| digest.0) != self.expected_fork_filter_digest {
                return Err(invalid("The genesis opens another filter than its birth root"));
            }
            let inherited = meta.inherited_birth_admission(self.head_extension)?;
            if admission != inherited {
                return Err(invalid("The genesis does not admit exactly its inherited lazy families"));
            }
            self.expected_fork_filter_digest = None;
            self.expected_composed_birth = None;
            self.forked = Some((parent, ForkPin { root_lsn: catalog.through, root: catalog.root, cap: catalog.cap_time.map(Timestamp), exact: None }));
        }
        let mut receipt = None;
        for section in entry.sections.sections() {
            match section.family() {
                <SchemaAdmitted as rtdb_value::schema::Schema>::NAME => {
                    let admission = admission.take().ok_or_else(|| invalid("Missing checked schema admission"))?;
                    let mut head = self.transactions.head().clone();
                    head.meta = Arc::new(head.meta.admit_schemas(admission, &self.readable_schemas)?);
                    self.transactions.rebase(head)?;
                    self.install_receipt_replay();
                }
                // The control sections: fork pins, their release and materialization, history pins and their release,
                // and the history window, folded at the head's cut through the index's own routing.
                <rtdb_fold_persisted::history::StagingRootEdit as rtdb_value::schema::Schema>::NAME
                    if entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some() =>
                {
                    // This edit is folded with the transaction's metadata.
                }
                family if rtdb_fold_persisted::history::IndexHead::is_control(family) => {
                    if !self.rooted(frame_version) {
                        let extension = self.head_extension;
                        self.transactions.fold_control(|meta| meta.fold_control_with(section, frame_version.0, extension))?;
                    }
                }
                <rtdb_fold_persisted::sections::Punctured as rtdb_value::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::Punctured = section.decode()?;
                }
                <rtdb_fold_persisted::sections::LineageMask as rtdb_value::schema::Schema>::NAME => {
                    let mask: rtdb_fold_persisted::sections::LineageMask = section.decode()?;
                    if entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some() {
                        return Err(invalid("A lineage mask is a control entry"));
                    }
                    if !self.rooted(frame_version) {
                        let erases: Vec<([u8; 16], u64)> = mask.erases.iter().map(|(id, pos)| (id.0, pos.0)).collect();
                        let evidence = entry.sections.decode_section::<rtdb_fold_persisted::sections::TextEraseCorrections>()?;
                        self.install_lineage_mask(frame_version, &erases, evidence)?;
                    }
                }
                <rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_value::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                    if !self.rooted(frame_version) {
                        self.install_edited_census(frame_version)?;
                    }
                }
                <rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME => {
                    let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
                    if !self.rooted(frame_version) {
                        if let Some(scope) = &scope_change {
                            use rtdb_history::lineage::restore::RestoreCutProof;

                            let proof = scope.proof.as_ref().ok_or_else(|| invalid("A restore frame has no receipt for its surviving cut"))?;
                            let meta = &self.transactions.head().meta;
                            let matches_basis = crate::restore_proof::matches_folded_basis(meta, proof, position);
                            if scope.database != self.transactions.head().cut().basis.database_id()
                                || scope.successor_epoch != entry.epoch.0 || next(Lsn(at.0)).ok() != Some(lsn)
                                || scope.cut_time_micros.map_or(
                                    cap != i64::MIN && !matches!(proof, RestoreCutProof::ForkBirth(_)),
                                    |time| time != cap,
                                )
                                || !matches_basis
                            {
                                return Err(invalid("A restore frame disagrees with its scope or cut"));
                            }
                            crate::restore_proof::authenticates_restore(proof, scope.database, position, scope.cut_time_micros, self.frame_facts)
                                .map_err(|error| {
                                    if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED { error }
                                    else { invalid("A restore frame disagrees with its scope or cut") }
                                })?;
                        }
                        let restore = Restore {
                            position: position.0, cap: Timestamp(cap), at: frame_version.0, through: at.0, root,
                            kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
                            scope_change,
                            previous_marker: previous_marker.map(|marker| marker.0),
                        };
                        // R79 §6: the incarnation is the marker's home log position, the one its header's control fields name.
                        let restored = self.transactions.head().restored(restore)?;
                        let restored = restored.with_restored_custody_edep(frame_version, &entry.sections)?;
                        let extension = self.head_extension;
                        let meta = extension.restored(restored.meta.as_ref().clone(), rtdb_fold_persisted::HeadRestore {
                            marker: frame_version, cap: position, cap_time: Timestamp(cap), home_position: Some(rtdb_value::coord::Lsn(lsn.0)),
                        });
                        self.install_restore_census(frame_version, restored.with_meta(Arc::new(meta))).await?;
                    }
                }
                <rtdb_fold_persisted::sections::CensusSnapshot as rtdb_value::schema::Schema>::NAME => {
                    let _: rtdb_fold_persisted::sections::CensusSnapshot = section.decode()?;
                }
                // Why a restore of a database of shards happened (SHARD-v2 R60 S7): a sibling of its `Restored`, which folds the
                // restore; the cause folds nothing and is read back only for the receipt.
                <rtdb_history::lineage::RestoreCause as rtdb_value::schema::Schema>::NAME => {
                    let _: rtdb_history::lineage::RestoreCause = section.decode()?;
                    if entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME).is_none() {
                        return Err(invalid("A restore's cause is carried only by its restore"));
                    }
                }
                <rtdb_fold_persisted::sections::CatalogPublish as rtdb_value::schema::Schema>::NAME => {
                    let publication = section.decode::<rtdb_fold_persisted::sections::CatalogPublish>()?.0;
                    if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &CatalogEvent::Publish(publication.clone()))? {
                        if publication.publication().horizon.is_some_and(|horizon| horizon > self.compaction_horizon()) {
                            return Err(invalid("A publication drops versions a hold or the history floor still keeps"));
                        }
                        self.step_catalog(frame_version, CatalogEvent::Publish(publication))?;
                    }
                }
                <rtdb_fold_persisted::sections::Removed as rtdb_value::schema::Schema>::NAME => {
                    let removed: rtdb_fold_persisted::sections::Removed = section.decode()?;
                    let event = CatalogEvent::Removed(removed.names);
                    if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &event)? {
                        self.step_catalog(frame_version, event)?;
                    }
                }
                <rtdb_fold_persisted::sections::SketchesDropped as rtdb_value::schema::Schema>::NAME => {
                    let dropped: rtdb_fold_persisted::sections::SketchesDropped = section.decode()?;
                    let event = CatalogEvent::DropSketches(dropped.tables);
                    if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &event)? {
                        self.step_catalog(frame_version, event)?;
                    }
                }
                <rtdb_fold_persisted::sections::FlushCut as rtdb_value::schema::Schema>::NAME => {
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
                <rtdb_fold_persisted::sections::RootPublish as rtdb_value::schema::Schema>::NAME => {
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
                                let meta = root.head_image_with(self.head_extension, &self.readable_schemas)?
                                    .ok_or_else(|| invalid("The re-published root records no head"))?;
                                ((**root).clone(), meta.readable_window())
                            }
                            (Some(_), _) => return Err(invalid("The re-published root is not the applied catalog")),
                            (None, cut) => {
                                let head = self.transactions.head();
                                let meta = cut.as_ref().map_or(head.meta.as_ref(), |cut| cut.meta.as_ref());
                                (self.checkpoint_image(head.catalog(), meta)?, meta.readable_window())
                            }
                        };
                        // An image naming a sketch page the root does not name as it does has no digest, and differs.
                        if image.top_digest(root_publish.through).ok() != Some(root_publish.root) || image.fold_digest(root_publish.through).ok() != Some(root_publish.fold) {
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
                        let catalog = image.with_fold(floor).with_published(root_publish.t_through, window, root_reader_pin(&head, &root_publish, self.head_extension));
                        self.transactions.rebase(head.with_catalog(Arc::new(catalog)))?;
                        self.root_catalog = Some(image);
                        self.root_publishes = Some(match self.root_publishes.take() {
                            Some((_, current)) => (Some(current), newest),
                            None => (None, newest),
                        });
                    }
                }
                // A transaction: its batch with its metadata sections spliced back ahead of the batch's effects, which
                // staging it again must build alike.
                <rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME => {
                    if let Some(record) = TransactionRecord::from_entry(&entry.sections, self.transactions.record_facts())? {
                        if !self.rooted(frame_version) {
                            receipt = self.transactions.apply_prefetched(&self.buffers, frame_version.0, record).await?;
                        }
                    } else {
                        let edit = crate::transact::read_trust_only(&entry.sections)?
                            .ok_or_else(|| invalid("A transaction batch requires a transaction or trust observation"))?;
                        if !matches!(entry.record, Record::Beacon) {
                            return Err(invalid("A trust-only batch requires the database's ordered log"));
                        }
                        if cell.is_some_and(|cell| edit.rows()[0].cell() != cell) {
                            return Err(invalid("A trust-only batch names another cell"));
                        }
                        if !self.rooted(frame_version) {
                            self.transactions.fold_control(|head| head.with_trust_revocations(&edit, frame_version))?;
                        }
                    }
                }
                // A transaction's definitions and scoped hold, which fold with its batch.
                <rtdb_fold_persisted::history::TableDefinitions as rtdb_value::schema::Schema>::NAME
                | <rtdb_fold_persisted::history::AnchorAttempts as rtdb_value::schema::Schema>::NAME
                | <rtdb_fold_persisted::history::ScopedHoldEdit as rtdb_value::schema::Schema>::NAME
                | <rtdb_fold_persisted::sections::TextWriteUpdates as rtdb_value::schema::Schema>::NAME
                | <rtdb_fold_persisted::sections::RowAddresses as rtdb_value::schema::Schema>::NAME => {
                    if entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_none() {
                        return Err(invalid("A transaction owner section requires its batch"));
                    }
                }
                <rtdb_fold_persisted::history::custody_edep::EdepHeadRestore as rtdb_value::schema::Schema>::NAME => {
                    use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;
                    let (marker, cover) = EdepHeadRestore::read(&entry.sections)?
                        .ok_or_else(|| invalid("A stamped restore Beacon requires a restore order"))?;
                    if entry.record != Record::Beacon || marker.cut >= frame_version {
                        return Err(invalid("A stamped restore Beacon must follow its cut"));
                    }
                    if !self.rooted(frame_version) {
                        self.transactions.fold_control(|head| head.with_stamped_restore_head(frame_version, cover, is_unwritten_birth))?;
                    }
                }
                <rtdb_fold_persisted::history::custody_edep::CustodyEdep as rtdb_value::schema::Schema>::NAME => {
                    use rtdb_value::schema::Schema;
                    let carriers = [
                        rtdb_fold_persisted::sections::TxBatch::NAME,
                        rtdb_history::lineage::Restored::NAME,
                        rtdb_fold_persisted::history::custody_edep::EdepHeadRestore::NAME,
                    ];
                    if carriers.into_iter().filter(|family| entry.sections.section(family).is_some()).count() != 1 {
                        return Err(invalid("A custody dependency section requires one committing carrier"));
                    }
                }
                <rtdb_fold_persisted::sections::TextEraseCorrections as rtdb_value::schema::Schema>::NAME => {
                    use rtdb_fold_persisted::sections::{LineageMask, TxBatch};
                    use rtdb_value::schema::Schema;
                    if entry.sections.section(TxBatch::NAME).is_none() && entry.sections.section(LineageMask::NAME).is_none() {
                        return Err(invalid("Text statistics erase evidence requires its transaction or inherited mask"));
                    }
                }
                family => return Err(invalid(&format!("Unclaimed section family {family}"))),
            }
        }
        match &entry.record {
            Record::Reservation(record) => {
                if !self.rooted(frame_version) {
                    self.transactions.fold_control(|meta| meta.fold_reservation(record))?;
                }
            }
            Record::Extension(_) => {
                receipt = placed_replay.expect("authorised placed entry").fold(self, &entry.record, frame_version).await?;
            }
            Record::Beacon => {}
        }
        self.advance(lsn, entry.epoch, entry.record, entry.sections, charge);
        Ok(receipt)
    }
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::MULTI_REPLAY, message)
}

#[cfg(test)]
mod schema_admission_tests {
    use rtdb_value::schema::{Framed, SchemaId};
    use rtdb_history::admission::SchemaAdmitted;

    #[tokio::test]
    async fn base_replay_refuses_the_first_required_extension_admission() {
        use super::*;
        use rtdb_history::lineage::RestoreCause;
        use rtdb_value::{error::{Kind, UnsupportedKind}, schema::Schema};

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
        let admission = SchemaAdmitted::from_single(RestoreCause::NAME, RestoreCause::ID);
        let entry = Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
            sections: rtdb_history::Entry::single(&admission).unwrap(), fork: None, witnessed: Vec::new(),
        };

        let error = state.apply(Lsn(1), entry, 0).await.err().unwrap();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
        assert_eq!(state.head, Lsn(0));
        assert_eq!(state.stream, FrameCoordinates::default());
        assert!(!state.stream_fixed);
        assert!(state.transactions.head().meta.index().admitted().is_empty());
    }

    #[tokio::test]
    async fn replay_at_a_supplied_version_still_requires_the_next_log_position() {
        use super::*;

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
        let entry = || Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
        };

        let error = state.apply_at(Lsn(2), Version(18), entry(), 0).await.unwrap_err();
        assert_eq!(error.code, crate::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(0));
        assert!(state.apply_at(Lsn(1), Version(17), entry(), 0).await.unwrap().is_none());
        assert_eq!(state.head, Lsn(1));
        assert!(!state.stream_fixed);
    }

    #[test]
    fn folding_an_unreadable_schema_admission_refuses_behind_schema() {
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let unknown = SchemaAdmitted::from_single("rtdb.test.UnknownFamily", SchemaId([0xaa; 32]));
        let section = Framed::encode(&unknown).unwrap().into_untyped();
        let decoded: SchemaAdmitted = section.decode().unwrap();
        let meta = rtdb_fold_persisted::history::DbHead::genesis([1; 16]);
        assert!(meta.admit_schemas(decoded, &inventory).unwrap_err().is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::BehindSchema)));
    }
}

#[cfg(test)]
mod stage_2_tests {
    use super::*;

    #[test]
    fn a_single_log_reservation_does_not_switch_aligned_replay() {
        let reservation = Record::Reservation(rtdb_format::log_record::reservation::ReservationRecord {
            sequence: 2,
            event: rtdb_format::log_record::reservation::ReservationEvent::Lapsed,
        });
        let entry = Entry {
            record: reservation, epoch: WriterEpoch(1), fork: None, sections: Default::default(),
            witnessed: Vec::new(), coordinates: Default::default(),
        };
        let bytes = crate::log_entry::encode_continuing(&entry.record, &entry.sections).unwrap();
        let (record, sections) = crate::log_entry::decode_continuing(&bytes).unwrap();
        assert_eq!((record, sections), (entry.record, entry.sections));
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
        assert_eq!(error.code.name, "rtdb/log-regressed");
        for (error, code) in [
            (ScanError::Gap, "rtdb/log-unavailable"),
            (ScanError::Trimmed { floor: Lsn(3) }, rtdb_value::error::HISTORY_WINDOW),
            (ScanError::Read(SegmentLogError::Corrupted), "rtdb/log-corrupted"),
        ] {
            let ReplayError::Failed { error, resume: None } = replay_scan_failure(error, None) else {
                panic!("the failed replay has no sealed prefix to resume");
            };
            assert_eq!(error.code.name, code);
        }
    }
}

#[cfg(test)]
mod stream_index_tests {
    use super::*;

    #[tokio::test]
    async fn a_fork_genesis_binds_the_parent_version_and_child_lsn_independently() {
        use logkeeper_contract::{
            BatchSeal, CellId, Checkpoint, CheckpointEvidence, DbId, DbRef, DomainId, FeedKey,
            KeeperId, LOG_FORMAT, Member, NodeId, PoolId, Predecessor, RootBasis,
            SegmentGenesis, Signer, Zone, chain_base, root_digest,
        };
        use rtdb_fold_persisted::{
            catalog::roots,
            durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, RootRef, publication, put_birth_root},
        };
        use rtdb_history::lineage::{ForkCatalog, ForkGenesis, ForkOrigin, ForkPoint, ForkedBirth};
        use rtdb_value::coord::{Cut, Lsn as RootLsn, TimedCut};

        let parent = Uuid::from_u128(10);
        let child = Uuid::from_u128(11);
        let catalogs = crate::follower::tests::test_catalogs();
        let parent_head = roots::empty(parent, &catalogs);
        let root_lsn = RootLsn(7);
        let parent_version = Version(47);
        let system_time = Timestamp(100);
        let meta = parent_head.meta.advance(TimedCut { basis: Cut::new(parent.into_bytes(), parent_version.0), system_time }).unwrap();
        let image = parent_head.catalog().with_head_image_with(&meta, &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
        let (root, _) = roots::write_root(&image, parent_head.catalog(), root_lsn, &catalogs.store).await.unwrap();
        let window = meta.readable_window();
        let store = catalogs.store.as_ref();
        put_birth_root(store, parent, &ColdImage::empty(window).unwrap(), None).await.unwrap();
        let through = Lsn(root_lsn.0);
        let last_masking = Lsn(0);
        let signer = Signer::from_seed(&[1; 32]);
        let db = DbRef { cell: CellId::new("test").unwrap(), pool: logkeeper_contract::PoolId::new(logkeeper_contract::DomainId::new("test").unwrap(), logkeeper_contract::PoolName::new("test").unwrap()), db: DbId(parent.as_u128()) };
        let genesis = SegmentGenesis {
            format: LOG_FORMAT, feed_key: FeedKey::for_database(db.db),
            db: db.clone(), writer: [1; 32], writer_node: NodeId(1), segment_key: signer.public_key(),
            base: Lsn(1), predecessor: Predecessor::Empty, masking_base: last_masking, nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap() }).collect(),
        };
        let batch_seal = BatchSeal::sign_batch(&signer, genesis.id(), through, Lsn(0), chain_base(genesis.id()), [2; 32], [3; 32], through);
        let published = RootRef {
            root_publish: RootPublish {
                frontier: parent_version, through: root_lsn, root: root.digest, codec: 1, chain: batch_seal.chain,
                fold: [0; 32], t_through: system_time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            },
            through, last_masking, depth: 0,
        };
        let parent_root = ColdRoot::Root(published.clone()).encode().unwrap();
        let checkpoint = Checkpoint {
            db, through, chain: batch_seal.chain, root: root_digest(&parent_root), last_masking,
            evidence: CheckpointEvidence::Committed { genesis: genesis.header(), batch_seal },
        };
        publication::put_root(store, parent, 1, &published, checkpoint.clone()).await.unwrap();
        rtdb_unit_store::reclaim_ledger::CollectionRecords::new(store)
            .write_root_register(parent, 1, [(root_lsn.0, root.digest)], None).await.unwrap();
        let cold = ColdRoot::Fork(ForkRoot {
            parent, at: root_lsn.0, root: root.digest, cut: ForkCut::Head,
            depth: 1, window, birth_time: Timestamp(200), filtered: None, shared: None,
            custody_edep: None,
        });
        let birth = ColdImage::of(&cold, RootBasis::Fork { parent: Box::new(checkpoint), cap: through }).unwrap();
        put_birth_root(store, child, &birth, None).await.unwrap();
        let mut state = Committed::from_cold(child, &catalogs, window, &cold).await.unwrap();
        let lsn = Lsn(8);
        assert_eq!(state.stream.version(lsn).unwrap(), Version(48));
        let coordinates = state.stream;
        let sections = state.transactions.head().meta.inherited_birth_admission(catalogs.head_codec()).unwrap().as_ref()
            .map(rtdb_history::Entry::single).transpose().unwrap().unwrap_or_default();
        let entries = |version: Version| {
            let cut = TimedCut { basis: Cut::new(parent.into_bytes(), version.0), system_time };
            let origin = ForkedBirth::new(child.into(), ForkOrigin::Branch { from: ForkPoint { cut, filter: None } }).unwrap();
            let (genesis, _) = ForkGenesis::encode(origin, ForkCatalog { through: root_lsn, root: root.digest, cap_time: None }, None).unwrap();
            Entry { epoch: WriterEpoch(2), witnessed: Vec::new(), fork: Some(genesis), coordinates, record: Record::Beacon, sections: sections.clone() }
        };

        assert_eq!(state.apply(lsn, entries(Version(7)), 0).await.unwrap_err().code, crate::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(7));
        state.apply(lsn, entries(parent_version), 0).await.unwrap();
        assert_eq!(state.head, lsn);
        assert_eq!(state.forked.unwrap().1.root_lsn, root_lsn);
    }

    #[tokio::test]
    async fn scoped_restore_replay_checks_root_adjacency_on_the_offset_log() {
        use rtdb_history::lineage::{Restored, restore::{RestoreCutProof, RestoreScopeChange}};
        use rtdb_value::coord::{Cut, TimedCut};

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let meta = head.meta.advance(TimedCut {
            basis: Cut::new(*database.as_bytes(), 47), system_time: Timestamp(100),
        }).unwrap();
        let head = head.with_meta(Arc::new(meta));
        let marker_lsn = Lsn(8);
        let marker_version = Version(48);
        let coordinates = FrameCoordinates::aligned_at(marker_lsn, marker_version).unwrap();
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), marker_lsn, None).await.unwrap();
        state.prepared_census = Some((marker_version, state.transactions.head().meta.census_fold().clone()));
        let marker = |root_lsn| Entry {
            epoch: WriterEpoch(2), witnessed: Vec::new(), fork: None, coordinates, record: Record::Beacon,
            sections: rtdb_history::Entry::single(&Restored {
                cap: i64::MIN, position: Version(0), at: root_lsn, root: [0; 32], kept: None, previous_marker: None,
                scope_change: Some(RestoreScopeChange {
                    database: *database.as_bytes(), retry_digest: [0; 32], predecessor_epoch: 1, successor_epoch: 2,
                    pool: "pool".into(), cell: "cell".into(), cut_time_micros: None, proof: Some(RestoreCutProof::Genesis), kept_database: None,
                }),
            }).unwrap(),
        };

        let refused = state.apply(marker_lsn, marker(rtdb_value::coord::Lsn(47)), 0).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(7));
        state.apply(marker_lsn, marker(rtdb_value::coord::Lsn(7)), 0).await.unwrap();
        assert_eq!(state.head, marker_lsn);
        assert_eq!(state.transactions.head().meta.last_restore_marker(), Some(marker_version));
    }

    #[test]
    fn a_frame_of_another_stream_lies_in_no_home_log() {
        use rtdb_history::frame_header::FrameStream;
        let foreign = FrameStream::Shard { shard: std::num::NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: 7 };
        assert_ne!(foreign, FrameStream::Home);
        assert_eq!(SHARD_FRAME_STALE, "rtdb/shard-frame-stale");
    }

    #[test]
    fn home_s_stream_maps_log_positions_to_versions_that_are_not_consecutive() {
        let mut home = StreamIndex::default();
        for (at, version) in [(4, 9), (6, 10), (9, 14)] {
            let offset = i64::try_from(version).unwrap() - i64::try_from(at).unwrap();
            let coordinates = FrameCoordinates { stream: rtdb_history::frame_header::FrameStream::Home, offset, ordinal: 0 };
            assert_eq!(home.push_frame(Lsn(at), &coordinates).unwrap(), Version(version));
        }
        assert_eq!(home.own_lsn(Version(10)).unwrap(), Lsn(6));
        assert_eq!(home.own_lsn(Version(11)).unwrap_err().code.name, "rtdb/version-unmapped");
        assert_eq!(home.version(Lsn(9)), Some(Version(14)));
        assert_eq!(home.version(Lsn(5)), None, "no frame lies at log position 5");
        let regressed = FrameCoordinates { stream: rtdb_history::frame_header::FrameStream::Home, offset: 8 - 12, ordinal: 0 };
        assert_eq!(home.push_frame(Lsn(12), &regressed).unwrap_err().code.name, STREAM_REGRESSED);
        let second = FrameCoordinates { stream: rtdb_history::frame_header::FrameStream::Home, offset: 0, ordinal: 1 };
        assert_eq!(home.push_frame(Lsn(20), &second).unwrap_err().code, rtdb_history::errors::SHARD_FRAME_UNSUPPORTED);
        home.trim_below(Lsn(7));
        assert_eq!(home.lsn(Version(9)), None);
        assert_eq!(home.last(), Some((Lsn(9), Version(14))));
    }

    #[test]
    fn a_floor_version_lies_at_home_s_last_frame_at_or_below_it() {
        let mut home = StreamIndex::default();
        for (at, version) in [(4_u64, 9_u64), (6, 10), (9, 14)] {
            home.push(Lsn(at), Version(version)).unwrap();
        }
        assert_eq!(home.lsn_at_or_below(Version(8)), None, "no home frame lies at or below version 8");
        assert_eq!(home.lsn_at_or_below(Version(9)), Some(Lsn(4)));
        assert_eq!(home.lsn_at_or_below(Version(13)), Some(Lsn(6)), "versions 11 to 13 are other streams': home's frame at 10 bounds them");
        assert_eq!(home.lsn_at_or_below(Version(14)), Some(Lsn(9)));
        assert_eq!(home.lsn_at_or_below(Version(u64::MAX)), Some(Lsn(9)));
    }
}
