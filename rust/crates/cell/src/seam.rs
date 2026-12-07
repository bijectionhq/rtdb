//! Storage and writer ports for cell lifecycle decisions.

use std::sync::Arc;

use std::time::Duration;

use bytes::Bytes;
use rtdb_unit_store::crypt::lineage::ChildBirth;
use rtdb_fold_persisted::placed_roots::recovery::Withdrawn;
use rtdb_writer::{RecordedRestore, Roll};
use rtdb_format::source::CredentialRef;
use rtdb_format::census::CensusRegister;
use rtdb_value::lineage::ForkFilter;
use rtdb_format::log_record::restore::RestoreScopeChange;
use rtdb_format::source::{SourceBinding, SourceCursor};
use rtdb_store::directory::{Db, Millis};
use crate::registers::due::DueKind;
use rtdb_store::directory::registers::named::SurvivingCut;
use rtdb_store::directory::registers::suspension::WriterAdmission;
use rtdb_store::directory::registers::terminal::TerminalCut;
use logkeeper_contract::{DurablePoint, Head, HeadVersion, Lsn, RootBasis, Versioned, Writer as LogWriter};
use rtdb_log::DatabaseLog;
use serde::{Deserialize, Serialize};

/// What a park settled at, read before its seal drops the segment: the head's position, the digest of its frame, and the
/// exact seal of the batch holding it, with its segment genesis, where the writer or the keepers still hold one.
#[derive(Clone, Debug)]
pub struct SettledHead {
    pub position: u64,
    pub frame: [u8; 32],
    pub sealed: Option<rtdb_log::writer_seal::WriterSeal>,
}

/// An external source as the lifecycle API declares it: its kind, its settings with no secret in them, and the name of
/// its credential in the key home. The owning writer folds it as the database's binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDeclaration {
    pub kind: String,
    pub settings: Vec<u8>,
    pub credential: CredentialRef,
}

/// A boxed future of a port's answer.
pub type Fut<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = rtdb_value::error::Result<T>> + Send + 'a>>;

/// Something a database owes while it may be parked: a timer of `kind` due at `at`. Folded state, so it survives
/// every crash; the writer hands its full set to [`timers::arm_owed`](super::timers::arm_owed) on every open and before
/// every park, which is the crash cover for an obligation whose commit-time marker was lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Owed {
    pub kind: DueKind,
    pub at: Millis,
}

/// Where a fork starts (storage's `fork_root` or `cold_fork_point`): the edge `lineage/<parent>` is written first, then
/// the child's root over the newest parent root that reaches the cut, read as of the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkPoint {
    /// The child's head root: `ForkRoot{parent, at, root, cut, depth, window}`, encoded by storage.
    pub fork_root: Bytes,
    /// What the child's head is adopted on (`rtdb_log::DatabaseLog::adopt_fork`): `RootBasis::Fork { parent, cap }`, where `parent`
    /// is the checkpoint of the parent root object the child inherits and `cap` its `through` (IDEAL §0.2).
    pub basis: RootBasis,
}

/// What survives a database whatever its keepers lose (IDEAL §0.2, Logkeeper's ruling 5): its newest checkpoint, or,
/// never flushed, its birth basis, and the root bytes that point names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Durable {
    pub point: DurablePoint,
    pub root: Bytes,
}

/// Where a fork cuts its parent: at the head, as of a system time (the admin API), or through a commit position (the
/// adapter's `ForkRequest.at`), which reads the parent as of that position's batch. Storage refuses
/// `rtdb/history-window` for a cut below the parent's restorable range.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkAt {
    Head,
    AsOf(i64),
    Position(u64),
    Exact { position: u64, time_micros: i64 },
}

/// The byte keys and exact cut of a filtered fork prepared by the adapter.
#[derive(Clone, Debug)]
pub struct ForkSelection {
    pub filter: ForkFilter,
    pub position: u64,
    pub time_micros: i64,
}

impl ForkAt {
    /// As of `as_of_micros`, or at the head.
    pub fn as_of(as_of_micros: Option<i64>) -> Self { as_of_micros.map_or(Self::Head, Self::AsOf) }
}

/// The history window a fork child is born with: `asked`, else its parent's, at most `cap` either way.
/// Storage reads the parent's at the fork point and refuses a resolved window of zero or past 35 days before the
/// child's root is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChildWindow {
    pub asked: Option<Duration>,
    pub cap: Duration,
}

impl ChildWindow {
    pub fn of(&self, parent: Duration) -> Duration {
        self.asked.unwrap_or(parent).min(self.cap)
    }
}

/// The answer to a restore-points request (O7, SPEC §5.9): how far back an as-of read reaches, and the system times
/// a fork or restore can land on now, reported apart.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestorePoints {
    pub readable_floor: ReadableFloor,
    pub restorable: RestorableRange,
}

/// The marker a restore leaves for every change feed that crosses it (the adapter's `ChangesRestored`, from the fold's
/// `rtdb_fold_persisted::meta::Restore`): `cap`, the last commit position visible after the restore; `at`, the position
/// of the restore's own record; and the system time of the batch at `cap`, when storage reports it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreMark {
    pub cap: u64,
    pub at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_time_micros: Option<i64>,
}

pub enum RestoreCheck {
    AtHead,
    Rewind,
}

/// Storage's `history_floor()` and the history window in effect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReadableFloor {
    /// The earliest system time an as-of read reaches, UTC microseconds.
    pub system_time_micros: i64,
    /// The history window the database keeps, in seconds.
    pub history_window_secs: u64,
}

/// Storage's `restorable_range()`: every system time from `from_micros` through `through_micros` (UTC microseconds,
/// inclusive) is restorable.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestorableRange {
    pub from_micros: i64,
    pub through_micros: i64,
}

pub struct PreparedPark<'a> {
    pub owed: Vec<Owed>,
    pub settled_head: Fut<'a, Option<SettledHead>>,
    /// The caller arms `owed` and keeps the seal evidence before polling this future.
    pub seal: Fut<'a, Versioned<Head>>,
}

/// The ports of one seat, installed and replaced together.
pub struct WriterPorts {
    pub seat: Arc<dyn SeatWriter>,
    pub park: Arc<dyn ParkWriter>,
    pub forks: Arc<dyn ForkWriter>,
    pub restore: Arc<dyn RestoreWriter>,
    pub disposal: Arc<dyn DisposalWriter>,
    pub source: Arc<dyn SourceWriter>,
    pub suspension: Arc<dyn SuspensionWriter>,
    pub maintenance: Option<Arc<dyn MaintenanceWriter>>,
    pub parked_source: Option<Arc<dyn ParkedSource>>,
}

pub trait SeatWriter: Send + Sync {
    /// A planned move's old-writer half (storage's `SeatLifecycle::fence_for_move`): stop and drain, fence this
    /// writer's own segment, recover its end, and withdraw. The head still names the fenced segment; the new writer
    /// seals `Hot{itself}` over it and takes the segment as the tail above its root (`Won::failover`).
    fn fence_for_move(&self) -> Fut<'_, Lsn>;

    /// The writer must roll (storage's `SeatStatus::needs_reseal`): its segment's lifetime or record count is near,
    /// a member was lost, or a member fenced it.
    fn needs_reseal(&self) -> bool;

    /// The roll in place (storage's `SeatLifecycle::roll`): when the segment is unfenced, the writer's own capability
    /// seals the head onto a fresh segment and stays this node's writer. A fenced reseal never rolls in place: it
    /// answers `Roll::Fenced`, and the lifecycle seals onward by teardown ([`SeatWriter::withdraw`]).
    fn roll(&self) -> Fut<'_, Roll>;

    /// Storage withdrew this writer without the lifecycle asking: an adapter handoff (storage's
    /// `SeatLifecycle::adapter_handoff`) stopped it, and the head names its segment until the successor seals
    /// over it ([`CellLifecycle::seal_handoff`](super::lifecycle::CellLifecycle::seal_handoff)). It appends nothing
    /// more, so the lifecycle must not keep answering for it. A writer busy under its lock reads as not withdrawn.
    fn withdrawn(&self) -> bool;

    /// The self-seal's first step (storage's `SeatLifecycle::withdraw`): withdraw this writer and take its capability to
    /// write the segment out of its database, once every append and checkpoint in flight returned. The database writes
    /// nothing more. `None` when it holds none: an adapter handoff or an earlier withdrawal took it.
    fn withdraw(&self) -> Fut<'_, Option<Withdrawn>>;

    /// Every timer the database's fold owes now (storage's `MultiDatabase::due`).
    fn owed(&self) -> Fut<'_, Vec<Owed>>;

    /// Bytes above the newest root: the order of a reseal storm (§9 Q7), largest first.
    fn unflushed_bytes(&self) -> u64;

    /// Closes the writer; it appends nothing more. Called after any seal that ends this node's writing.
    fn close(&self) -> Fut<'_, ()>;
}

pub trait ParkWriter: Send + Sync {
    /// Stops, flushes, and fences the writer at the recovered end before preparing its cold seal.
    fn prepare_park(&self) -> Fut<'_, PreparedPark<'_>>;
}

pub trait ForkWriter: Send + Sync {
    /// The fork edge to `child`, then the root it inherits cut `from`: the newest retained root when it reaches the cut,
    /// else one flushed through the head, with the parent writing throughout (storage's `fork_root`), and the child's
    /// root over it, written as the child's root object before the lifecycle adopts its head on [`ForkPoint::basis`],
    /// which names the checkpoint the inherited root's object carries. A writer that must roll rolls its segment in place
    /// first and stays this node's writer, and a fork from the head then cuts the parent at the rolled segment's end.
    /// Storage refuses `rtdb/fork-depth` past its limit of 8, and `rtdb/fork-unchecked` when the inherited root lacks a
    /// checkpoint. The child is born keeping `window` resolved over the parent's.
    fn fork_root(&self, child: Db, from: ForkAt, window: ChildWindow, selection: Option<ForkSelection>) -> Fut<'_, ForkPoint>;
}

pub trait RestoreWriter: Send + Sync {
    /// The cut time from storage's `restore_cap_time`, including the restore cap at a marker.
    fn cut_time(&self, position: u64) -> Fut<'_, Option<i64>>;

    /// O7: keep superseded versions for `window` of system time (storage's `set_history_window`, a logged record).
    /// Idempotent: the window already in effect appends nothing. Widening applies only going forward: history the old
    /// window already let go stays gone. Storage refuses `rtdb.multi/history-window` past 35 days.
    fn set_history_window(&self, window: Duration) -> Fut<'_, ()>;
    fn edit_census_register(&self, declaration: CensusRegister) -> Fut<'_, ()>;

    /// The readable floor and the restorable range (storage's `history_floor`, `history_window` and
    /// `restorable_range`). Reads the folded head; no flush and no hold.
    fn restore_points(&self) -> Fut<'_, RestorePoints>;
}

pub trait DisposalWriter: Send + Sync {
    /// One reclaim pass (storage's `ErasureWork::reclaim_keys`): destroys the key of each custody group the fold has
    /// revoked and this database created. Repeatable; fails while a key it owes is still not destroyed.
    fn reclaim(&self) -> Fut<'_, ()>;

    /// Whether a revoked custody group's key this writer failed to destroy is still owed (storage's
    /// `MultiDatabase::revocation_owed`). A writer busy under its lock reads as not owing.
    fn reclaim_due(&self) -> bool;
}

pub trait SourceWriter: Send + Sync {
    /// Binds the database's external source to `source` at `cursor`, or from upstream's start, replacing the one it
    /// runs, and starts ingesting it: the writer's own `BindSource`, under
    /// `retry_key`, so a repeat answers from its receipt. Its kind checks the settings first; a kind this node does not
    /// register refuses `rtdb/source-kind`. Answers the position of the record that bound it.
    fn bind_source(&self, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<SourceCursor>) -> Fut<'_, u64>;

    /// Stops the database's external source: the writer's own `UnbindSource`,
    /// under `retry_key`. Refuses `rtdb/source-not-owner` when the database runs none.
    fn unbind_source(&self, retry_key: Vec<u8>) -> Fut<'_, ()>;
}

pub trait SuspensionWriter: Send + Sync {
    /// Reads past the suspension fence and the writer's release cut, or retries from the register's verified cut.
    /// The reading runs through the newest rolled segment or the writer's head and raises the applicable incidents.
    /// `None` under no decided suspension, or with no rolled segment to read in the range.
    fn read_suspended(&self, to: rtdb_writer::ReadTo, retry_from: Option<u64>) -> Fut<'_, Option<rtdb_writer::SegmentReading>>;

    /// Lets the segments ending at or below `through` drop once a root covers them (storage's
    /// `SeatLifecycle::release_segments`).
    fn release_segments(&self, through: u64) -> Fut<'_, ()>;

    /// Applies any pending inherited erasure or custody revocation masks on this writer as an ordered erase effect,
    /// advancing the head when any mask takes effect.
    fn apply_lineage_masks(&self) -> Fut<'_, bool> {
        Box::pin(async { Ok(false) })
    }
}

pub trait MaintenanceWriter: Send + Sync {
    /// Whether the keeper witness of the writer's newest append has waited `beta` with no append to fold it into
    /// (storage's `MultiDatabase::witness_beacon_due`). A writer busy under its lock reads as not due.
    fn witness_beacon_due(&self, beta: Duration) -> bool;

    /// Appends a `Record::Beacon`, whose signed header folds that pending witness, so an "after T" action does not wait
    /// on the next write (storage's `MultiDatabase::witness_beacon`).
    fn witness_beacon(&self) -> Fut<'_, ()>;

    /// One step of the Store closure scan that progresses, past routes waiting on a later write (storage's
    /// `Writes::advance_store_closure`); answers whether one did. A writer owing none answers `false`.
    fn scan_store_closure(&self) -> Fut<'_, bool>;
}

pub trait ParkedSource: Send + Sync {
    fn parked_source(&self) -> Fut<'_, Option<(SourceBinding, Option<SourceCursor>)>>;
}

pub struct LifecycleStorage {
    pub birth: Arc<dyn BirthStorage>,
    pub seat: Arc<dyn SeatStorage>,
    pub parked: Arc<dyn ParkedStorage>,
    pub forks: Arc<dyn ForkStorage>,
    pub restore: Arc<dyn RestoreStorage>,
    pub loss: Arc<dyn LossStorage>,
    pub disposal: Arc<dyn DisposalStorage>,
    pub source_watch: Option<Arc<dyn SourceWatch>>,
    pub fork_seals: Option<Arc<dyn RetainedForkSeals>>,
}

pub trait BirthStorage: Send + Sync {
    /// The root of a new, empty database `db`, keeping `window` from its first cut, written as its root object before
    /// its head is created. Refuses `rtdb.multi/history-window` for a zero window or one past 35 days.
    fn empty_root(&self, db: Db, window: Duration, history: Option<uuid::Uuid>, census: CensusRegister) -> Fut<'_, Bytes>;

    /// Whether `db` has a birth root or any root in the domain's store, read fresh: whether anything was ever born
    /// under it.
    fn born(&self, db: Db) -> Fut<'_, bool>;

    fn birth_origin(&self, db: Db) -> Fut<'_, Option<rtdb_log::scoped_head::BirthOrigin>>;

    /// The cut `db`'s birth root reads at: a loss successor's is the prefix it shares with the lost database.
    fn birth_cut(&self, db: Db) -> Fut<'_, SurvivingCut>;
}

pub trait SeatStorage: Send + Sync {
    /// Installs a writer on `won`, the `Hot` head this node's CAS just installed, from `previous`, the head it sealed:
    /// a `Cold` root, or the predecessor segment (whose newest root storage finds by listing, §9 Q16) and its tail.
    /// The writer appends only through `writer`, the capability the seal returned (`Sealed::Hot`), which writes only the
    /// segment `won` names; storage refuses one that does not, dropping it.
    /// Storage builds `Won{log, writer, version, root, tail}` from these: on a wake `root` is `previous`'s, on a
    /// failover or move the newest root object and the fenced segments above it.
    /// The writer admits what `admission`, the database's suspension register read before the seal, lets it.
    fn open_writer(&self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, admission: WriterAdmission)
        -> Fut<'_, Arc<WriterPorts>>;

    /// The self-seal's storage half, over the capability the lifecycle withdrew from the old writer
    /// ([`SeatWriter::withdraw`]): storage's `Withdrawn::reseal(store)` seals the head, which names this node's segment,
    /// onto fresh members with this node as writer, consuming the capability, and a fresh writer opens on the returned
    /// `Won` (`open_writer`) under `admission`. Returns the head version the reseal installed and the new writer.
    fn reseal_writer(&self, db: Db, withdrawn: Withdrawn, admission: WriterAdmission) -> Fut<'_, (HeadVersion, Arc<WriterPorts>)>;
}

pub trait ParkedStorage: Send + Sync {
    /// [`RestoreWriter::cut_time`] of a parked database, read over its newest root.
    fn cold_cut_time(&self, db: Db, position: u64) -> Fut<'_, Option<i64>>;

    fn puncture_parked_records<'a>(
        &'a self, log: &'a DatabaseLog, segment: &'a logkeeper_contract::SegmentRef, coverage: &'a logkeeper_contract::Checkpoint,
    ) -> Fut<'a, ()>;

    /// Whether a parked database has unapplied ancestor erasure or custody revocation masks that must advance its
    /// head register, checked without waking it.
    fn needs_lineage_mask_advance<'a>(
        &'a self, _db: Db, _head: &'a Versioned<Head>,
    ) -> Fut<'a, bool> {
        Box::pin(async { Ok(false) })
    }

    /// Every fork descendant of `db` in its lineage manifest.
    fn lineage_descendants(&self, _db: Db) -> Fut<'_, Vec<Db>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

pub trait ForkStorage: Send + Sync {
    fn staging(&self, child: Db) -> rtdb_value::error::Result<rtdb_store::directory::registers::fork_staging::ForkStaging>;

    fn drain_staging(&self, child: Db, attempt: uuid::Uuid) -> Fut<'_, ()>;

    /// A parked parent's fork: the edge, then `ForkRoot` over the parent's newest root object, read as of `at`, written
    /// as the child's root object before the lifecycle adopts its head on [`ForkPoint::basis`]. Storage refuses
    /// `rtdb/fork-depth` past its limit of 8, and `rtdb/fork-unchecked` when that root lacks a checkpoint. The child is
    /// born keeping `window` resolved over the parent's.
    fn cold_fork_root(&self, parent: Db, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>) -> Fut<'_, ForkPoint>;

    fn prepared_filtered_fork<'a>(&'a self, parent: Db, child: Db, selection: &'a ForkSelection) -> Fut<'a, Option<ForkPoint>>;

    /// How `child` was born of `parent`, as their lineage manifests in the domain store record it, wherever either is
    /// placed and whether or not either is awake (`rtdb_unit_store::crypt::lineage::child_birth`).
    fn child_birth(&self, parent: Db, child: Db) -> Fut<'_, ChildBirth>;

    /// Closes the fork edge `parent → child` once the child's head and name settled it, or the fork was abandoned.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()>;
}

pub trait RestoreStorage: Send + Sync {
    fn resolve_restore_time(&self, log: DatabaseLog, head: Versioned<Head>, as_of_micros: i64) -> Fut<'_, TerminalCut>;

    fn recorded_restore(&self, db: Db, retry: [u8; 32]) -> Fut<'_, Option<RecordedRestore>>;

    fn check_restore(&self, log: DatabaseLog, head: Versioned<Head>, to: TerminalCut) -> Fut<'_, RestoreCheck>;

    /// Commits the restore frame and saves its receipt before exposing the successor.
    fn cold_restore(
        &self, db: Db, log: DatabaseLog, to: TerminalCut, expected: HeadVersion, scope_change: RestoreScopeChange,
    ) -> Fut<'_, Option<RecordedRestore>>;
}

pub trait LossStorage: Send + Sync {
    /// Whether `db`, whose `Cold` head root is `root`, may serve: a declared-loss successor (the parent its fold
    /// names, storage's `MultiDatabase::lost_parent`, here read from its `ForkRoot`) serves only once the parent's
    /// checked `End` names it as its lost successor (`DomainStorage::admits_cold_root`). A wake refuses
    /// `rtdb.multi/loss-undeclared` otherwise.
    fn may_serve(&self, db: Db, root: &Bytes) -> Fut<'_, bool>;

    /// A declared loss's durable point: `db`'s newest checkpoint, else its birth basis, with the root bytes it names;
    /// `None` before `db`'s birth root is written.
    fn durable(&self, db: Db) -> Fut<'_, Option<Durable>>;

    /// A declared-loss successor's root, written as its root object and recorded in the lost database's lineage
    /// manifest as born of its declared loss, on the basis its head takes:
    /// - over a checkpoint, a fork of the root object it names, on `Fork { durable, cap: durable.through }`;
    /// - over a fork child's birth, that birth's `Fork { parent, cap }`, with the edge in `parent`'s lineage manifest;
    /// - over an empty birth, an empty root on `Empty`, which the lifecycle creates rather than adopts.
    ///
    /// Every case names `lost` in its root (`ColdRoot::lost`), so [`LossStorage::may_serve`] holds it until `lost`'s `End`
    /// names it.
    fn loss_successor_root(&self, lost: Db, durable: DurablePoint, successor: Db) -> Fut<'_, ForkPoint>;
}

pub trait DisposalStorage: Send + Sync {
    /// Disposal by reachability of the database whose log `ended`. `Some(at)`: files remain, try again at `at`.
    fn dispose(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Fut<'_, Option<Millis>>;
    fn dispose_fork(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Fut<'_, bool> {
        Box::pin(async move { Ok(self.dispose(ended).await?.is_none()) })
    }

    /// Whether storage has tombstoned `db` (under `disposed/<db>`, read fresh): its disposal began, and its `dispose` timer
    /// owns the rest. The timers' disposal backstop arms nothing for such a database. The tombstone goes last once the
    /// disposal has finished, and a marker the backstop arms after that settles at once. Refuses [`DISPOSED_UNKNOWN`]
    /// while storage does not answer it.
    fn disposed(&self, db: Db) -> Fut<'_, bool>;

    /// `collect`: storage's collection pass for `db`, `Reclamation::collect_db`. Needs no writer.
    fn collect(&self, db: Db) -> Fut<'_, ()>;

    /// `Collector::run_erasures`: `db`'s erase job over itself and every descendant, in any pool.
    fn erase(&self, db: Db) -> Fut<'_, ()>;
}

pub trait SourceWatch: Send + Sync {
    fn watch_source(&self, db: Db, epoch: u64, binding: SourceBinding, cursor: Option<SourceCursor>) -> Fut<'_, ()>;

    fn restore_source_watch(&self, db: Db, epoch: u64) -> Fut<'_, ()>;
}

pub trait RetainedForkSeals: Send + Sync {
    /// The seal an archived segment pack keeps for the batch holding `db`'s record `at`.
    fn kept_fork_seal(&self, db: Db, at: logkeeper_contract::Lsn) -> Fut<'_, Option<rtdb_log::writer_seal::WriterSeal>>;
}

/// The code of [`DisposalStorage::disposed`] when storage cannot answer whether a database is disposed.
pub const DISPOSED_UNKNOWN: &str = "rtdb.multi/disposed-unknown";
