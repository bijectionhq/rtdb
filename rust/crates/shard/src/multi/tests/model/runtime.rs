//! Histories recorded from the real runtime (SHARD-v1 §10 "N-shard testkit", SHARD-v2 §2): home over a log in memory
//! ([`in_memory_home`]), which holds home's stream alone, and one [`ShardWriter`] per shard, each shard other than home
//! over its own database in memory ([`MemoryShardDatabases`], through an [`OwnLogPort`]), driven through its
//! fault plans, and their logs, answers, fresh reads and applied rows handed to [`super::laws`] as a [`History`]. The
//! history's log is every database's frames in the order they first landed (by the step each was first seen at, then
//! by version), numbered from 1: a position of that merged log, not of any one database.
//!
//! - **Workload.** A [`Write`] toggles a row of an undeclared table at `Home` (a transaction guarded on the row's
//!   absence, putting it, with a delete as its `otherwise`, so its answer reads the row), or puts a row of a table
//!   placed by `customer` at its place. Home declares the placed table before any shard exists, and every shard writer
//!   starts from home's head after that declaration.
//! - **Rounds.** Each round submits some work, may inject one fault or move of places, runs every live writer's next
//!   batch concurrently, recovers lost submissions, and may make a fresh read across every shard ([`fresh_across`]).
//! - **Faults** (the [`Faults`] weights): a paused shard, which home fences after [`DETECT`] silent rounds
//!   while the paused writer lives on as a zombie whose late work must be refused; a dead shard, failed over to a
//!   successor ([`fail_over_own`]); a submission lost before its database or an acknowledgement lost after it (see
//!   [`Link`]); and home failover, which reseats home over its log under the next home epoch, every port following it.
//!   **Moves**: a split of a span to a new shard whose database home creates and which adopts the giver's tail
//!   ([`split`], [`adopt_own`]), and a merge of a shard back into home ([`merge_own_into_home`]).
//!
//! A submission whose outcome the shard did not learn is retransmitted at once, or held back until its stream has
//! moved past it, when home must refuse it; either way the writer settles what it left ([`ShardWriter::settle`]), as home
//! keeps its versions outstanding until the shard's next frame (V5).
//!
//! One thing the runtime leaves to its caller is done here, a gap the final pass should judge:
//!
//! - A merge of a shard that never flushed is legal only while home's head lies below the giver's tail and the giver
//!   holds no adopted rows, since this process has no `ShardFlush`. The recorder merges only such shards; a merge
//!   that needs a flush is left to a seated database.

use rtdb_fold_persisted::row_deadlines::HandedReactionLanes;
use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use logkeeper_contract::Lsn;
use rtdb_value::coord::SpaceId;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::event::StoredOperation;
use rtdb_shard_proof::record::PlacedRecord as Record;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::ShardRecord;
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::catalog::PageCache;
use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::coord::WriterEpoch;
use rtdb_tx::transact::{
    CatalogEffect, Cell, Declaration, Effects, Guard, Receipt, Row, RowEffect, GuardedWrite, TransactState, TransactionRecord,
    Version as RowVersion, Window,
};
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_unit_store::cache::BufferPool;
use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
use crate::OwnerPort as _;
use crate::errors::testkit;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::id::{EntityId, Place, PlacementClass, TableRef};
use rtdb_value::ordered::StructFields;
use rtdb_value::coord::Version;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::value::Value;
use crate::LoggedFrame;
use crate::{
    Bound, FrameBatch, Forwarded, GrantAsk, Granted, Handoff, Home, HomeLog, MemoryHomeLog, MemoryShardDatabases,
    OwnLogPort, ShardDatabases, ShardPort, ShardReader, ShardWriter, ShardWriterParts, StreamRound, adopt_own,
    fail_over_own, fresh_across, in_memory_home, is_stale, merge_own_into_home, reseat_in_memory_home, split,
};

use super::history::{Ack, Applied, Body, History, LogRecord, Read};
use super::laws::{self, Violation};
use super::matrix::Topology;
use super::placement::{Owner, Placement, Span, Unit};
use super::rng::{Rng, component};
use super::workload::{Key, Op, Results, Shape, State, Table, Txn, TxnId, tables};

/// Rounds of silence after which home fences a paused or dead shard.
pub const DETECT: u64 = 3;
/// Rounds the healed run gets to answer every transaction.
const SETTLE_ROUNDS: u64 = 300;
/// How long a fresh read waits for completeness: a dead shard is fenced by rounds, not by the read's patience.
const PATIENCE: Duration = Duration::from_millis(20);
const MAX_KILLS: u32 = 3;
const MAX_FAILOVERS: u32 = 2;
/// The placement map's fold metadata id, as `in_memory_home` is given it.
const META: [u8; 16] = [1; 16];
const HOME_EPOCH: WriterEpoch = WriterEpoch(1);
/// A workload request's idempotency key: this tag, then its transaction id, big-endian.
const KEY_TAG: &[u8] = b"shardtk\0";
/// The key of home's declaration of the placed table, which names no workload transaction.
const DECLARE_KEY: &[u8; 16] = b"shardtk-declare!";
/// The code of the error a [`Link`] answers a submission it lost, or whose acknowledgement it lost.
pub const LOST: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.shard-testkit/lost", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
/// The id of the own database of a shard: this base plus the shard's number.
const SHARD_DATABASES: u128 = 0x5ea7_0000_0000_4000_8000_0001_0000_0000;
/// The bytes of a giver's tail a receiver copies at most, `U` (the runtime's writers' budget).
const UNPUBLISHED: u64 = 16 << 20;

/// The undeclared table the toggles write, and the table placed by `customer` the puts write.
fn settings() -> Table { tables().swap_remove(0) }

fn orders() -> Table { tables().swap_remove(1) }

/// The table a workload row lives in: toggled rows are at `Home`, put rows at a place.
fn table_of(key: &Key) -> TableRef {
    if matches!(key.place, Place::Home) { settings().table } else { orders().table }
}

/// One transaction of the runtime workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Write {
    pub txn: TxnId,
    /// A put of a placed row, or a toggle of a row at `Home`.
    pub placed: bool,
    /// The placed row's `customer`, its locality value; 0 for a toggle.
    pub locality: i64,
    pub id: i64,
    /// The value a put writes.
    pub value: i64,
}

impl Write {
    pub fn table(&self) -> Table {
        if self.placed { orders() } else { settings() }
    }

    /// The row, as the lineage keys place and key it.
    pub fn key(&self) -> Key {
        Key::of(&self.table(), self.locality, self.id)
    }

    /// The transaction the laws fold.
    pub fn txn(&self) -> Txn {
        let key = self.key();
        let op = if self.placed { Op::Put { key, value: self.value } } else { Op::Toggle { key } };
        Txn { id: self.txn, anchor: key.place, ops: vec![op] }
    }

    /// The request the runtime runs, anchored at the row's place.
    pub fn request(&self) -> GuardedWrite {
        let table = self.table().table;
        let id = EntityId::Integer(self.id);
        let cells: StructFields<Cell> = if self.placed {
            StructFields::from([
                ("customer".to_owned(), Cell::Value(Value::I64(self.locality))),
                ("v".to_owned(), Cell::Value(Value::I64(self.value))),
            ])
        } else {
            StructFields::from([("v".to_owned(), Cell::Value(Value::I64(1)))])
        };
        let row = Row { id: id.clone(), valid: None, cells };
        let put = RowEffect::Put { table: table.clone(), rows: vec![row], if_absent: false };
        let (guards, otherwise) = if self.placed {
            (Vec::new(), Effects::default())
        } else {
            (
                vec![Guard::Version { table: table.clone(), id: id.clone(), valid_at: None, expect: RowVersion::Absent }],
                RowEffect::Delete { table, ids: vec![id], valid: None }.into(),
            )
        };
        GuardedWrite {
            key: [KEY_TAG, &self.txn.0.to_be_bytes()[..]].concat(), require: Vec::new(), window: Window::default(), guards,
            then: put.into(), otherwise, requires: Vec::new(), adapter: None, request_digest: None, request_memory: None,
            anchor: self.key().place,
        }
    }

    /// What a committed receipt answers: a put nothing, a toggle 1 when it put the row and 0 when it deleted it. `None`
    /// for any other outcome, which this workload never asks for.
    pub fn answer(&self, receipt: &Receipt) -> Option<Results> {
        match (&receipt.outcome, self.placed) {
            (Outcome::Then, true) => Some(vec![None]),
            (Outcome::Then, false) => Some(vec![Some(1)]),
            (Outcome::Otherwise { .. }, false) => Some(vec![Some(0)]),
            _ => None,
        }
    }
}

/// `shape.transactions` writes drawn from `rng`, half toggles at `Home` and half puts at `shape.localities` places.
pub fn workload(shape: Shape, rng: &mut Rng) -> Vec<Write> {
    (0..shape.transactions as u64).map(|index| {
        let placed = rng.below(2) == 1;
        let locality = if placed { rng.below(shape.localities.max(1) as u64) as i64 } else { 0 };
        let id = rng.below(shape.rows.max(1) as u64) as i64;
        Write { txn: TxnId(index), placed, locality, id, value: index as i64 + 1 }
    }).collect()
}

/// Home's declaration that the put rows' table is placed by `customer`, run before any shard exists.
pub fn declare_orders() -> GuardedWrite {
    GuardedWrite {
        key: DECLARE_KEY.to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(),
        then: CatalogEffect::Declare {
            table: orders().table, change: Declaration::Place(PlacementClass::PlaceBy { column: "customer".into() }),
        }.into(),
        otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor: Place::Home,
    }
}

/// The workload transaction a request key names.
fn txn_of<'a>(key: &[u8], txns: &'a [Txn]) -> Option<&'a Txn> {
    let id = key.strip_prefix(KEY_TAG)?;
    txns.get(usize::try_from(u64::from_be_bytes(id.try_into().ok()?)).ok()?)
}

/// A placement map range as the laws' placement holds it; `Home` never moves.
fn span_of(range: &PlaceRange) -> Option<Span> {
    // The laws' spans are whole places; a range inside a place is the split protocol's (SHARD-v2 R57 §7), outside this workload.
    let (start, end) = range.cell_bounds()?;
    debug_assert!(start as u32 == 0 && (end >= 1 << 64 || end as u32 == 0), "the laws' workload places whole places");
    Some(Span { start: (start >> 32) as u32, end: (end < 1 << 64).then(|| (end >> 32) as u32) })
}

/// The record of a frame of the runtime's log at `lsn`: a `Place` as the laws' global record, a workload transaction
/// (found by its request key in `txns`) at its receipt's time, and any other frame (a Mark, an Xact or a Copy among them, none of which the single-place workload folds) as a control frame of its stream. A frame
/// of home's stream is under the home epoch `seals` seat at `lsn`. Any process that reads home's log builds its
/// history with this, the seated database's included.
pub fn frame_record(
    lsn: Lsn, coordinates: FrameCoordinates, record: &Record, sections: &rtdb_history::Entry, seals: &[(Lsn, u64)],
    txns: &[Txn], step: u64,
) -> Result<LogRecord> {
    let (shard, epoch, home_epoch) = match coordinates.stream {
        FrameStream::Shard { shard, epoch, home_epoch } => (ShardId(shard.get()), epoch, home_epoch),
        FrameStream::Control => return Err(rtdb_value::error::Anomaly::from_code(
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A reader fixture cannot enter the writer's differential history",
        )),
        FrameStream::Home => {
            let seated = seals.iter().take_while(|(at, _)| *at <= lsn).last().map_or(0, |(_, epoch)| *epoch);
            (ShardId::HOME, seated, seated)
        }
    };
    // A transaction is a `TxBatch` section of its entry (Pass B), whatever its record.
    let transaction = TransactionRecord::from_entry(sections, &rtdb_shard_proof::PlacedRecordFacts)?;
    let body = match (record, transaction) {
        (Record::Shard(ShardRecord::Place { places, shard: owner, epoch: owner_epoch, .. }), _) => Body::Place {
            spans: places.iter().filter_map(span_of).collect(), owner: Owner { shard: *owner, epoch: *owner_epoch },
        },
        (_, Some(TransactionRecord::Tx(tx))) => {
            match txn_of(tx.admission().0, txns) {
                Some(txn) => Body::Tx { shard, epoch, home_epoch, time: tx.receipt().system_time.0, txn: txn.clone() },
                None => Body::Control { shard, epoch, home_epoch },
            }
        }
        _ => Body::Control { shard, epoch, home_epoch },
    };
    LogRecord::appended(lsn, coordinates, body, step)
}

/// Whether an entry's sections hold a transaction batch (Pass B `TxBatch`).
fn holds_transaction(sections: &rtdb_history::Entry) -> bool {
    sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some()
}

/// What a [`Link`] loses of one submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    /// The frames never reach home.
    Frames,
    /// Home appends the frames and the acknowledgement never reaches the shard.
    Ack,
}

/// A shard writer's port with a transport that can lose one submission when armed: the frames before the port (home for
/// home's own writer, the shard's own database's port for any other), or the acknowledgement after it. Either way the
/// writer is answered [`LOST`], an outcome it does not know, and the lost batch is kept for the recorder to retransmit,
/// at once or once its stream has moved past it.
pub struct Link {
    inner: Arc<dyn ShardPort>,
    armed: Mutex<Option<Loss>>,
    lost: Mutex<Vec<(Loss, FrameBatch)>>,
    /// How long each grant's answer and each submission is on the way, in scheduler turns: concurrent writers'
    /// submissions reach home in another order than their grants, as on a network.
    delays: Mutex<Rng>,
}

impl Link {
    pub fn new(inner: Arc<dyn ShardPort>, delays: Rng) -> Arc<Self> {
        Arc::new(Self { inner, armed: Mutex::new(None), lost: Mutex::new(Vec::new()), delays: Mutex::new(delays) })
    }

    /// Yields to the other writers for a drawn number of turns.
    async fn travel(&self) {
        let turns = self.delays.lock().unwrap_or_else(|error| error.into_inner()).below(4);
        for _ in 0..turns { tokio::task::yield_now().await; }
    }

    /// Loses the next submission that carries frames.
    pub fn arm(&self, loss: Loss) {
        *self.armed.lock().unwrap_or_else(|error| error.into_inner()) = Some(loss);
    }

    /// The submissions lost since the last call.
    pub fn take_lost(&self) -> Vec<(Loss, FrameBatch)> {
        std::mem::take(&mut *self.lost.lock().unwrap_or_else(|error| error.into_inner()))
    }

    fn keep(&self, loss: Loss, batch: FrameBatch) {
        self.lost.lock().unwrap_or_else(|error| error.into_inner()).push((loss, batch));
    }
}

/// The workload verifies no claims.
struct NoClaims;

impl ClaimVerifier for NoClaims {
    fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
        Err(Anomaly::from_code(testkit::CLAIM, "The runtime workload verifies no claims"))
    }
}

fn lost() -> Anomaly {
    Anomaly::from_code(LOST, "The link lost the submission or its acknowledgement")
}

#[async_trait::async_trait]
impl crate::OwnerPort for Link {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        let granted = self.inner.grant(ask).await;
        self.travel().await;
        granted
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        self.travel().await;
        let loss = if batch.frames.is_empty() { None } else { self.armed.lock().unwrap_or_else(|error| error.into_inner()).take() };
        match loss {
            None => self.inner.submit(batch).await,
            Some(Loss::Frames) => {
                self.keep(Loss::Frames, batch);
                Err(lost())
            }
            Some(Loss::Ack) => {
                let kept = batch.clone();
                self.inner.submit(batch).await?;
                self.keep(Loss::Ack, kept);
                Err(lost())
            }
        }
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }


    fn witnessed_lower(&self) -> Timestamp { self.inner.witnessed_lower() }

    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        self.inner.custody_firing(custodian, interest, place).await
    }

    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        self.inner.stage_erased_reactions(shard, erased).await
    }

    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        self.inner.stage_automatic_expiries(edits).await
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&rtdb_fold_persisted::row_deadlines::ExpiryDeadline>) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.inner.fired_automatic_expiries(through, limit, after).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { self.inner.next_automatic_expiry().await }

    async fn keeper_lower(&self) -> Result<rtdb_value::timestamp::Timestamp> { self.inner.keeper_lower().await }
}

#[async_trait::async_trait]
impl ShardPort for Link {

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }

    /// Forwarded, so the slots a handoff carries reach the database the port appends to (SHARD-v2 R12).
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> { self.inner.adopt_slots(moved, slots, lanes).await }

    async fn adopt_expiries(&self, moved: &crate::MovedPlaces, expiries: crate::HandedExpiries) -> Result<()> {
        self.inner.adopt_expiries(moved, expiries).await
    }

    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> { self.inner.reaction_enrollments().await }

    async fn moved_reaction_lanes(&self, moved: &crate::MovedPlaces) -> Result<HandedReactionLanes> {
        self.inner.moved_reaction_lanes(moved).await
    }

    async fn moved_slots(&self, moved: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> { self.inner.moved_slots(moved).await }

    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        self.inner.adopt_reaction_enrollments(enrollments).await
    }
}

/// How often each fault is drawn, as weights against the ordinary actions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Faults {
    pub drop_frames: u32,
    pub drop_acks: u32,
    pub pause: u32,
    pub kill: u32,
    pub home_failover: u32,
}

impl Faults {
    pub const NONE: Self = Self { drop_frames: 0, drop_acks: 0, pause: 0, kill: 0, home_failover: 0 };
    pub const ALL: Self = Self { drop_frames: 3, drop_acks: 3, pause: 2, kill: 1, home_failover: 1 };
}

/// One recorded run's parameters. A config names one run up to the interleaving of concurrent batches.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub shards: u32,
    pub seed: u64,
    pub shape: Shape,
    /// The most transactions a writer runs in one batch.
    pub batch: usize,
    pub faults: Faults,
    /// Splits drawn during the run (none at N = 1).
    pub splits: u32,
    /// Merges into home drawn during the run.
    pub merges: u32,
    /// Home runs none of its own work until `merges` merges have landed, so that each giver's tail lies above home's
    /// head and merges without a flush.
    pub hold_home: bool,
    /// Rounds drawn before the run heals.
    pub rounds: u64,
}

impl Config {
    pub fn new(shards: u32, seed: u64) -> Self {
        Self {
            shards: shards.max(1), seed, shape: Shape { transactions: 48, localities: 6, rows: 3, max_ops: 1 }, batch: 4,
            faults: Faults::NONE, splits: 0, merges: 0, hold_home: false, rounds: 400,
        }
    }

    /// The run of one cell of the scenario matrix: its shard count, seed and splits.
    pub fn of(topology: &Topology) -> Self {
        Self::new(topology.shards, topology.seed).with_splits(topology.splits)
    }

    pub fn with_faults(self, faults: Faults) -> Self { Self { faults, ..self } }

    pub fn with_splits(self, splits: u32) -> Self { Self { splits, ..self } }

    pub fn with_merges(self, merges: u32, hold_home: bool) -> Self { Self { merges, hold_home, ..self } }

    pub fn with_shape(self, shape: Shape) -> Self { Self { shape, ..self } }
}

/// A recorded run: its history, what went wrong outside the laws, and how much of the plan happened.
#[derive(Debug)]
pub struct Recorded {
    pub history: History,
    /// Errors the workload never expects: a refused declaration, a failed failover, an unanswered outcome.
    pub problems: Vec<String>,
    pub stalled: Option<String>,
    pub splits: u32,
    pub merges: u32,
    pub failovers: u32,
}

impl Recorded {
    /// The runtime's own errors, then liveness, then every law.
    pub fn check(&self) -> std::result::Result<(), Violation> {
        if let Some(problem) = self.problems.first() {
            return Err(Violation::new("Runtime", format!("{problem}; faults: {}", self.history.faults.join("; "))));
        }
        if let Some(stalled) = &self.stalled {
            return Err(Violation::new("Liveness", stalled.clone()));
        }
        laws::check(&self.history)
    }
}

/// Runs `config` on the real runtime and records its history.
pub async fn record(config: &Config) -> Recorded {
    let mut runtime = match Runtime::start(*config).await {
        Ok(runtime) => runtime,
        Err(error) => return Recorded {
            history: History::default(), problems: vec![format!("the runtime did not start: {error}")], stalled: None,
            splits: 0, merges: 0, failovers: 0,
        },
    };
    while runtime.round < config.rounds && !runtime.done() {
        runtime.round(true).await;
    }
    let stalled = runtime.settle().await;
    runtime.finish(stalled).await
}

enum Status {
    Live,
    Paused { since: u64 },
    Dead { since: u64 },
}

struct Slot {
    writer: ShardWriter,
    link: Arc<Link>,
    status: Status,
    /// Whether the writer's rows all come from its own stream: false once it adopted another stream's tail.
    own_stream: bool,
}

/// A split's receiver, waiting until the giver is complete through the `Place` to adopt its tail.
struct Pending {
    handoff: Handoff,
    writer: ShardWriter,
    link: Arc<Link>,
    /// The version the receiver's state is the giver's through, above which it adopts the giver's tail.
    frontier: Version,
}

/// The step at which a frame was first seen, by the database it lies in (a shard's own, or home's for `ShardId::HOME`)
/// and its position there.
type Seen = BTreeMap<(ShardId, Lsn), u64>;

struct Runtime {
    config: Config,
    home: Arc<Home>,
    /// Home's log, which holds home's stream alone.
    log: Arc<MemoryHomeLog>,
    /// The shards' own databases.
    databases: Arc<MemoryShardDatabases>,
    /// The port of each shard other than home that writes its own database, a merged shard's removed.
    ports: BTreeMap<ShardId, Arc<OwnLogPort>>,
    /// The database of every shard other than home that ever had one, merged or not: the history reads them all.
    own_dbs: BTreeMap<ShardId, uuid::Uuid>,
    store: Arc<UnitStore>,
    buffers: Arc<BufferPool>,
    /// The ordering clock every writer samples: strictly increasing.
    clock: Arc<AtomicI64>,
    /// The history's real-time order of submissions, answers and reads.
    step: AtomicU64,
    /// Home's head after it declared the placed table, which every shard writer starts from, and the version of that
    /// declaration.
    seed_head: HeadState,
    seed_globals: Version,
    slots: BTreeMap<ShardId, Slot>,
    pending: Vec<Pending>,
    /// Writers of fenced epochs that still run.
    zombies: Vec<ShardWriter>,
    /// Lost submissions held back until home must refuse them: their stream has moved past them, or their epochs are
    /// no longer current.
    late: Vec<FrameBatch>,
    queues: BTreeMap<ShardId, VecDeque<TxnId>>,
    writes: Vec<Write>,
    txns: Vec<Txn>,
    submitted: usize,
    acked: Vec<bool>,
    /// The step at which each frame of every database was first seen.
    seen: Seen,
    history: History,
    problems: Vec<String>,
    rng: Rng,
    round: u64,
    settling: bool,
    next_shard: u32,
    splits: u32,
    merges: u32,
    failovers: u32,
    kills: u32,
    links: u64,
}

impl Runtime {
    async fn start(config: Config) -> Result<Self> {
        let (home, log) = in_memory_home(HOME_EPOCH, DbHead::genesis(META));
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 22, rtdb_effects::system::monotonic()));
        let writes = workload(config.shape, &mut Rng::of(config.seed, component::WORKLOAD));
        let txns = writes.iter().map(Write::txn).collect();
        let seed_head = empty_head(&store);
        let mut runtime = Self {
            config, home, log, databases: Arc::new(MemoryShardDatabases::new()), ports: BTreeMap::new(), own_dbs: BTreeMap::new(),
            store, buffers, clock: Arc::new(AtomicI64::new(1_000_000)), step: AtomicU64::new(0), seed_head,
            seed_globals: Version(0), slots: BTreeMap::new(), pending: Vec::new(), zombies: Vec::new(), late: Vec::new(), queues: BTreeMap::new(),
            acked: vec![false; writes.len()], writes, txns, submitted: 0, seen: Seen::new(),
            history: History { shards: config.shards, seals: vec![(Lsn(1), HOME_EPOCH.0)], ..History::default() },
            problems: Vec::new(), rng: Rng::of(config.seed, component::SCHEDULE), round: 0, settling: false,
            next_shard: config.shards, splits: 0, merges: 0, failovers: 0, kills: 0, links: 0,
        };

        // Home's writer declares the placed table before any shard exists, so every shard starts knowing its class.
        let link = runtime.link_for(ShardId::HOME)?;
        let durable = crate::write::receipt::placed_state(runtime.seed_head.clone(), MemoryBudget::new(1 << 24));
        let mut writer = ShardWriter::open(runtime.parts(ShardId::HOME, HOME_EPOCH.0, durable, Version(0), &link)).await?;
        let declared = writer.transact(&[declare_orders()]).await.pop()
            .unwrap_or_else(|| Err(Anomaly::from_code(testkit::DECLARE, "The declaration was not answered")))?;
        if !matches!(declared.outcome, Outcome::Then) {
            return Err(Anomaly::from_code(testkit::DECLARE, format!("The declaration answered {:?}", declared.outcome)));
        }
        runtime.seed_head = writer.head().clone();
        runtime.seed_globals = Version(declared.basis.position());
        runtime.slots.insert(ShardId::HOME, Slot { writer, link, status: Status::Live, own_stream: true });

        let placement = Placement::random(config.shards, HOME_EPOCH.0, &mut Rng::of(config.seed, component::PLACEMENT));
        for &(span, owner) in placement.spans() {
            if owner.shard != ShardId::HOME { runtime.home.place(vec![span.range()], owner.shard, owner.epoch).await?; }
        }
        for shard in (1..config.shards).map(ShardId) {
            runtime.own_database(shard).await?;
            let link = runtime.link_for(shard)?;
            let durable = crate::write::receipt::placed_state(runtime.seed_head.clone(), MemoryBudget::new(1 << 24));
            let writer = ShardWriter::open(runtime.parts(shard, 1, durable, runtime.seed_globals, &link)).await?;
            runtime.slots.insert(shard, Slot { writer, link, status: Status::Live, own_stream: true });
        }
        runtime.stamp();
        Ok(runtime)
    }

    /// Creates `shard`'s own database as a split does (SHARD-v2 §2): `Prepare`, the database born empty, a version lease and
    /// `Stream` in home's log, and the shard's port over it.
    async fn own_database(&mut self, shard: ShardId) -> Result<()> {
        let database = uuid::Uuid::from_u128(SHARD_DATABASES + u128::from(shard.0));
        let port = crate::multi::own::own_log::stream_to_own(
            &self.home, shard, Arc::clone(&self.databases) as Arc<dyn ShardDatabases>, database, 16, None,
        ).await?;
        self.ports.insert(shard, Arc::new(port));
        self.own_dbs.insert(shard, database);
        Ok(())
    }

    /// A new link to `shard`'s port, whose delays draw from their own stream under the run's seed: home's for home's own
    /// writer, the shard's own database's for any other.
    fn link_for(&mut self, shard: ShardId) -> Result<Arc<Link>> {
        let port: Arc<dyn ShardPort> = if shard == ShardId::HOME {
            Arc::clone(&self.home) as Arc<dyn ShardPort>
        } else {
            Arc::clone(self.ports.get(&shard).ok_or_else(|| Anomaly::from_code(testkit::PORT, format!("shard {} has no database of its own", shard.0)))?)
                as Arc<dyn ShardPort>
        };
        self.links += 1;
        Ok(Link::new(port, Rng::of(self.config.seed.wrapping_add(self.links << 32), component::LINKS)))
    }

    fn parts(&self, shard: ShardId, epoch: u64, durable: TransactState, globals_through: Version, link: &Arc<Link>) -> ShardWriterParts {
        let clock = Arc::clone(&self.clock);
        ShardWriterParts {
            shard, epoch, home_epoch: self.home.home_epoch(), durable,
            unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 })
                .expect("the test's U is a valid budget"),
            buffers: Arc::clone(&self.buffers),
            port: Arc::clone(link) as Arc<dyn ShardPort>,
            claims: Arc::new(NoClaims),
            clock: Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst))),
            globals_through,
            family: crate::FamilyClosure::alone(),
        }
    }

    fn tick(&self) -> u64 { self.step.fetch_add(1, Ordering::SeqCst) }

    fn note(&mut self, text: String) {
        self.history.faults.push(format!("round {}: {text}", self.round));
    }

    fn problem(&mut self, text: String) {
        self.problems.push(format!("seed {} at N = {}, round {}: {text}", self.config.seed, self.config.shards, self.round));
    }

    /// Every frame of every database: home's log, then each shard's own, by the database it lies in and its position.
    fn frames(&self) -> Vec<(ShardId, Lsn, LoggedFrame)> {
        let home = self.log.frames().into_iter().map(|(lsn, frame)| (ShardId::HOME, lsn, frame));
        let own = self.own_dbs.iter().flat_map(|(shard, database)| {
            self.databases.frames(*database).unwrap_or_default().into_iter().map(move |(lsn, frame)| (*shard, lsn, frame))
        });
        home.chain(own).collect()
    }

    /// Records the step at which each new frame of any database was first seen.
    fn stamp(&mut self) {
        let step = self.step.load(Ordering::SeqCst);
        for (shard, lsn, _) in self.frames() {
            self.seen.entry((shard, lsn)).or_insert(step);
        }
    }

    /// The history's log as the laws read it: every database's frames in the order they first landed, by the step each
    /// was first seen at and then by version, at positions numbered from 1 in that order, each frame's header carrying
    /// its version as the offset from its position there. At N = 1 that is home's log as it lies.
    fn records(&self) -> Result<Vec<LogRecord>> {
        let now = self.step.load(Ordering::SeqCst);
        let mut frames = Vec::new();
        for (shard, lsn, frame) in self.frames() {
            let step = self.seen.get(&(shard, lsn)).copied().unwrap_or(now);
            frames.push((step, frame.version(lsn)?, frame));
        }
        frames.sort_by_key(|(step, version, _)| (*step, *version));
        frames.into_iter().enumerate().map(|(index, (step, version, frame))| {
            let at = Lsn(index as u64 + 1);
            let offset = i64::try_from(i128::from(version.0) - i128::from(at.0)).map_err(|_| Anomaly::from_code(
                crate::errors::testkit::VERSION_UNMAPPED, format!("version {} cannot be carried at position {}", version.0, at.0),
            ))?;
            let coordinates = FrameCoordinates { offset, ..frame.coordinates };
            frame_record(at, coordinates, &frame.record, &frame.sections, &self.history.seals, &self.txns, step)
        }).collect()
    }

    fn holding(&self) -> bool {
        self.config.hold_home && !self.settling && self.merges < self.config.merges
    }

    fn quiet(&self) -> bool {
        self.acked.iter().all(|acked| *acked) && self.pending.is_empty()
            && self.slots.values().all(|slot| matches!(slot.status, Status::Live))
    }

    fn done(&self) -> bool {
        self.submitted == self.writes.len() && self.quiet() && !self.holding()
    }

    async fn round(&mut self, faults: bool) {
        self.round += 1;
        for _ in 0..self.rng.below(4) {
            self.submit();
        }
        if faults { self.fault().await; }
        self.detect().await;
        self.adopt_pending().await;
        self.run().await;
        self.recover().await;
        self.stamp();
        if self.rng.chance(200) { self.read().await; }
    }

    // ---- clients ----

    fn submit(&mut self) {
        let Some(write) = self.writes.get(self.submitted).copied() else { return };
        self.submitted += 1;
        let step = self.tick();
        self.history.submitted.insert(write.txn, step);
        self.route(write.txn);
    }

    /// Sends a transaction to the shard home's placement map names for its anchor.
    fn route(&mut self, id: TxnId) {
        let anchor = self.txns[id.0 as usize].anchor;
        let shard = self.home.route(anchor).shard;
        self.queues.entry(shard).or_default().push_back(id);
    }

    fn answer(&mut self, shard: ShardId, id: TxnId, reply: Result<Receipt>, at: u64) {
        let write = self.writes[id.0 as usize];
        match reply {
            Ok(receipt) => match write.answer(&receipt) {
                Some(results) => {
                    self.history.acks.push(Ack { txn: id, version: Version(receipt.basis.position()), results, step: at });
                    self.acked[id.0 as usize] = true;
                }
                None => self.problem(format!("transaction {} on shard {} answered {:?}", id.0, shard.0, receipt.outcome)),
            },
            // Refused for good by a fenced or moved writer, or lost on the way: the client retries where home routes it.
            Err(error) if is_stale(&error) || error.code == crate::errors::SHARD_MOVED || error.code == crate::errors::SHARD_MOVED_UNROUTED || error.code == LOST => self.route(id),
            Err(error) => self.problem(format!("transaction {} on shard {} failed: {error}", id.0, shard.0)),
        }
    }

    // ---- writers ----

    /// Every live writer runs its next batch, all concurrently.
    async fn run(&mut self) {
        let holding = self.holding();
        let batch = self.config.batch.max(1);
        let writes = &self.writes;
        let step = &self.step;
        let mut jobs = Vec::new();
        for (shard, slot) in self.slots.iter_mut() {
            if !matches!(slot.status, Status::Live) || (holding && *shard == ShardId::HOME) { continue; }
            let Some(queue) = self.queues.get_mut(shard) else { continue };
            let ids: Vec<TxnId> = std::iter::from_fn(|| queue.pop_front()).take(batch).collect();
            if ids.is_empty() { continue; }
            jobs.push((*shard, &mut slot.writer, ids));
        }
        let done = futures::future::join_all(jobs.into_iter().map(|(shard, writer, ids)| async move {
            let requests: Vec<GuardedWrite> = ids.iter().map(|id| writes[id.0 as usize].request()).collect();
            let replies = writer.transact(&requests).await;
            (shard, ids, replies, step.fetch_add(1, Ordering::SeqCst))
        })).await;
        for (shard, ids, replies, at) in done {
            for (id, reply) in ids.into_iter().zip(replies) {
                self.answer(shard, id, reply, at);
            }
        }
    }

    /// Each submission a link lost is retransmitted at once, so it may land, or held back until home must refuse it;
    /// then its writer closes the holes it left with a marker frame, catching up first, so it learns a landed batch
    /// before it decides again. A held-back submission is retransmitted once its stream has moved past it or its epochs
    /// are no longer current, and must append nothing.
    async fn recover(&mut self) {
        for batch in std::mem::take(&mut self.late) {
            let last = batch.frames.last().map_or(Version(0), |frame| frame.version);
            let passed = self.home.stream_head(batch.shard).is_some_and(|head| head > last);
            let fenced = batch.home_epoch != self.home.home_epoch()
                || (batch.shard != ShardId::HOME && self.home.placement().epoch(batch.shard) != Some(batch.epoch));
            if !passed && !fenced {
                self.late.push(batch);
                continue;
            }
            // A merged shard has no database left to append to: its batch is dropped.
            let Some(port) = self.ports.get(&batch.shard).cloned() else { continue };
            if let Ok(Some(bound)) = port.submit(batch.clone()).await {
                self.problem(format!("shard {}'s held-back batch at version {} landed at {} after its stream moved past it",
                    batch.shard.0, last.0, bound.lsn.0));
            }
        }
        let shards: Vec<ShardId> = self.slots.keys().copied().collect();
        for shard in shards {
            let lost = match self.slots.get(&shard) {
                Some(slot) => slot.link.take_lost(),
                None => continue,
            };
            if lost.is_empty() { continue; }
            for (loss, batch) in lost {
                let early = self.rng.chance(500);
                let first = batch.frames.first().map_or(0, |frame| frame.version.0);
                if early {
                    if let Some(port) = self.ports.get(&shard).cloned() { drop(port.submit(batch).await); }
                } else {
                    self.late.push(batch);
                }
                self.note(format!("shard {} lost {loss:?} of the batch at version {first}; {}", shard.0,
                    if early { "retransmitted at once" } else { "held back until its stream moves past it" }));
            }
            let closed = match self.slots.get_mut(&shard) {
                Some(slot) => slot.writer.settle().await,
                None => Ok(()),
            };
            if let Err(error) = closed {
                if !is_stale(&error) { self.problem(format!("shard {} did not settle a loss: {error}", shard.0)); }
            }
        }
    }

    /// A fresh read across every shard (SHARD-v1 §4), at the version every shard is complete through.
    async fn read(&mut self) {
        let readers: Vec<ShardReader> = self.slots.values().map(|slot| slot.writer.reader().with_patience(PATIENCE)).collect();
        let Ok(version) = fresh_across(&readers, None).await else { return };
        let state = self.records().map_err(|error| error.to_string())
            .and_then(|log| laws::serial(&log, Some(version)).map_err(|violation| violation.to_string()));
        match state {
            Ok(state) => {
                let step = self.tick();
                self.history.reads.push(Read { version, state, step });
            }
            Err(error) => self.problem(format!("the fresh read at version {} did not fold: {error}", version.0)),
        }
    }

    // ---- faults and moves ----

    async fn fault(&mut self) {
        let faults = self.config.faults;
        let live: Vec<ShardId> = self.slots.iter()
            .filter(|(shard, slot)| **shard != ShardId::HOME && matches!(slot.status, Status::Live)).map(|(shard, _)| *shard).collect();
        let paused: Vec<ShardId> = self.slots.iter()
            .filter(|(_, slot)| matches!(slot.status, Status::Paused { .. })).map(|(shard, _)| *shard).collect();
        let some = |weight: u32| if live.is_empty() { 0 } else { weight };
        let weights = [
            40,
            some(faults.drop_frames),
            some(faults.drop_acks),
            some(faults.pause),
            if paused.is_empty() { 0 } else { 6 },
            if self.kills >= MAX_KILLS { 0 } else { some(faults.kill) },
            if self.failovers >= MAX_FAILOVERS { 0 } else { faults.home_failover },
            if self.config.shards > 1 && self.splits < self.config.splits { 3 } else { 0 },
            if self.merges < self.config.merges { 6 } else { 0 },
            if self.zombies.is_empty() { 0 } else { 4 },
        ];
        let pick = self.rng.weighted(&weights).unwrap_or(0);
        let draw = self.rng.next_u64() as usize;
        match pick {
            1 | 2 => {
                let shard = live[draw % live.len()];
                let loss = if pick == 1 { Loss::Frames } else { Loss::Ack };
                if let Some(slot) = self.slots.get(&shard) { slot.link.arm(loss); }
                self.note(format!("shard {}'s link will lose {loss:?}", shard.0));
            }
            3 => {
                let shard = live[draw % live.len()];
                let since = self.round;
                if let Some(slot) = self.slots.get_mut(&shard) { slot.status = Status::Paused { since }; }
                self.note(format!("shard {} paused", shard.0));
            }
            4 => {
                let shard = paused[draw % paused.len()];
                if let Some(slot) = self.slots.get_mut(&shard) { slot.status = Status::Live; }
                self.note(format!("shard {} resumed", shard.0));
            }
            5 => {
                let shard = live[draw % live.len()];
                let since = self.round;
                if let Some(slot) = self.slots.get_mut(&shard) { slot.status = Status::Dead { since }; }
                self.kills += 1;
                self.note(format!("shard {} died", shard.0));
            }
            6 => {
                if let Err(error) = self.reseat_home().await { self.problem(format!("home did not fail over: {error}")); }
            }
            7 => self.split_shard(draw).await,
            8 => self.merge_shard(draw).await,
            9 => self.step_zombie().await,
            _ => {}
        }
    }

    /// Home fences every shard silent for [`DETECT`] rounds (SHARD-v2 §7).
    async fn detect(&mut self) {
        let round = self.round;
        let silent: Vec<ShardId> = self.slots.iter().filter(|(_, slot)| match slot.status {
            Status::Paused { since } | Status::Dead { since } => round >= since + DETECT,
            Status::Live => false,
        }).map(|(shard, _)| *shard).collect();
        for shard in silent {
            self.fail_shard(shard).await;
        }
    }

    /// Fences `shard` and opens its successor under the next epoch over the fenced writer's acknowledged state, which
    /// its root and its stream rebuild: a dead writer's whole, a paused one's head, the paused writer living on as a
    /// zombie.
    async fn fail_shard(&mut self, shard: ShardId) {
        let Some(slot) = self.slots.remove(&shard) else { return };
        let nodes: Vec<String> = ["n1", "n2", "n3"].map(String::from).to_vec();
        let Some(database) = self.own_dbs.get(&shard).copied() else {
            self.slots.insert(shard, slot);
            return self.problem(format!("shard {} has no database of its own to fail over", shard.0));
        };
        let databases = Arc::clone(&self.databases) as Arc<dyn ShardDatabases>;
        let epoch = match fail_over_own(&self.home, databases, database, shard, self.home.placement().epoch(shard).unwrap(), &nodes, "n1").await {
            Ok((over, port)) => {
                self.ports.insert(shard, Arc::new(port));
                over.epoch
            }
            Err(error) => {
                self.slots.insert(shard, slot);
                self.problem(format!("shard {} did not fail over: {error}", shard.0));
                return;
            }
        };
        let Slot { writer, status, own_stream, .. } = slot;
        let globals = writer.globals_through();
        let durable = match status {
            Status::Dead { .. } => writer.end(),
            Status::Live | Status::Paused { .. } => {
                let durable = crate::write::receipt::placed_state(writer.head().clone(), MemoryBudget::new(1 << 24));
                self.zombies.push(writer);
                durable
            }
        };
        let link = match self.link_for(shard) {
            Ok(link) => link,
            Err(error) => return self.problem(format!("shard {}'s successor has no port: {error}", shard.0)),
        };
        match ShardWriter::open(self.parts(shard, epoch, durable, globals, &link)).await {
            Ok(writer) => {
                self.slots.insert(shard, Slot { writer, link, status: Status::Live, own_stream });
                self.note(format!("shard {} fenced and failed over to epoch {epoch}", shard.0));
            }
            Err(error) => self.problem(format!("shard {}'s successor did not open: {error}", shard.0)),
        }
    }

    /// §9 "Home dies": a new home over home's log under the next home epoch, resuming above the log's maximum `(v, t)` and
    /// the version lease with the placement map its `Place` records leave and its global records
    /// ([`reseat_in_memory_home`]), every shard's port following it (V7), the beacon it owes each own database
    /// delivered, and every writer reopened under the new home epoch. The seal lies at the position the next frame of
    /// the history's log takes: every frame of the old home epoch is before it.
    async fn reseat_home(&mut self) -> Result<()> {
        self.stamp();
        self.home = reseat_in_memory_home(&self.home, &self.log, DbHead::genesis(META))?;
        let epoch = self.home.home_epoch();
        self.history.seals.push((Lsn(self.frames().len() as u64 + 1), epoch.0));
        for port in self.ports.values() {
            port.follow(Arc::clone(&self.home)).await.unwrap();
        }
        self.home.beacon().await?;
        for (shard, port) in self.ports.clone() {
            // A port appends the beacon home owes it before anything else it does.
            drop(port.forwarded(shard, Version(u64::MAX), Version(u64::MAX)).await);
        }
        self.zombies.clear();
        self.failovers += 1;
        for (shard, slot) in std::mem::take(&mut self.slots) {
            let Slot { writer, status, own_stream, .. } = slot;
            let globals = writer.globals_through();
            let writer_epoch = if shard == ShardId::HOME { epoch.0 } else { writer.epoch() };
            let link = self.link_for(shard)?;
            let writer = ShardWriter::open(self.parts(shard, writer_epoch, writer.end(), globals, &link)).await?;
            self.slots.insert(shard, Slot { writer, link, status, own_stream });
        }
        for pending in std::mem::take(&mut self.pending) {
            let link = self.link_for(pending.handoff.receiver)?;
            let Pending { handoff, writer, frontier, .. } = pending;
            let globals = writer.globals_through();
            let writer = ShardWriter::new(self.parts(handoff.receiver, handoff.epoch, writer.end(), globals, &link))?;
            self.pending.push(Pending { handoff, writer, link, frontier });
        }
        self.note(format!("home failed over to home epoch {}", epoch.0));
        Ok(())
    }

    /// §9 split: the upper half of one of a live shard's spans goes to a new shard, which adopts the giver's tail once
    /// the giver is complete through the `Place`.
    async fn split_shard(&mut self, draw: usize) {
        let placement = match self.records().map_err(|error| error.to_string())
            .and_then(|log| laws::placement(&log).map_err(|violation| violation.to_string()))
        {
            Ok(placement) => placement,
            Err(error) => return self.problem(format!("the placement did not fold: {error}")),
        };
        let top = |span: &Span| span.end.map_or(1u64 << 32, u64::from);
        let candidates: Vec<(ShardId, Span)> = placement.spans().iter()
            .filter(|(span, owner)| top(span) - u64::from(span.start) >= 2
                && self.slots.get(&owner.shard).is_some_and(|slot| matches!(slot.status, Status::Live)))
            .map(|(span, owner)| (owner.shard, *span)).collect();
        if candidates.is_empty() { return; }
        let (giver, span) = candidates[draw % candidates.len()];
        let at = u32::try_from((u64::from(span.start) + top(&span)) / 2).unwrap_or(u32::MAX);
        let Some((_, high)) = span.split(at) else { return };
        let receiver = ShardId(self.next_shard);
        let Some(mut giving) = self.slots.remove(&giver) else { return };
        // The receiver's own database is born first, as `Sharded::split` makes it (SHARD-v2 §2).
        if let Err(error) = self.own_database(receiver).await {
            self.slots.insert(giver, giving);
            return self.problem(format!("shard {}'s database was not created: {error}", receiver.0));
        }
        // The receiver opens over the giver's state, as a split opens it over the giver's newest root (`adopt_own`), and
        // adopts only the giver's tail above it: a giver's rows need not all lie on its own stream, as an adopted or
        // merged-back place's rows lie on the stream that wrote them.
        let (base, frontier, globals) = (giving.writer.head().clone(), giving.writer.applied_through(), giving.writer.globals_through());
        let handoff = split(&self.home, &mut giving.writer, receiver, vec![high.range()]).await;
        self.slots.insert(giver, giving);
        let handoff = match handoff {
            Ok(handoff) => handoff,
            Err(error) => return self.problem(format!("the split of {high:?} from shard {} failed: {error}", giver.0)),
        };
        self.next_shard += 1;
        self.splits += 1;
        let link = match self.link_for(receiver) {
            Ok(link) => link,
            Err(error) => return self.problem(format!("shard {}'s writer has no port: {error}", receiver.0)),
        };
        let durable = crate::write::receipt::placed_state(base, MemoryBudget::new(1 << 24));
        match ShardWriter::new(self.parts(receiver, handoff.epoch, durable, globals, &link)) {
            Ok(writer) => {
                self.note(format!("split {high:?} from shard {} to shard {} at version {}", giver.0, receiver.0, handoff.place.0));
                self.pending.push(Pending { handoff, writer, link, frontier });
            }
            Err(error) => self.problem(format!("shard {}'s writer did not open: {error}", receiver.0)),
        }
    }

    async fn adopt_pending(&mut self) {
        for mut pending in std::mem::take(&mut self.pending) {
            // The giver's tail is read from the log its stream lives in: its own database's, or home's where home gives.
            let giver = pending.handoff.giver;
            let giver_log: Arc<dyn HomeLog> = match self.ports.get(&giver) {
                Some(port) => port.log(),
                None if giver == ShardId::HOME => Arc::clone(&self.log) as Arc<dyn HomeLog>,
                None => {
                    self.problem(format!("shard {} adopts the tail of shard {}, which has no database", pending.handoff.receiver.0, giver.0));
                    continue;
                }
            };
            let Some(giver_head) = self.slots.get(&giver).map(|slot| slot.writer.head().clone()) else {
                self.problem(format!("shard {} adopts the carries of shard {}, which no longer runs", pending.handoff.receiver.0, giver.0));
                continue;
            };
            let adopted = adopt_own(
                &self.home, self.log.as_ref(), giver_log.as_ref(), &giver_head, &pending.handoff, &mut pending.writer, pending.frontier, UNPUBLISHED, None,
            ).await;
            match adopted {
                Ok(_) => {
                    let shard = pending.handoff.receiver;
                    self.note(format!("shard {} adopted shard {}'s tail through version {}", shard.0, pending.handoff.giver.0,
                        pending.handoff.place.0));
                    self.slots.insert(shard, Slot { writer: pending.writer, link: pending.link, status: Status::Live, own_stream: false });
                }
                Err(error) if error.code == crate::errors::GIVER_INCOMPLETE => self.pending.push(pending),
                Err(error) => self.problem(format!("shard {} did not adopt: {error}", pending.handoff.receiver.0)),
            }
        }
    }

    /// Whether `shard` merges into home without a flush: a live shard other than home whose rows all come from its own
    /// stream, every transaction of which lies above home's head.
    fn mergeable(&self, shard: ShardId) -> bool {
        let (Some(giver), Some(home)) = (self.slots.get(&shard), self.slots.get(&ShardId::HOME)) else { return false };
        if shard == ShardId::HOME || !giver.own_stream || !matches!(giver.status, Status::Live) || !matches!(home.status, Status::Live) {
            return false;
        }
        // A receiver still to adopt this shard's tail reads it from this shard's database, which a merge disposes of.
        if !self.ports.contains_key(&shard) || self.pending.iter().any(|pending| pending.handoff.giver == shard) {
            return false;
        }
        let head = home.writer.applied_through();
        let Some(database) = self.own_dbs.get(&shard) else { return false };
        self.databases.frames(*database).unwrap_or_default().iter().all(|(lsn, frame)| {
            !holds_transaction(&frame.sections) || frame.version(*lsn).is_ok_and(|version| version > head)
        })
    }

    /// §8 merge: a shard gives every place back to home, home takes its tail copied from the shard's own database, and the
    /// shard ends and its database is disposed of ([`merge_own_into_home`]). A merge refused partway ends the giver's
    /// writer here, as `Sharded::merge` does.
    async fn merge_shard(&mut self, draw: usize) {
        let candidates: Vec<ShardId> = self.slots.keys().copied().filter(|shard| self.mergeable(*shard)).collect();
        if candidates.is_empty() { return; }
        let giver = candidates[draw % candidates.len()];
        let (Some(giving), Some(mut home)) = (self.slots.remove(&giver), self.slots.remove(&ShardId::HOME)) else { return };
        let Some(port) = self.ports.get(&giver).cloned() else {
            self.slots.insert(giver, giving);
            self.slots.insert(ShardId::HOME, home);
            return;
        };
        // A merge composes from the giver's root home's root of roots lists (R60 P1 §3, M0): one not listed at or above the
        // giver's last adopted `Place` is refused before anything is durable, and the giver keeps its places and its writer.
        let listed = home.writer.head().catalog().shard_roots().iter().find(|root| root.shard == giver).cloned();
        if let Err(error) = crate::multi::own::own_log::merge_root(&self.home, giver, listed.as_ref()) {
            self.note(format!("shard {} was refused its merge into home before its Place: {error}", giver.0));
            self.slots.insert(giver, giving);
            self.slots.insert(ShardId::HOME, home);
            return;
        }
        let merged = merge_own_into_home(
            &self.home, &port, self.databases.as_ref(), giving.writer, &mut home.writer, listed, UNPUBLISHED, None,
        ).await;
        self.slots.insert(ShardId::HOME, home);
        match merged {
            Ok(merged) => {
                self.ports.remove(&giver);
                self.merges += 1;
                self.note(format!("shard {} merged into home at version {}", giver.0, merged.handoff.place.0));
                for id in self.queues.remove(&giver).unwrap_or_default() {
                    self.route(id);
                }
            }
            Err(error) => self.problem(format!("shard {} did not merge into home: {error}", giver.0)),
        }
    }

    /// A zombie, a fenced epoch's writer that lived on, tries a transaction of the places its shard owns: home must
    /// refuse it `Stale` (V9). An answer is recorded like any other, so the laws judge it.
    async fn step_zombie(&mut self) {
        let Some(mut zombie) = self.zombies.pop() else { return };
        let shard = zombie.shard();
        let Some(write) = self.writes.iter().find(|write| self.home.route(write.key().place).shard == shard).copied() else { return };
        let reply = zombie.transact(&[write.request()]).await.pop();
        let at = self.tick();
        self.note(format!("the fenced epoch {} of shard {} tried transaction {}", zombie.epoch(), shard.0, write.txn.0));
        match reply {
            Some(Ok(receipt)) => match write.answer(&receipt) {
                Some(results) => self.history.acks.push(Ack { txn: write.txn, version: Version(receipt.basis.position()), results, step: at }),
                None => self.problem(format!("the zombie of shard {} answered {:?}", shard.0, receipt.outcome)),
            },
            Some(Err(error)) if is_stale(&error) || error.code == crate::errors::SHARD_MOVED || error.code == crate::errors::SHARD_MOVED_UNROUTED || crate::is_fenced(&error) => {}
            Some(Err(error)) => self.problem(format!("the zombie of shard {} failed otherwise than Stale: {error}", shard.0)),
            None => {}
        }
    }

    // ---- the end ----

    /// Heals the run (every submission made, every pause lifted, home's work released, no new fault) and drives it
    /// until every transaction is answered.
    async fn settle(&mut self) -> Option<String> {
        self.settling = true;
        while self.submitted < self.writes.len() {
            self.submit();
        }
        for slot in self.slots.values_mut() {
            if matches!(slot.status, Status::Paused { .. }) { slot.status = Status::Live; }
        }
        for _ in 0..SETTLE_ROUNDS {
            if self.quiet() { return None; }
            self.round(false).await;
        }
        if self.quiet() { return None; }
        let unanswered = self.acked.iter().filter(|acked| !**acked).count();
        Some(format!(
            "seed {} at N = {}: {unanswered} transactions unanswered and {} adoptions pending after {SETTLE_ROUNDS} healed rounds; faults: {}",
            self.config.seed, self.config.shards, self.pending.len(), self.history.faults.join("; "),
        ))
    }

    async fn finish(mut self, stalled: Option<String>) -> Recorded {
        self.stamp();
        let log = match self.records() {
            Ok(log) => log,
            Err(error) => {
                self.problem(format!("home's log did not decode: {error}"));
                Vec::new()
            }
        };
        match laws::placement(&log) {
            Ok(placement) => {
                let mut applied = Vec::new();
                for (shard, slot) in &self.slots {
                    applied.push(self.applied(*shard, &slot.writer, placement.units_of(*shard)).await);
                }
                for (shard, read) in self.slots.keys().copied().collect::<Vec<_>>().into_iter().zip(applied) {
                    match read {
                        Ok(applied) => self.history.applied.push(applied),
                        Err(error) => self.problem(format!("shard {}'s rows did not read: {error}", shard.0)),
                    }
                }
            }
            Err(violation) => self.problem(format!("the placement did not fold: {violation}")),
        }
        self.history.log = log;
        self.history.shards = self.next_shard;
        Recorded {
            history: self.history, problems: self.problems, stalled, splits: self.splits, merges: self.merges, failovers: self.failovers,
        }
    }

    /// The rows `writer` holds at the places of `units`, read through its placed point reads
    /// ([`ShardWriter::read_point`]): each row by its `_id` and locality value, as a transaction's point reads are.
    async fn applied(&self, shard: ShardId, writer: &ShardWriter, units: Vec<Unit>) -> Result<Applied> {
        let rows: BTreeMap<Key, &Write> = self.writes.iter().map(|write| (write.key(), write))
            .filter(|(key, _)| units.iter().any(|unit| unit.holds(key.place))).collect();
        let budget = MemoryBudget::new(1 << 22);
        let mut state = State::default();
        for (key, write) in rows {
            let locality = write.placed.then_some(EntityId::Integer(write.locality));
            let events = writer.read_point(&write.table().table, &EntityId::Integer(write.id), locality.as_ref(), &budget).await?;
            debug_assert_eq!(table_of(&key), write.table().table);
            if let Some(StoredOperation::Put(fields)) = events.first().map(|event| &event.operation) {
                // A row whose value does not read back differs from every value the workload writes.
                let value = match fields.get("v") {
                    Some(Value::I64(value)) => *value,
                    _ => i64::MIN,
                };
                state.rows.insert(key, value);
            }
        }
        Ok(Applied { shard, epoch: writer.epoch(), units, state, rows_only: true })
    }
}

/// An empty head of the test database: the state of a writer that has applied nothing.
fn empty_head(store: &Arc<UnitStore>) -> HeadState {
    HeadState::empty(
        SpaceId([3; 32]), DbHead::genesis(META), store, PageCache::new(MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    )
}
