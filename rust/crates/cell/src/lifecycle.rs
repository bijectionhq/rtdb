//! Lifecycle events as seals (SPEC r4 §3.3), on one node of the pool.
//!
//! Each event follows its step table: the timer that covers the decision first, then the decision (one seal or one
//! create-only put on the head), then the name, then hygiene. A crash or duplicate after any step is harmless by the
//! table's "Safe by" column: a timer finds what a crashed step left and finishes or undoes it, and every step re-reads
//! the head it depends on.
//!
//! [`CellLifecycle`] is the act: it takes a database's turn, reads the head, asks [`decide`] what the head leaves it to
//! do, and executes that (the timers, the seal, the name, the writer it parks, wakes or reseals).
//!
//! The writer rule: this node installs a writer and appends only after its own CAS installed `Hot{segment, me}`
//! ([`CellLifecycle::wake`]). Every act on an awake database runs on its writer: a request for one that another node
//! writes answers [`Outcome::Redirect`] with the writer's key, and the edge maps that key to an address through the
//! member records.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use crate::registers::member::MemberRole;
use crate::registers::name::NameRecord;
use rtdb_store::directory::{Cell, Db, Millis, NodeId, Pool, Tagged};
use crate::registers::Registers;
use rtdb_store::PutOutcome;
use crate::registers::due::{DueKind, DueMarker};
use rtdb_store::directory::registers::named::SurvivingCut;
use rtdb_store::directory::registers::parked_seal::ParkedSeal;
use crate::registers::route::Tier;
use rtdb_store::directory::registers::suspension::{ScopeRef, SuspensionRecord, WriterAdmission};
use logkeeper_contract::{CheckpointEvidence, Head, HeadVersion, KeyDigest, Lsn, Next, Refusal, RootBasis, SegmentRef, Sealed, Versioned, WriteError};
use rtdb_writer::{ReadTo, SegmentReading};
use rtdb_log::writer_seal::WriterSeal;
use rtdb_log::fence_backed::FenceBacked;
use rtdb_log::{DatabaseLog, PoolLog, log_error, write_error};
use {rtdb_value::lineage::LineageDbId, rtdb_log::log_address};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use super::decide::{
    self, AfterUnknown, Continued, Loss, LossEvidence, Outcome, check_loss_evidence, check_window,
    not_lost, successor_ended,
};
use super::seam::{LifecycleStorage, PreparedPark, RestorePoints, SourceDeclaration, SuspensionWriter, WriterPorts};
use crate::registers::member::MemberKey;
use super::timers::{Requests as TimerRequests, arm_owed, awake_marker, orphan_marker, segment_subject};
use super::{PoolLogs, pool_id};
use rtdb_identity::Clock as _;

pub mod acts;
mod adapter;
pub mod desk;
pub use adapter::AdapterLifecycle;
pub(crate) mod create;
pub use create::Planned;
mod drop;
mod fork;
mod fork_discard;
mod fork_staging;
pub(crate) use fork_discard::fork_discard_order;
mod handoff;
mod park;
mod pool_move;
mod quarantine;
mod restore;
mod suspend;
mod terminal;
mod wake;

fn unreadable_stream() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/stream-unreadable", "The database's stream map is not readable here; retry")
}

/// A park as the suspension register reads it: the parked head, the exact seal of its cut, the digest of the frame
/// there, `None` at position zero, and, for a suspended writer's park, the head from which it read every record up to
/// the parked one and found each erasure.
struct ParkedAt {
    head: Versioned<Head>,
    sealed: Option<WriterSeal>,
    frame: Option<[u8; 32]>,
    verified_from: Option<u64>,
}

/// A suspended writer's park could not read every record past the head through which it read its segments: retryable.
pub const SUSPENSION_UNREAD: &str = "rtdb.multi/suspension-unread";

enum Reading {
    Extended,
    AlreadyCovered,
    Gap { verified_through: u64 },
}

fn unread_range(db: Db, from: u64, end: u64) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, SUSPENSION_UNREAD,
        format!("{db}: the records in ({from}, {end}] past its suspension's fence were not read; retry"))
}

/// How long a create or fork may take before its timer ends what it left, and how far ahead an awake cover fires.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// `unbound/` and `fork/` timers fire this long after their step 1.
    pub bind: Duration,
    /// An `awake/` timer fires this long after a wake; its writer's runner re-arms it while the writer lives.
    pub awake: Duration,
}

impl Default for Timing {
    fn default() -> Self { Self { bind: Duration::from_secs(300), awake: Duration::from_secs(300) } }
}

#[derive(Clone, Debug)]
pub struct Options {
    pub cell: Cell,
    pub pool: Pool,
    /// This node's id, as its certificate names it: who armed a timer.
    pub node: NodeId,
    /// This node's writer key digest: what a `Hot` head names it by.
    pub me: KeyDigest,
    pub timing: Timing,
}

struct Held {
    /// The head version this node's CAS installed when it opened the writer. A roll in place moves the head past it.
    version: HeadVersion,
    writer: Arc<WriterPorts>,
}

pub struct LifecycleLogs {
    pub pools: Arc<dyn PoolLogs>,
    /// The feed of the pool this node writes.
    pub head_feed: Option<Arc<rtdb_log::head_feed::HeadFeed>>,
    pub parent_roots: Option<Arc<rtdb_writer::parent_roots::ParentRoots>>,
}

/// One pool node's timer runner.
#[derive(Clone)]
pub struct DueTimers {
    pub(crate) registers: Registers,
    pub(crate) pool: Pool,
    /// This node's place on the ring, as its member record advertises it.
    pub(crate) me: MemberKey,
    pub(crate) log: PoolLog,
    pub(crate) requests: Arc<dyn TimerRequests>,
    /// How far ahead a live writer's `awake` timer is re-armed.
    pub(crate) awake: Duration,
    /// Markers fired per prefix per pass.
    pub(crate) batch: usize,
}

/// The lifecycle of one node of one pool.
pub struct CellLifecycle {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    registers: Registers,
    logs: LifecycleLogs,
    own: PoolLog,
    storage: LifecycleStorage,
    options: Options,
    held: Mutex<HashMap<Db, Held>>,
    turns: Mutex<HashMap<Db, Arc<tokio::sync::Mutex<()>>>>,
}

impl CellLifecycle {
    pub fn new(
        registers: Registers, logs: LifecycleLogs, storage: LifecycleStorage, options: Options, clock: &'static dyn rtdb_budget::runtime::HostClock,
    ) -> Result<Arc<Self>> {
        let own = logs.pools.of(&options.pool)?;
        Ok(Self::with_pool_log(registers, logs, storage, options, clock, own))
    }

    pub(super) fn with_pool_log(
        registers: Registers, logs: LifecycleLogs, storage: LifecycleStorage, options: Options,
        clock: &'static dyn rtdb_budget::runtime::HostClock, own: PoolLog,
    ) -> Arc<Self> {
        Arc::new(Self { registers, logs, own, storage, options, clock, held: Mutex::default(), turns: Mutex::default() })
    }

    /// Opens a timer driver for this lifecycle with a per-shard batch limit.
    pub fn due_timers(self: &Arc<Self>, batch: usize) -> DueTimers {
        self.due_timers_as(crate::rank::uncached(self.options.node.as_str()), batch, None, None)
    }

    /// Opens a timer driver that also settles the pool's lifecycle retries.
    pub fn due_timers_with_retries(
        self: &Arc<Self>, batch: usize, retries: Arc<crate::lifecycle_directory::CellLifecycle>,
    ) -> DueTimers {
        self.due_timers_as(crate::rank::uncached(self.options.node.as_str()), batch, Some(retries), None)
    }

    pub(crate) fn due_timers_as(
        self: &Arc<Self>, me: MemberKey, batch: usize, retries: Option<Arc<crate::lifecycle_directory::CellLifecycle>>,
        control_disposal: Option<crate::control::ControlDisposal>,
    ) -> DueTimers {
        DueTimers {
            registers: self.registers.clone(),
            pool: self.options.pool.clone(),
            me,
            log: self.own.clone(),
            requests: Arc::new(super::timers::LocalRequests::new(self.clone(), self.storage.disposal.clone(), self.storage.forks.clone(), retries, control_disposal)),
            awake: self.options.timing.awake,
            batch,
        }
    }

    pub fn pool(&self) -> &Pool { &self.options.pool }
    pub fn cell(&self) -> &Cell { &self.options.cell }
    pub(crate) fn head_feed(&self) -> Option<&rtdb_log::head_feed::HeadFeed> { self.logs.head_feed.as_deref() }
    pub fn me(&self) -> KeyDigest { self.options.me }
    pub fn registers(&self) -> &Registers { &self.registers }
    pub fn log(&self) -> &PoolLog { &self.own }

    pub async fn serving_database(&self, name: &str) -> Result<Option<LineageDbId>> {
        let observed = self.registers.names().name(self.pool(), name).await?;
        Ok(observed.and_then(|name| name.value.serving()).map(|db| LineageDbId(db.0)))
    }

    pub async fn admits_pool_node(&self, peer: &rtdb_identity::Certified) -> bool {
        if peer.scope.pool() != self.pool().as_str() {
            return false;
        }
        let digest = super::routing::writer_key_hex(peer.key);
        let now = self.clock.unix_millis();
        self.registers.members().member_by_writer(self.pool(), &digest).await.is_ok_and(|member| {
            member.is_some_and(|(key, record)| {
                key.node.as_str() == peer.node.to_string() && record.role == MemberRole::Node && record.expires_at > now
            })
        })
    }

    /// `db`'s log in this node's pool.
    pub(crate) fn db_log(&self, db: Db) -> DatabaseLog { self.own.database(db.0) }

    /// The head version this node's CAS installed for `db` when it opened its writer, if it writes it.
    pub fn version(&self, db: Db) -> Option<HeadVersion> { self.held.lock().get(&db).map(|held| held.version) }

    /// The databases this node writes.
    pub fn writing(&self) -> Vec<Db> { self.held.lock().keys().copied().collect() }

    /// The writer of `db` on this node, if this node writes it.
    pub fn writer(&self, db: Db) -> Option<Arc<WriterPorts>> { self.held.lock().get(&db).map(|held| Arc::clone(&held.writer)) }

    /// `db`'s turn on this node: no seal, park, reseal or wake of `db` here runs until the guard drops.
    pub async fn hold_turn(&self, db: Db) -> tokio::sync::OwnedMutexGuard<()> { self.turn(db).lock_owned().await }

    fn turn(&self, db: Db) -> Arc<tokio::sync::Mutex<()>> {
        let mut turns = self.turns.lock();
        turns.retain(|_, turn| Arc::strong_count(turn) > 1);
        Arc::clone(turns.entry(db).or_default())
    }

    fn timer(&self, kind: DueKind, db: Db, after: Duration) -> DueMarker {
        DueMarker::of_db(self.options.pool.clone(), self.clock.unix_millis().saturating_add(millis(after)), kind, db)
    }

    async fn arm(&self, marker: &DueMarker, name: Option<&str>) -> Result<()> {
        self.registers.timers().arm_named(marker, self.options.node.as_str(), name).await
    }

    /// Clears a hygiene timer; a failure leaves it to fire, which re-reads the head and finds nothing to do.
    async fn clear(&self, marker: &DueMarker) {
        if let Err(error) = self.registers.timers().clear(marker).await {
            tracing::debug!(target: "rtdb_multi::cell", code = %error.code, "A settled timer stays until it fires");
        }
    }

    /// `db`'s head in this pool, checked ([`checked`]) before anything here acts on it.
    async fn head(&self, db: Db) -> Result<Option<Versioned<Head>>> {
        let log = self.db_log(db);
        match log.head().await {
            Ok(head) => {
                checked(&log, &head.value)?;
                Ok(Some(head))
            }
            Err(Refusal::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    async fn scoped_head(&self, db: Db) -> Result<Option<(Versioned<Head>, u64)>> {
        let log = self.db_log(db);
        match log.head_with_epoch().await {
            Ok((head, epoch)) => {
                checked(&log, &head.value)?;
                Ok(Some((head, epoch)))
            }
            Err(Refusal::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    pub fn scope_at(&self, db: Db, writer_epoch: u64) -> crate::wire::ServingScope {
        crate::wire::ServingScope {
            r#ref: ScopeRef { database_id: db, writer_epoch },
            pool: self.options.pool.clone(),
            cell: self.options.cell.clone(),
        }
    }

    pub(crate) async fn check_unclaimed(&self, name: &str, db: Db) -> Result<()> {
        self.unclaimed(name, db).await
    }

    pub(crate) async fn fork_time(&self) -> Result<(i64, i64)> {
        let nonce = crate::timers::fresh_nonce();
        let witness = self.own.clock.witness(&self.own.scope, nonce).await.map_err(log_error)?;
        let time = witness.check(&self.own.scope.cell, &nonce, self.own.verifier.as_ref()).map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/witness-unchecked",
                format!("The keepers' time witness for fork expiry does not check ({error}); retry"))
        })?;
        Ok((time.lo, time.hi))
    }

    pub async fn serving_scope(&self, db: Db) -> Result<crate::wire::ServingScope> {
        let (head, epoch) = self.db_log(db).head_with_epoch().await.map_err(log_error)?;
        if matches!(head.value, Head::End { .. }) { return Err(log_error(Refusal::NotFound)); }
        Ok(self.scope_at(db, epoch))
    }

    pub async fn writing_scope(&self, db: Db) -> Result<Option<crate::wire::ServingScope>> {
        let (head, epoch) = self.db_log(db).head_with_epoch().await.map_err(log_error)?;
        Ok(matches!(decide::place(&head, self.options.me), decide::Place::Here)
            .then(|| self.scope_at(db, epoch)))
    }

    pub async fn remote_writer(&self, db: Db) -> Result<Option<KeyDigest>> {
        Ok(match self.head(db).await?.as_ref().map(|head| decide::place(head, self.options.me)) {
            Some(decide::Place::Writer(writer)) => Some(writer),
            _ => None,
        })
    }

    /// Seals `db`'s head from `expected` to `next`. A seal Logkeeper could not settle (`WriteError::Unknown`) is never
    /// answered as a refusal (API-v1 §5.3): the head is read again, and a head still at `expected` is sealed again (the
    /// CAS admits one winner), an ending the head records is the seal landed, and any other move answers `HeadMoved`
    /// with the head read, which the act decides from as from any moved head. A `Hot` seal that may have landed with no
    /// capability returned leaves the head `Hot{me}` with no writer here, which the next wake seals onward from the
    /// observed version, fencing that orphan.
    async fn seal(&self, db: Db, expected: HeadVersion, next: Next) -> Result<std::result::Result<Sealed, Refusal>> {
        let log = self.db_log(db);
        for _ in 0..SEAL_ATTEMPTS {
            match log.seal(expected, next.clone()).await {
                Ok(sealed) => return Ok(Ok(sealed)),
                Err(WriteError::Definite(refusal)) => return Ok(Err(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    let current = observed.head;
                    checked(&log, &current.value)?;
                    let attempted = if observed.last_seal <= expected { current.version } else { expected };
                    match decide::after_unknown_seal(&next, attempted, &current) {
                        AfterUnknown::Retry => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause, "A seal's outcome was unknown and the head did not move; sealing again");
                        }
                        AfterUnknown::Landed => return Ok(Ok(Sealed::Settled(current))),
                        AfterUnknown::Moved => return Ok(Err(Refusal::HeadMoved { current: Box::new(current) })),
                    }
                }
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, rtdb_log::LOG_UNKNOWN,
            format!("{db}: the log could not settle a seal's outcome; retry")))
    }

    /// What `name` binds in this pool.
    async fn bound(&self, name: &str) -> Result<std::result::Result<(Db, Tagged<NameRecord>), Outcome>> {
        match self.registers.names().name(&self.options.pool, name).await? {
            Some(observed) => match &observed.value {
                NameRecord::Bound { db, .. } => Ok(Ok((*db, observed.clone()))),
                NameRecord::Moved { pool, .. } => Ok(Err(Outcome::Elsewhere { pool: pool.clone() })),
                NameRecord::Dropped { .. } | NameRecord::Retiring { .. } => Ok(Err(Outcome::Gone)),
            },
            None => Err(unknown(name)),
        }
    }

    /// Create-only bind of `name` to `db`, from absent, `Dropped` or `Moved`. `name-taken` when another database holds
    /// it, or another create won the put.
    async fn bind(&self, name: &str, db: Db, tier: Option<crate::registers::route::Tier>) -> Result<()> {
        let pool = self.pool();
        let observed = self.registers.names().name(pool, name).await?;
        if observed.as_ref().is_some_and(|observed| matches!(observed.value, NameRecord::Retiring { .. })
            || observed.value.serving().is_some_and(|bound| bound != db))
        {
            return Err(name_taken(name));
        }
        self.registers.index_name(self.cell(), db, pool, name).await?;
        if let Some(tier) = tier {
            self.registers.routes().claim(self.cell(), name, pool, tier, Some(db), observed.is_none()).await?;
        }
        if observed.as_ref().and_then(|observed| observed.value.serving()) != Some(db)
            && self.registers.names().put_name(pool, name, observed.as_ref(), &NameRecord::bound(db)).await? == PutOutcome::Conflict
        {
            return Err(name_taken(name));
        }
        if let Some(tier) = tier {
            self.registers.routes().claim(self.cell(), name, pool, tier, Some(db), false).await?;
        }
        Ok(())
    }

    /// `Bound{db} → Dropped{db}`, if `name` still binds `db`.
    async fn unbind(&self, name: &str, db: Db) -> Result<()> {
        if let Some(observed) = self.registers.names().name(&self.options.pool, name).await?
            && observed.value.serving() == Some(db)
        {
            self.registers.names().put_name(&self.options.pool, name, Some(&observed), &NameRecord::Dropped { db }).await?;
        }
        Ok(())
    }

    /// A planned create's or fork's earlier attempt that finished: `Created` when `name` binds `db` already.
    async fn planned_done(&self, name: &str, db: Db) -> Result<Option<Outcome>> {
        Ok(match self.registers.names().name(&self.options.pool, name).await? {
            Some(observed) if observed.value.serving() == Some(db) => Some(Outcome::Created { db }),
            _ => None,
        })
    }

    /// The timers that cover a seal of `current` to `Hot{me}`, then that seal: the CAS on `current.version`.
    ///
    /// Timers before decision. A seal over a `Hot` head (a failover, a takeover, a handoff seal, a self-seal) fences
    /// its segment: the `orphan` timer carries the segment's members, so if this node dies between its fence and its
    /// CAS, the timer fences the segment again and a head that still names it fails over. The `awake` timer covers the
    /// writer the CAS installs: if this node dies after winning, it finds the database `Hot` with a silent writer and
    /// fails it over. A losing CAS leaves only these timers, which find another writer or a parked head and settle.
    async fn seal_me(&self, db: Db, current: &Versioned<Head>) -> Result<std::result::Result<Sealed, Refusal>> {
        if let Head::Hot { genesis, .. } = &current.value {
            let orphan = orphan_marker(&self.options.pool, genesis, self.clock.unix_millis(), self.options.timing.awake);
            self.registers.timers().arm_segment(&orphan, self.options.node.as_str(), &segment_subject(db, genesis)).await?;
        }
        let awake = awake_marker(&self.options.pool, db, self.clock.unix_millis(), self.options.timing.awake);
        self.arm(&awake, None).await?;
        // The log checks a `Cold` head's checkpoint against the root bytes it names before it seals `Hot` over it, and
        // the parking node, which alone cached them, may be gone.
        if let (Head::Cold(..), Some(roots)) = (&current.value, &self.logs.parent_roots) {
            roots.remember(self.db_log(db).db, &current.value, self.own.verifier.as_ref());
        }
        // The writer is always the sealer (API-v1 OQ-4): the seal returns this node's capability to write the segment.
        self.seal(db, current.version, Next::Hot { checkpoint: None }).await
    }

    /// After winning: install the writer, then re-arm every obligation the fold holds (the crash cover for an
    /// obligation whose commit-time timer was lost), and only then serve. A failed install or arm leaves the head
    /// `Hot{me}` with no writer, which the next request self-seals, or the `awake` timer fails over.
    ///
    /// The capability the seal returned goes to storage, which alone appends with it; dropping it on a refusal
    /// zeroizes its keys without fencing the segment. The writer admits what `admission`, the suspension register read
    /// before the seal, lets it.
    async fn install(&self, db: Db, sealed: Sealed, previous: Head, admission: WriterAdmission) -> Result<Outcome> {
        self.registers.shared().quarantines().require_clear(&self.options.cell, db).await?;
        let Sealed::Hot { head: won, writer } = sealed else {
            return Err(Anomaly::fault("rtdb.multi/wake", "A wake installed a head that is not Hot"));
        };
        let version = won.version;
        let writer = self.storage.seat.open_writer(db, self.db_log(db), won, writer, previous, admission).await?;
        self.adopt_writer(db, version, writer).await
    }

    /// What a writer of `db` sealed now admits: read before every seal to `Hot{me}`, so a database suspended before the
    /// seal is installed with a writer that commits nothing but an erase, however its writer changed since.
    async fn admission(&self, db: Db) -> Result<WriterAdmission> {
        self.registers.shared().suspensions().admission(&self.options.cell, db).await
    }

    /// Re-arms every obligation `writer`'s fold holds, then records it as this node's writer of `db` at `version`. A
    /// failed arm closes the writer.
    async fn adopt_writer(&self, db: Db, version: HeadVersion, writer: Arc<WriterPorts>) -> Result<Outcome> {
        let owed = match writer.seat.owed().await {
            Ok(owed) => owed,
            Err(error) => {
                let _ = writer.seat.close().await;
                return Err(error);
            }
        };
        if let Err(error) = arm_owed(&self.registers, &self.options.pool, db, &owed, self.options.node.as_str()).await {
            let _ = writer.seat.close().await;
            return Err(error);
        }
        self.held.lock().insert(db, Held { version, writer });
        Ok(Outcome::Writing { db })
    }

    pub async fn source_due(&self, db: Db, epoch: Option<u64>) -> Result<()> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let head = self.scoped_head(db).await?;
        if let Some(expected) = epoch {
            if head.as_ref().is_none_or(|(_, epoch)| *epoch < expected) {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/source-park-pending",
                    format!("{db} has not reached the subscribed park")));
            }
            if head.is_some_and(|(head, epoch)| epoch == expected && matches!(head.value, Head::Cold(..))) {
                self.wake_parked_version(db, expected).await?;
            }
        } else {
            let (head, epoch) = head.ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb/source-park-pending",
                format!("{db} has not arrived in this pool")))?;
            if matches!(head.value, Head::Cold(..)) && let Some(watch) = &self.storage.source_watch {
                watch.restore_source_watch(db, epoch).await?;
            }
        }
        Ok(())
    }

    /// Park under the turn: the parked head, or an error with the writer dropped (its segment is fenced, so the head
    /// stays `Hot{me}` and the next request or the `awake` timer seals it onward). Once the `Cold` head is confirmed,
    /// the parker drops the segment the `Hot` head named ([`CellLifecycle::drop_parked_segment`]).
    async fn park_locked(&self, db: Db) -> Result<Versioned<Head>> {
        self.park_settled(db).await.map(|parked| parked.head)
    }

    /// [`Self::park_locked`], answering what the suspension register needs of the park as well: the exact seal of the
    /// parked head's cut and its frame digest, read before the segment is dropped. A park of a writer opened under a
    /// decided suspension reads its tail, every record past the head through which the writer read its segments: once
    /// before the park drops the segments it rolled, and once more for what the park itself appended, recording each
    /// reading on the register ([`Self::record_reading`]). A failed reading stops the park before it drops anything.
    async fn park_settled(&self, db: Db) -> Result<ParkedAt> {
        self.registers.shared().quarantines().require_clear(&self.options.cell, db).await?;
        let Some(writer) = self.writer(db) else {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/park", format!("{db}: this node does not write it")));
        };
        // The segment this park leaves behind: the one the `Hot{me}` head names as the park begins.
        let log = self.db_log(db);
        let observed = log.head().await.ok();
        let segment = observed.as_ref().and_then(|read| decide::parked_segment(&read.value, self.options.me));
        let parked_epoch = observed.as_ref().and_then(|read| read.version.0.checked_add(1));
        let suspension = writer.suspension.as_ref();
        let before = self.read_recorded(db, suspension, ReadTo::Head).await?;
        if let Some(reading) = &before && reading.from() < reading.end() {
            suspension.release_segments(reading.end()).await?;
        }
        let parked: Result<_> = async {
            let PreparedPark { owed, settled_head, seal } = writer.park.prepare_park().await?;
            if let (Some(watch), Some(source)) = (&self.storage.source_watch, &writer.parked_source)
                && let Some((binding, cursor)) = source.parked_source().await?
            {
                let epoch = parked_epoch.ok_or_else(|| Anomaly::fault("rtdb/source-watch", "The park has no successor version"))?;
                watch.watch_source(db, epoch, binding, cursor).await?;
            }
            // Timers before the decision: once Cold, nothing runs for the database but its timers.
            arm_owed(&self.registers, &self.options.pool, db, &owed, self.options.node.as_str()).await?;
            let after = match before {
                Some(_) => self.read_tail(db, suspension).await?,
                None => None,
            };
            // What a receipt reads of the park is never the park's to fail on.
            let settled = settled_head.await.unwrap_or_else(|error| {
                tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code, "A park settled with no frame or seal read");
                None
            });
            let kept = match (&settled, &segment) {
                (Some(settled), Some(segment)) => settled.sealed.as_ref().filter(|seal| {
                    seal.genesis.id() == segment.id && seal.seal.is_some_and(|batch| batch.last.0 == settled.position)
                }),
                _ => None,
            };
            if let Some((exact, epoch)) = kept.zip(parked_epoch) {
                self.keep_parked_exact(db, epoch, exact).await?;
            }
            let kept = kept.is_some() && parked_epoch.is_some();
            Ok((seal.await?, after, settled, kept))
        }.await;
        self.drop_writer(db).await;
        let (head, after, settled, kept) = parked?;
        let through = head.value.recorded().0;
        let settled = settled.filter(|settled| settled.position == through);
        let at_park = segment.as_ref().and_then(|segment| sealed_at_park(segment, &head.value));
        let sealed = settled.as_ref().and_then(|settled| settled.sealed.clone()).or_else(|| at_park.clone());
        // Recorded before the drop, so the register never trails a dropped range. A tail whose record failed, or a crash
        // before it, leaves the segment undropped: the next writer holds it as its tail, from its start, and reads it.
        let recorded = match &after {
            Some(reading) => matches!(self.record_reading(db, reading).await, Ok(Reading::Extended | Reading::AlreadyCovered)),
            None => true,
        };
        let verified_from = match after {
            Some(SegmentReading::Erasure { from, end }) if end == through => Some(from),
            Some(_) | None => None,
        };
        if let Some(segment) = &segment {
            if !kept && let Some(seal) = &at_park {
                self.keep_parked_exact(db, head.version.0, seal).await?;
            } else if !kept {
                keep_parked_fence(&self.registers, &self.options.cell, &log, &head, head.version.0).await?;
            }
            if recorded {
                self.drop_parked_segment(segment, &head).await?;
            } else {
                tracing::warn!(target: "rtdb_multi::cell", %db, "A suspended park's tail reading was not recorded; its segment stays for the next writer to read");
            }
        }
        let sealed = match sealed {
            Some(sealed) => Some(sealed),
            None if through == 0 => None,
            None => self.parked_seal_at(db, &head.value, Lsn(through)).await.unwrap_or_else(|error| {
                tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code, "A park kept no exact seal of its head");
                None
            }),
        };
        Ok(ParkedAt { head, sealed, frame: settled.map(|settled| settled.frame), verified_from })
    }

    /// A suspended writer's reading of its tail, through its head; refuses the retryable [`SUSPENSION_UNREAD`] where it
    /// failed. `None` under no decided suspension.
    async fn read_tail(&self, db: Db, writer: &dyn SuspensionWriter) -> Result<Option<SegmentReading>> {
        match writer.read_suspended(ReadTo::Head, None).await? {
            Some(SegmentReading::Unread { from, end, .. }) => Err(unread_range(db, from, end)),
            reading => Ok(reading),
        }
    }

    /// At each segment end of a suspended writer, and each writer tick after: reads the newest segment it rolled past
    /// and has not read, records the reading, and releases the segment to its covered drop. A record that is not erasure
    /// releases it too, since the incident and the register hold its evidence; a failed reading keeps it, and the
    /// writer raised the incident of one that waits within the margin of an open erase's deadline.
    pub(super) async fn read_rolled(&self, db: Db, writer: &dyn SuspensionWriter) -> Result<()> {
        if let Some(reading) = self.read_recorded(db, writer, ReadTo::Rolled).await? {
            writer.release_segments(reading.end()).await?;
        }
        Ok(())
    }

    async fn read_recorded(&self, db: Db, writer: &dyn SuspensionWriter, to: ReadTo) -> Result<Option<SegmentReading>> {
        let mut retry_from = None;
        loop {
            let Some(reading) = writer.read_suspended(to, retry_from).await? else { return Ok(None) };
            if let SegmentReading::Unread { from, end, .. } = reading {
                return match to {
                    ReadTo::Head => Err(unread_range(db, from, end)),
                    ReadTo::Rolled => Ok(None),
                };
            }
            match self.record_reading(db, &reading).await? {
                Reading::Extended | Reading::AlreadyCovered => return Ok(Some(reading)),
                Reading::Gap { verified_through } if retry_from.is_none() => retry_from = Some(verified_through),
                Reading::Gap { verified_through } => return Err(unread_range(db, verified_through, reading.end())),
            }
        }
    }

    async fn record_reading(&self, db: Db, reading: &SegmentReading) -> Result<Reading> {
        let moved = || Anomaly::new(AnomalyCategory::Unavailable, SUSPENSION_UNREAD,
            format!("{db}: its suspension register moved under a reading; retry"));
        let suspensions = self.registers.shared().suspensions();
        let current = suspensions.suspension(&self.options.cell, db).await?.ok_or_else(moved)?;
        let SuspensionRecord::Suspended { verified_through, non_erase_at, .. } = &current.value else {
            return Err(moved());
        };
        // A recorded breach freezes verification. Segments from that breach onward still drop once read.
        if reading.from() > *verified_through && non_erase_at.is_none_or(|at| reading.from() < at) {
            return Ok(Reading::Gap { verified_through: *verified_through });
        }
        let next = match reading {
            SegmentReading::Erasure { end, .. } if end <= verified_through || non_erase_at.is_some() => {
                return Ok(Reading::AlreadyCovered);
            }
            SegmentReading::Erasure { from, end } => current.value.verified(*from, *end),
            SegmentReading::NonErase { position, .. } if non_erase_at.is_some_and(|at| at <= *position) => {
                return Ok(Reading::AlreadyCovered);
            }
            SegmentReading::NonErase { position, .. } => current.value.non_erase(*position),
            SegmentReading::Unread { from, end, .. } => return Err(unread_range(db, *from, *end)),
        };
        let next = next.ok_or_else(moved)?;
        match suspensions.put_suspension(&self.options.cell, db, Some(&current.tag), &next).await? {
            PutOutcome::Applied(_) => Ok(Reading::Extended),
            PutOutcome::Conflict => Err(moved()),
        }
    }

    async fn keep_parked_exact(&self, db: Db, writer_epoch: u64, seal: &WriterSeal) -> Result<()> {
        let sealed = seal.bytes().ok_or_else(|| Anomaly::fault("rtdb.multi/parked-seal", "A parked seal carries no seal"))?;
        let kept = ParkedSeal::Exact { writer_epoch, sealed };
        keep_parked_seal(&self.registers, &self.options.cell, db, &kept).await
    }

    /// The exact seal of the batch holding `at` that `head`, parked or ended, still carries. Its committed checkpoint
    /// certifies the chain at its `through`, and the writer's seal of the batch ending there is either the checkpoint's
    /// own, with the genesis its parker kept or the keepers still hold, or, where the parked segment held no batch, the
    /// one an earlier park kept for that same end and chain. `None` for an awake head, a checkpoint whose evidence is the
    /// keepers' fence certificate, a cut that batch does not hold, or a segment whose genesis is gone with no seal kept.
    /// The stream map of `db`'s log as `head` shows it, read without opening the database (SHARD-v1 §11 F2): a root's
    /// `frontier − through`, or the offset in the signed header of the newest committed frame of an awake or fenced
    /// segment. A database is born at N = 1 with its versions at its log positions, so a head that shows neither (an
    /// empty or fork root, or a segment no frame has reached) is at offset 0.
    pub(crate) async fn stream_of(&self, db: Db, head: &Head) -> Result<rtdb_log::frame_header::FrameCoordinates> {
        use rtdb_fold_persisted::placed_roots::ColdRoot;
        use rtdb_log::frame_header::FrameCoordinates;

        let root = match head {
            Head::Cold(image) => Some(&image.root),
            Head::End { root, .. } => root.as_ref(),
            Head::Hot { .. } => None,
        };
        if let Some(root) = root {
            return match ColdRoot::decode(root)? {
                ColdRoot::Root(root) => FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier)
                    .map_err(|_| unreadable_stream()),
                ColdRoot::Fork(_) | ColdRoot::Empty { .. } => Ok(FrameCoordinates::default()),
            };
        }
        let Some(segment) = head.segment() else { return Ok(FrameCoordinates::default()) };
        let log = self.db_log(db);
        let newest = log.segments.query(&segment).await.map_err(log_error)?.commit;
        if newest < segment.genesis.base { return Ok(FrameCoordinates::default()); }
        let page = log.segments.read(&segment, newest, 1).await.map_err(log_error)?;
        let (_, record) = page.records.first().filter(|(at, _)| *at == newest).ok_or_else(unreadable_stream)?;
        let batch = log.segments.plain_batch(&segment, newest).await.map_err(log_error)?;
        let proof = rtdb_log::segment_log::commitment::verify_opening(&segment, newest, record, &batch)?;
        proof.opening.header.coordinates().require_aligned()
    }

    /// The record `db`'s cut at version `position` ends at, through the stream map `head` shows.
    pub(crate) async fn parent_cut_lsn(&self, db: Db, head: &Head, position: u64) -> Result<Lsn> {
        self.stream_of(db, head).await?.own_lsn(rtdb_value::coord::Version(position))
    }

    pub(crate) async fn parked_seal_at(&self, db: Db, head: &Head, at: Lsn) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        let Some(checkpoint) = head.checkpoint() else { return Ok(None) };
        let CheckpointEvidence::Committed { genesis: header, batch_seal } = &checkpoint.evidence else { return Ok(None) };
        if let Some(ParkedSeal::Exact { sealed, .. }) = self.registers.shared().parked_seals().parked_seal(&self.options.cell, db).await? {
            let kept = rtdb_log::writer_seal::WriterSeal::decode(&sealed)
                .ok_or_else(|| Anomaly::fault("rtdb.multi/parked-seal", "A kept parked seal does not decode"))?;
            if kept.seal.is_some_and(|seal| seal.holds(at) && seal.last == checkpoint.through && seal.chain == checkpoint.chain) {
                return Ok(Some(kept));
            }
        }
        if !batch_seal.holds(at) {
            return Ok(None);
        }
        match self.db_log(db).segments.genesis(header.id(), &header.members).await {
            Ok(segment) => Ok(Some(rtdb_log::writer_seal::WriterSeal { genesis: segment.genesis, seal: Some(*batch_seal) })),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// The parker is the dropper of the segment a park leaves behind (IDEAL §0.1): once the `Cold` head is confirmed,
    /// Logkeeper's `drop_segment` deletes the segment's `K_S`, then the keepers' bytes, under the park's own checkpoint
    /// as coverage, whose `through` is the segment's recovered end. A wake continues from that checkpoint's end and
    /// chain, never from the segment's bytes. The drop fails closed and its refusal is the park's: the head stays
    /// `Cold`, and the next writer, which finds the segment from its genesis's checkpoint, drops it. Nothing is dropped
    /// after a failed or ambiguous seal, since no `Cold` head is confirmed.
    async fn drop_parked_segment(&self, segment: &SegmentRef, parked: &Versioned<Head>) -> Result<()> {
        let Head::Cold(..) = &parked.value else { return Ok(()) };
        let coverage = parked.value.checkpoint()
            .ok_or_else(|| Anomaly::fault("rtdb.multi/park-unchecked", "A park from a Hot head carries no checkpoint"))?;
        // Idempotent: an unknown outcome is the park's refusal, and the next writer drops the segment again.
        let log = self.own.database(rtdb_log::log_address::database(segment.db()));
        self.storage.parked.puncture_parked_records(&log, segment, coverage).await?;
        self.own.maintenance.drop_segment(segment, coverage).await.map_err(write_error)
    }

    /// Ends this node's writing of `db`: out of the map, then closed. Called after any seal that moves the head away
    /// from this node, and after a failed one (the head stays `Hot{me}` and the next request self-seals).
    async fn drop_writer(&self, db: Db) {
        let held = self.held.lock().remove(&db);
        if let Some(held) = held
            && let Err(error) = held.writer.seat.close().await
        {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "The writer did not close cleanly");
        }
    }

    // ---------------------------------------------------------------------------------------------
    // History window (O7)

    /// O7: set `name`'s history window, on its writer. A parked database wakes for it: the window is a logged
    /// record, so a writer appends it. Bounds: `(0, cap]`, the cap being the route's tier's ([`check_window`]): this
    /// node re-reads the route rather than trust the control process's check. Widening applies only going forward;
    /// history the old window already let go stays gone.
    pub async fn set_history_window(&self, name: &str, window: Duration) -> Result<Outcome> {
        check_window(self.tier(name).await?, window)?;
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok(outcome),
        };
        writer.restore.set_history_window(window).await?;
        Ok(Outcome::Done)
    }

    pub async fn edit_census_register(&self, name: &str, declaration: rtdb_format::census::CensusRegister) -> Result<Outcome> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok(outcome),
        };
        writer.restore.edit_census_register(declaration).await?;
        Ok(Outcome::Done)
    }

    /// Binds `name`'s external source to `source` at `cursor`, or from upstream's start, on its writer, waking a parked
    /// database: the binding is the writer's own logged `BindSource`, under `retry_key`. Answers the position of the
    /// record that bound it.
    pub async fn bind_source(
        &self, name: &str, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<rtdb_format::source::SourceCursor>,
    ) -> Result<(Outcome, Option<u64>)> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok((outcome, None)),
        };
        Ok((Outcome::Done, Some(writer.source.bind_source(retry_key, source, cursor).await?)))
    }

    /// Stops `name`'s external source on its writer, waking a parked database: the writer's own `UnbindSource`, under
    /// `retry_key`.
    pub async fn unbind_source(&self, name: &str, retry_key: Vec<u8>) -> Result<Outcome> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok(outcome),
        };
        writer.source.unbind_source(retry_key).await?;
        Ok(Outcome::Done)
    }

    /// The tier `name`'s route names, read from the register (not a cache: a downgrade must bind the next window). A
    /// name with no route reads as `Standard`: the control process routes every name before its create or fork, and
    /// routes are inert (T9), so this only bounds what an operator may ask.
    pub async fn tier(&self, name: &str) -> Result<Tier> {
        Ok(self.registers.routes().route(&self.options.cell, name).await?.map_or_else(Tier::default, |route| route.value.tier))
    }

    /// `name`'s readable floor and restorable range, read on its writer. A parked database wakes to answer: the range
    /// needs the folded head and its batch times, which only an open database reads.
    pub async fn restore_points(&self, name: &str) -> Result<(Outcome, Option<RestorePoints>)> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok((outcome, None)),
        };
        Ok((Outcome::Done, Some(writer.restore.restore_points().await?)))
    }

    /// The writer of the database `name` binds, waking it here when it is parked or its `Hot` head names this node;
    /// otherwise the outcome to answer (`Redirect` to the writer, `Gone`, `Elsewhere`).
    async fn on_writer(&self, name: &str) -> Result<std::result::Result<Arc<WriterPorts>, Outcome>> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(Err(outcome)),
        };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        if let Some(writer) = self.writer(db) { return Ok(Ok(writer)); }
        match self.wake_locked(db, false).await? {
            Outcome::Writing { .. } => {}
            other => return Ok(Err(other)),
        }
        Ok(Ok(self.writer(db).ok_or_else(not_writing)?))
    }

    // ---------------------------------------------------------------------------------------------
    // Declared loss

    fn loss_deadline(&self, evidence: &LossEvidence) -> Result<Instant> {
        check_loss_evidence(evidence)?;
        // A loss can seal without a fence quorum. Termination excludes new quorum acknowledgements, so one quiet
        // window from receipt of the evidence outlasts any segment lease started before termination.
        let quiet = decide::QuietWindow::from_limits(self.own.limits)?;
        Ok(self.clock.runtime_now() + quiet.duration())
    }

    async fn wait_for_loss_deadline(&self, deadline: Instant) {
        if self.clock.runtime_now() < deadline {
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
        }
    }

    async fn seal_lost_head(
        &self, db: Db, expected: HeadVersion, evidence: &LossEvidence, continued: Option<Continued>, deadline: Instant,
    ) -> Result<std::result::Result<Sealed, Refusal>> {
        self.wait_for_loss_deadline(deadline).await;
        self.seal(db, expected, decide::lost(evidence, continued)).await
    }

    /// Declared loss of `name`'s database `D`, an operator step (SPEC r4 §3.3, §9 Q11), never automatic:
    /// 1. the evidence that the lost keepers' instances are terminated;
    /// 2. `D′` as a fork of `D` inheriting its newest durable root (`Cold{ForkRoot}` cut `DeclaredLoss`, held from
    ///    service until step 3), adopted on a `RootBasis::Fork` naming the root `D`'s awake head continues: its lineage
    ///    manifest and `D`'s are the loss link storage reads;
    /// 3. the `fence/<S>` timer, then `seal(End{successor: D′, lost})`, the CAS without a quorum fence;
    /// 4. the name `Bound{D} → Bound{D′}`. Only now may `D′` serve.
    ///
    /// A declaration whose fence reaches a quorum lost nothing: Logkeeper refuses the seal `NotLost` and writes nothing,
    /// leaving the segment fenced. The declaration is then abandoned: `D′` is ended and disposed of like an abandoned
    /// fork ([`CellLifecycle::end_unbound`]), the name keeps binding `D`, `D` fails over as a takeover does, and the
    /// caller is refused [`NOT_LOST`]. Any other refusal of the seal disposes of `D′` the same way.
    ///
    /// A retry after a refusal answers [`NOT_LOST`] again without making another `D′` when it finds `D` parked (a loss is
    /// declared of a `Hot` head only), or `Hot` on a segment whose genesis continues, by a quorum's fence, a segment that
    /// at least two of the named keepers were members of: the segment the evidence was about was sealed onward by a
    /// quorum, so it was not lost. Past one further seal (a reseal after the failover) the retry makes a `D′`, the seal
    /// refuses it (`NotSilent`, `UnprovenLoss` or `NotLost`), and that `D′` is disposed of too.
    pub async fn declare_lost(&self, name: &str, evidence: &LossEvidence) -> Result<Outcome> {
        self.declare_lost_surviving(name, evidence).await.map(|(outcome, _)| outcome)
    }

    /// [`CellLifecycle::declare_lost`] in one call, with a successor it plans: [`CellLifecycle::prepare_loss`], then
    /// [`CellLifecycle::seal_loss`]. Answers the prefix `D` and `D′` share.
    pub async fn declare_lost_surviving(&self, name: &str, evidence: &LossEvidence) -> Result<(Outcome, Option<SurvivingCut>)> {
        let deadline = self.loss_deadline(evidence)?;
        let planned = Db(uuid::Uuid::new_v4());
        let (outcome, surviving) = self.prepare_loss_at(name, evidence, planned, deadline).await?;
        let Outcome::Created { db: successor } = outcome else { return Ok((outcome, surviving)) };
        Ok((self.seal_loss_at(name, evidence, successor, deadline).await?, surviving))
    }

    /// Steps 1 and 2 of [`CellLifecycle::declare_lost`] with `successor` as `D′`, deciding nothing: `Created{D′}` and
    /// the prefix `D` and `D′` share, the cut of `D′`'s birth root. A database with no durable point has nothing to
    /// continue: its loss is sealed here with no successor, and it answers `Gone`.
    ///
    /// Repeatable: a `D′` already made is not made again, and a `D` already sealed lost to `D′`, whether or not the
    /// name has moved, answers the same `D′` and prefix.
    pub async fn prepare_loss(&self, name: &str, evidence: &LossEvidence, successor: Db) -> Result<(Outcome, Option<SurvivingCut>)> {
        let deadline = self.loss_deadline(evidence)?;
        self.prepare_loss_at(name, evidence, successor, deadline).await
    }

    async fn prepare_loss_at(
        &self, name: &str, evidence: &LossEvidence, successor: Db, deadline: Instant,
    ) -> Result<(Outcome, Option<SurvivingCut>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if db == successor { return self.prepared(successor).await; }
        self.wait_for_loss_deadline(deadline).await;
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(name)) };
        match decide::loss(name, db, current.value.clone(), successor, evidence) {
            Loss::Declare { .. } => {}
            Loss::Declared => return self.prepared(successor).await,
            // No `D′`.
            Loss::SealedOnward => return Err(not_lost(name, db)),
            Loss::Refused(refused) => return Err(refused),
        }
        // What survives the lost database is its newest checkpoint, else its birth basis (Logkeeper's ruling 5); a
        // successor continues it from either.
        let Some(durable) = self.storage.loss.durable(db).await? else {
            return match self.seal_lost_head(db, current.version, evidence, None, deadline).await? {
                Ok(_) => {
                    self.drop_writer(db).await;
                    Ok((Outcome::Gone, None))
                }
                Err(Refusal::NotLost) => {
                    self.fail_over_not_lost(db).await;
                    Err(not_lost(name, db))
                }
                Err(error) => Err(log_error(error)),
            };
        };
        match self.head(successor).await? {
            None => {
                let timer = self.timer(DueKind::Fork, successor, self.options.timing.bind);
                self.arm(&timer, Some(name)).await?;
                let edge = self.timer(DueKind::ForkEdge, successor, self.options.timing.bind);
                self.arm(&edge, Some(&db.to_string())).await?;
                let point = self.storage.loss.loss_successor_root(db, durable.point, successor).await?;
                let child = self.db_log(successor);
                match point.basis {
                    RootBasis::Empty => child.create(point.fork_root).await.map(drop).map_err(write_error)?,
                    basis => child.adopt_fork(point.fork_root, basis).await.map(drop).map_err(write_error)?,
                }
            }
            Some(Versioned { value: Head::Cold(..), .. }) => {}
            Some(_) => return Err(successor_ended(successor)),
        }
        self.prepared(successor).await
    }

    /// A prepared loss's answer: `D′`, and the cut of its birth root.
    async fn prepared(&self, successor: Db) -> Result<(Outcome, Option<SurvivingCut>)> {
        Ok((Outcome::Created { db: successor }, Some(self.storage.birth.birth_cut(successor).await?)))
    }

    /// Steps 3 and 4 of [`CellLifecycle::declare_lost`], over the `D′` [`CellLifecycle::prepare_loss`] made: the fence
    /// timer, `seal(End{successor: D′, lost})`, and the name `Bound{D} → Bound{D′}`. Answers `Created{D′}`.
    ///
    /// Repeatable: a `D` already sealed lost to `D′` only moves the name, and a name already on `D′` answers it. A `D′`
    /// that is not parked any more (its `fork` timer ended it) is refused `rtdb.multi/loss-successor-ended`, and the
    /// declaration starts again with another.
    pub async fn seal_loss(&self, name: &str, evidence: &LossEvidence, successor: Db) -> Result<Outcome> {
        let deadline = self.loss_deadline(evidence)?;
        self.seal_loss_at(name, evidence, successor, deadline).await
    }

    async fn seal_loss_at(&self, name: &str, evidence: &LossEvidence, successor: Db, deadline: Instant) -> Result<Outcome> {
        let (db, observed) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        if db == successor { return Ok(Outcome::Created { db: successor }); }
        self.wait_for_loss_deadline(deadline).await;
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(name)) };
        let (segment, genesis) = match decide::loss(name, db, current.value.clone(), successor, evidence) {
            Loss::Declare { segment, genesis } => (segment, genesis),
            Loss::Declared => {
                self.keep_declared_loss(db, successor, &current.value).await?;
                self.registers.index_name(self.cell(), successor, self.pool(), name).await?;
                self.registers.names().put_name(&self.options.pool, name, Some(&observed), &NameRecord::bound(successor)).await?;
                return Ok(Outcome::Created { db: successor });
            }
            Loss::SealedOnward => {
                self.abandon_successor(name, successor).await;
                return Err(not_lost(name, db));
            }
            Loss::Refused(refused) => return Err(refused),
        };
        if !matches!(self.head(successor).await?, Some(Versioned { value: Head::Cold(..), .. })) {
            self.clear_fork_timer(successor).await;
            return Err(successor_ended(successor));
        }
        let durable = self.storage.loss.durable(db).await?
            .ok_or_else(|| Anomaly::fault("rtdb.multi/loss-durable", format!("{name} has a loss successor but no durable point")))?;
        // The timer carries the segment's members: an r4 fence addresses the segment by its genesis.
        let fence = DueMarker::of_segment(self.options.pool.clone(), self.clock.unix_millis(), DueKind::Fence, segment.0);
        self.registers.timers().arm_segment(&fence, self.options.node.as_str(), &segment_subject(db, &genesis)).await?;
        let continued = Continued {
            successor: log_address::successor_ref(pool_id(&self.options.pool)?, successor.0),
            root: durable.root,
            durable: durable.point.checkpoint().cloned(),
        };
        let ended = match self.seal_lost_head(db, current.version, evidence, Some(continued), deadline).await? {
            Ok(sealed) => sealed.into_head(),
            // A quorum answered the fence: nothing was lost, and nothing was written. The segment is fenced.
            Err(Refusal::NotLost) => {
                self.abandon_successor(name, successor).await;
                self.fail_over_not_lost(db).await;
                return Err(not_lost(name, db));
            }
            Err(error) => {
                self.abandon_successor(name, successor).await;
                return Err(log_error(error));
            }
        };
        self.keep_declared_loss(db, successor, &ended.value).await?;
        self.drop_writer(db).await;
        // Step 4.
        let observed = self.registers.names().name(&self.options.pool, name).await?;
        if observed.as_ref().and_then(|observed| observed.value.serving()) == Some(db) {
            self.registers.index_name(self.cell(), successor, self.pool(), name).await?;
            self.registers.names().put_name(&self.options.pool, name, observed.as_ref(), &NameRecord::bound(successor)).await?;
        }
        self.clear_fork_timer(successor).await;
        Ok(Outcome::Created { db: successor })
    }

    async fn keep_declared_loss(&self, db: Db, successor: Db, ended: &Head) -> Result<()> {
        let log = self.db_log(successor);
        if log.scoped_heads.is_none() { return Ok(()); }
        let cut = self.storage.birth.birth_cut(successor).await?;
        let floor = rtdb_log::restorable_floor::RestorableFloor { position: cut.position, time_micros: cut.time_micros };
        log.record_declared_loss(&self.db_log(db), ended, floor).await.map_err(log_error)
    }

    /// Clears the `fork` timer [`CellLifecycle::prepare_loss`] armed for a loss successor, found by the successor's id:
    /// the declaration's two halves run in separate acts, so the half that settles it does not hold the marker.
    async fn clear_fork_timer(&self, successor: Db) {
        match self.registers.timers().markers_of(&self.options.pool, &successor.to_string()).await {
            Ok(markers) => for marker in markers.iter().filter(|marker| marker.kind == DueKind::Fork) { self.clear(marker).await },
            Err(error) => tracing::debug!(target: "rtdb_multi::cell", code = %error.code, "A settled fork timer stays until it fires"),
        }
    }

    /// A declared loss whose fence reached a quorum: nothing was lost, and the segment is fenced. The same path as a
    /// takeover: this node's own writer of the fenced segment goes first, and the head seals onward to `Hot{me}`. A
    /// failure leaves the fenced head to the `fence` timer, which fails it over, and to the `awake` timer of its writer.
    async fn fail_over_not_lost(&self, db: Db) {
        self.drop_writer(db).await;
        match self.wake_locked(db, true).await {
            Ok(outcome) => tracing::info!(target: "rtdb_multi::cell", %db, ?outcome, "A declared loss reached a quorum; the database failed over"),
            Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code,
                "A declared loss reached a quorum; its failover failed and its timers retry it"),
        }
    }

    /// A declaration's `D′` that no `End` names and no name binds: ended and given its disposal marker, as its `fork`
    /// timer would ([`CellLifecycle::end_unbound`]); then that timer goes. A failure leaves the timer to do the same.
    /// Its edge closes by its `fork_edge` timer.
    async fn abandon_successor(&self, name: &str, successor: Db) {
        match self.end_unbound(successor, Some(name)).await {
            Ok(_) => self.clear_fork_timer(successor).await,
            Err(error) => tracing::warn!(target: "rtdb_multi::cell", db = %successor, code = %error.code,
                "An abandoned loss successor is left to its fork timer"),
        }
    }
}

fn ended(sealed: std::result::Result<Sealed, Refusal>) -> Result<()> {
    match sealed {
        Ok(_) | Err(Refusal::Ended { .. }) => Ok(()),
        Err(error) => Err(log_error(error)),
    }
}

/// How many times a seal whose outcome is unknown is sent again from a head that did not move.
const SEAL_ATTEMPTS: usize = 3;

pub fn millis(duration: Duration) -> Millis { i64::try_from(duration.as_millis()).unwrap_or(i64::MAX) }

pub use rtdb_log::{FENCE_CERTIFICATE, ROOT_UNSETTLED};

/// [`rtdb_log::checked_head`] under `log`'s verifier, the cell CA's: every reader of a head, in the control plane and in
/// storage, checks it the same way.
pub fn checked(log: &DatabaseLog, head: &Head) -> Result<()> {
    rtdb_log::checked_head(log, head)
}

fn not_writing() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_value::error::NOT_HELD, "The database woke but its writer is not here; retry")
}

fn unknown(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} does not exist"))
}

fn name_taken(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{name} is bound to another database"))
        .with_context("name", name.to_string().into())
}

/// The writer's seal at the end its park of `segment` recovered, from the `Cold` head's committed checkpoint, with the
/// segment's genesis, which the park then drops. `None` when the checkpoint's evidence is the keepers' fence
/// certificate, or the segment held no batch, whose empty beacon holds no position: an earlier park's seal of the same
/// end stays kept.
fn sealed_at_park(segment: &SegmentRef, parked: &Head) -> Option<rtdb_log::writer_seal::WriterSeal> {
    match &parked.checkpoint()?.evidence {
        CheckpointEvidence::Committed { genesis, batch_seal } if genesis.id() == segment.id && batch_seal.previous_last < batch_seal.last => {
            Some(rtdb_log::writer_seal::WriterSeal { genesis: segment.genesis.clone(), seal: Some(*batch_seal) })
        }
        CheckpointEvidence::Committed { .. } | CheckpointEvidence::Sealed { .. } => None,
    }
}

/// Keep the checkpoint before a park drops its segment or a terminal decision replaces the parked head.
async fn keep_parked_fence(registers: &Registers, cell: &Cell, log: &DatabaseLog, head: &Versioned<Head>, writer_epoch: u64) -> Result<()> {
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = &head.value else { return Ok(()) };
    let Some(checkpoint) = head.value.checkpoint() else { return Ok(()) };
    if *through == Lsn(0) || !matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { genesis, .. } if *through < genesis.base) {
        return Ok(());
    }
    log.check_head(&head.value).map_err(|_| rtdb_log::fence_refused())?;
    let evidence = FenceBacked { writer_epoch, checkpoint: checkpoint.bytes() };
    keep_parked_seal(registers, cell, Db(log.database()), &ParkedSeal::FenceBacked(evidence)).await
}

async fn keep_parked_seal(registers: &Registers, cell: &Cell, db: Db, kept: &ParkedSeal) -> Result<()> {
    match registers.shared().parked_seals().keep_parked_seal(cell, db, kept).await? {
        PutOutcome::Applied(_) => Ok(()),
        PutOutcome::Conflict => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/parked-seal", format!("{db}'s parked seal moved; park again"))),
    }
}
