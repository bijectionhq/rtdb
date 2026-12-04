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
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_directory::registers::name::NameRecord;
use rtdb_directory::{Cell, Db, Millis, NodeId, Pool, Put, Registers, Tagged};
use rtdb_directory::registers::due::{DueKind, DueMarker};
use rtdb_directory::registers::named::SurvivingCut;
use rtdb_directory::registers::route::Tier;
use logkeeper_contract::{Head, HeadVersion, KeyDigest, Next, Refusal, RootBasis, SegmentRef, Sealed, Versioned, WriteError};
use rtdb_log::{DatabaseLog, PoolLog, address, log_error, write_error};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::decide::{
    self, AfterUnknown, Continued, Loss, LossEvidence, Outcome, ParkRefused, Place, check_loss_evidence, check_window,
    not_lost, successor_ended,
};
use super::seam::{RestorePoints, SourceDeclaration, Storage, Writer};
use super::timers::{arm_owed, awake_marker, disposal_marker, orphan_marker, segment_subject};
use super::{Logs, pool_id};
use rtdb_directory::now_ms;

mod create;
mod fork;
mod handoff;
mod restore;
mod terminal;
mod wake;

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
    writer: Arc<dyn Writer>,
}

/// The lifecycle of one node of one pool.
pub struct CellLifecycle {
    registers: Registers,
    logs: Arc<dyn Logs>,
    own: PoolLog,
    storage: Arc<dyn Storage>,
    options: Options,
    held: Mutex<HashMap<Db, Held>>,
    turns: Mutex<HashMap<Db, Arc<tokio::sync::Mutex<()>>>>,
}

impl CellLifecycle {
    pub fn new(registers: Registers, logs: Arc<dyn Logs>, storage: Arc<dyn Storage>, options: Options) -> Result<Arc<Self>> {
        let own = logs.of(&options.pool)?;
        Ok(Arc::new(Self { registers, logs, own, storage, options, held: Mutex::default(), turns: Mutex::default() }))
    }

    pub fn pool(&self) -> &Pool { &self.options.pool }
    pub fn me(&self) -> KeyDigest { self.options.me }
    pub fn registers(&self) -> &Registers { &self.registers }
    pub fn log(&self) -> &PoolLog { &self.own }

    /// `db`'s log in this node's pool.
    fn db_log(&self, db: Db) -> DatabaseLog { self.own.database(db.0) }

    /// The head version this node's CAS installed for `db` when it opened its writer, if it writes it.
    pub fn version(&self, db: Db) -> Option<HeadVersion> { self.held.lock().get(&db).map(|held| held.version) }

    /// The databases this node writes.
    pub fn writing(&self) -> Vec<Db> { self.held.lock().keys().copied().collect() }

    /// The writer of `db` on this node, if this node writes it.
    pub fn writer(&self, db: Db) -> Option<Arc<dyn Writer>> { self.held.lock().get(&db).map(|held| Arc::clone(&held.writer)) }

    /// The databases this node writes, most unflushed bytes first: the order of a reseal or drain storm (§9 Q7).
    pub fn storm_order(&self) -> Vec<Db> {
        let mut order: Vec<(Db, u64)> = self.held.lock().iter().map(|(db, held)| (*db, held.writer.unflushed_bytes())).collect();
        order.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
        order.into_iter().map(|(db, _)| db).collect()
    }

    /// `db`'s turn on this node: no seal, park, reseal or wake of `db` here runs until the guard drops.
    pub async fn hold_turn(&self, db: Db) -> tokio::sync::OwnedMutexGuard<()> { self.turn(db).lock_owned().await }

    fn turn(&self, db: Db) -> Arc<tokio::sync::Mutex<()>> {
        let mut turns = self.turns.lock();
        turns.retain(|_, turn| Arc::strong_count(turn) > 1);
        Arc::clone(turns.entry(db).or_default())
    }

    fn timer(&self, kind: DueKind, db: Db, after: Duration) -> DueMarker {
        DueMarker::of_db(self.options.pool.clone(), now_ms().saturating_add(millis(after)), kind, db)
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

    /// Seals `db`'s head from `expected` to `next`. A seal Logkeeper could not settle (`WriteError::Unknown`) is never
    /// answered as a refusal (API-v1 §5.3): the head is read again, and a head still at `expected` is sealed again (the
    /// CAS admits one winner), an ending the head records is the seal landed, and any other move answers `HeadMoved`
    /// with the head read, which the act decides from as from any moved head. A `Hot` seal that may have landed with no
    /// capability returned leaves the head `Hot{me}` with no writer here, which the next wake seals onward from the
    /// observed version, fencing that orphan.
    async fn seal(&self, db: Db, expected: HeadVersion, next: Next) -> Result<std::result::Result<Sealed, Refusal>> {
        let log = self.db_log(db);
        for _ in 0..SEAL_ATTEMPTS {
            match log.heads.seal(&log.db, expected, next.clone()).await {
                Ok(sealed) => return Ok(Ok(sealed)),
                Err(WriteError::Definite(refusal)) => return Ok(Err(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let current = log.head().await.map_err(log_error)?;
                    checked(&log, &current.value)?;
                    match decide::after_unknown_seal(&next, expected, &current) {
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
                NameRecord::Moved { pool } => Ok(Err(Outcome::Elsewhere { pool: pool.clone() })),
                NameRecord::Dropped { .. } => Ok(Err(Outcome::Gone)),
            },
            None => Err(unknown(name)),
        }
    }

    /// Create-only bind of `name` to `db`, from absent, `Dropped` or `Moved`. `name-taken` when another database holds
    /// it, or another create won the put.
    async fn bind(&self, name: &str, db: Db) -> Result<()> {
        let observed = self.registers.names().name(&self.options.pool, name).await?;
        if let Some(observed) = &observed {
            match &observed.value {
                NameRecord::Bound { db: bound, .. } if *bound == db => return Ok(()),
                NameRecord::Bound { .. } => return Err(name_taken(name)),
                _ => {}
            }
        }
        match self.registers.names().put_name(&self.options.pool, name, observed.as_ref(), &NameRecord::bound(db)).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => Err(name_taken(name)),
        }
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
            let orphan = orphan_marker(&self.options.pool, genesis, now_ms(), self.options.timing.awake);
            self.registers.timers().arm_segment(&orphan, self.options.node.as_str(), &segment_subject(db, genesis)).await?;
        }
        let awake = awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake);
        self.arm(&awake, None).await?;
        // The log checks a `Cold` head's checkpoint against the root bytes it names before it seals `Hot` over it, and
        // the parking node, which alone cached them, may be gone.
        if let (Head::Cold { .. }, Some(roots)) = (&current.value, self.logs.parent_roots()) {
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
    /// zeroizes its keys without fencing the segment.
    async fn install(&self, db: Db, sealed: Sealed, previous: Head) -> Result<Outcome> {
        let Sealed::Hot { head: won, writer } = sealed else {
            return Err(Anomaly::fault("rtdb.multi/wake", "A wake installed a head that is not Hot"));
        };
        let version = won.version;
        let writer = self.storage.open_writer(db, self.db_log(db), won, writer, previous).await?;
        self.adopt_writer(db, version, writer).await
    }

    /// Re-arms every obligation `writer`'s fold holds, then records it as this node's writer of `db` at `version`. A
    /// failed arm closes the writer.
    async fn adopt_writer(&self, db: Db, version: HeadVersion, writer: Arc<dyn Writer>) -> Result<Outcome> {
        let owed = match writer.owed().await {
            Ok(owed) => owed,
            Err(error) => {
                let _ = writer.close().await;
                return Err(error);
            }
        };
        if let Err(error) = arm_owed(&self.registers, &self.options.pool, db, &owed, self.options.node.as_str()).await {
            let _ = writer.close().await;
            return Err(error);
        }
        self.held.lock().insert(db, Held { version, writer });
        Ok(Outcome::Writing { db })
    }

    // ---------------------------------------------------------------------------------------------
    // Park, planned move

    /// Park (`Hot{me} → Cold{R′}`): storage stops, flushes, fences and cuts a root exact at the recovered end; the
    /// timers the parked database owes are armed; then storage seals (folding an adopted tail, §9 Q3).
    pub async fn park(&self, db: Db) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        if !self.held.lock().contains_key(&db) { return Ok(Outcome::Done); }
        // Logkeeper refuses a segment's appends once it is `D_SEG` old, before the writer tick rolls it: the park's
        // flush and root would be refused `Expired`, so roll first.
        self.reseal_locked(db).await?;
        if let Err(error) = self.park_locked(db).await {
            match decide::park_refused(&error.code) {
                ParkRefused::SealOnward => {
                    self.wake_locked(db, true).await?;
                    return Err(error);
                }
                ParkRefused::Again => {
                    self.wake_locked(db, true).await?;
                    self.park_locked(db).await?;
                }
                ParkRefused::Fail => return Err(error),
            }
        }
        // Hygiene: the awake timers of this wake. A crash leaves them; they find `Cold` and clear.
        for marker in self.registers.timers().markers_of(&self.options.pool, &db.to_string()).await.unwrap_or_default() {
            if marker.kind == DueKind::Awake { self.clear(&marker).await; }
        }
        Ok(Outcome::Done)
    }

    /// Park under the turn: the parked head, or an error with the writer dropped (its segment is fenced, so the head
    /// stays `Hot{me}` and the next request or the `awake` timer seals it onward). Once the `Cold` head is confirmed,
    /// the parker drops the segment the `Hot` head named ([`CellLifecycle::drop_parked_segment`]).
    async fn park_locked(&self, db: Db) -> Result<Versioned<Head>> {
        let Some(writer) = self.writer(db) else {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/park", format!("{db}: this node does not write it")));
        };
        // The segment this park leaves behind: the one the `Hot{me}` head names as the park begins.
        let segment = self.db_log(db).head().await.ok().and_then(|read| decide::parked_segment(&read.value, self.options.me));
        let parked = async {
            let due = writer.park_cold().await?;
            // Timers before the decision: once Cold, nothing runs for the database but its timers.
            arm_owed(&self.registers, &self.options.pool, db, &due, self.options.node.as_str()).await?;
            writer.seal_parked().await
        }.await;
        self.drop_writer(db).await;
        if let (Ok(parked), Some(segment)) = (&parked, &segment) {
            self.drop_parked_segment(segment, parked).await?;
        }
        parked
    }

    /// The parker is the dropper of the segment a park leaves behind (IDEAL §0.1): once the `Cold` head is confirmed,
    /// Logkeeper's `drop_segment` deletes the segment's `K_S`, then the keepers' bytes, under the park's own checkpoint
    /// as coverage, whose `through` is the segment's recovered end. A wake continues from that checkpoint's end and
    /// chain, never from the segment's bytes. The drop fails closed and its refusal is the park's: the head stays
    /// `Cold`, and the next writer, which finds the segment from its genesis's checkpoint, drops it. Nothing is dropped
    /// after a failed or ambiguous seal, since no `Cold` head is confirmed.
    async fn drop_parked_segment(&self, segment: &SegmentRef, parked: &Versioned<Head>) -> Result<()> {
        let Head::Cold { .. } = &parked.value else { return Ok(()) };
        let coverage = parked.value.checkpoint()
            .ok_or_else(|| Anomaly::fault("rtdb.multi/park-unchecked", "A park from a Hot head carries no checkpoint"))?;
        // Idempotent: an unknown outcome is the park's refusal, and the next writer drops the segment again.
        self.own.maintenance.drop_segment(segment, coverage).await.map_err(write_error)
    }

    /// Ends this node's writing of `db`: out of the map, then closed. Called after any seal that moves the head away
    /// from this node, and after a failed one (the head stays `Hot{me}` and the next request self-seals).
    async fn drop_writer(&self, db: Db) {
        let held = self.held.lock().remove(&db);
        if let Some(held) = held
            && let Err(error) = held.writer.close().await
        {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "The writer did not close cleanly");
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Drop

    /// Drop: `dispose` timer, then `seal(End)`, then the name `Dropped`. Disposal follows from the timer.
    pub async fn drop_name(&self, name: &str) -> Result<Outcome> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        match self.end(db).await? {
            Outcome::Done => {}
            other => return Ok(other),
        }
        // Step 3: a request that finds `End` before this answers `Gone`.
        self.unbind(name, db).await?;
        Ok(Outcome::Done)
    }

    /// Drop steps 1 and 2 for `db`, whatever names it: the `dispose` timer, then `seal(End)`, then the `dispose` timer
    /// again under a new key, and the first one goes.
    ///
    /// The first marker covers a crash right after the seal (timer before decision), but it can fire before the seal, or
    /// after a drop that never seals (a redirect to the writer, a refusal, a client that gave up). A timer never seals,
    /// so the runner clears a `dispose` marker whose head is not yet `End` without acting. The marker armed after the
    /// seal is what drives disposal: a drop is acknowledged only after it is durable, and a drop that crashed between
    /// its seal and that arm is not acknowledged, and its retry arms again (the name still binds the database).
    pub async fn end(&self, db: Db) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        // Step 1: before the decision.
        let before = self.timer(DueKind::Dispose, db, Duration::ZERO);
        self.arm(&before, None).await?;
        // Step 2: End first.
        // No head: nothing a checked `End` backs, so nothing to dispose. The runner clears the marker.
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Done) };
        match decide::place(&current, self.options.me) {
            // A `seal_terminal` decision's `End` is disposed of only after its drop: its terminal register moves
            // `Sealed → Dropped` here, which `LogEnded::read` then admits. A drop's own `End` needs nothing more.
            Place::Ended { moved: None } if matches!(&current.value, Head::End { cause: logkeeper_contract::EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()) => {
                self.registers.terminals().drop_terminal(&self.options.cell, db).await?;
            }
            Place::Ended { .. } => {}
            Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
            Place::Here => {
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Every `End`'s basis is a checkpoint (IDEAL §0.2), so a `Hot` head ends from a root exact at its
                // recovered end: park first (storage's `park_cold` and `seal_parked`), then end the parked head
                // terminally at that root's `through`, as a pool move does.
                let parked = self.park_locked(db).await?;
                let Head::Cold { through, .. } = parked.value else {
                    return Err(Anomaly::fault("rtdb.multi/drop", "A park installed a head that is not Cold"));
                };
                ended(self.seal(db, parked.version, decide::end(through)).await?)?;
            }
            Place::Parked { version, .. } => {
                // A backstop before the decision: a parked database has no `awake` marker (the park cleared them), so
                // nothing would read the `End` if this crashed between the seal and the disposal marker below and the
                // drop were never retried. An `awake` marker on a `Cold` head settles without waking it, and on the
                // `End` runs the disposal backstop (`Runner::backstop_disposal`). If the drop never seals and the
                // database is woken later, it is one more cover of that writer, under the wake's own window key.
                self.arm(&awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake), None).await?;
                ended(self.seal(db, version, decide::end(current.value.recorded())).await?)?;
            }
        }
        // After the decision: the database's disposal marker, of its own key, which a runner that read the head before
        // the seal cannot clear. Then the first goes, so one marker drives disposal.
        self.arm(&disposal_marker(&self.options.pool, db), None).await?;
        self.clear(&before).await;
        Ok(Outcome::Done)
    }

    // ---------------------------------------------------------------------------------------------
    // Pool move A → B

    /// Pool move, in `A` (steps 1 and 2): flush as a park does, then `End{root, successor: B}`. From here every `A`
    /// node answers `Elsewhere{B}`; a `B` node adopts the head ([`CellLifecycle::adopt_moved`]).
    pub async fn move_out(&self, name: &str, to: &Pool) -> Result<Outcome> {
        if *to == self.options.pool { return Ok(Outcome::Done); }
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        self.move_db_out(db, to).await
    }

    /// [`CellLifecycle::move_out`] for `db`, whatever names it.
    pub async fn move_db_out(&self, db: Db, to: &Pool) -> Result<Outcome> {
        if *to == self.options.pool { return Ok(Outcome::Done); }
        let successor = address::successor_ref(pool_id(to)?, db.0);
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
        match decide::place(&current, self.options.me) {
            Place::Ended { moved: Some(pool) } => return Ok(Outcome::Elsewhere { pool }),
            Place::Ended { moved: None } => return Ok(Outcome::Gone),
            Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
            Place::Here => {
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Park first (storage's park_cold and seal_parked: a root exact at the recovered end), then end the
                // parked head with that root: one more CAS, on the same path as a cold database's move.
                let parked = self.park_locked(db).await?;
                let Head::Cold { .. } = parked.value else {
                    return Err(Anomaly::fault("rtdb.multi/move", "A park installed a head that is not Cold"));
                };
                ended(self.seal(db, parked.version, decide::moved_out(successor)).await?)?;
            }
            Place::Parked { version, .. } => {
                ended(self.seal(db, version, decide::moved_out(successor)).await?)?;
            }
        }
        Ok(Outcome::Elsewhere { pool: to.clone() })
    }

    /// Pool move, in `B` (steps 3 and 4): read `A`'s `End`, create `head/<B>/<db> = Cold{root, through: end}` from it
    /// alone, and bind the name in `B`. Idempotent: a repeat finds both done.
    ///
    /// The `End` is checked ([`checked`]) before anything is adopted: `A`'s register took it by a CAS that cannot
    /// inspect it, so a forged certificate is refused `rtdb/fence-certificate` here, before `B` has a head or a name.
    /// The adopt carries the `End`'s chain and certificate on, and `B`'s log checks them again.
    pub async fn adopt_moved(&self, name: &str, from: &Pool, db: Db) -> Result<Outcome> {
        let from_log = self.logs.of(from)?.database(db.0);
        let old = from_log.head().await.map_err(log_error)?;
        checked(&from_log, &old.value)?;
        let moved = decide::moved_in(old.value, db, from, &self.options.pool)?;
        // Timers before the decision: what the database owes was armed in `A`, whose runners settle a sweep or pin
        // expiry on its `End` without acting, so it is owed here, at the time it was due.
        for marker in self.registers.timers().markers_of(from, &db.to_string()).await? {
            if !decide::owed_after_move(marker.kind) { continue; }
            let name = self.registers.timers().marker_name(&marker).await?;
            self.arm(&DueMarker { pool: self.options.pool.clone(), ..marker }, name.as_deref()).await?;
        }
        let log = self.db_log(db);
        match log.heads.adopt(&log.db, moved.root, moved.end, moved.chain, moved.basis, moved.last_masking, old.version).await {
            Ok(_) | Err(WriteError::Definite(Refusal::Exists)) => {}
            // The create-only put may have landed: a head there now is this adoption's, or a repeat's.
            Err(error @ WriteError::Unknown(_)) => if self.head(db).await?.is_none() { return Err(write_error(error)) },
            Err(error) => return Err(write_error(error)),
        }
        self.bind(name, db).await?;
        Ok(Outcome::Done)
    }

    /// Pool move, in `A` (step 6, hygiene, after the control plane moved the route): `Bound{db} → Moved{B}`.
    pub async fn mark_moved(&self, name: &str, to: &Pool) -> Result<Outcome> {
        if let Some(observed) = self.registers.names().name(&self.options.pool, name).await?
            && matches!(observed.value, NameRecord::Bound { .. })
        {
            self.registers.names().put_name(&self.options.pool, name, Some(&observed), &NameRecord::Moved { pool: to.clone() }).await?;
        }
        Ok(Outcome::Done)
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
        writer.set_history_window(window).await?;
        Ok(Outcome::Done)
    }

    /// Binds `name`'s external source to `source` at `cursor`, or from upstream's start, on its writer, waking a parked
    /// database: the binding is the writer's own logged `BindSource`, under `retry_key`. Answers the position of the
    /// record that bound it.
    pub async fn bind_source(
        &self, name: &str, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<rtdb_db::SourceCursor>,
    ) -> Result<(Outcome, Option<u64>)> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok((outcome, None)),
        };
        Ok((Outcome::Done, Some(writer.bind_source(retry_key, source, cursor).await?)))
    }

    /// Stops `name`'s external source on its writer, waking a parked database: the writer's own `UnbindSource`, under
    /// `retry_key`.
    pub async fn unbind_source(&self, name: &str, retry_key: Vec<u8>) -> Result<Outcome> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok(outcome),
        };
        writer.unbind_source(retry_key).await?;
        Ok(Outcome::Done)
    }

    /// The tier `name`'s route names, read from the register (not a cache: a downgrade must bind the next window). A
    /// name with no route reads as `Standard`: the control process routes every name before its create or fork, and
    /// routes are inert (T9), so this only bounds what an operator may ask.
    pub async fn tier(&self, name: &str) -> Result<Tier> {
        Ok(self.registers.routes().route(&self.options.cell, name).await?.map_or_else(Tier::default, |route| route.value.tier))
    }

    /// The writer tick's beacons: each database this node writes whose keeper witness has waited `beta` with no append
    /// appends a `Beacon` that folds it. Errors are logged, never returned: a fenced segment's beacon fails, and the
    /// tick's reseal check takes it from there. Answers how many beaconed.
    pub async fn witness_beacons(&self, beta: Duration) -> usize {
        let mut beaconed = 0;
        for db in self.writing() {
            let Some(writer) = self.writer(db) else { continue };
            if !writer.witness_beacon_due(beta) { continue; }
            match writer.witness_beacon().await {
                Ok(()) => beaconed += 1,
                Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A witness beacon failed; the next tick looks again"),
            }
        }
        beaconed
    }

    /// The writer tick's revocations: each database this node writes that failed to destroy a revoked custody group's
    /// key runs a reclaim pass. This is what retries it while the database stays awake, since the `sweep` timer may run
    /// on a node that does not write it. Errors are logged, never returned. Answers how many passed.
    pub async fn reclaims(&self) -> usize {
        let mut passed = 0;
        for db in self.writing() {
            let Some(writer) = self.writer(db) else { continue };
            if !writer.reclaim_due() { continue; }
            match writer.reclaim().await {
                Ok(()) => passed += 1,
                Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A revoked custody group's key is still not destroyed; the next tick retries"),
            }
        }
        passed
    }

    /// The writer tick's Store closure scans: each database this node writes advances its closure scan by one step that
    /// progresses, past routes waiting on a later write, so that an idle writer finishes a closure. Errors are logged,
    /// never returned. Answers how many advanced.
    pub async fn closure_scans(&self) -> usize {
        let mut advanced = 0;
        for db in self.writing() {
            let Some(writer) = self.writer(db) else { continue };
            match writer.scan_store_closure().await {
                Ok(true) => advanced += 1,
                Ok(false) => {}
                Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A Store closure scan could not advance; the next tick retries"),
            }
        }
        advanced
    }

    /// `name`'s readable floor and restorable range, read on its writer. A parked database wakes to answer: the range
    /// needs the folded head and its batch times, which only an open database reads.
    pub async fn restore_points(&self, name: &str) -> Result<(Outcome, Option<RestorePoints>)> {
        let writer = match self.on_writer(name).await? {
            Ok(writer) => writer,
            Err(outcome) => return Ok((outcome, None)),
        };
        Ok((Outcome::Done, Some(writer.restore_points().await?)))
    }

    /// The writer of the database `name` binds, waking it here when it is parked or its `Hot` head names this node;
    /// otherwise the outcome to answer (`Redirect` to the writer, `Gone`, `Elsewhere`).
    async fn on_writer(&self, name: &str) -> Result<std::result::Result<Arc<dyn Writer>, Outcome>> {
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
        let planned = Db(uuid::Uuid::new_v4());
        let (outcome, surviving) = self.prepare_loss(name, evidence, planned).await?;
        let Outcome::Created { db: successor } = outcome else { return Ok((outcome, surviving)) };
        Ok((self.seal_loss(name, evidence, successor).await?, surviving))
    }

    /// Steps 1 and 2 of [`CellLifecycle::declare_lost`] with `successor` as `D′`, deciding nothing: `Created{D′}` and
    /// the prefix `D` and `D′` share, the cut of `D′`'s birth root. A database with no durable point has nothing to
    /// continue: its loss is sealed here with no successor, and it answers `Gone`.
    ///
    /// Repeatable: a `D′` already made is not made again, and a `D` already sealed lost to `D′`, whether or not the
    /// name has moved, answers the same `D′` and prefix.
    pub async fn prepare_loss(&self, name: &str, evidence: &LossEvidence, successor: Db) -> Result<(Outcome, Option<SurvivingCut>)> {
        check_loss_evidence(evidence)?;
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if db == successor { return self.prepared(successor).await; }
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
        let Some(durable) = self.storage.durable(db).await? else {
            return match self.seal(db, current.version, decide::lost(evidence, None)).await? {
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
                let point = self.storage.loss_successor_root(db, durable.point, successor).await?;
                let child = self.db_log(successor);
                match point.basis {
                    RootBasis::Empty => child.heads.create(&child.db, point.fork_root).await.map(drop).map_err(write_error)?,
                    basis => rtdb_db::adopt_child(&child, point.fork_root, basis).await.map(drop).map_err(write_error)?,
                }
            }
            Some(Versioned { value: Head::Cold { .. }, .. }) => {}
            Some(_) => return Err(successor_ended(successor)),
        }
        self.prepared(successor).await
    }

    /// A prepared loss's answer: `D′`, and the cut of its birth root.
    async fn prepared(&self, successor: Db) -> Result<(Outcome, Option<SurvivingCut>)> {
        Ok((Outcome::Created { db: successor }, Some(self.storage.birth_cut(successor).await?)))
    }

    /// Steps 3 and 4 of [`CellLifecycle::declare_lost`], over the `D′` [`CellLifecycle::prepare_loss`] made: the fence
    /// timer, `seal(End{successor: D′, lost})`, and the name `Bound{D} → Bound{D′}`. Answers `Created{D′}`.
    ///
    /// Repeatable: a `D` already sealed lost to `D′` only moves the name, and a name already on `D′` answers it. A `D′`
    /// that is not parked any more (its `fork` timer ended it) is refused `rtdb.multi/loss-successor-ended`, and the
    /// declaration starts again with another.
    pub async fn seal_loss(&self, name: &str, evidence: &LossEvidence, successor: Db) -> Result<Outcome> {
        check_loss_evidence(evidence)?;
        let (db, observed) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        if db == successor { return Ok(Outcome::Created { db: successor }); }
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(name)) };
        let (segment, genesis) = match decide::loss(name, db, current.value.clone(), successor, evidence) {
            Loss::Declare { segment, genesis } => (segment, genesis),
            Loss::Declared => {
                self.registers.names().put_name(&self.options.pool, name, Some(&observed), &NameRecord::bound(successor)).await?;
                return Ok(Outcome::Created { db: successor });
            }
            Loss::SealedOnward => {
                self.abandon_successor(name, successor).await;
                return Err(not_lost(name, db));
            }
            Loss::Refused(refused) => return Err(refused),
        };
        if !matches!(self.head(successor).await?, Some(Versioned { value: Head::Cold { .. }, .. })) {
            self.clear_fork_timer(successor).await;
            return Err(successor_ended(successor));
        }
        let durable = self.storage.durable(db).await?
            .ok_or_else(|| Anomaly::fault("rtdb.multi/loss-durable", format!("{name} has a loss successor but no durable point")))?;
        // The timer carries the segment's members: an r4 fence addresses the segment by its genesis.
        let fence = DueMarker::of_segment(self.options.pool.clone(), now_ms(), DueKind::Fence, segment.0);
        self.registers.timers().arm_segment(&fence, self.options.node.as_str(), &segment_subject(db, &genesis)).await?;
        let continued = Continued {
            successor: address::successor_ref(pool_id(&self.options.pool)?, successor.0),
            root: durable.root,
            durable: durable.point.checkpoint().cloned(),
        };
        match self.seal(db, current.version, decide::lost(evidence, Some(continued))).await? {
            Ok(_) => {}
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
        }
        self.drop_writer(db).await;
        // Step 4.
        let observed = self.registers.names().name(&self.options.pool, name).await?;
        if observed.as_ref().and_then(|observed| observed.value.serving()) == Some(db) {
            self.registers.names().put_name(&self.options.pool, name, observed.as_ref(), &NameRecord::bound(successor)).await?;
        }
        self.clear_fork_timer(successor).await;
        Ok(Outcome::Created { db: successor })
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

/// [`rtdb_db::checked_head`] under `log`'s verifier, the cell CA's: every reader of a head, in the control plane and in
/// storage, checks it the same way.
pub fn checked(log: &DatabaseLog, head: &Head) -> Result<()> {
    rtdb_db::checked_head(log, head)
}

fn not_writing() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "The database woke but its writer is not here; retry")
}

fn unknown(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} does not exist"))
}

fn name_taken(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{name} is bound to another database"))
        .with_context("name", name.to_string().into())
}
