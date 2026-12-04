//! Lifecycle events as seals (SPEC r4 §3.3), on one node of the pool.
//!
//! Each event follows its step table: the timer that covers the decision first, then the decision (one seal or one
//! create-only put on the head), then the name, then hygiene. A crash or duplicate after any step is harmless by the
//! table's "Safe by" column: a timer finds what a crashed step left and finishes or undoes it, and every step re-reads
//! the head it depends on.
//!
//! The writer rule: this node installs a writer and appends only after its own CAS installed `Hot{segment, me}`
//! ([`CellLifecycle::wake`]). Every act on an awake database runs on its writer: a request for one that another node
//! writes answers [`Outcome::Redirect`] with the writer's key, and the edge maps that key to an address through the
//! member records.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_directory::registers::NameRecord;
use rtdb_directory::{Cell, Db, DueKind, DueMarker, Millis, NodeId, Pool, Put, Registers, SurvivingCut, Tagged, Tier};
use rtdb_logkeeper::log::{DbId, Head, HeadVersion, Log, LogError, Next, Predecessor, RootBasis, SegmentRef, Versioned, WriterKey};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::seam::{ChildWindow, ForkAt, ForkPoint, RestoreMark, RestorePoints, Storage, Writer};
use super::timers::{arm_owed, awake_marker, disposal_marker, orphan_marker, segment_subject};
use super::{Logs, db_id, pool_id, pool_of};
use rtdb_directory::now_ms;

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
    pub me: WriterKey,
    pub timing: Timing,
}

/// What a lifecycle request answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing is left for this request.
    Done,
    /// A new database (create, fork, a declared loss's successor) now exists and its name binds it.
    Created { db: Db },
    /// This node writes `db` now.
    Writing { db: Db },
    /// `writer` writes the database: send the request there.
    Redirect { writer: WriterKey },
    /// The name or database lives in another pool.
    Elsewhere { pool: Pool },
    /// The database ended (dropped, or its name no longer binds one).
    Gone,
}

/// The operator's evidence for a declared loss (SPEC r4 §3.3, §9 Q11): the lost keepers' instances are terminated, so
/// their disks cannot return and serve the old quorum. Never produced automatically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LossEvidence {
    /// The lost keepers, by the ids the segment's genesis names its members by: at least two distinct members, which
    /// Logkeeper's seal checks against the genesis (`LossEvidence{keepers, statement}`).
    pub keepers: Vec<u128>,
    /// The terminated instances, as the cloud names them.
    pub terminated: Vec<String>,
    /// The operator's statement of how the termination was established, recorded with the seal.
    pub statement: String,
    /// The operator confirmed the termination, not just the loss of contact.
    pub confirmed: bool,
}

impl LossEvidence {
    /// Confirmed, naming at least two distinct keepers and at least one terminated instance, with a statement.
    pub fn is_complete(&self) -> bool {
        let keepers: std::collections::BTreeSet<u128> = self.keepers.iter().copied().collect();
        self.confirmed && keepers.len() >= 2 && !self.terminated.is_empty() && !self.statement.trim().is_empty()
    }
}

struct Held {
    /// The head version this node's CAS installed: what its next seal expects.
    version: HeadVersion,
    writer: Arc<dyn Writer>,
}

/// The lifecycle of one node of one pool.
pub struct CellLifecycle {
    registers: Registers,
    logs: Arc<dyn Logs>,
    own: Arc<dyn Log>,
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
    pub fn me(&self) -> WriterKey { self.options.me }
    pub fn registers(&self) -> &Registers { &self.registers }
    pub fn log(&self) -> &Arc<dyn Log> { &self.own }

    /// The head version this node's CAS installed for `db`, if it writes it.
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
        self.registers.arm_named(marker, self.options.node.as_str(), name).await
    }

    /// Clears a hygiene timer; a failure leaves it to fire, which re-reads the head and finds nothing to do.
    async fn clear(&self, marker: &DueMarker) {
        if let Err(error) = self.registers.clear(marker).await {
            tracing::debug!(target: "rtdb_multi::cell", code = %error.code, "A settled timer stays until it fires");
        }
    }

    /// `db`'s head in this pool, checked ([`checked`]) before anything here acts on it.
    async fn head(&self, db: Db) -> Result<Option<Versioned>> {
        match self.own.head(db_id(db)).await {
            Ok(head) => {
                checked(self.own.as_ref(), db_id(db), &head.head)?;
                Ok(Some(head))
            }
            Err(LogError::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    /// What `name` binds in this pool.
    async fn bound(&self, name: &str) -> Result<std::result::Result<(Db, Tagged<NameRecord>), Outcome>> {
        match self.registers.name(&self.options.pool, name).await? {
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
        let observed = self.registers.name(&self.options.pool, name).await?;
        if let Some(observed) = &observed {
            match &observed.value {
                NameRecord::Bound { db: bound, .. } if *bound == db => return Ok(()),
                NameRecord::Bound { .. } => return Err(name_taken(name)),
                _ => {}
            }
        }
        match self.registers.put_name(&self.options.pool, name, observed.as_ref(), &NameRecord::bound(db)).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => Err(name_taken(name)),
        }
    }

    /// `Bound{db} → Dropped{db}`, if `name` still binds `db`.
    async fn unbind(&self, name: &str, db: Db) -> Result<()> {
        if let Some(observed) = self.registers.name(&self.options.pool, name).await?
            && observed.value.serving() == Some(db)
        {
            self.registers.put_name(&self.options.pool, name, Some(&observed), &NameRecord::Dropped { db }).await?;
        }
        Ok(())
    }

    // ---------------------------------------------------------------------------------------------
    // Create

    /// Create (born `Cold{empty}` keeping `window` from its first cut): `unbound` timer, then the head, then the name,
    /// then a re-read of the head. Storage refuses a window of zero or past 35 days before the head; the tier's cap is
    /// the caller's.
    pub async fn create(&self, name: &str, window: Duration) -> Result<Outcome> { self.create_as(name, window, None).await }

    /// [`CellLifecycle::create`] of the database `planned`, when the caller chose its id before acting (the adapter's
    /// lifecycle API records it under the request's retry key). A repeat with the same id finds the head and the name
    /// its earlier attempt made and finishes that attempt, rather than make another database. A planned head its
    /// `unbound` timer already ended refuses [`PLANNED_ENDED`]: that attempt made nothing, and a new id may be planned.
    pub async fn create_as(&self, name: &str, window: Duration, planned: Option<Db>) -> Result<Outcome> {
        rtdb_lineage::validate_deployment_name(name)?;
        let db = planned.unwrap_or_else(|| Db(uuid::Uuid::new_v4()));
        if planned.is_some() && let Some(done) = self.planned_done(name, db).await? { return Ok(done); }
        // Step 1: a creator that crashes after step 2 leaves one unbound head, which this timer ends.
        let timer = self.timer(DueKind::Unbound, db, self.options.timing.bind);
        self.arm(&timer, Some(name)).await?;
        // Step 2: the decision. A fresh `DbId` cannot meet another database; a planned one meets only its own attempt.
        let created = match self.head(db).await? {
            Some(existing) => unended(name, existing)?,
            None => {
                let root = self.storage.empty_root(db, window).await?;
                match self.own.create(db_id(db), root).await {
                    Ok(created) => created,
                    Err(LogError::Exists) => unended(name, self.head(db).await?.ok_or_else(|| unknown(name))?)?,
                    Err(error) => return Err(log_error(error)),
                }
            }
        };
        // Step 3: a taken name refuses here, after nothing visible happened; the timer ends the head.
        self.bind(name, db).await?;
        // Step 4: the timer may have ended the head between 2 and 3; never report success on an ended database.
        if self.head(db).await?.is_none_or(|head| head.version != created.version) {
            self.unbind(name, db).await?;
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}: the new database ended before its name bound; retry")));
        }
        self.clear(&timer).await;
        Ok(Outcome::Created { db })
    }

    /// A planned create's or fork's earlier attempt that finished: `Created` when `name` binds `db` already.
    async fn planned_done(&self, name: &str, db: Db) -> Result<Option<Outcome>> {
        Ok(match self.registers.name(&self.options.pool, name).await? {
            Some(observed) if observed.value.serving() == Some(db) => Some(Outcome::Created { db }),
            _ => None,
        })
    }

    /// An `unbound` or `fork` timer fired: if no name binds `db`, end its head. Never ends a bound database.
    pub async fn end_unbound(&self, db: Db, name: Option<&str>) -> Result<Outcome> {
        if let Some(name) = name
            && let Some(observed) = self.registers.name(&self.options.pool, name).await?
            && observed.value.serving() == Some(db)
        {
            return Ok(Outcome::Done);
        }
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        match self.head(db).await? {
            Some(Versioned { version, head: Head::Cold { root, .. } }) => {
                match self.own.seal(db_id(db), version, Next::End { root: Some(root), successor: None, lost: false, evidence: None, durable: None }).await {
                    // Ended here: an abandoned create or fork is disposed of like any dropped database.
                    Ok(_) => self.arm(&disposal_marker(&self.options.pool, db), None).await?,
                    Err(LogError::Ended | LogError::Moved { .. }) => {}
                    Err(error) => return Err(log_error(error)),
                }
                Ok(Outcome::Gone)
            }
            // A repeat after a seal whose marker failed: arm it now (create-only).
            Some(Versioned { head: Head::End { successor: None, lost: false, .. }, .. }) => {
                self.arm(&disposal_marker(&self.options.pool, db), None).await?;
                Ok(Outcome::Done)
            }
            // Never created, already ended, or awake (so it was bound once and woken): nothing to undo.
            _ => Ok(Outcome::Done),
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Wake, failover

    /// Wake (`Cold → Hot{me}`), or, with `failover`, take over from a writer silent for `q` (`Hot → Hot{me}`).
    ///
    /// The `awake` timer is created before the CAS (timer before decision): if this node dies after winning, the timer
    /// finds the database `Hot` with a silent writer and fails it over. A losing CAS leaves only that timer, which
    /// finds another writer or a parked head and settles.
    pub async fn wake(&self, db: Db, failover: bool) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.wake_locked(db, failover).await
    }

    async fn wake_locked(&self, db: Db, failover: bool) -> Result<Outcome> {
        if let Some(writer) = self.writer(db) {
            if !(failover && writer.withdrawn()) {
                return Ok(Outcome::Writing { db });
            }
            // A takeover or the `awake` timer finds a writer storage withdrew on its own (an adapter handoff whose
            // successor never sealed): drop it, and seal the head onward like any `Hot{me}` with no writer here.
            self.drop_writer(db).await;
        }
        for _ in 0..4 {
            let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
            match &current.head {
                Head::End { successor: Some((pool, _)), lost: false, .. } => return Ok(Outcome::Elsewhere { pool: pool_of(pool) }),
                // Dropped, or a declared loss, whose successor is a new database of this pool that the name binds.
                Head::End { .. } => return Ok(Outcome::Gone),
                Head::Hot { writer, .. } if *writer != self.options.me && !failover => return Ok(Outcome::Redirect { writer: *writer }),
                _ => {}
            }
            if let Head::Cold { root, .. } = &current.head
                && !self.storage.may_serve(db, root).await?
            {
                return Err(loss_undeclared(db));
            }
            match self.seal_me(db, &current).await? {
                Ok(won) => return self.install(db, won, current.head).await,
                // Another waker won, or the head moved: look again.
                Err(LogError::Moved { .. }) => continue,
                // The writer is alive (S1): keepers refuse the fence. Send the request to it.
                Err(LogError::NotWriter | LogError::NotSilent { .. } | LogError::Fenced) => match current.head {
                    Head::Hot { writer, .. } => return Ok(Outcome::Redirect { writer }),
                    _ => continue,
                },
                Err(LogError::Ended) => continue,
                Err(error) => return Err(log_error(error)),
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/wake-contended", format!("{db}'s head kept moving; retry")))
    }

    /// The timers that cover a seal of `current` to `Hot{me}`, then that seal: the CAS on `current.version`.
    ///
    /// Timers before decision. A seal over a `Hot` head (a failover, a takeover, a handoff seal, a self-seal) fences
    /// its segment: the `orphan` timer carries the segment's members, so if this node dies between its fence and its
    /// CAS, the timer fences the segment again and a head that still names it fails over. The `awake` timer covers the
    /// writer the CAS installs: if this node dies after winning, it finds the database `Hot` with a silent writer and
    /// fails it over. A losing CAS leaves only these timers, which find another writer or a parked head and settle.
    async fn seal_me(&self, db: Db, current: &Versioned) -> Result<std::result::Result<Versioned, LogError>> {
        if let Head::Hot { genesis, .. } = &current.head {
            let orphan = orphan_marker(&self.options.pool, genesis, now_ms(), self.options.timing.awake);
            self.registers.arm_segment(&orphan, self.options.node.as_str(), &segment_subject(db, genesis)).await?;
        }
        let awake = awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake);
        self.arm(&awake, None).await?;
        // The log checks a `Cold` head's checkpoint against the root bytes it names before it seals `Hot` over it, and
        // the parking node, which alone cached them, may be gone.
        if let (Head::Cold { .. }, Some(roots)) = (&current.head, self.logs.parent_roots()) {
            roots.remember(self.own.db_ref(db_id(db)), &current.head, self.own.verifier());
        }
        Ok(self.own.seal(db_id(db), current.version, Next::Hot { writer: self.options.me, checkpoint: None }).await)
    }

    /// After winning: install the writer, then re-arm every obligation the fold holds (the crash cover for an
    /// obligation whose commit-time timer was lost), and only then serve. A failed install or arm leaves the head
    /// `Hot{me}` with no writer, which the next request self-seals, or the `awake` timer fails over.
    async fn install(&self, db: Db, won: Versioned, previous: Head) -> Result<Outcome> {
        let Head::Hot { .. } = won.head else {
            return Err(Anomaly::fault("rtdb.multi/wake", "A wake installed a head that is not Hot"));
        };
        let version = won.version;
        let writer = self.storage.open_writer(db, Arc::clone(&self.own), won, previous).await?;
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
    // Self-seal (keeper loss)

    /// Self-seal (SPEC r4 §3.3, keeper loss; storage's `MultiDatabase::needs_reseal`): when a member fenced this node's
    /// segment of `db` (a failed fencer's partial fence, an append refused `Fenced`) or was lost, the writer seals onto
    /// fresh members with itself as writer and keeps serving:
    /// 1. withdraw the writer of the old segment;
    /// 2. `Won::reseal(log, store, db)`: fence the segment as its writer, recover, and CAS `Hot{S, me} → Hot{S′, me}`;
    /// 3. open a fresh writer on the returned `Won` (`open_writer`), and re-arm what its fold owes.
    ///
    /// Checked on every writer tick and after an append error. Returns whether it resealed. A failure after step 1
    /// leaves the head `Hot{me}` with no writer here, which the next request self-seals through a wake, or the `awake`
    /// timer fails over.
    pub async fn reseal(&self, db: Db) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.reseal_locked(db).await
    }

    /// [`Self::reseal`], calling `reopening` under the turn once it will reseal a writer it keeps here, and holding what
    /// that returns until the reseal ends: the agent's reopen of the database's serving attachment.
    pub async fn reseal_reopening<G>(&self, db: Db, reopening: impl FnOnce() -> G) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let _reopen = self.writer(db).is_some_and(|writer| writer.needs_reseal() && !writer.withdrawn()).then(reopening);
        self.reseal_locked(db).await
    }

    async fn reseal_locked(&self, db: Db) -> Result<bool> {
        let Some(writer) = self.writer(db) else { return Ok(false) };
        if !writer.needs_reseal() { return Ok(false); }
        // Storage withdrew this writer on its own (an adapter handoff) and its segment is fenced: resealing would take
        // the head back from under the successor's seal. Drop it instead; if the successor never seals, the
        // `awake` timer seals the head onward ([`CellLifecycle::wake`] with `failover`).
        if writer.withdrawn() {
            self.drop_writer(db).await;
            return Ok(false);
        }
        // Timer before decision: the reseal's CAS installs a segment of this node.
        let awake = awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake);
        self.arm(&awake, None).await?;
        self.drop_writer(db).await;
        let (version, writer) = self.storage.reseal_writer(db, Arc::clone(&self.own)).await?;
        self.adopt_writer(db, version, writer).await?;
        Ok(true)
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
        match self.park_locked(db).await {
            Ok(_) => {}
            // The segment is fenced with a timed write that has no terminal record: only a writer can append it, so
            // seal onto a new segment of this node (`Hot → Hot{me}`) instead of retrying the park.
            Err(error) if error.code == "rtdb/park-unsettled" => {
                self.wake_locked(db, true).await?;
                return Err(error);
            }
            // The segment expired under the park, which appended nothing of the refused batch and released the
            // writer: seal onto a fresh segment of this node and park from there, once.
            Err(error) if error.code == rtdb_log::SEGMENT_EXPIRED => {
                self.wake_locked(db, true).await?;
                self.park_locked(db).await?;
            }
            Err(error) => return Err(error),
        }
        // Hygiene: the awake timers of this wake. A crash leaves them; they find `Cold` and clear.
        for marker in self.registers.markers_of(&self.options.pool, &db.to_string()).await.unwrap_or_default() {
            if marker.kind == DueKind::Awake { self.clear(&marker).await; }
        }
        Ok(Outcome::Done)
    }

    /// Park under the turn: the parked head, or an error with the writer dropped (its segment is fenced, so the head
    /// stays `Hot{me}` and the next request or the `awake` timer seals it onward). Once the `Cold` head is confirmed,
    /// the parker drops the segment the `Hot` head named ([`CellLifecycle::drop_parked_segment`]).
    async fn park_locked(&self, db: Db) -> Result<Versioned> {
        let Some(writer) = self.writer(db) else {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/park", format!("{db}: this node does not write it")));
        };
        // The segment this park leaves behind: the one the `Hot{me}` head names as the park begins.
        let segment = match self.own.head(db_id(db)).await {
            Ok(Versioned { head: Head::Hot { writer: key, genesis, .. }, .. }) if key == self.options.me => Some(SegmentRef::new(genesis)),
            _ => None,
        };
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
    async fn drop_parked_segment(&self, segment: &SegmentRef, parked: &Versioned) -> Result<()> {
        let Head::Cold { .. } = &parked.head else { return Ok(()) };
        let coverage = parked.head.checkpoint()
            .ok_or_else(|| Anomaly::fault("rtdb.multi/park-unchecked", "A park from a Hot head carries no checkpoint"))?;
        self.own.drop_segment(segment, coverage).await.map_err(log_error)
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

    /// Planned move, the old writer's half: storage's `MultiDatabase::fence_for_move` stops and drains, fences this
    /// writer's own segment (the writer may fence it at any time, S1) and withdraws; then the writer closes. The head
    /// stays `Hot{me}` over a fenced segment. A seal installs only the sealer's own key (`Next::Hot{writer}` must be
    /// the caller's), so `to` performs the CAS itself: the caller sends it the `Takeover` peer request, and `to` seals
    /// `Hot{itself}` ([`CellLifecycle::wake`] with `failover`; keepers let anyone fence a fenced segment, so it need
    /// not wait out `q`). If that never comes, the `awake` timer fails the database over to a ranked node.
    pub async fn move_writer(&self, db: Db, to: WriterKey) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(writer) = self.writer(db) else { return Ok(Outcome::Done) };
        let fenced = match writer.fence_for_move().await {
            Ok(_) => Ok(()),
            // Storage withdrew already (an append failed): fence through the head, if it still names this node.
            Err(error) => match self.head(db).await? {
                Some(Versioned { head, .. }) if matches!(head, Head::Hot { writer, .. } if writer == self.options.me) => {
                    let segment = head.segment().expect("a Hot head names a segment");
                    self.own.fence(&segment).await.map(drop).map_err(|fenced| {
                        tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code, "fence_for_move failed; fenced through the head");
                        log_error(fenced)
                    })
                }
                // The head moved away already: nothing of this node's is left to fence.
                _ => Ok(()),
            },
        };
        self.drop_writer(db).await;
        fenced?;
        Ok(Outcome::Redirect { writer: to })
    }

    /// An adapter handoff, the successor's half (storage's `MultiDatabase::adapter_handoff` is the old writer's): the
    /// old writer replied `last_writer` and epoch `handed + 1`, then withdrew; this node takes that epoch by sealing
    /// `Hot{me}` with `handed` as the expected version, so no other seal lands between the handoff and this one.
    ///
    /// The planned move's takeover, with the version pinned: the head is read and checked ([`checked`],
    /// `rtdb_db::checked_head`) first, and the seal goes ahead only if it is still the handed-off `Hot{last_writer}` at
    /// `handed`. The same timers as a takeover cover it (`CellLifecycle::seal_me`). On winning, the writer opens on
    /// the `Won` this CAS returned (`CellLifecycle::install`, storage's `Won::failover` and `open_writer`, which reads
    /// the head again and appends nothing unless it names that segment at that version).
    ///
    /// A head that moved (another handoff seal, a failover, a park), and a seal that lost its CAS or that the keepers refused,
    /// are not retried as a handoff seal: the head is read again and the request follows it as an ordinary wake does
    /// (`Redirect` to its writer, a wake of a parked head, `Gone`, `Elsewhere`). If this node dies before its seal, the
    /// head still names the old writer, and the old writer's `awake` timer seals it onward.
    pub async fn seal_handoff(&self, db: Db, handed: HeadVersion, last_writer: WriterKey) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        if self.held.lock().contains_key(&db) {
            return Ok(Outcome::Writing { db });
        }
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
        let handed_off = current.version == handed && matches!(&current.head, Head::Hot { writer, .. } if *writer == last_writer);
        if !handed_off {
            return self.wake_locked(db, false).await;
        }
        match self.seal_me(db, &current).await? {
            Ok(won) => self.install(db, won, current.head).await,
            // Someone else's CAS won, or the old writer's segment is not fenced and its keepers still hear it.
            Err(LogError::Moved { .. } | LogError::Ended | LogError::NotWriter | LogError::NotSilent { .. } | LogError::Fenced) => {
                self.wake_locked(db, false).await
            }
            Err(error) => Err(log_error(error)),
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
        match self.head(db).await? {
            // No head: nothing a checked `End` backs, so nothing to dispose. The runner clears the marker.
            None => return Ok(Outcome::Done),
            Some(Versioned { head: Head::End { .. }, .. }) => {}
            Some(Versioned { head: Head::Hot { writer, .. }, .. }) => {
                if writer != self.options.me { return Ok(Outcome::Redirect { writer }); }
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Every `End`'s basis is a checkpoint (IDEAL §0.2), so a `Hot` head ends from a root exact at its
                // recovered end: park first (storage's `park_cold` and `seal_parked`), then end the parked head with
                // that root, as a pool move does.
                let parked = self.park_locked(db).await?;
                let Head::Cold { root, .. } = parked.head else {
                    return Err(Anomaly::fault("rtdb.multi/drop", "A park installed a head that is not Cold"));
                };
                ended(self.own.seal(db_id(db), parked.version, Next::End { root: Some(root), successor: None, lost: false, evidence: None, durable: None }).await)?;
            }
            Some(Versioned { version, head: Head::Cold { root, .. } }) => {
                // A backstop before the decision: a parked database has no `awake` marker (the park cleared them), so
                // nothing would read the `End` if this crashed between the seal and the disposal marker below and the
                // drop were never retried. An `awake` marker on a `Cold` head settles without waking it, and on the
                // `End` runs the disposal backstop (`Runner::backstop_disposal`). If the drop never seals and the
                // database is woken later, it is one more cover of that writer, under the wake's own window key.
                self.arm(&awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake), None).await?;
                ended(self.own.seal(db_id(db), version, Next::End { root: Some(root), successor: None, lost: false, evidence: None, durable: None }).await)?;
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
        let successor = Some((pool_id(to)?, db_id(db)));
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
        match current.head {
            Head::End { successor: Some((pool, _)), lost: false, .. } => return Ok(Outcome::Elsewhere { pool: pool_of(&pool) }),
            Head::End { .. } => return Ok(Outcome::Gone),
            Head::Hot { writer, .. } if writer != self.options.me => return Ok(Outcome::Redirect { writer }),
            Head::Hot { .. } => {
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Park first (storage's park_cold and seal_parked: a root exact at the recovered end), then end the
                // parked head with that root: one more CAS, on the same path as a cold database's move.
                let parked = self.park_locked(db).await?;
                let Head::Cold { root, .. } = parked.head else {
                    return Err(Anomaly::fault("rtdb.multi/move", "A park installed a head that is not Cold"));
                };
                ended(self.own.seal(db_id(db), parked.version, Next::End { root: Some(root), successor: successor.clone(), lost: false, evidence: None, durable: None }).await)?;
            }
            Head::Cold { root, .. } => {
                ended(self.own.seal(db_id(db), current.version, Next::End { root: Some(root), successor: successor.clone(), lost: false, evidence: None, durable: None }).await)?;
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
        let from_log = self.logs.of(from)?;
        let old = from_log.head(db_id(db)).await.map_err(log_error)?;
        checked(from_log.as_ref(), db_id(db), &old.head)?;
        let Head::End { end, root: Some(root), chain, basis, successor: Some((pool, successor)), lost: false, last_masking } = old.head else {
            return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} has not been moved out of {from}")));
        };
        if pool_of(&pool) != self.options.pool || successor != db_id(db) {
            return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} moved to {pool}, not to {}", self.options.pool)));
        }
        // Timers before the decision: what the database owes was armed in `A`, whose runners settle a sweep or pin
        // expiry on its `End` without acting, so it is owed here, at the time it was due.
        for marker in self.registers.markers_of(from, &db.to_string()).await? {
            if !matches!(marker.kind, DueKind::Sweep | DueKind::PinExpiry | DueKind::Erasure | DueKind::Collect) { continue; }
            let name = self.registers.marker_name(&marker).await?;
            self.arm(&DueMarker { pool: self.options.pool.clone(), ..marker }, name.as_deref()).await?;
        }
        match self.own.adopt(db_id(db), root, end, chain, basis, last_masking, old.version).await {
            Ok(_) | Err(LogError::Exists) => {}
            Err(error) => return Err(log_error(error)),
        }
        self.bind(name, db).await?;
        Ok(Outcome::Done)
    }

    /// Pool move, in `A` (step 6, hygiene, after the control plane moved the route): `Bound{db} → Moved{B}`.
    pub async fn mark_moved(&self, name: &str, to: &Pool) -> Result<Outcome> {
        if let Some(observed) = self.registers.name(&self.options.pool, name).await?
            && matches!(observed.value, NameRecord::Bound { .. })
        {
            self.registers.put_name(&self.options.pool, name, Some(&observed), &NameRecord::Moved { pool: to.clone() }).await?;
        }
        Ok(Outcome::Done)
    }

    // ---------------------------------------------------------------------------------------------
    // Fork

    /// Fork `parent → child` at `as_of_micros`, or at the head: `fork` timer, then storage's edge and root (which wakes
    /// or flushes the parent when the cut is above its newest root, §9 Q15), then `Cold{ForkRoot}`, then the name,
    /// then the edge closes.
    /// The child is born keeping `window` resolved over the parent's.
    pub async fn fork(&self, parent: &str, child: &str, as_of_micros: Option<i64>, window: ChildWindow) -> Result<Outcome> {
        self.fork_as(parent, child, ForkAt::as_of(as_of_micros), window, None).await
    }

    async fn fork_root(&self, parent_db: Db, db: Db, from: ForkAt, window: ChildWindow) -> Result<ForkPoint> {
        let writer = self.writer(parent_db).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork", "The parent's writer is not here"))?;
        writer.fork_root(db, from, window).await
    }

    /// [`CellLifecycle::fork`] to the child database `planned`, when the caller chose its id before acting, as
    /// [`CellLifecycle::create_as`]: a repeat finds the child its earlier attempt made and binds it, rather than fork
    /// again.
    pub async fn fork_as(&self, parent: &str, child: &str, from: ForkAt, window: ChildWindow, planned: Option<Db>) -> Result<Outcome> {
        rtdb_lineage::validate_deployment_name(child)?;
        // The depth limit is storage's: `fork_cold` refuses `rtdb/fork-depth` when the child would exceed it.
        let (parent_db, _) = match self.bound(parent).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        let db = planned.unwrap_or_else(|| Db(uuid::Uuid::new_v4()));
        if planned.is_some() && let Some(done) = self.planned_done(child, db).await? { return Ok(done); }
        // Step 1: an abandoned fork ends by this timer, and its edge closes by the second.
        let timer = self.timer(DueKind::Fork, db, self.options.timing.bind);
        self.arm(&timer, Some(child)).await?;
        let edge = self.timer(DueKind::ForkEdge, db, self.options.timing.bind);
        self.arm(&edge, Some(&parent_db.to_string())).await?;
        // A planned child whose head an earlier attempt created: only its name is left (steps 5 and 6). Its edge closes
        // by the `fork_edge` timer that attempt armed.
        if planned.is_some() && let Some(existing) = self.head(db).await? {
            let existing = unended(child, existing)?;
            self.bind(child, db).await?;
            if self.head(db).await?.is_none_or(|head| head.version != existing.version) {
                self.unbind(child, db).await?;
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{child}: the fork ended before its name bound; retry")));
            }
            self.clear(&timer).await;
            return Ok(Outcome::Created { db });
        }
        // Steps 2 to 4: the edge before the root, the root reaching the cut. The child's basis names the parent's parked
        // root, or the root an awake parent's head continues, whose writer keeps writing while it flushes the root the
        // child inherits.
        let point = {
            let turn = self.turn(parent_db);
            let _turn = turn.lock().await;
            let Some(current) = self.head(parent_db).await? else { return Err(unknown(parent)) };
            match current.head {
                Head::End { .. } => return Ok(Outcome::Gone),
                Head::Hot { writer, .. } if writer != self.options.me => return Ok(Outcome::Redirect { writer }),
                Head::Hot { .. } => {
                    if !self.held.lock().contains_key(&parent_db) { self.wake_locked(parent_db, false).await?; }
                    // Logkeeper refuses a segment's appends once it is `D_SEG` old, before the writer tick rolls it:
                    // roll first, and once more from a fresh segment of this node if it expired under the fork.
                    self.reseal_locked(parent_db).await?;
                    match self.fork_root(parent_db, db, from, window).await {
                        Err(error) if error.code == rtdb_log::SEGMENT_EXPIRED => {
                            self.drop_writer(parent_db).await;
                            self.wake_locked(parent_db, true).await?;
                            self.fork_root(parent_db, db, from, window).await?
                        }
                        point => point?,
                    }
                }
                Head::Cold { .. } => self.storage.cold_fork_root(parent_db, db, from, window).await?,
            }
        };
        // Step 5: the child's head. On any refusal from here the edge is closed; the timer ends a head left unbound.
        let settled = self.settle_child(child, db, point).await;
        match self.storage.close_fork_edge(parent_db, db).await {
            Ok(()) => self.clear(&edge).await,
            Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A settled fork's edge stays open until its timer"),
        }
        settled?;
        self.clear(&timer).await;
        Ok(Outcome::Created { db })
    }

    /// Fork steps 5 and 6: the child's `Cold{ForkRoot}` head, adopted on the point's `RootBasis::Fork`, its name, and
    /// the adopt's head re-check.
    async fn settle_child(&self, child: &str, db: Db, point: ForkPoint) -> Result<()> {
        let created = rtdb_db::adopt_child(self.own.as_ref(), db_id(db), point.fork_root, point.basis).await.map_err(log_error)?;
        self.bind(child, db).await?;
        if self.head(db).await?.is_none_or(|head| head.version != created.version) {
            self.unbind(child, db).await?;
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{child}: the fork ended before its name bound; retry")));
        }
        Ok(())
    }

    // ---------------------------------------------------------------------------------------------
    // Restore

    /// Restore in place to `as_of_micros` (SPEC r4 §3.3). With `keep_as`, the head is first forked to a database
    /// bound to `keep_as` in the same request; a taken name refuses before the restore begins. Hot: an append of
    /// `Restored` under the writer, no seal. Cold: one CAS to a catalog-only root.
    /// Answers the outcome, the kept fork, and the restore's marker (`None` when the restore changed nothing).
    pub async fn restore(&self, name: &str, as_of_micros: i64, keep_as: Option<&str>) -> Result<(Outcome, Option<Db>, Option<RestoreMark>)> {
        self.restore_as(name, as_of_micros, keep_as, None).await
    }

    /// [`CellLifecycle::restore`] whose kept fork is the database `kept`, when the caller chose its id before acting
    /// ([`CellLifecycle::fork_as`]). A repeat finds the kept fork bound and the restore landed (the writer's
    /// `restore_to` is idempotent at the same time), and answers the same marker.
    pub async fn restore_as(&self, name: &str, as_of_micros: i64, keep_as: Option<&str>, kept: Option<Db>) -> Result<(Outcome, Option<Db>, Option<RestoreMark>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None, None)),
        };
        // Step 0: keep the undone head as a fork, name included.
        let kept = match keep_as {
            // The kept fork's route carries the restored name's tier (the control process writes it so), and its window
            // is the restored name's, capped by that tier.
            Some(keep_as) => {
                let window = ChildWindow { asked: None, cap: self.tier(name).await?.max_history_window() };
                match self.fork_as(name, keep_as, ForkAt::Head, window, kept).await? {
                    Outcome::Created { db } => Some(db),
                    other => return Ok((other, None, None)),
                }
            }
            None => None,
        };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(name)) };
        let mark = match current.head {
            Head::End { .. } => return Ok((Outcome::Gone, kept, None)),
            Head::Hot { writer, .. } if writer != self.options.me => return Ok((Outcome::Redirect { writer }, kept, None)),
            Head::Hot { .. } => {
                if !self.held.lock().contains_key(&db) { self.wake_locked(db, false).await?; }
                let writer = self.writer(db).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/restore", "The writer is not here"))?;
                writer.restore_to(as_of_micros).await?
            }
            // One CAS to a catalog-only root, done by storage on an opened database with no writer (step 1c).
            Head::Cold { .. } => self.storage.cold_restore(db, Arc::clone(&self.own), as_of_micros).await?,
        };
        Ok((Outcome::Done, kept, mark))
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

    /// The tier `name`'s route names, read from the register (not a cache: a downgrade must bind the next window). A
    /// name with no route reads as `Standard`: the control process routes every name before its create or fork, and
    /// routes are inert (T9), so this only bounds what an operator may ask.
    pub async fn tier(&self, name: &str) -> Result<Tier> {
        Ok(self.registers.route(&self.options.cell, name).await?.map_or_else(Tier::default, |route| route.value.tier))
    }

    /// Create with a history window: `window`, or the route's tier's default, checked against the tier before anything
    /// is written. The database is born keeping it from its first record ([`CellLifecycle::create`]): a create either
    /// exists with its window or does not exist.
    pub async fn create_windowed(&self, name: &str, window: Option<Duration>) -> Result<Outcome> {
        self.create_windowed_as(name, window, None).await
    }

    /// [`CellLifecycle::create_windowed`] of the database `planned` ([`CellLifecycle::create_as`]).
    pub async fn create_windowed_as(&self, name: &str, window: Option<Duration>, planned: Option<Db>) -> Result<Outcome> {
        let window = create_window(self.tier(name).await?, window)?;
        self.create_as(name, window, planned).await
    }

    /// Fork with a history window: `window`, checked against the child's tier first, else the parent's window at the
    /// fork point; either way at most the child's tier's cap. The child is born keeping it ([`ChildWindow`]): a fork
    /// either exists with its window or does not exist.
    pub async fn fork_windowed(&self, parent: &str, child: &str, as_of_micros: Option<i64>, window: Option<Duration>) -> Result<Outcome> {
        self.fork_windowed_as(parent, child, ForkAt::as_of(as_of_micros), window, None).await
    }

    /// [`CellLifecycle::fork_windowed`] to the child database `planned` ([`CellLifecycle::fork_as`]).
    pub async fn fork_windowed_as(&self, parent: &str, child: &str, from: ForkAt, window: Option<Duration>, planned: Option<Db>) -> Result<Outcome> {
        let tier = self.tier(child).await?;
        if let Some(window) = window { check_window(tier, window)?; }
        self.fork_as(parent, child, from, ChildWindow { asked: window, cap: tier.max_history_window() }, planned).await
    }

    /// The system time of `parent`'s cut at `position`, which a fork there read: its last batch at or below `position`,
    /// `None` at position zero. A batch at or below a fork's position stays, so a retry re-driven after the parent moved
    /// on reads the same time.
    pub async fn cut_time(&self, parent: &str, position: u64) -> Result<Option<i64>> {
        if position == 0 { return Ok(None); }
        let unreadable = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/cut-time", format!("{parent}'s cut at {position} is not readable here; retry"));
        let Ok((db, _)) = self.bound(parent).await? else { return Err(unreadable()) };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(parent)) };
        match current.head {
            Head::Hot { writer, .. } if writer == self.options.me => {
                if !self.held.lock().contains_key(&db) { self.wake_locked(db, false).await?; }
                self.writer(db).ok_or_else(unreadable)?.cut_time(position).await
            }
            Head::Cold { .. } => self.storage.cold_cut_time(db, position).await,
            Head::Hot { .. } | Head::End { .. } => Err(unreadable()),
        }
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
        let genesis = match current.head {
            Head::Hot { genesis, .. } => genesis,
            Head::End { successor: Some((_, named)), lost: true, .. } if named == db_id(successor) => return self.prepared(successor).await,
            // Parked: nothing of its keeper state can be lost. A retry after a refused declaration whose failover the
            // database has since parked lands here too.
            Head::Cold { .. } => return Err(not_lost(name, db)),
            Head::End { .. } => return Err(not_hot(name)),
        };
        // A retry after a refused declaration: the head names a segment that continues, by a quorum's fence, the one
        // the evidence names. No `D′`.
        if sealed_by_quorum(&genesis.predecessor, &evidence.keepers) {
            return Err(not_lost(name, db));
        }
        // What survives the lost database is its newest checkpoint, else its birth basis (Logkeeper's ruling 5); a
        // successor continues it from either.
        let Some(durable) = self.storage.durable(db).await? else {
            let lost = Next::End { root: None, successor: None, lost: true, evidence: Some(log_evidence(evidence)), durable: None };
            return match self.own.seal(db_id(db), current.version, lost).await {
                Ok(_) => {
                    self.drop_writer(db).await;
                    Ok((Outcome::Gone, None))
                }
                Err(LogError::NotLost) => {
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
                match point.basis {
                    RootBasis::Empty => self.own.create(db_id(successor), point.fork_root).await.map(drop).map_err(log_error)?,
                    basis => rtdb_db::adopt_child(self.own.as_ref(), db_id(successor), point.fork_root, basis).await.map(drop).map_err(log_error)?,
                }
            }
            Some(Versioned { head: Head::Cold { .. }, .. }) => {}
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
        let (segment, genesis) = match current.head {
            Head::Hot { segment, genesis, .. } => (segment, genesis),
            Head::End { successor: Some((_, named)), lost: true, .. } if named == db_id(successor) => {
                self.registers.put_name(&self.options.pool, name, Some(&observed), &NameRecord::bound(successor)).await?;
                return Ok(Outcome::Created { db: successor });
            }
            Head::Cold { .. } => return Err(not_lost(name, db)),
            Head::End { .. } => return Err(not_hot(name)),
        };
        if sealed_by_quorum(&genesis.predecessor, &evidence.keepers) {
            self.abandon_successor(name, successor).await;
            return Err(not_lost(name, db));
        }
        if !matches!(self.head(successor).await?, Some(Versioned { head: Head::Cold { .. }, .. })) {
            self.clear_fork_timer(successor).await;
            return Err(successor_ended(successor));
        }
        let durable = self.storage.durable(db).await?
            .ok_or_else(|| Anomaly::fault("rtdb.multi/loss-durable", format!("{name} has a loss successor but no durable point")))?;
        // The timer carries the segment's members: an r4 fence addresses the segment by its genesis.
        let fence = DueMarker::of_segment(self.options.pool.clone(), now_ms(), DueKind::Fence, segment.0);
        self.registers.arm_segment(&fence, self.options.node.as_str(), &segment_subject(db, &genesis)).await?;
        let lost = Next::End {
            root: Some(durable.root),
            successor: Some((pool_id(&self.options.pool)?, db_id(successor))),
            lost: true,
            evidence: Some(log_evidence(evidence)),
            durable: durable.point.checkpoint().cloned(),
        };
        match self.own.seal(db_id(db), current.version, lost).await {
            Ok(_) => {}
            // A quorum answered the fence: nothing was lost, and nothing was written. The segment is fenced.
            Err(LogError::NotLost) => {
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
        let observed = self.registers.name(&self.options.pool, name).await?;
        if observed.as_ref().and_then(|observed| observed.value.serving()) == Some(db) {
            self.registers.put_name(&self.options.pool, name, observed.as_ref(), &NameRecord::bound(successor)).await?;
        }
        self.clear_fork_timer(successor).await;
        Ok(Outcome::Created { db: successor })
    }

    /// Clears the `fork` timer [`CellLifecycle::prepare_loss`] armed for a loss successor, found by the successor's id:
    /// the declaration's two halves run in separate acts, so the half that settles it does not hold the marker.
    async fn clear_fork_timer(&self, successor: Db) {
        match self.registers.markers_of(&self.options.pool, &successor.to_string()).await {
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

fn check_loss_evidence(evidence: &LossEvidence) -> Result<()> {
    if evidence.is_complete() { return Ok(()); }
    Err(Anomaly::new(
        AnomalyCategory::Forbidden, "rtdb.multi/loss-unconfirmed",
        "A declared loss needs the operator's confirmation that at least two of the segment's keepers are terminated, \
         naming them, their instances and how the termination was established",
    ))
}

fn log_evidence(evidence: &LossEvidence) -> rtdb_logkeeper::log::LossEvidence {
    rtdb_logkeeper::log::LossEvidence {
        keepers: evidence.keepers.iter().copied().map(rtdb_logkeeper::log::KeeperId).collect(),
        statement: bytes::Bytes::from(evidence.statement.clone()),
    }
}

fn not_hot(name: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.multi/loss-not-hot", format!("{name} is not awake: an ended database has no keeper state to lose"))
}

/// The code of a loss whose prepared successor was ended before the seal: nothing was decided.
pub const LOSS_SUCCESSOR_ENDED: &str = "rtdb.multi/loss-successor-ended";

fn successor_ended(successor: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, LOSS_SUCCESSOR_ENDED,
        format!("The loss successor {successor} was ended before the loss was sealed; declare the loss again"))
}

/// The code of a declared loss whose segment a quorum still answers: nothing was lost, the name still binds the
/// database, and it failed over as a takeover does.
pub const NOT_LOST: &str = "rtdb.multi/not-lost";

fn not_lost(name: &str, db: Db) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict, NOT_LOST,
        format!("{name} ({db}) was not lost: its keepers' quorum is reachable, so the loss evidence was wrong. Nothing was \
                 declared, the name still binds the same database, and it failed over normally"),
    )
}

/// Whether `predecessor` is a segment sealed by a quorum's fence that at least two of `keepers` were members of: the
/// segment a loss declaration names was sealed onward, so it was not lost.
fn sealed_by_quorum(predecessor: &Predecessor, keepers: &[u128]) -> bool {
    let Predecessor::Segment { members, .. } = predecessor else { return false };
    let named: std::collections::BTreeSet<u128> =
        keepers.iter().copied().filter(|keeper| members.iter().any(|member| member.keeper.0 == *keeper)).collect();
    named.len() >= 2
}

/// The code of a planned create or fork whose earlier attempt's head its timer ended before the name bound: that
/// attempt made nothing, so the caller may plan another database.
pub const PLANNED_ENDED: &str = "rtdb.multi/planned-ended";

/// A planned database's head from an earlier attempt, unless its timer ended it.
fn unended(name: &str, existing: Versioned) -> Result<Versioned> {
    if matches!(existing.head, Head::End { .. }) {
        return Err(Anomaly::new(AnomalyCategory::Conflict, PLANNED_ENDED, format!("{name}: the planned database ended before its name bound")));
    }
    Ok(existing)
}

fn ended(sealed: std::result::Result<Versioned, LogError>) -> Result<()> {
    match sealed {
        Ok(_) | Err(LogError::Ended) => Ok(()),
        Err(error) => Err(log_error(error)),
    }
}

pub fn millis(duration: Duration) -> Millis { i64::try_from(duration.as_millis()).unwrap_or(i64::MAX) }

/// The code of a seal whose root and the recovered end disagree (`TailBeyondRoot`, `RootBeyondTail`): not a user error,
/// but a park to retry through storage, which folds the recovered tail into a new root and seals again.
pub const ROOT_UNSETTLED: &str = "rtdb.multi/root-unsettled";

pub use rtdb_db::FENCE_CERTIFICATE;

pub(crate) fn fence_refused() -> Anomaly {
    Anomaly::fault(FENCE_CERTIFICATE, "A head's root basis does not admit the end and chain it records")
}

/// [`rtdb_db::checked_head`] under `log`'s verifier, the cell CA's: every reader of a head, in the control plane and in
/// storage, checks it the same way.
pub fn checked(log: &dyn Log, db: DbId, head: &Head) -> Result<()> {
    rtdb_db::checked_head(log, db, head)
}

pub fn log_error(error: LogError) -> Anomaly {
    if let LogError::InvalidFence | LogError::InvalidBasis = &error {
        return fence_refused();
    }
    if let LogError::TailBeyondRoot { .. } | LogError::RootBeyondTail { .. } = &error {
        return Anomaly::new(AnomalyCategory::Busy, ROOT_UNSETTLED, format!("{error:?}; the park retries"));
    }
    let category = match &error {
        LogError::Moved { .. } | LogError::Exists | LogError::Gap { .. } | LogError::StaleRoot { .. } | LogError::NotFenced
        | LogError::Needed { .. } | LogError::NotLost => AnomalyCategory::Conflict,
        LogError::TailBeyondRoot { .. } | LogError::RootBeyondTail { .. } | LogError::Busy | LogError::Full => AnomalyCategory::Busy,
        LogError::NotFound | LogError::Ended | LogError::Trimmed { .. } | LogError::Punctured => AnomalyCategory::NotFound,
        LogError::NotWriter | LogError::NotSilent { .. } | LogError::NotInScope | LogError::Fenced | LogError::Expired => {
            AnomalyCategory::Forbidden
        }
        LogError::UnprovenLoss | LogError::TooLarge { .. } => AnomalyCategory::Incorrect,
        LogError::FormatUnsupported | LogError::Corrupted | LogError::ChainMismatch { .. } | LogError::InvalidFence
        | LogError::InvalidBasis | LogError::ForkParent => {
            AnomalyCategory::Fault
        }
        LogError::Unavailable | LogError::RootUnavailable => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log", format!("{error:?}"))
}

/// The bounds of a history window (O7): more than zero (storage reads zero as "the default"), at most
/// [`rtdb_db::MAX_HISTORY_WINDOW`] (35 days). A name's tier may cap it lower ([`check_window`]).
pub fn check_history_window(window: Duration) -> Result<()> {
    if window.is_zero() || window > rtdb_db::MAX_HISTORY_WINDOW {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", format!(
            "A database's history window is more than 0 and at most 35 days ({} s); {} s was asked",
            rtdb_db::MAX_HISTORY_WINDOW.as_secs(), window.as_secs(),
        )));
    }
    Ok(())
}

/// A history window within `tier`'s cap (O7): 1 day for `Free`, 35 days for `Standard`. Refused
/// `rtdb.multi/history-window`, by the control process and again by the node that applies it.
pub fn check_window(tier: Tier, window: Duration) -> Result<()> {
    check_history_window(window)?;
    let cap = tier.max_history_window();
    if window > cap {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", format!(
            "A {tier} database keeps at most {} s of history; {} s was asked", cap.as_secs(), window.as_secs(),
        )));
    }
    Ok(())
}

/// The window a new database is born with: `asked` (checked against `tier`), else the tier's default.
pub fn create_window(tier: Tier, asked: Option<Duration>) -> Result<Duration> {
    match asked {
        Some(window) => {
            check_window(tier, window)?;
            Ok(window)
        }
        None => Ok(tier.default_history_window()),
    }
}

/// The code a declared-loss successor answers until its parent's `End` names it as a lost successor.
pub const LOSS_UNDECLARED: &str = "rtdb.multi/loss-undeclared";

pub fn loss_undeclared(db: Db) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable, LOSS_UNDECLARED,
        format!("{db} succeeds a declared loss; it serves only once its parent's End names it as a lost successor"),
    )
}

fn not_writing() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, "The database woke but its writer is not here; retry")
}

fn unknown(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} does not exist"))
}

fn name_taken(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{name} is bound to another database"))
        .with_context("name", name.to_string().into())
}
