use std::{collections::BTreeMap, future::Future, ops::Bound::{Excluded, Unbounded}, sync::{Arc, Weak, atomic::{AtomicU64, Ordering}}, time::Duration};

use logkeeper_contract::{Head, HeadVersion, KeyDigest, Versioned};
use parking_lot::Mutex;
use rtdb_identity::Standing;
use rtdb_log::{PoolLog, log_error};
use rtdb_store::register::Db;
use {rtdb_value::{coord::DatabaseId, error::{Anomaly, Kind, Result, UnsupportedKind}}, rtdb_effects::Monotonic};
use crate::residency::ResidencyOverload;
use rtdb_database::attached::{LocalAttachments, AttachmentOpenPermit, AttachmentAt};
use rtdb_maintenance::jobs::{JobDispatcher, JobRoot};
use tokio::{sync::{Notify, watch::Receiver}, time::Instant};

#[cfg(test)]
use rtdb_value::timestamp::Timestamp;

use crate::{
    databases::WriterDatabases,
    decide::{self, Outcome, Place},
    due_queue::{DueKind, DueMarker},
    due_runner::{Deadlines, MIN_TICK},
    lifecycle::{
        acts::{Handed, LifecycleActs},
        seats::{Reopening, Rolled, SeatKind, Seats, ServingEnds, erase_only_refusal},
    },
    peer::{Verdict, catalog_name},
    seat::Seat,
};

use super::{
    AgentOptions,
    admission::{Activation, Admission, Admitted, Load, store_prefix},
    NodePresence,
};

pub(super) const JOB_RETRY_INTERVALS: u32 = 20;

/// What the serving region of a writer just seated here starts from.
struct ServingRegion {
    /// Where the seat's seal placed the writer.
    placement: AttachmentAt,
    /// The node's open slot the attachment holds.
    permit: AttachmentOpenPermit,
    feed_key: Vec<u8>,
    /// Fenced segments lie below the writer's (a roll, a failover or a move): its flush covers them at once.
    rolled: bool,
    /// A transient erase-only seat while suspended, with the refusal every other use answers.
    erase_only: Option<Anomaly>,
}

/// One attachment serving requests on this node.
struct Tenancy {
    serving: Arc<Seat>,
    /// A transient erase-only seat while suspended (Amendment 8), with the `rtdb/suspended` refusal every other use of
    /// it answers: never `NotHere`, so a caller retries for erasure.
    erase_only: Option<Anomaly>,
    usage: Usage,
    /// When the writer tick visits it next; kept in step with [`Tenancies::deadlines`].
    due: Option<Instant>,
    /// When its writer last reported progress.
    appended: Option<Instant>,
    jobs: JobPlan,
}

impl Tenancy {
    fn needs_reseal(&self) -> bool {
        self.erase_only.is_none() && self.serving.writer().status().needs_reseal
    }
}

#[derive(PartialEq, Eq)]
struct JobInputs {
    home: Option<JobRoot>,
    owners: Vec<JobRoot>,
    appended: Option<Instant>,
}

/// The inputs for which this seat has already published durable maintenance demand.
enum JobPlan {
    Deferred { recovering: bool },
    Reported(JobInputs),
}

impl JobPlan {
    fn wants_root(&self, wrote: bool) -> bool {
        !matches!(self, Self::Deferred { recovering: false }) || wrote
    }
}

/// The databases this node writes, and the writer tick's deadline for each: one value, so a tenancy and its deadline
/// come and go together.
#[derive(Default)]
struct Tenancies {
    held: BTreeMap<DatabaseId, Tenancy>,
    deadlines: Deadlines<DatabaseId>,
    requests: usize,
}

impl Tenancies {
    fn get(&self, db_id: &DatabaseId) -> Option<&Tenancy> { self.held.get(db_id) }
    fn get_mut(&mut self, db_id: &DatabaseId) -> Option<&mut Tenancy> { self.held.get_mut(db_id) }
    fn len(&self) -> usize { self.held.len() }

    fn after(&self, cursor: Option<DatabaseId>) -> impl Iterator<Item = (DatabaseId, &Tenancy)> {
        self.held.range((cursor.map_or(Unbounded, Excluded), Unbounded))
            .map(|(&id, tenancy)| (id, tenancy))
    }

    fn next_audit(&self, cursor: Option<DatabaseId>) -> Option<DatabaseId> {
        self.after(cursor).next().or_else(|| self.after(None).next()).map(|(id, _)| id)
    }

    /// Holds `tenancy` for `db_id`, replacing any it held, due for a visit at `first_visit`.
    fn insert(&mut self, db_id: DatabaseId, mut tenancy: Tenancy, first_visit: Instant) {
        self.remove(&db_id);
        tenancy.due = None;
        self.deadlines.schedule(db_id, &mut tenancy.due, first_visit);
        self.requests += tenancy.usage.requests();
        self.held.insert(db_id, tenancy);
    }

    fn remove(&mut self, db_id: &DatabaseId) -> Option<Tenancy> {
        let mut tenancy = self.held.remove(db_id)?;
        self.deadlines.unschedule(*db_id, &mut tenancy.due);
        self.requests -= tenancy.usage.requests();
        Some(tenancy)
    }

    /// Enters `db_id` for a use of `kind`: `None` when it is not held here (or is handed off or parking), and the
    /// suspended refusal when it is held only for erasure and `kind` is not an erase.
    fn enter(&mut self, db_id: DatabaseId, kind: WakeKind) -> Option<Result<Weak<Seat>>> {
        let tenancy = self.held.get_mut(&db_id)?;
        if let Some(suspended) = &tenancy.erase_only
            && !matches!(kind, WakeKind::Erasure)
        {
            return Some(Err(suspended.clone()));
        }
        if handed_off(&tenancy.serving) { return None; }
        let Usage::Serving(requests) = &mut tenancy.usage else { return None };
        *requests += 1;
        self.requests += 1;
        Some(Ok(Arc::downgrade(&tenancy.serving)))
    }

    fn leave(&mut self, db_id: DatabaseId, attachment: &Weak<Seat>, now: Instant) -> bool {
        let Some(tenancy) = self.held.get_mut(&db_id) else { return false; };
        if !attachment.ptr_eq(&Arc::downgrade(&tenancy.serving)) { return false; }
        let Usage::Serving(requests) = &mut tenancy.usage else { return false; };
        *requests -= 1;
        self.requests -= 1;
        // A failed append can leave no progress to wake the tick, even while another request still uses the seat.
        (*requests == 0 || tenancy.needs_reseal()) && self.deadlines.schedule(db_id, &mut tenancy.due, now)
    }

    fn record_progress(&mut self, db_id: DatabaseId, attachment: &Weak<Seat>, now: Instant, tick: Duration) -> bool {
        let Some(tenancy) = self.held.get_mut(&db_id).filter(|tenancy| attachment.ptr_eq(&Arc::downgrade(&tenancy.serving))) else {
            return false;
        };
        tenancy.appended = Some(now);
        self.schedule(db_id, now + tick)
    }

    /// Brings `db_id`'s next visit forward to `at`. Answers whether the tick must wake for it.
    fn schedule(&mut self, db_id: DatabaseId, at: Instant) -> bool {
        let Some(tenancy) = self.held.get_mut(&db_id) else { return false };
        self.deadlines.schedule(db_id, &mut tenancy.due, at)
    }

    /// The databases due by `now`, out of the queue until their visit schedules them again.
    fn take_due(&mut self, now: Instant) -> Vec<DatabaseId> {
        let due = self.deadlines.take_due(now);
        for db_id in &due {
            if let Some(tenancy) = self.held.get_mut(db_id) { tenancy.due = None; }
        }
        due
    }

    fn next_due(&self) -> Option<Instant> { self.deadlines.next() }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Usage {
    Serving(usize),
    Parking,
}

impl Usage {
    fn requests(self) -> usize {
        match self { Self::Serving(requests) => requests, Self::Parking => 0 }
    }
}

struct Parking { residency: Weak<Residency>, db_id: DatabaseId, attachment: Weak<Seat> }

impl Drop for Parking {
    fn drop(&mut self) {
        let Some(residency) = self.residency.upgrade() else { return };
        if let Some(tenancy) = residency.holdings.lock().get_mut(&self.db_id)
            && self.attachment.ptr_eq(&Arc::downgrade(&tenancy.serving)) && tenancy.usage == Usage::Parking
        {
            tenancy.usage = Usage::Serving(0);
        }
    }
}

/// Keeps a database in use until an admitted operation releases it.
pub struct InUse { residency: Weak<Residency>, db_id: DatabaseId, attachment: Weak<Seat> }

impl Drop for InUse {
    fn drop(&mut self) {
        let Some(residency) = self.residency.upgrade() else { return };
        if residency.holdings.lock().leave(self.db_id, &self.attachment, residency.monotonic.now().into_tokio()) {
            residency.rescheduled.notify_one();
        }
    }
}

/// The reason a client or peer asks this node to serve a database.
#[derive(Clone, Copy)]
pub enum WakeKind {
    Demand,
    Takeover,
    Erasure,
}

impl WakeKind {
    async fn activation(self, writer_silent: impl Future<Output = bool>) -> Activation {
        match self {
            Self::Takeover => Activation::Failover,
            Self::Demand | Self::Erasure => if writer_silent.await { Activation::Failover } else { Activation::Wake },
        }
    }
}

pub struct Residency {
    me: Weak<Residency>,
    monotonic: Arc<dyn Monotonic>,
    acts: Arc<LifecycleActs>,
    seats: Arc<Seats>,
    presence: Arc<NodePresence>,
    standing: Receiver<Standing>,
    databases: Arc<dyn WriterDatabases>,
    jobs: Arc<JobDispatcher>,
    attachments: Arc<dyn LocalAttachments>,
    holdings: Mutex<Tenancies>,
    /// This node's pool reads: the databases it follows to serve reads of databases it does not write.
    reads: crate::pool_reads::PoolReads,
    rescheduled: Notify,
    admission: Admission,
    cover_failures: AtomicU64,
    job_delay: Duration,
    tick: Duration,
}

/// The agent's answer to [`Seats`]' end of a serving region: the node stops answering for the database before its
/// writer shuts down.
pub(super) struct ServingEnd(pub(super) Weak<Residency>);

#[async_trait::async_trait]
impl ServingEnds for ServingEnd {
    async fn end(&self, db: Db) {
        if let Some(residency) = self.0.upgrade() {
            residency.end_serving(DatabaseId::from(db.0)).await;
        }
    }
}

impl Residency {
    pub(super) fn new(
        me: Weak<Self>, monotonic: Arc<dyn Monotonic>, acts: Arc<LifecycleActs>, seats: Arc<Seats>,
        presence: Arc<NodePresence>, standing: Receiver<Standing>, databases: Arc<dyn WriterDatabases>,
        jobs: Arc<JobDispatcher>, attachments: Arc<dyn LocalAttachments>,
        options: &AgentOptions,
    ) -> Self {
        let admission = Admission::new(options.admission, Arc::clone(&monotonic));
        let reads = crate::pool_reads::PoolReads::new(crate::pool_reads::PoolReadsParts {
            cell: seats.cell().clone(), pool: seats.pool().clone(), registers: seats.registers().clone(),
            log: seats.pool_log().clone(), opener: databases.opener().clone(), max_followed: options.admission.max_followed,
            // A node's route to home is attached once its process built it ([`PoolReads::attach_home`]): it dials as a member that
            // names no shard, which home serves the follower calls alone.
            home: None,
        });
        Self {
            me, monotonic, acts, seats, presence, standing, databases, jobs, attachments, reads,
            holdings: Default::default(),
            rescheduled: Notify::new(),
            admission,
            cover_failures: AtomicU64::new(0),
            job_delay: options.job_every,
            tick: options.reseal_every.max(MIN_TICK),
        }
    }

    pub fn acts(&self) -> &Arc<LifecycleActs> { &self.acts }
    pub fn seats(&self) -> &Arc<Seats> { &self.seats }
    fn log(&self) -> &PoolLog { self.seats.pool_log() }
    pub(super) fn standing(&self) -> Receiver<Standing> { self.standing.clone() }
    pub(super) fn holding_count(&self) -> usize { self.holdings.lock().len() }
    pub(super) fn utilization(&self) -> f64 {
        self.admission.utilization(self.load(), self.attachments.memory().limit_bytes() as u64)
            .max(self.attachments.open_utilization())
    }

    pub(super) fn next_audit(&self, cursor: Option<DatabaseId>) -> Option<DatabaseId> {
        self.holdings.lock().next_audit(cursor)
    }

    pub(super) fn held_page(&self, cursor: Option<DatabaseId>, limit: usize) -> Vec<(DatabaseId, u64)> {
        self.holdings.lock().after(cursor).take(limit)
            .map(|(id, tenancy)| (id, tenancy.serving.writer().status().unflushed_bytes))
            .collect()
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> { self.holdings.lock().next_due() }
    pub(super) async fn rescheduled(&self) { self.rescheduled.notified().await; }

    pub fn admission(&self) -> &Admission { &self.admission }
    pub fn cover_failures(&self) -> u64 { self.cover_failures.load(Ordering::Relaxed) }
    pub fn held_databases(&self) -> Vec<DatabaseId> { self.holdings.lock().held.keys().copied().collect() }

    /// Marks the database `db_id` in use for an operation, if this node writes it.
    /// A database storage's adapter handoff withdrew ([`handed_off`]) is not held: the request goes on to activation,
    /// which redirects it. A database held only for a transient erase while suspended answers `rtdb/suspended`.
    pub fn use_holding(&self, db_id: DatabaseId) -> Result<Option<InUse>> {
        self.use_holding_for(db_id, WakeKind::Demand)
    }

    pub(super) fn use_holding_for(&self, db_id: DatabaseId, kind: WakeKind) -> Result<Option<InUse>> {
        let Some(entered) = self.holdings.lock().enter(db_id, kind) else { return Ok(None) };
        Ok(Some(InUse { residency: self.me.clone(), db_id, attachment: entered? }))
    }

    /// This node's pool reads of databases it may not write.
    pub fn reads(&self) -> &crate::pool_reads::PoolReads { &self.reads }

    async fn tenant_access(&self, db: Db) -> Result<Option<rtdb_database::attached::TenantAccess>> {
        self.reads.tenant_access(db).await
    }

    /// Wakes `db_id` here for `kind`: node admission, then the seat (`LifecycleActs::wake`, whose seat report lands
    /// before it answers), then the serving region over the seated writer. The `Standing` the seat commits decides
    /// what it admits: a quarantined or ended database seats no writer, a suspended one only a transient erase-only
    /// seat.
    pub async fn wake(&self, db_id: DatabaseId, kind: WakeKind) -> Result<(Verdict, Option<InUse>)> {
        let db = Db(db_id.uuid());
        if matches!(kind, WakeKind::Demand | WakeKind::Erasure)
            && matches!(self.tenant_access(db).await?, Some(rtdb_database::attached::TenantAccess::Hidden))
        {
            return Ok((Verdict::Gone, None));
        }
        self.wake_admitted(db_id, kind).await
    }

    /// The wake of a database whose use the caller already admitted.
    async fn wake_admitted(&self, db_id: DatabaseId, kind: WakeKind) -> Result<(Verdict, Option<InUse>)> {
        let db = Db(db_id.uuid());
        if self.presence.is_draining() || !self.standing.borrow().may_hold() { return Ok((Verdict::Redirect { to: None }, None)); }
        if let Some(verdict) = self.held_verdict(db_id, kind).await { return verdict; }

        let activation = kind.activation(self.writer_silent(db)).await;
        let admitted = match self.admit(activation, db).await {
            Ok(admitted) => admitted,
            Err(cause) => return Ok((Verdict::Overloaded { dim: cause.dimension().into() }, None)),
        };
        let failover = matches!(activation, Activation::Failover);
        let seat = match kind {
            WakeKind::Erasure => SeatKind::Erasure,
            WakeKind::Demand | WakeKind::Takeover => SeatKind::Serving,
        };
        let outcome = self.acts.wake(db, failover, seat).await;
        let answer = self.serving(db, kind, outcome).await;
        drop(admitted);
        answer
    }

    /// An adapter handoff's successor seal (`LifecycleActs::handoff`): the old writer of `db_id` replied
    /// `last_writer` and the epoch `handed + 1`, and withdrew; this node seals the head to itself expecting `handed`.
    /// Admitted as a failover. A head that moved since the handoff answers as an activation would. A database held
    /// here only for a transient erase answers `rtdb/suspended`.
    pub async fn seal_handoff(&self, db_id: DatabaseId, handed: HeadVersion, last_writer: KeyDigest) -> Result<(Verdict, Option<InUse>)> {
        if self.presence.is_draining() || !self.standing.borrow().may_hold() { return Ok((Verdict::Redirect { to: None }, None)); }
        let db = Db(db_id.uuid());
        if let Some(verdict) = self.held_verdict(db_id, WakeKind::Takeover).await {
            return verdict;
        }
        let admitted = match self.admit(Activation::Failover, db).await {
            Ok(admitted) => admitted,
            Err(cause) => return Ok((Verdict::Overloaded { dim: cause.dimension().into() }, None)),
        };
        let outcome = self.acts.handoff(db, Handed { version: handed.0, last_writer }).await;
        let answer = self.serving(db, WakeKind::Takeover, outcome).await;
        drop(admitted);
        answer
    }

    /// Starts the serving region of a wake or handoff that answered `Writing`, unless it already serves.
    async fn serving(&self, db: Db, kind: WakeKind, outcome: Result<Outcome>) -> Result<(Verdict, Option<InUse>)> {
        if matches!(&outcome, Ok(Outcome::Writing { .. })) {
            let hold = self.serve_seated(db, kind).await?;
            return self.confirm_use(db, hold).await;
        }
        Ok((self.verdict(db, outcome).await?, None))
    }

    /// Once the adapter handoff withdraws a writer, redirects follow the successor's checked head.
    async fn held_verdict(&self, db_id: DatabaseId, kind: WakeKind) -> Option<Result<(Verdict, Option<InUse>)>> {
        let db = Db(db_id.uuid());
        match self.use_holding_for(db_id, kind) {
            Ok(Some(hold)) => return Some(self.confirm_use(db, hold).await),
            Err(error) => return Some(Err(error)),
            Ok(None) => {}
        }
        if !handed_off(&self.holdings.lock().get(&db_id)?.serving) {
            return Some(Err(not_held()));
        }
        Some(match handed_off_writer(self.log(), db, self.seats.me()).await {
            Ok(Some(writer)) => Ok((Verdict::Redirect { to: self.presence.node_of(writer).await }, None)),
            Ok(None) => Err(not_held()),
            Err(error) => Err(error),
        })
    }

    async fn confirm_use(&self, db: Db, hold: InUse) -> Result<(Verdict, Option<InUse>)> {
        let verdict = self.writing_verdict(db).await?;
        let hold = matches!(verdict, Verdict::Accept { .. }).then_some(hold);
        Ok((verdict, hold))
    }

    /// The verdict a wake, takeover or handoff seal of `db` answers.
    async fn verdict(&self, db: Db, outcome: Result<Outcome>) -> Result<Verdict> {
        match outcome {
            Ok(Outcome::Writing { .. }) => self.writing_verdict(db).await,
            Ok(Outcome::Redirect { writer }) => Ok(Verdict::Redirect { to: self.presence.node_of(writer).await }),
            // The source's head names only the next pool of a chain of moves; the route names where it lives now.
            Ok(Outcome::Elsewhere { .. }) => {
                let records = self.seats.registers().control_records();
                Ok(match records.departure(self.seats.cell(), self.seats.pool(), db).await? {
                    crate::records::Departure::Moved(route) => {
                        Verdict::Moved { pool: route.pool, route_generation: route.generation }
                    }
                    crate::records::Departure::Gone => Verdict::Gone,
                })
            }
            Ok(Outcome::Gone) => Ok(Verdict::Gone),
            Ok(_) => Ok(Verdict::Redirect { to: None }),
            Err(error) if error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)) => Ok(Verdict::Redirect { to: None }),
            Err(error) => Err(error),
        }
    }

    /// `Accept` at the serving scope of the head this node writes: the database and the writer epoch the head names.
    async fn writing_verdict(&self, db: Db) -> Result<Verdict> {
        let Some(observed) = self.seats.observe(db).await? else { return Ok(Verdict::Redirect { to: None }) };
        Ok(match decide::place(&observed.head, self.seats.me(), self.seats.pool()) {
            Place::Here => Verdict::Accept { scope: crate::records::ServingScope {
                r#ref: crate::records::ScopeRef { database_id: db, writer_epoch: observed.writer_epoch },
                pool: self.seats.pool().clone(),
                cell: self.seats.cell().clone(),
            } },
            _ => Verdict::Redirect { to: None },
        })
    }

    /// The writer key of `db`'s head when another node writes it.
    pub async fn remote_writer(&self, db: Db) -> Result<Option<KeyDigest>> {
        Ok(match self.acts.locate(db).await? {
            Some((_, Place::Writer(writer))) => Some(writer),
            _ => None,
        })
    }

    /// Whether `db`'s head names a writer that no unexpired member of the pool advertises: a failover candidate. The
    /// keepers decide (S1): a writer that is in fact alive refuses the fence, and the wake answers a redirect.
    async fn writer_silent(&self, db: Db) -> bool {
        let writer = match self.log().database(db.0).head().await {
            Ok(Versioned { value: Head::Hot { writer, .. }, .. }) if writer != self.seats.me() => writer,
            _ => return false,
        };
        self.presence.writer_absent(writer).await
    }

    /// Node admission over the node's budgets (`admission::decide`): a recovery queues where a wake refuses.
    async fn admit(&self, activation: Activation, db: Db) -> std::result::Result<Admitted<'_>, ResidencyOverload> {
        self.admission.admit(activation, db.0, store_prefix(db.0), || self.load()).await
    }

    /// The node's own load, as admission reads it.
    fn load(&self) -> Load {
        let holdings = self.holdings.lock();
        Load {
            memory_available: self.attachments.memory().available_bytes() as u64,
            open: holdings.len(),
            writes_in_flight: holdings.requests,
        }
    }

    /// Rolls `db` if its writer must (`LifecycleActs::roll`), in place unless its segment may be fenced, logging a
    /// failure: the writer tick's and an append error's check. A roll covers the segment it left at once, as an open does.
    async fn reseal(&self, db: Db) {
        // A roll is not a move: a session on the database reads on across the reopen of its serving attachment.
        let name = catalog_name(DatabaseId::from(db.0));
        let attachments = Arc::clone(&self.attachments);
        let reopening: Reopening = Box::new(move || attachments.reopen(&name));
        match self.acts.roll(db, reopening).await {
            Ok(Rolled::InPlace) => {
                tracing::info!(%db, "The writer rolled onto a fresh segment");
                let serving = self.holdings.lock().get(&DatabaseId::from(db.0)).map(|tenancy| Arc::clone(&tenancy.serving));
                if let Some(serving) = serving {
                    self.cover_rolled(db, serving).await;
                }
            }
            Ok(Rolled::Reseated) => {
                tracing::info!(%db, "The writer resealed onto a fresh segment");
                // The fresh writer's serving region covers the fenced segment below it.
                if let Err(error) = self.serve_seated(db, WakeKind::Erasure).await {
                    tracing::warn!(%db, code = %error.code.name, "The resealed writer did not start serving; the next request seals onward");
                }
            }
            Ok(Rolled::Kept | Rolled::Released) => {}
            Err(error) => tracing::warn!(%db, code = %error.code.name, "A self-seal failed; the next request or the awake timer seals onward"),
        }
    }

    /// After a writer rolls in place, or opens above a fenced segment (a self-seal, directly or through a wake, or a
    /// failover or a move above another writer's), runs its flush at once (IDEAL §0.1): it cuts a root over that
    /// segment if none covers it yet, and drops it, so an idle awake database keeps no rolled segment's `K_S` until its
    /// next write or its park. The writer is installed and serving by then: a failure is logged and counted, never withdraws it, and
    /// leaves the drop to the next flush, park or roll.
    async fn cover_rolled(&self, db: Db, serving: Arc<Seat>) {
        // Under the turn, so a park never fences the segment under this flush; a writer parked or resealed meanwhile
        // is no longer the one this open or roll left, and its successor covers on its own.
        let Some(tenancy) = self.acts.residency().get(db) else { return };
        let _turn = tenancy.lock_turn().await;
        let current = self.holdings.lock().get(&DatabaseId::from(db.0)).is_some_and(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving));
        if !current { return }
        let flushed = serving.writer().flush().await;
        if let Err(error) = flushed {
            self.cover_failures.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%db, code = %error.code, message = ?error.message,
                "The fenced segment below the new writer was not covered and dropped; the next flush drops it");
        }
    }

    /// Starts the serving region over the writer of `db` seated here (`Tenancy::held`), unless it already serves:
    /// the node's open slot is reserved after the seat, and a refused slot or attach releases the seat, leaving the
    /// head `Hot{me}` with no writer for the next wake to seal onward.
    async fn serve_seated(&self, db: Db, kind: WakeKind) -> Result<InUse> {
        let db_id = DatabaseId::from(db.0);
        let tenancy = self.acts.residency().get(db).ok_or_else(not_held)?;
        let turn = tenancy.lock_turn().await;
        let seated = tenancy.held().ok_or_else(not_held)?;
        if self.holdings.lock().get(&db_id).is_some_and(|tenancy| Arc::ptr_eq(&tenancy.serving, &seated.seat)) {
            return self.use_holding_for(db_id, kind)?.ok_or_else(not_held);
        }
        let started = async {
            let permit = self.attachments.reserve_open()?.ok_or_else(|| {
                ResidencyOverload::AwakeState.into_anomaly_with("The node has no free database open slot")
            })?;
            let placement = AttachmentAt { database: db.0, version: seated.seat_version, segment: seated.opened.segment };
            let erase_only = if seated.transient_erase() {
                erase_only_refusal(seated.grant, &self.log().database(db.0).db)
            } else {
                None
            };
            self.serve(db, Arc::clone(&seated.seat), ServingRegion {
                placement, permit, feed_key: seated.opened.feed_key.clone(), rolled: seated.opened.rolled, erase_only,
            }).await
        }.await;
        drop(turn);
        if started.is_err() {
            self.acts.release(db).await;
        }
        started
    }

    /// Starts the serving region over `serving`, a writer of `db` just seated here: its progress reaches the writer
    /// tick and it is attached to the serving node and held. A serving roll covers its fenced segments.
    async fn serve(&self, db: Db, serving: Arc<Seat>, region: ServingRegion) -> Result<InUse> {
        let ServingRegion { placement, permit, feed_key, rolled, erase_only } = region;
        let db_id = DatabaseId::from(db.0);
        let residency = self.me.clone();
        let hold_attachment = Arc::downgrade(&serving);
        let attachment = hold_attachment.clone();
        serving.writer().on_local_progress(move || {
            if let Some(residency) = residency.upgrade() {
                residency.appended(db_id, &attachment);
            }
        });
        let access = self.tenant_access(db).await?;
        self.attachments.attach(catalog_name(db_id), Arc::clone(serving.handle()), placement, permit, access, self.seats.pool().to_string(), feed_key).await?;
        let now = self.monotonic.now().into_tokio();
        let transient_erase = erase_only.is_some();
        self.holdings.lock().insert(db_id, Tenancy {
            serving: Arc::clone(&serving), erase_only, usage: Usage::Serving(1), due: None, appended: None,
            jobs: JobPlan::Deferred { recovering: rolled },
        }, now);
        let hold = InUse { residency: self.me.clone(), db_id, attachment: hold_attachment };
        self.rescheduled.notify_one();
        if rolled && !transient_erase && let Some(residency) = self.me.upgrade() {
            tokio::spawn(async move { residency.cover_rolled(db, serving).await });
        }
        Ok(hold)
    }

    pub(super) async fn maintenance_seat(&self, database: DatabaseId) -> Result<(Verdict, Option<InUse>)> {
        self.wake_admitted(database, WakeKind::Demand).await
    }

    pub(super) async fn maintain_held(&self, hold: InUse, work: &crate::due_runner::MaintenanceWork, mover: &super::mover::Mover) -> Result<bool> {
        use crate::due_runner::MaintenanceWork;
        use rtdb_typed::submit::{Evidence, Refusal, SWEEP_PRINCIPAL, Submit, SubmitSeal, WindowSide};
        let db = Db(hold.db_id.uuid());
        let seat = hold.attachment.upgrade().ok_or_else(not_held)?;
        if let MaintenanceWork::ExpireIndex(expiry) = work {
            let writer = seat.handle().adapter_writer().await?;
            let mut attempt = [0; 32];
            attempt[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
            attempt[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
            let submit = Submit::expire_index_stage(writer.db_log.bytes(), expiry.clone(), attempt);
            let (receipt, _) = seat.handle().adapter_submit(
                writer.epoch, SWEEP_PRINCIPAL, submit,
                SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted(),
            ).await?;
            return match receipt.adapter {
                Some(Evidence::Applied { .. } | Evidence::Validated { .. }) => {
                    let cancellation = seat.bind_maintenance()?;
                    seat.writer().flush().await?;
                    let through = receipt.basis.version();
                    let owed = self.jobs.retire_index_stage(db.0, seat.writer(), &expiry.table.table_ref(), &cancellation,
                        |owner, table| mover.retire_at_seat(db, owner, through, table)).await?;
                    if cancellation.is_cancelled() { return Err(not_held()); }
                    Ok(owed)
                }
                Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => Ok(true),
                other => Err(Anomaly::from_code(crate::errors::DUE_EXECUTOR, format!("Index stage expiry answered {other:?}"))),
            };
        }
        let cancellation = seat.bind_maintenance()?;
        seat.writer().flush().await?;
        let owed = self.jobs.pass(db.0, seat.writer(), &cancellation).await?;
        if cancellation.is_cancelled() { return Err(not_held()); }
        let _hold = hold;
        Ok(owed)
    }

    pub(crate) fn domain_jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> {
        self.jobs.domain_jobs()
    }

    pub(super) fn maintenance_retry(&self) -> Duration {
        self.job_delay * JOB_RETRY_INTERVALS
    }

    pub(super) async fn prune_history(&self, db: Db, parked: bool) -> Result<()> {
        let database = DatabaseId::from(db.0);
        let kind = WakeKind::Erasure;
        let (_, hold) = self.wake_admitted(database, kind).await?;
        let hold = hold.ok_or_else(not_held)?;
        let handle = self.seats().held(db).ok_or_else(not_held)?;
        let cancellation = tokio_util::sync::CancellationToken::new();
        let result = async {
            handle.writer().flush().await?;
            self.jobs.prune_history(db.0, handle.writer(), &cancellation).await?;
            handle.writer().reclaim_keys().await
        }.await;
        drop(hold);
        if parked {
            let erase_only = self.holdings.lock().get(&database).is_some_and(|holding| holding.erase_only.is_some());
            self.park_idle(database, erase_only).await?;
        }
        result
    }

    /// Closes the node's view of `db_id`: it stops answering for it once the detach returns.
    async fn close_view(&self, db_id: DatabaseId) {
        let name = catalog_name(db_id);
        if self.attachments.attached(&name)
            && let Err(error) = self.attachments.detach(name).await
        {
            tracing::warn!(%db_id, code = %error.code.name, "The local detach failed");
        }
    }

    /// Ends this node's serving of `db_id` once its seat ends ([`ServingEnd`]): out of the map and view closed; the
    /// seat then shuts the writer down, which stops its write pipeline and jobs.
    async fn end_serving(&self, db_id: DatabaseId) {
        self.holdings.lock().remove(&db_id);
        self.close_view(db_id).await;
    }

    /// Park of a held database (a drain, a displaced node): `LifecycleActs::park`, whose plan reports what the parked
    /// database owes before and after its seal.
    pub async fn park(&self, db_id: DatabaseId) -> Result<()> {
        self.plan_jobs(db_id).await?;
        self.acts.park(Db(db_id.uuid())).await.map(drop)
    }

    /// Park when idle (`Hot{me} → Cold{root, through: E}`), once no request uses it: the [`Parking`] guard keeps
    /// requests out until the park's seal lands or fails.
    /// Returns whether the park ran. A serving writer due for reseal is left to the tick's chores.
    async fn park_idle(&self, db_id: DatabaseId, transient_erase: bool) -> Result<bool> {
        let parking = {
            let mut holdings = self.holdings.lock();
            let Some(tenancy) = holdings.get_mut(&db_id) else { return Ok(false) };
            if tenancy.usage != Usage::Serving(0) || tenancy.erase_only.is_some() != transient_erase || tenancy.needs_reseal() {
                return Ok(false);
            }
            tenancy.usage = Usage::Parking;
            Parking { residency: self.me.clone(), db_id, attachment: Arc::downgrade(&tenancy.serving) }
        };
        let parked = self.acts.park(Db(db_id.uuid())).await;
        drop(parking);
        parked.map(|_| true)
    }

    /// `due`, most unflushed bytes first (§9 Q7).
    pub(super) fn take_due(&self) -> Vec<DatabaseId> {
        let mut holdings = self.holdings.lock();
        let mut due = holdings.take_due(self.monotonic.now().into_tokio());
        due.sort_by_cached_key(|db_id| {
            let unflushed = holdings.get(db_id).map_or(0, |tenancy| tenancy.serving.writer().status().unflushed_bytes);
            (std::cmp::Reverse(unflushed), *db_id)
        });
        due
    }

    /// Retries an unsettled park within a tick.
    fn visit_soon(&self, db_id: DatabaseId) {
        let at = self.monotonic.now().into_tokio() + self.tick;
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    fn appended(&self, db_id: DatabaseId, attachment: &Weak<Seat>) {
        let now = self.monotonic.now().into_tokio();
        if self.holdings.lock().record_progress(db_id, attachment, now, self.tick) {
            self.rescheduled.notify_one();
        }
    }

    /// Settle the idle seat or advance a concrete obligation on a serving seat.
    pub(super) async fn visit(&self, db_id: DatabaseId) {
        let db = Db(db_id.uuid());
        let now = self.monotonic.now().into_tokio();
        let (usage, transient_erase, park_due) = {
            let holdings = self.holdings.lock();
            let Some(tenancy) = holdings.get(&db_id) else { return; };
            (tenancy.usage, tenancy.erase_only.is_some(), (tenancy.usage == Usage::Serving(0)).then_some(now))
        };
        if !transient_erase && usage != Usage::Parking && let Err(error) = self.plan_jobs(db_id).await {
            tracing::warn!(%db, code = %error.code.name, "Could not publish writer maintenance demand");
            self.visit_soon(db_id);
            return;
        }
        if park_due.is_some_and(|due| due <= now) {
            match self.park_idle(db_id, transient_erase).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%db_id, code = %error.code.name, "Parking an idle seat failed");
                    self.visit_soon(db_id);
                    return;
                }
            }
        }
        if transient_erase || usage == Usage::Parking { return; }
        let again = self.chores(db).await;
        let now = self.monotonic.now().into_tokio();
        let notify = {
            let mut holdings = self.holdings.lock();
            let Some(tenancy) = holdings.get(&db_id) else { return };
            let maintenance_due = tenancy.serving.writer().status().roll_due.into_iter()
                .chain(again.then_some(now + self.tick))
                .min()
                .map(|due| due.max(now + MIN_TICK));
            let park_due = if again { None } else { (tenancy.usage == Usage::Serving(0)).then_some(now) };
            maintenance_due.into_iter().chain(park_due).min()
                .is_some_and(|next| holdings.schedule(db_id, next))
        };
        if notify {
            self.rescheduled.notify_one();
        }
    }

    /// Publishes an obligation on real writer progress or a recovering seat before that seat can park.
    pub(super) async fn plan_jobs(&self, db_id: DatabaseId) -> Result<()> {
        let held = self.holdings.lock().get(&db_id).filter(|tenancy| tenancy.erase_only.is_none()
            && tenancy.jobs.wants_root(tenancy.appended.is_some()))
            .map(|tenancy| (Arc::clone(&tenancy.serving), tenancy.appended));
        let Some((serving, appended)) = held else { return Ok(()); };
        let db = Db(db_id.uuid());
        let Some(tenancy) = self.acts.residency().get(db) else { return Ok(()); };
        let _turn = tenancy.lock_turn().await;
        let home = serving.writer().job_root().await?;
        let mut owners = serving.writer().owner_job_roots().await?;
        owners.sort_unstable_by_key(|root| root.owner());
        let inputs = JobInputs { home, owners, appended };
        {
            let holdings = self.holdings.lock();
            let Some(current) = holdings.get(&db_id).filter(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving)) else {
                return Ok(());
            };
            if matches!(&current.jobs, JobPlan::Reported(previous) if *previous == inputs) { return Ok(()); }
        }
        let now = crate::wall_millis(self.presence.wall.as_ref());
        let delay = i64::try_from(self.job_delay.as_millis()).unwrap_or(i64::MAX);
        let marker = DueMarker::of_db(self.seats.pool().clone(), now.saturating_add(delay), DueKind::Maintenance, db);
        self.seats.registers().timers().arm(&marker, self.presence.node().as_str()).await?;
        let mut holdings = self.holdings.lock();
        if let Some(current) = holdings.get_mut(&db_id).filter(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving)) {
            current.jobs = JobPlan::Reported(inputs);
        }
        Ok(())
    }

    /// Whether the writer serving `db` here needs its roll (`SeatStatus::needs_reseal`).
    fn needs_reseal(&self, db: Db) -> bool {
        self.holdings.lock().get(&DatabaseId::from(db.0)).is_some_and(Tenancy::needs_reseal)
    }

    /// The writer's chores: head observation and self-seal. Answers whether it wants another visit within a tick: a
    /// chore failed, or more may be owed.
    async fn chores(&self, db: Db) -> bool {
        let mut again = false;
        let serving = self.holdings.lock().get(&DatabaseId::from(db.0)).map(|tenancy| Arc::clone(&tenancy.serving));
        if let Some(serving) = &serving
            && let Err(error) = serving.writer().observe_head().await
        {
            tracing::debug!(%db, code = %error.code.name, "A writer tick could not read the head");
        }
        if let Some(serving) = serving {
            let writer = serving.writer();
            if writer.plane_running() {
                again = true;
                if let Err(error) = self.run_local_scope_jobs(db, writer).await {
                    tracing::debug!(%db, code = %error.code.name, "The placed writer will retry its scope jobs");
                }
            }
        }
        if self.needs_reseal(db) {
            self.reseal(db).await;
            again |= self.needs_reseal(db);
        }
        again
    }

    /// The serving Home process runs its own owners' work even when another node claims the pool invitation.
    async fn run_local_scope_jobs(&self, db: Db, writer: &rtdb_writer::WriterHandle) -> Result<()> {
        use rtdb_shard::WriterShards as _;
        use rtdb_writer::due::OwedScope;

        let opener = self.databases.opener();
        let Some(reporter) = opener.due_reporter() else { return Ok(()) };
        let Some(reads) = writer.shard_reads().await? else { return Ok(()) };
        let jobs = rtdb_shard::ScopeJobs {
            receipts: Arc::new(crate::due_runner::scope_ground::LedgerReceipts::for_issuer(opener.clone(), db.0)),
        };
        let mut failure = None;
        for due in reporter.armed_scope_jobs(db.0).await? {
            // Sharded::run_scope_job rechecks the owner and stream on the writer's task before it orders work.
            if !reads.readers.contains_key(&due.owner) { continue; }
            if due.job == OwedScope::Compaction && !jobs.receipts.purged(&std::collections::BTreeSet::from([due.erase])).await?.contains(&due.erase) {
                continue;
            }
            if let Err(error) = writer.run_scope_job(due, jobs.clone()).await {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

}

/// Storage's adapter handoff fenced and withdrew this database's writer (`SeatStatus::handed_off`).
pub(super) fn handed_off(serving: &Seat) -> bool {
    serving.writer().status().handed_off
}

/// The writer a request for a handed-off database goes to: the one `db`'s checked head names, if not `me`. `None`
/// while the head still names `me` (the successor has not sealed yet).
async fn handed_off_writer(log: &PoolLog, db: Db, me: KeyDigest) -> Result<Option<KeyDigest>> {
    let log = log.database(db.0);
    let current = log.head().await.map_err(log_error)?;
    rtdb_log::checked_head(&log, &current.value)?;
    Ok(match current.value {
        Head::Hot { writer, .. } if writer != me => Some(writer),
        _ => None,
    })
}

pub(super) fn not_held() -> Anomaly {
    Anomaly::route(rtdb_value::error::RouteRefusal::NotHere { redirect: None }, "This node does not write the database")
}

#[cfg(test)]
#[tokio::test]
async fn a_cold_read_only_wake_leaves_job_planning_dormant() {
    let plan = JobPlan::Deferred { recovering: false };
    assert!(!plan.wants_root(false));
    assert!(JobPlan::Deferred { recovering: true }.wants_root(false));
    assert!(plan.wants_root(true));
}

#[cfg(test)]
#[tokio::test]
async fn tenancy_cursors_advance_after_a_database_leaves_and_audit_wraps() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let ids = [1, 2, 3].map(DatabaseId::from_log_number);
    let now = Instant::now();
    let mut holdings = Tenancies::default();
    for id in ids {
        cell.create(id.uuid()).await;
        holdings.insert(id, Tenancy {
            serving: Arc::new(Seat::new(cell.reader(id.uuid()).await)),
            erase_only: None,
            usage: Usage::Serving(0),
            due: None,
            appended: None,
            jobs: JobPlan::Deferred { recovering: false },
        }, now);
    }

    let page: Vec<_> = holdings.after(None).take(2).map(|(id, _)| id).collect();
    assert_eq!(page, ids[..2]);
    holdings.remove(&ids[1]);
    assert_eq!(holdings.after(Some(ids[1])).map(|(id, _)| id).collect::<Vec<_>>(), [ids[2]]);
    assert_eq!(holdings.next_audit(Some(ids[1])), Some(ids[2]));
    assert_eq!(holdings.next_audit(Some(ids[2])), Some(ids[0]));
}

#[cfg(test)]
#[tokio::test]
async fn requests_and_progress_follow_the_owning_attachment() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let tenancy = |database| Tenancy {
        serving: Arc::new(Seat::new(database)),
        erase_only: None,
        usage: Usage::Serving(0),
        due: None,
        appended: None,
        jobs: JobPlan::Deferred { recovering: false },
    };
    let mut holdings = Tenancies::default();
    holdings.insert(db, tenancy(cell.reader(db.uuid()).await), now);
    let old = holdings.enter(db, WakeKind::Demand).unwrap().unwrap();
    assert_eq!(holdings.requests, 1);

    holdings.insert(db, tenancy(cell.reader(db.uuid()).await), now);
    let replacement = holdings.enter(db, WakeKind::Demand).unwrap().unwrap();
    holdings.record_progress(db, &old, now, Duration::from_secs(1));
    assert_eq!(holdings.get(&db).unwrap().appended, None);
    holdings.record_progress(db, &replacement, now, Duration::from_secs(1));
    assert_eq!(holdings.get(&db).unwrap().appended, Some(now));
    assert!(!holdings.leave(db, &old, now));
    assert_eq!(holdings.requests, 1);
    holdings.take_due(now);
    assert!(holdings.leave(db, &replacement, now));
    assert_eq!(holdings.requests, 0);
    assert_eq!(holdings.take_due(now), vec![db]);
}

#[cfg(test)]
#[tokio::test]
async fn only_erases_can_hold_a_transient_seat_and_the_last_release_makes_it_due() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let deadline = now + Duration::from_secs(60);
    let mut holdings = Tenancies::default();
    holdings.insert(db, Tenancy {
        serving: Arc::new(Seat::new(cell.reader(db.uuid()).await)),
        erase_only: Some(rtdb_value::error::Anomaly::suspended([1; 16], 1, None)),
        usage: Usage::Serving(0),
        due: None,
        appended: None,
        jobs: JobPlan::Deferred { recovering: false },
    }, deadline);

    for kind in [WakeKind::Demand, WakeKind::Takeover] {
        let refused = holdings.enter(db, kind).expect("held for erasure").expect_err("only erases use a transient seat");
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED, "a suspended database held for erase answers suspended, never NotHere");
    }
    let first = holdings.enter(db, WakeKind::Erasure).unwrap().unwrap();
    let second = holdings.enter(db, WakeKind::Erasure).unwrap().unwrap();
    assert!(!holdings.leave(db, &first, now));
    assert_eq!(holdings.next_due(), Some(deadline));
    assert!(holdings.leave(db, &second, now));
    assert_eq!(holdings.take_due(now), vec![db]);
}

#[cfg(test)]
#[tokio::test]
async fn planned_takeover_uses_recovery_admission_without_probing_the_writer() {
    let do_not_probe = std::future::poll_fn(|_| panic!("a planned takeover already fenced the old writer"));
    assert!(matches!(WakeKind::Takeover.activation(do_not_probe).await, Activation::Failover));
    assert!(matches!(WakeKind::Demand.activation(std::future::ready(false)).await, Activation::Wake));
    assert!(matches!(WakeKind::Demand.activation(std::future::ready(true)).await, Activation::Failover));
}

#[cfg(test)]
mod handoff_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use logkeeper_contract::{Heads, KeyDigest, Maintenance, Next, NoRoots};
    use rtdb_store::register::Db;
    use rtdb_log::{PoolLog, memory::KeeperCell};

    use super::handed_off_writer;

    /// Right after an adapter handoff the old node answers no `Accept`: while the head still names it (the successor
    /// has not sealed), it answers not-held, and once the successor's seal moved the head, a redirect to it.
    #[tokio::test]
    async fn a_handed_off_database_sends_requests_to_the_head_not_to_the_old_writer() {
        let (old_key, new_key): (KeyDigest, KeyDigest) = ([1; 32], [2; 32]);
        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let node = |key: KeyDigest| {
            let handle = keepers.handle(key[0], Arc::new(NoRoots));
            PoolLog::new(Arc::new(handle), keepers.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, keepers.scope())
        };
        let (old, successor) = (node(old_key), node(new_key));
        let db = Db(uuid::Uuid::new_v4());
        let (old_db, successor_db) = (old.database(db.0), successor.database(db.0));
        let created = old_db.create(Bytes::from_static(b"empty")).await.expect("create");
        let woken = old.heads.seal(&old_db.db, created.version, Next::Hot { checkpoint: None, last_allowed: None }).await.expect("wake");
        let segment = woken.head().value.segment().expect("hot");
        // The old node keeps its capability until its handoff withdrew it; dropping it here fences nothing.
        let (woken, _old_writer) = woken.into_parts();
        // The handoff fenced the old writer's segment and withdrew it; the successor's seal has not landed.
        old.maintenance.fence(&segment).await.expect("fence");
        assert_eq!(handed_off_writer(&old, db, old_key).await.expect("head"), None, "not held: retry");
        // The successor seals over the handed-off version.
        successor.heads.seal(&successor_db.db, woken.version, Next::Hot { checkpoint: None, last_allowed: None }).await.expect("seal");
        assert_eq!(handed_off_writer(&old, db, old_key).await.expect("head"), Some(new_key), "redirected to the successor");
    }
}
