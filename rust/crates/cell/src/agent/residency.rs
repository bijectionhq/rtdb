use std::{collections::BTreeMap, future::Future, ops::Bound::{Excluded, Unbounded}, sync::{Arc, Weak, atomic::{AtomicU64, Ordering}}, time::Duration};

use logkeeper_contract::{Head, HeadVersion, KeyDigest, Predecessor, Versioned, Writer as LogWriter};
use parking_lot::Mutex;
use rtdb_fold_persisted::placed_roots::{ColdImage, recovery::Won};
use rtdb_identity::Standing;
use rtdb_log::{DatabaseLog, PoolLog, log_error};
use rtdb_store::directory::{Db, registers::suspension::WriterAdmission};
use rtdb_tx::ingest::SourceRuntime;
use {rtdb_value::{coord::DatabaseId, error::{Anomaly, AnomalyCategory, Result}}, rtdb_budget::runtime::HostClock};
use crate::residency::ResidencyOverload;
use rtdb_writer::{JobDispatcher, JobPacing};
use tokio::{sync::{Notify, watch::Receiver}, time::Instant};

#[cfg(test)]
use rtdb_value::timestamp::Timestamp;

use crate::{
    PlacementAt, PlacedOpenPermit, database_handle::DatabaseHandle, databases::WriterDatabases,
    decide::{Outcome, loss_undeclared}, due_runner::{Deadlines, Left, MIN_TICK, next_visit},
    fresh::FreshProbes, lifecycle::{CellLifecycle, checked},
    peer::{Verdict, catalog_name}, seam::WriterPorts,
};

use super::{
    AgentOptions,
    admission::{Activation, Admission, Admitted, Load, store_prefix},
    member::MemberPresence,
    node_ports::{NodeWriter, loss_declared},
};

pub(super) const JOB_BACKSTOP: u32 = 20;

/// One attachment serving requests on this node.
struct Tenancy {
    serving: Arc<DatabaseHandle>,
    transient_erase: bool,
    last_used: Instant,
    usage: Usage,
    /// When the writer tick visits it next; kept in step with [`Tenancies::deadlines`].
    due: Option<Instant>,
    /// When its writer last reported progress.
    appended: Option<Instant>,
    jobs: JobPlan,
}

type PlannedRoot = (u64, [u8; 32]);

/// The job demand and its root belong to the same attachment.
enum JobPlan {
    Deferred { recovering: bool },
    Running { root: PlannedRoot, demand: Arc<Notify> },
}

impl JobPlan {
    fn wants_root(&self, wrote: bool) -> bool {
        !matches!(self, Self::Deferred { recovering: false }) || wrote
    }

    fn observe(&mut self, root: PlannedRoot) -> Option<Arc<Notify>> {
        match self {
            Self::Deferred { .. } => {
                let demand = Arc::new(Notify::new());
                *self = Self::Running { root, demand: Arc::clone(&demand) };
                Some(demand)
            }
            Self::Running { root: planned, demand } => {
                if *planned != root {
                    *planned = root;
                    demand.notify_one();
                }
                None
            }
        }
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

    fn enter(&mut self, db_id: DatabaseId, now: Instant, kind: WakeKind) -> Option<Weak<DatabaseHandle>> {
        let tenancy = self.held.get_mut(&db_id)?;
        if tenancy.transient_erase && !matches!(kind, WakeKind::Erasure) { return None; }
        if handed_off(&tenancy.serving) { return None; }
        let Usage::Serving(requests) = &mut tenancy.usage else { return None };
        *requests += 1;
        tenancy.last_used = now;
        self.requests += 1;
        Some(Arc::downgrade(&tenancy.serving))
    }

    fn leave(&mut self, db_id: DatabaseId, attachment: &Weak<DatabaseHandle>, now: Instant) -> Option<(Arc<DatabaseHandle>, bool)> {
        let tenancy = self.held.get_mut(&db_id)?;
        if !attachment.ptr_eq(&Arc::downgrade(&tenancy.serving)) { return None; }
        let Usage::Serving(requests) = &mut tenancy.usage else { return None };
        *requests -= 1;
        tenancy.last_used = now;
        self.requests -= 1;
        let serving = Arc::clone(&tenancy.serving);
        let transient_erase = tenancy.transient_erase;
        if transient_erase && *requests == 0 {
            self.deadlines.schedule(db_id, &mut tenancy.due, now);
        }
        Some((serving, transient_erase))
    }

    fn record_progress(&mut self, db_id: DatabaseId, attachment: &Weak<DatabaseHandle>, now: Instant, tick: Duration) -> bool {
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

struct Parking { residency: Weak<Residency>, db_id: DatabaseId, attachment: Weak<DatabaseHandle> }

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
pub struct InUse { residency: Weak<Residency>, db_id: DatabaseId, attachment: Weak<DatabaseHandle> }

impl Drop for InUse {
    fn drop(&mut self) {
        let Some(residency) = self.residency.upgrade() else { return };
        let serving = residency.holdings.lock().leave(self.db_id, &self.attachment, residency.clock.runtime_now().into());
        let Some((serving, transient_erase)) = serving else { return };
        if transient_erase {
            residency.rescheduled.notify_one();
            return;
        }
        residency.visit_soon(self.db_id);
        // After an append error: an operation that ends on a writer whose segment a member fenced, or whose member
        // was lost, reseals now rather than at the next tick.
        if serving.writer().status().needs_reseal
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let db = Db(self.db_id.uuid());
            runtime.spawn(async move { residency.reseal(db).await });
        }
    }
}

/// Outcome of preflighting an adapter erase before waking a parked database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasePreflight {
    /// Proceed to acquire or relay to the database's writer.
    Proceed,
    /// The request already settled under exact retry comparison.
    Settled(rtdb_tx::adapter_erase::ErasedRows),
}

/// Outcome of checking local residency for a stateless multi-database change wait.
pub enum ResidentReader {
    /// The database is resident on this node and authorized for the caller.
    Local(Arc<DatabaseHandle>),
    /// The database is not resident on this node; `hint` names its current writer node when known.
    NotResident { hint: Option<crate::peer::NodeRef> },
    /// The database is gone (dropped, moved pools, rebound, lost, or unknown).
    Gone(crate::head_evidence::NameGone),
    /// The caller is not authorized to read the database.
    Unauthorized,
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

/// Publishes writer attachments in the local serving catalog and owns its open reservations.
#[async_trait::async_trait]
pub trait LocalAttachments: Send + Sync {
    fn memory(&self) -> &rtdb_budget::memory::MemoryBudget;
    fn open_utilization(&self) -> f64;
    fn reserve_open(&self) -> Result<Option<PlacedOpenPermit>>;
    fn reopen(&self, name: &str) -> Box<dyn Send>;
    fn attached(&self, name: &str) -> bool;

    async fn attach(
        &self, name: String, handle: Arc<DatabaseHandle>, placement: PlacementAt, permit: PlacedOpenPermit,
        access: Option<rtdb_store::directory::registers::named::TenantAccess>, pool: String, feed_key: Vec<u8>,
    ) -> Result<()>;

    async fn detach(&self, name: String) -> Result<()>;
}

pub struct Residency {
    me: Weak<Residency>,
    clock: &'static dyn HostClock,
    cell: Arc<CellLifecycle>,
    presence: Arc<MemberPresence>,
    standing: Receiver<Standing>,
    databases: Arc<dyn WriterDatabases>,
    jobs: Arc<JobDispatcher>,
    sources: Arc<dyn SourceRuntime>,
    attachments: Arc<dyn LocalAttachments>,
    fresh: FreshProbes,
    holdings: Mutex<Tenancies>,
    rescheduled: Notify,
    admission: Admission,
    cover_failures: AtomicU64,
    job_pacing: JobPacing,
    park_after: Option<Duration>,
    tick: Duration,
    witness_beacon_every: Duration,
    quiet_visit_every: Duration,
}

impl Residency {
    pub(super) fn new(
        me: Weak<Self>, clock: &'static dyn HostClock, cell: Arc<CellLifecycle>, presence: Arc<MemberPresence>,
        standing: Receiver<Standing>, databases: Arc<dyn WriterDatabases>, jobs: Arc<JobDispatcher>,
        sources: Arc<dyn SourceRuntime>, attachments: Arc<dyn LocalAttachments>, options: &AgentOptions,
    ) -> Self {
        Self {
            me, clock, presence, standing, databases, jobs, sources, attachments,
            fresh: FreshProbes::new(cell.log().clone()),
            cell,
            holdings: Default::default(),
            rescheduled: Notify::new(),
            admission: Admission::new(options.admission, clock),
            cover_failures: AtomicU64::new(0),
            job_pacing: JobPacing { every: options.job_every, backstop: options.job_every * JOB_BACKSTOP },
            park_after: options.park_after,
            tick: writer_tick(options.reseal_every, options.witness_beacon_every),
            witness_beacon_every: options.witness_beacon_every,
            quiet_visit_every: options.quiet_visit_every,
        }
    }

    pub(super) fn cell(&self) -> &Arc<CellLifecycle> { &self.cell }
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
    /// which redirects it.
    pub fn use_holding(&self, db_id: DatabaseId) -> Option<InUse> {
        self.use_holding_for(db_id, WakeKind::Demand)
    }

    pub(super) fn use_holding_for(&self, db_id: DatabaseId, kind: WakeKind) -> Option<InUse> {
        let attachment = self.holdings.lock().enter(db_id, self.clock.runtime_now().into(), kind)?;
        Some(InUse { residency: self.me.clone(), db_id, attachment })
    }

    pub async fn admit_adapter_database(
        &self, name: &str, user: Option<&str>,
    ) -> Result<DatabaseId> {
        let db_id = self.cell.serving_database(name).await?
            .ok_or_else(|| Anomaly::gone("The pool has no binding for this database"))?;
        if self.tenant_access(Db(db_id.uuid())).await?.is_some_and(|access| !access.admits(user)) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/adapter-access", "This principal cannot access the database"));
        }
        Ok(db_id)
    }

    pub async fn adapter_reader(&self, db_id: DatabaseId) -> Result<DatabaseHandle> {
        self.cell.open_adapter_reader(self.databases.as_ref(), db_id).await
    }

    /// Resolves `db_id` for a stateless multi-database change wait without waking a remote or parked database.
    pub async fn resident_adapter_reader(
        &self,
        db_id: LineageDbId,
        user: Option<&str>,
        may_read: impl FnOnce(&str) -> bool,
    ) -> Result<ResidentReader> {
        use crate::head_evidence::{self, BindingRefusal, NameGone};
        let db = Db(db_id.0);
        match head_evidence::binding(self.cell.registers(), self.cell.cell(), db, user, may_read).await? {
            Ok(binding) if binding.pool != *self.cell.pool() => {
                return Ok(ResidentReader::Gone(NameGone::Moved(binding.pool.to_string())));
            }
            Ok(_) => {}
            Err(BindingRefusal::Gone(gone)) => return Ok(ResidentReader::Gone(gone)),
            Err(BindingRefusal::Unauthorized) => return Ok(ResidentReader::Unauthorized),
        }
        if let Some(serving) = self
            .holdings
            .lock()
            .get(&db_id)
            .filter(|tenancy| !handed_off(&tenancy.serving))
            .map(|tenancy| Arc::clone(&tenancy.serving))
        {
            return Ok(ResidentReader::Local(serving));
        }
        let head = match self.cell.log().database(db.0).head().await {
            Ok(head) => head,
            Err(logkeeper_contract::Refusal::NotFound) => return Ok(ResidentReader::Gone(NameGone::Unknown)),
            Err(_) => return Ok(ResidentReader::NotResident { hint: None }),
        };
        match head.value {
            Head::Hot { writer, .. } if writer != self.cell.me() => {
                let hint = self.presence.node_of(writer).await;
                Ok(ResidentReader::NotResident { hint })
            }
            Head::End { cause: logkeeper_contract::EndCause::Moved { to }, .. } => {
                Ok(ResidentReader::Gone(NameGone::Moved(to.0.as_str().to_owned())))
            }
            Head::End { .. } => Ok(ResidentReader::Gone(NameGone::Dropped)),
            _ => Ok(ResidentReader::NotResident { hint: None }),
        }
    }

    async fn tenant_access(&self, db: Db) -> Result<Option<rtdb_store::directory::registers::named::TenantAccess>> {
        use crate::records::NameRecord;
        use rtdb_store::directory::registers::named::TenantAccess;
        let Some(named) = self.cell.registers().shared().named_records().binding(self.cell.cell(), db).await? else { return Ok(None); };
        let Some(provisioned) = named.provisioned else { return Ok(None); };
        let bound = self.cell.registers().control_records().name(self.cell.pool(), &named.name).await?
            .and_then(|name| NameRecord::serving(&name.value)) == Some(db);
        Ok(Some(if bound { provisioned.access } else { TenantAccess::Hidden }))
    }

    pub async fn preflight_erase(
        &self, db_id: DatabaseId, request: &rtdb_tx::adapter_erase::EraseRows,
    ) -> Result<ErasePreflight> {
        let db = Db(db_id.uuid());
        if matches!(self.tenant_access(db).await?, Some(rtdb_store::directory::registers::named::TenantAccess::Hidden)) {
            return Err(Anomaly::gone("The database is hidden"));
        }
        self.cell.registers().shared().quarantines().require_clear(self.cell.cell(), db).await?;
        let storage = self.databases.storage();
        match rtdb_erasure::recall_settled(storage.store().as_ref(), storage.domain_name(), db.0, request).await? {
            rtdb_erasure::EraseRecall::Settled(erased) => return Ok(ErasePreflight::Settled(erased)),
            rtdb_erasure::EraseRecall::InFlight => return Ok(ErasePreflight::Proceed),
            rtdb_erasure::EraseRecall::Fresh => {}
        }
        if self.holdings.lock().get(&db_id).is_some() {
            return Ok(ErasePreflight::Proceed);
        }
        self.cell.check_parked_erase(db, request.expected_head).await?;
        Ok(ErasePreflight::Proceed)
    }

    pub async fn wake(&self, db_id: DatabaseId, kind: WakeKind) -> Result<Verdict> {
        let db = Db(db_id.uuid());
        if matches!(kind, WakeKind::Demand | WakeKind::Erasure)
            && matches!(self.tenant_access(db).await?, Some(rtdb_store::directory::registers::named::TenantAccess::Hidden))
        {
            return Ok(Verdict::Gone { rescope: None });
        }
        if self.presence.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        self.cell.registers().shared().quarantines().require_clear(self.cell.cell(), db).await?;
        if let Some(verdict) = self.held_verdict(db_id).await { return verdict; }

        let activation = kind.activation(self.writer_silent(db)).await;
        let admitted = match self.admit(activation, db).await {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        let failover = matches!(activation, Activation::Failover);
        let outcome = match kind {
            WakeKind::Erasure => self.cell.wake_for_erasure(db, failover).await,
            WakeKind::Demand | WakeKind::Takeover => self.cell.wake(db, failover).await,
        };
        drop(admitted);
        self.verdict(db, outcome).await
    }

    /// An adapter handoff's successor seal (`CellLifecycle::seal_handoff`): the old writer of `db_id` replied
    /// `last_writer` and the epoch `handed + 1`, and withdrew; this node seals the head to itself expecting `handed`.
    /// Admitted as a failover. A head that moved since the handoff answers as an activation would.
    pub async fn seal_handoff(&self, db_id: DatabaseId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict> {
        if self.presence.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        let db = Db(db_id.uuid());
        self.cell.registers().shared().quarantines().require_clear(self.cell.cell(), db).await?;
        if let Some(verdict) = self.held_verdict(db_id).await {
            self.cell.registers().shared().suspensions().admission(self.cell.cell(), db).await?.require_unsuspended(&self.cell.log().database(db.0).db)?;
            return verdict;
        }
        let admitted = match self.admit(Activation::Failover, db).await {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        let outcome = self.cell.seal_handoff(db, handed, last_writer).await;
        drop(admitted);
        self.verdict(db, outcome).await
    }

    /// Once the adapter handoff withdraws a writer, redirects follow the successor's checked head.
    async fn held_verdict(&self, db_id: DatabaseId) -> Option<Result<Verdict>> {
        let serving = {
            let mut holdings = self.holdings.lock();
            let tenancy = holdings.get_mut(&db_id)?;
            tenancy.last_used = self.clock.runtime_now().into();
            Arc::clone(&tenancy.serving)
        };
        if !handed_off(&serving) {
            return Some(self.writing_verdict(Db(db_id.uuid())).await);
        }
        Some(match handed_off_writer(self.cell.log(), Db(db_id.uuid()), self.cell.me()).await {
            Ok(Some(writer)) => Ok(Verdict::Redirect { to: self.presence.node_of(writer).await }),
            Ok(None) => Err(not_held()),
            Err(error) => Err(error),
        })
    }

    /// The verdict a wake, takeover or handoff seal of `db` answers.
    async fn verdict(&self, db: Db, outcome: Result<Outcome>) -> Result<Verdict> {
        match outcome {
            Ok(Outcome::Writing { .. }) => self.writing_verdict(db).await,
            Ok(Outcome::Redirect { writer }) => Ok(Verdict::Redirect { to: self.presence.node_of(writer).await }),
            Ok(Outcome::Elsewhere { pool }) => Ok(Verdict::Gone { rescope: Some(pool.to_string()) }),
            Ok(Outcome::Gone) => Ok(Verdict::Gone { rescope: None }),
            Ok(_) => Ok(Verdict::Redirect { to: None }),
            Err(error) if error.code == rtdb_format::FORMAT_UNSUPPORTED => Ok(Verdict::Redirect { to: None }),
            Err(error) => Err(error),
        }
    }

    async fn writing_verdict(&self, db: Db) -> Result<Verdict> {
        Ok(match self.cell.writing_scope(db).await? {
            Some(scope) => Verdict::Accept { scope },
            None => Verdict::Redirect { to: None },
        })
    }

    /// Whether `db`'s head names a writer that no unexpired member of the pool advertises: a failover candidate. The
    /// keepers decide (S1): a writer that is in fact alive refuses the fence, and the wake answers a redirect.
    async fn writer_silent(&self, db: Db) -> bool {
        let writer = match self.cell.log().database(db.0).head().await {
            Ok(Versioned { value: Head::Hot { writer, .. }, .. }) if writer != self.cell.me() => writer,
            _ => return false,
        };
        !self.presence.writer_advertised(writer).await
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

    /// Rolls `db` if its writer must (`CellLifecycle::reseal`), in place unless its segment may be fenced, logging a
    /// failure: the writer tick's and an append error's check. A roll covers the segment it left at once, as an open does.
    async fn reseal(&self, db: Db) {
        // A roll is not a move: a session on the database reads on across the reopen of its serving attachment.
        let name = catalog_name(DatabaseId::from(db.0));
        match self.cell.reseal_reopening(db, || self.attachments.reopen(&name)).await {
            Ok(true) => {
                tracing::info!(%db, "The writer rolled onto a fresh segment");
                let serving = self.holdings.lock().get(&DatabaseId::from(db.0)).map(|tenancy| Arc::clone(&tenancy.serving));
                if let Some(serving) = serving {
                    self.cover_rolled(db, serving).await;
                }
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(%db, code = %error.code, "A self-seal failed; the next request or the awake timer seals onward"),
        }
    }

    /// After a writer rolls in place, or opens above a fenced segment (a self-seal, directly or through a wake, or a
    /// failover or a move above another writer's), runs its flush at once (IDEAL §0.1): it cuts a root over that
    /// segment if none covers it yet, and drops it, so an idle awake database keeps no rolled segment's `K_S` until its
    /// next write or its park. The writer is installed and serving by then: a failure is logged and counted, never withdraws it, and
    /// leaves the drop to the next flush, park or roll.
    async fn cover_rolled(&self, db: Db, serving: Arc<DatabaseHandle>) {
        // Under the turn, so a park never fences the segment under this flush; a writer parked or resealed meanwhile
        // is no longer the one this open or roll left, and its successor covers on its own.
        let _turn = self.cell.hold_turn(db).await;
        let current = self.holdings.lock().get(&DatabaseId::from(db.0)).is_some_and(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving));
        if !current { return }
        let flushed = serving.writer().flush().await;
        if let Err(error) = flushed {
            self.cover_failures.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%db, code = %error.code, message = ?error.message,
                "The fenced segment below the new writer was not covered and dropped; the next flush drops it");
        }
    }

    /// Opens a writer on the `Hot` head `won` this node's CAS installed, and attaches it to the serving node.
    ///
    /// - A wake opens from the `Cold` head it sealed, with no tail.
    /// - A failover or planned move opens from the newest root object, with the fenced segments above it.
    ///
    /// `writer` is the capability the CAS's seal returned (`Sealed::Hot`): the only one that appends to the segment `won`
    /// names. Any refusal here drops it, which zeroizes its keys; the head stays `Hot{me}` with no writer, which the
    /// next request self-seals or the `awake` timer fails over.
    pub(super) async fn open(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, admission: WriterAdmission,
    ) -> Result<Arc<WriterPorts>> {
        let Some(segment) = won.value.segment() else {
            return Err(Anomaly::fault("rtdb.multi/open", "A writer opens only on a Hot head"));
        };
        if segment.id != writer.segment().id {
            return Err(Anomaly::fault("rtdb.multi/open", "The seal's writer does not write the segment its head names"));
        }
        // The wake checked the parked head before its CAS (`CellLifecycle::head`); check the value it opens from again.
        checked(&log, &previous)?;
        // The woken segment continues the parked end and chain: Logkeeper's seal from `Cold` names it by the head's
        // basis, `Empty` from an empty birth, the checkpoint itself, or the root for a fork, re-root or loss.
        if let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &previous
            && !match &segment.genesis.predecessor {
                Predecessor::Empty => through.0 == 0,
                Predecessor::Checkpoint(checkpoint) => checkpoint.through == *through && checkpoint.chain == *chain,
                Predecessor::Root { through: from, chain: continued, .. } => from == through && continued == chain,
                Predecessor::Segment { .. } => false,
            }
        {
            return Err(Anomaly::fault("rtdb/root-mismatch", "The woken segment does not continue the parked head's end and chain"));
        }
        let won = match previous {
            cold @ Head::Cold(..) => Won {
                log, writer, version: won.version,
                root: ColdImage::of_cold_head(&cold).ok_or_else(|| Anomaly::fault("rtdb.multi/open", "A Cold head names no root"))?,
                tail: Vec::new(),
            },
            // A failover or planned move: storage walks the genesis predecessors down to the newest root object, and the
            // fenced segments above it are the tail.
            Head::Hot { .. } => {
                let store = self.databases.storage().buffers();
                Won::failover(log, writer, store.object_store().as_ref(), won).await?
            }
            Head::End { .. } => return Err(Anomaly::fault("rtdb.multi/open", "An ended head has no writer to open")),
        };
        self.open_won(db, won, admission).await
    }

    /// Opens a fresh writer of `db` on `won` and attaches it to the serving node. A declared-loss successor whose
    /// parent's checked `End` does not name it is refused `rtdb.multi/loss-undeclared` (the fold's marker outlives its
    /// `ForkRoot`, so this holds after the successor cut roots of its own).
    pub(super) async fn open_won(&self, db: Db, won: Won, admission: WriterAdmission) -> Result<Arc<WriterPorts>> {
        let db_id = DatabaseId::from(db.0);
        let version = won.version;
        let segment = won.segment().id.0;
        let feed_key = won.segment().genesis.feed_key.as_bytes().to_vec();
        // A roll, a failover or a move: fenced segments lie below the new one. A pending flush cut of another writer's
        // carries its committed seal, so the new writer covers and drops them as it would its own.
        let rolled = !won.tail.is_empty();
        let permit = self.attachments.reserve_open()?.ok_or_else(|| {
            ResidencyOverload::AwakeState.into_anomaly_with("The node has no free database open slot")
        })?;
        let database = self.databases.writer_database(db_id).await?;
        database.read_fresh(self.fresh.of(db)).await?;
        database.admit_writes(admission).await?;
        database.open_writer(won).await?;
        if !loss_declared(self.cell.log(), db, database.lost_parent().await?).await? {
            return Err(loss_undeclared(db));
        }
        let access = self.tenant_access(db).await?;
        let residency = self.me.clone();
        let serving = Arc::new_cyclic(|attachment: &Weak<DatabaseHandle>| {
            let attachment = attachment.clone();
            database.on_local_progress(move || {
                if let Some(residency) = residency.upgrade() {
                    residency.appended(db_id, &attachment);
                }
            });
            DatabaseHandle::open(database)
        });
        let placement = PlacementAt { database: db_id.uuid(), version: version.0, segment };
        self.attachments.attach(catalog_name(db_id), Arc::clone(&serving), placement, permit, access, self.cell.pool().to_string(), feed_key).await?;
        let now = Instant::from_std(self.clock.runtime_now());
        let transient_erase = matches!(admission, WriterAdmission::Suspended { .. });
        // The returning wake has one tick to transfer the seat to the erase request.
        let first_visit = if transient_erase { now + self.tick } else { now };
        self.holdings.lock().insert(db_id, Tenancy {
            serving: Arc::clone(&serving), transient_erase, last_used: now, usage: Usage::Serving(0), due: None, appended: None,
            jobs: JobPlan::Deferred { recovering: rolled },
        }, first_visit);
        self.rescheduled.notify_one();
        if !transient_erase {
            self.run_source(db_id, &serving).await;
        }
        if rolled && !transient_erase && let Some(residency) = self.me.upgrade() {
            let serving = Arc::clone(&serving);
            tokio::spawn(async move { residency.cover_rolled(db, serving).await });
        }
        Ok(NodeWriter::ports(self.me.clone(), db_id, serving, self.databases.storage().clone(), self.sources.clone()))
    }

    async fn run_jobs(&self, db_id: DatabaseId, serving: &DatabaseHandle, demand: Arc<Notify>) {
        if let Err(error) = serving.run_jobs(Arc::clone(&self.jobs), self.job_pacing, demand).await {
            tracing::warn!(%db_id, code = %error.code, "The job loop did not start; the database serves without compaction");
        }
    }

    /// Starts the database's source ingest, if it runs a source. Like the job loop it is not on the open's path: a source
    /// that does not start is logged and the database serves without ingesting it.
    async fn run_source(&self, db_id: DatabaseId, serving: &DatabaseHandle) {
        if let Err(error) = serving.run_source(&self.sources).await {
            tracing::warn!(%db_id, code = %error.code, "The source did not start; the database serves without ingesting it");
        }
    }

    /// Closes the node's view of `db_id`: it stops answering for it once the detach returns.
    pub(super) async fn close_view(&self, db_id: DatabaseId) {
        let name = catalog_name(db_id);
        if self.attachments.attached(&name)
            && let Err(error) = self.attachments.detach(name).await
        {
            tracing::warn!(%db_id, code = %error.code, "The local detach failed");
        }
    }

    /// Ends this node's serving of `db_id` after a seal moved its head away (or a failed one left it `Hot{me}` with no
    /// writer): out of the map, view closed, write pipeline and jobs stopped.
    pub(super) async fn retire(&self, db_id: DatabaseId) {
        let removed = self.holdings.lock().remove(&db_id);
        self.close_view(db_id).await;
        if let Some(tenancy) = removed
            && let Err(error) = tenancy.serving.shutdown_writer().await
        {
            tracing::warn!(%db_id, code = %error.code, "The writer did not shut down cleanly");
        }
    }

    pub async fn park(&self, db_id: DatabaseId) -> Result<()> {
        self.cell.park(Db(db_id.uuid())).await.map(drop)
    }

    /// Park when idle (`Hot{me} → Cold{root, through: E}`): storage's `park_cold`, the timers it owes, `seal_parked`.
    async fn park_idle(&self, db_id: DatabaseId, transient_erase: bool) -> Result<()> {
        self.cell.park_if(Db(db_id.uuid()), || {
            let mut holdings = self.holdings.lock();
            let tenancy = holdings.get_mut(&db_id)?;
            if tenancy.usage != Usage::Serving(0) || tenancy.transient_erase != transient_erase { return None; }
            tenancy.usage = Usage::Parking;
            Some(Parking { residency: self.me.clone(), db_id, attachment: Arc::downgrade(&tenancy.serving) })
        }).await.map(drop)
    }

    /// `due`, most unflushed bytes first (§9 Q7).
    pub(super) fn take_due(&self) -> Vec<DatabaseId> {
        let mut due = self.holdings.lock().take_due(self.clock.runtime_now().into());
        due.sort_by_cached_key(|db_id| {
            (std::cmp::Reverse(self.cell.writer(Db(db_id.uuid())).map_or(0, |writer| writer.seat.unflushed_bytes())), *db_id)
        });
        due
    }

    /// Brings `db_id`'s visit forward to within a tick: a splice or call on it ended, or it appended.
    fn visit_soon(&self, db_id: DatabaseId) {
        let at = tokio::time::Instant::from_std(self.clock.runtime_now()) + self.tick;
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    fn appended(&self, db_id: DatabaseId, attachment: &Weak<DatabaseHandle>) {
        let now = tokio::time::Instant::from_std(self.clock.runtime_now());
        if self.holdings.lock().record_progress(db_id, attachment, now, self.tick) {
            self.rescheduled.notify_one();
        }
    }

    /// One visit to a database due: park it if idle, then its chores, then its next deadline. A database this node no
    /// longer holds is not scheduled again.
    ///
    /// An append whose outcome Logkeeper could not settle (`Unknown(Append)`, a post-send `Fenced` among them), or one
    /// refused `Expired` that the seat's own roll in place (`rtdb_log::seat::Seat::append`) did not clear, leaves the writer's
    /// capability needing a reseal (`rtdb_log::seat::Seat::needs_reseal`): the call's [`InUse`] reseals at once, and the
    /// reseal's recovered end decides what landed. A segment that nears its lifetime is visited when it comes due
    /// to roll; one that loses a member while its database is idle is caught by the next append, whose refusal rolls
    /// it, or by the next visit.
    pub(super) async fn visit(&self, db_id: DatabaseId) {
        let db = Db(db_id.uuid());
        let erase_usage = self.holdings.lock().get(&db_id).filter(|tenancy| tenancy.transient_erase).map(|tenancy| tenancy.usage);
        if let Some(usage) = erase_usage {
            if usage == Usage::Serving(0) && let Err(error) = self.park_idle(db_id, true).await {
                tracing::warn!(%db_id, code = %error.code, "Parking after erasure failed");
                self.visit_soon(db_id);
            }
            return;
        }
        if let Some(after) = self.park_after && self.idle_for(db_id, after) {
            if let Err(error) = self.park_idle(db_id, false).await {
                tracing::warn!(%db_id, code = %error.code, "Parking failed; the holding keeps serving");
            }
            if self.holdings.lock().get(&db_id).is_none() { return; }
        }
        let again = self.chores(db).await;
        self.plan_jobs(db_id).await;
        let now = tokio::time::Instant::from_std(self.clock.runtime_now());
        let left = {
            let holdings = self.holdings.lock();
            let Some(tenancy) = holdings.get(&db_id) else { return };
            let roll = tenancy.serving.writer().status().roll_due;
            Left {
                again,
                roll,
                appended: tenancy.appended,
                park: self.park_after.filter(|_| tenancy.usage == Usage::Serving(0)).map(|after| {
                    let due = tenancy.last_used + after;
                    // Due, yet not parked: its source is still committing, or the park failed.
                    if due <= now { now + after / 4 } else { due }
                }),
            }
        };
        let at = next_visit(now, left, self.tick, self.witness_beacon_every, self.quiet_visit_every);
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    /// Starts job planning once a writer makes progress or takes over an unparked segment with a root.
    async fn plan_jobs(&self, db_id: DatabaseId) {
        let serving = self.holdings.lock().get(&db_id).filter(|tenancy| tenancy.jobs.wants_root(tenancy.appended.is_some()))
            .map(|tenancy| Arc::clone(&tenancy.serving));
        let Some(serving) = serving else { return; };
        let Some(root) = serving.writer().job_root().await else { return; };
        let root = (root.through, root.digest);
        let demand = {
            let mut holdings = self.holdings.lock();
            holdings.get_mut(&db_id).filter(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving))
                .and_then(|tenancy| tenancy.jobs.observe(root))
        };
        let Some(demand) = demand else {
            return;
        };
        let _turn = self.cell.hold_turn(Db(db_id.uuid())).await;
        let current = self.holdings.lock().get(&db_id).is_some_and(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving));
        if current {
            self.run_jobs(db_id, &serving, demand).await;
        }
    }

    /// Whether `db_id` is unused for `after` and its source committed nothing in it.
    fn idle_for(&self, db_id: DatabaseId, after: Duration) -> bool {
        self.holdings.lock().get(&db_id).is_some_and(|tenancy| {
            tenancy.usage == Usage::Serving(0) && tokio::time::Instant::from_std(self.clock.runtime_now()).saturating_duration_since(tenancy.last_used) >= after && tenancy.serving.source_quiet_for(after)
        })
    }

    /// The writer's chores: its self-seal, its witness beacon, its reclaim pass and its Store closure scan. Answers
    /// whether it wants another visit within a tick: a chore failed, or more may be owed. A failure is logged and never
    /// stops the others: a `Fenced` beacon leaves `needs_reseal` set, and the next visit reseals.
    async fn chores(&self, db: Db) -> bool {
        let mut again = false;
        let serving = self.holdings.lock().get(&DatabaseId::from(db.0)).map(|tenancy| Arc::clone(&tenancy.serving));
        if let Some(serving) = serving
            && let Err(error) = serving.writer().observe_head().await
        {
            tracing::debug!(%db, code = %error.code, "A writer tick could not read the head");
        }
        if self.cell.writer(db).is_some_and(|writer| writer.seat.needs_reseal()) {
            self.reseal(db).await;
            again |= self.cell.writer(db).is_some_and(|writer| writer.seat.needs_reseal());
        }
        let Some(writer) = self.cell.writer(db) else { return again };
        if let Some(maintenance) = &writer.maintenance
            && maintenance.witness_beacon_due(self.witness_beacon_every)
            && let Err(error) = maintenance.witness_beacon().await
        {
            tracing::warn!(%db, code = %error.code, "A witness beacon failed; the next visit looks again");
            again = true;
        }
        again
    }

}

/// The writer tick is capped by the witness beacon interval and has a lower scheduling bound.
fn writer_tick(reseal_every: Duration, beta: Duration) -> Duration { reseal_every.min(beta).max(MIN_TICK) }

/// Storage's adapter handoff fenced and withdrew this database's writer (`SeatStatus::handed_off`).
pub(super) fn handed_off(serving: &DatabaseHandle) -> bool {
    serving.writer().status().handed_off
}

/// The writer a request for a handed-off database goes to: the one `db`'s checked head names, if not `me`. `None`
/// while the head still names `me` (the successor has not sealed yet).
async fn handed_off_writer(log: &PoolLog, db: Db, me: KeyDigest) -> Result<Option<KeyDigest>> {
    let log = log.database(db.0);
    let current = log.head().await.map_err(log_error)?;
    checked(&log, &current.value)?;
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
    let mut plan = JobPlan::Deferred { recovering: false };
    assert!(!plan.wants_root(false));
    assert!(JobPlan::Deferred { recovering: true }.wants_root(false));
    assert!(plan.wants_root(true));
    let first = (1, [1; 32]);
    let demand = plan.observe(first).expect("the first root after a write starts the planner");
    assert!(plan.observe(first).is_none());
    assert!(tokio::time::timeout(Duration::ZERO, demand.notified()).await.is_err());
    assert!(plan.observe((1, [2; 32])).is_none());
    tokio::time::timeout(Duration::ZERO, demand.notified()).await.unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn tenancy_cursors_advance_after_a_database_leaves_and_audit_wraps() {
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| Timestamp(10)));
    let ids = [1, 2, 3].map(DatabaseId::from_log_number);
    let now = Instant::now();
    let mut holdings = Tenancies::default();
    for id in ids {
        cell.create(id.uuid()).await;
        holdings.insert(id, Tenancy {
            serving: Arc::new(DatabaseHandle::open(cell.reader(id.uuid()).await)),
            transient_erase: false,
            last_used: now,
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
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let tenancy = |database| Tenancy {
        serving: Arc::new(DatabaseHandle::open(database)),
        transient_erase: false,
        last_used: now,
        usage: Usage::Serving(0),
        due: None,
        appended: None,
        jobs: JobPlan::Deferred { recovering: false },
    };
    let mut holdings = Tenancies::default();
    holdings.insert(db, tenancy(cell.reader(db.uuid()).await), now);
    let old = holdings.enter(db, now, WakeKind::Demand).unwrap();
    assert_eq!(holdings.requests, 1);

    holdings.insert(db, tenancy(cell.reader(db.uuid()).await), now);
    let replacement = holdings.enter(db, now, WakeKind::Demand).unwrap();
    holdings.record_progress(db, &old, now, Duration::from_secs(1));
    assert_eq!(holdings.get(&db).unwrap().appended, None);
    holdings.record_progress(db, &replacement, now, Duration::from_secs(1));
    assert_eq!(holdings.get(&db).unwrap().appended, Some(now));
    assert!(holdings.leave(db, &old, now).is_none());
    assert_eq!(holdings.requests, 1);
    assert!(holdings.leave(db, &replacement, now).is_some());
    assert_eq!(holdings.requests, 0);
}

#[cfg(test)]
#[tokio::test]
async fn only_erases_can_hold_a_transient_seat_and_the_last_release_makes_it_due() {
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let deadline = now + Duration::from_secs(60);
    let mut holdings = Tenancies::default();
    holdings.insert(db, Tenancy {
        serving: Arc::new(DatabaseHandle::open(cell.reader(db.uuid()).await)),
        transient_erase: true,
        last_used: now,
        usage: Usage::Serving(0),
        due: None,
        appended: None,
        jobs: JobPlan::Deferred { recovering: false },
    }, deadline);

    assert!(holdings.enter(db, now, WakeKind::Demand).is_none());
    let first = holdings.enter(db, now, WakeKind::Erasure).unwrap();
    let second = holdings.enter(db, now, WakeKind::Erasure).unwrap();
    holdings.leave(db, &first, now).unwrap();
    assert_eq!(holdings.next_due(), Some(deadline));
    holdings.leave(db, &second, now).unwrap();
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
#[test]
fn the_writer_tick_step_is_at_most_beta() {
    let second = Duration::from_secs(1);
    assert_eq!(writer_tick(second, second), second);
    assert_eq!(writer_tick(second, Duration::from_millis(250)), Duration::from_millis(250));
    assert_eq!(writer_tick(Duration::from_millis(200), second), Duration::from_millis(200));
    assert_eq!(writer_tick(second, Duration::ZERO), Duration::from_millis(100));
}

#[cfg(test)]
mod handoff_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use logkeeper_contract::{CellId, Heads, KeyDigest, Maintenance, Next, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::MemoryLog;
    use rtdb_store::directory::Db;
    use rtdb_log::PoolLog;

    use super::handed_off_writer;

    /// Right after an adapter handoff the old node answers no `Accept`: while the head still names it (the successor
    /// has not sealed), it answers not-held, and once the successor's seal moved the head, a redirect to it.
    #[tokio::test]
    async fn a_handed_off_database_sends_requests_to_the_head_not_to_the_old_writer() {
        let (old_key, new_key): (KeyDigest, KeyDigest) = ([1; 32], [2; 32]);
        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let verifier = world.lock().unwrap().identities();
        let node = |key: KeyDigest| {
            let handle = MemoryLog::handle(&world, key, NodeId(u128::from(key[0])), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots));
            PoolLog::new(Arc::new(handle), verifier.clone(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
        };
        let (old, successor) = (node(old_key), node(new_key));
        let db = Db(uuid::Uuid::new_v4());
        let (old_db, successor_db) = (old.database(db.0), successor.database(db.0));
        let created = old_db.create(Bytes::from_static(b"empty")).await.expect("create");
        let woken = old.heads.seal(&old_db.db, created.version, Next::Hot { checkpoint: None }).await.expect("wake");
        let segment = woken.head().value.segment().expect("hot");
        // The old node keeps its capability until its handoff withdrew it; dropping it here fences nothing.
        let (woken, _old_writer) = woken.into_parts();
        // The handoff fenced the old writer's segment and withdrew it; the successor's seal has not landed.
        old.maintenance.fence(&segment).await.expect("fence");
        assert_eq!(handed_off_writer(&old, db, old_key).await.expect("head"), None, "not held: retry");
        // The successor seals over the handed-off version.
        successor.heads.seal(&successor_db.db, woken.version, Next::Hot { checkpoint: None }).await.expect("seal");
        assert_eq!(handed_off_writer(&old, db, old_key).await.expect("head"), Some(new_key), "redirected to the successor");
    }
}
