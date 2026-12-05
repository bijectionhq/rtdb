//! The node side of serving a database (IDEAL draft 4 §2, SPEC r4 §3): wake, failover, park, planned move, drain and
//! the certificate's expiry standing, all through the head register.
//!
//! Authority is only the head register's: this node writes a database once its own CAS installed `Hot{segment, me}`
//! ([`crate::lifecycle::CellLifecycle`]), and its writer appends only to that segment (storage's
//! `SeatLifecycle::open_writer(Won)`). There is no acquire or give-up step, no lease, no read fence and no serving watchdog:
//! a writer that goes silent is fenced by the keepers and sealed over by another node after `q` (S1), and a fresh read
//! anywhere answers by the one reader rule, through the node's shared rounds (`cell::fresh`).
//!
//! This module is the node's adapter for the cell lifecycle's storage seam (`cell::seam`): [`NodeStorage`] opens a
//! writer over the storage domain and attaches it to the serving node, and [`NodeWriter`] parks, restores and forks
//! through the database it serves.

pub mod admission;
mod collect;
mod deadlines;
mod member;
mod watch;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_store::directory::log_ended::LogEnded;
use rtdb_log::FreshProbe;
use rtdb_fold_persisted::placed_roots::{ColdImage, ColdRoot};
use rtdb_keys::storage::crypt::lineage::ChildBirth;
use rtdb_fold_persisted::placed_roots::recovery::{ResealRefused, Withdrawn, Won};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_writer::{JobDispatcher, JobPacing, MultiDatabase, RecordedRestore, Roll};
use rtdb_types::applied_cut::RestoreScopeChange;
use rtdb_types::source::{SourceBinding, SourceCursor};
use rtdb_store::directory::{Db, Millis, NodeId as MemberNode, Pool};
use crate::registers::Registers;
use rtdb_identity::Clock as _;
use rtdb_erasure::{Collector, DisposalProgress, Reclamation};
use rtdb_tx::external_source::SourceFactories;
use crate::registers::member::{MemberKey, MemberRecord};
use rtdb_store::directory::registers::dropped::DropRecord;
use rtdb_store::directory::registers::terminal::TerminalCut;
use crate::registers::due::{DueKind, DueMarker};
use rtdb_store::directory::registers::named::SurvivingCut;
use crate::registers::ring_position;
use rtdb_store::directory::registers::suspension::WriterAdmission;
use rtdb_identity::{NodeIdentity, Standing};
use logkeeper_contract::{DurablePoint, Head, HeadVersion, KeyDigest, Lsn, Predecessor, Refusal, Versioned, Writer as LogWriter};
use rtdb_log::{DatabaseLog, KeeperWitness, PoolLog, WitnessSource, log_error};
use crate::{PlacementAt, PlacedOpenPermit, database_handle::DatabaseHandle};
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result, Timestamp};
use tokio::sync::Notify;
use tokio::sync::watch::Receiver;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::databases::{MemberWorkers, WriterDatabases, worker_client_tls};
use crate::edge::writer_digest;
use crate::decide::{Outcome, loss_undeclared};
use crate::lifecycle::{CellLifecycle, Options as CellOptions, Timing, checked};
use crate::seam::{
    BirthStorage, ChildWindow, DisposalStorage, DisposalWriter, ForkAt, ForkPoint, ForkSelection, ForkStorage,
    ForkWriter, Fut, LifecycleStorage, LossStorage, MaintenanceWriter, Owed, ParkWriter, ParkedSource,
    ParkedStorage, PreparedPark, ReadableFloor, RestorableRange, RestoreCheck, RestorePoints, RestoreStorage,
    RestoreWriter, RetainedForkSeals, SeatStorage, SeatWriter, SettledHead, SourceDeclaration, SourceWatch,
    SourceWriter, SuspensionWriter, WriterPorts,
};
use crate::wire::parse_writer;
use crate::timers::{Runner, TimerSink};
use admission::{Activation, Admission, AdmissionOptions, Admitted, Load, store_prefix};
use deadlines::Deadlines;
use crate::fresh::FreshProbes;
use crate::rank;
use crate::peer::{Answer, Dialer, NodeRef, Request, Verdict, catalog_name};
use rtdb_types::lineage::LineageDbId;

/// The install refusal for a record or page format this binary cannot read. Never a poison.
pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

/// How many `job_every` a written database waits for a new root before it plans again regardless.
pub const JOB_BACKSTOP: u32 = 20;

/// How long a planned move waits for its target to take the database over.
const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub struct AgentOptions {
    /// This node's zone, written to its member records.
    pub zone: String,
    /// The node's budgets and paces, which every activation is admitted against (`admission::decide`).
    pub admission: AdmissionOptions,
    /// Park a database nobody has used for this long (the idle policy): its deadline in the writer tick.
    pub park_after: Option<Duration>,
    /// How far ahead a member record's `expires_at` is set; it is refreshed every third of it.
    pub member_ttl: Duration,
    /// Databases a drain moves per second, most unflushed bytes first (§9 Q7).
    pub drain_per_second: u32,
    /// How often, before jitter, the node considers an audit of its storage domain's collection.
    pub collection_every: Duration,
    /// The least time between a written database's job passes. A database plans at open and when a visit finds a new
    /// root, and otherwise only [`JOB_BACKSTOP`] times this after its last pass.
    pub job_every: Duration,
    /// How often the node runs its share of the pool's `due/` timers.
    pub timers_every: Duration,
    /// The writer tick's step: how soon after an append, a use or a failed chore the tick visits a database.
    pub reseal_every: Duration,
    /// β: how long a written database's pending keeper witness may wait for an append before the writer tick appends a
    /// `Beacon` to fold it (`MultiDatabase::witness_beacon_due`). An append's database is visited β after it.
    pub witness_beacon_every: Duration,
    /// How often the writer tick visits a database that parks on no timer here (`park_after` unset, or in use).
    pub quiet_visit_every: Duration,
    /// The create and fork timers' bound, and the `awake` cover.
    pub timing: Timing,
    /// The member record's `cache` and `peer_cache` (`process::start_node` fills both).
    pub cache: Option<String>,
    pub peer_cache: Option<String>,
}

impl Default for AgentOptions {
    fn default() -> Self {
        Self {
            zone: "local".into(),
            admission: AdmissionOptions::default(),
            park_after: Some(Duration::from_secs(300)),
            member_ttl: Duration::from_secs(30),
            drain_per_second: 20,
            collection_every: Duration::from_secs(600),
            job_every: Duration::from_secs(30),
            timers_every: Duration::from_secs(5),
            reseal_every: Duration::from_secs(1),
            witness_beacon_every: Duration::from_secs(1),
            quiet_visit_every: Duration::from_secs(60),
            timing: Timing::default(),
            cache: None,
            peer_cache: None,
        }
    }
}

/// One database this node writes and serves: the head version its CAS installed.
struct Tenancy {
    version: u64,
    serving: Arc<DatabaseHandle>,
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
    held: BTreeMap<LineageDbId, Tenancy>,
    deadlines: Deadlines<LineageDbId>,
    requests: usize,
}

impl Tenancies {
    fn get(&self, db_id: &LineageDbId) -> Option<&Tenancy> { self.held.get(db_id) }
    fn get_mut(&mut self, db_id: &LineageDbId) -> Option<&mut Tenancy> { self.held.get_mut(db_id) }
    fn len(&self) -> usize { self.held.len() }

    /// Holds `tenancy` for `db_id`, replacing any it held, due for a visit at once.
    fn insert(&mut self, db_id: LineageDbId, mut tenancy: Tenancy, now: Instant) {
        self.remove(&db_id);
        tenancy.due = None;
        self.deadlines.schedule(db_id, &mut tenancy.due, now);
        self.requests += tenancy.usage.requests();
        self.held.insert(db_id, tenancy);
    }

    fn remove(&mut self, db_id: &LineageDbId) -> Option<Tenancy> {
        let mut tenancy = self.held.remove(db_id)?;
        self.deadlines.unschedule(*db_id, &mut tenancy.due);
        self.requests -= tenancy.usage.requests();
        Some(tenancy)
    }

    fn enter(&mut self, db_id: LineageDbId, now: Instant) -> Option<(Weak<DatabaseHandle>, u64)> {
        let tenancy = self.held.get_mut(&db_id)?;
        if handed_off(&tenancy.serving) { return None; }
        let Usage::Serving(requests) = &mut tenancy.usage else { return None };
        *requests += 1;
        tenancy.last_used = now;
        self.requests += 1;
        Some((Arc::downgrade(&tenancy.serving), tenancy.version))
    }

    fn leave(&mut self, db_id: LineageDbId, attachment: &Weak<DatabaseHandle>, now: Instant) -> Option<Arc<DatabaseHandle>> {
        let tenancy = self.held.get_mut(&db_id)?;
        if attachment.as_ptr() != Arc::as_ptr(&tenancy.serving) { return None; }
        let Usage::Serving(requests) = &mut tenancy.usage else { return None };
        *requests -= 1;
        tenancy.last_used = now;
        self.requests -= 1;
        Some(Arc::clone(&tenancy.serving))
    }

    /// Brings `db_id`'s next visit forward to `at`. Answers whether the tick must wake for it.
    fn schedule(&mut self, db_id: LineageDbId, at: Instant) -> bool {
        let Some(tenancy) = self.held.get_mut(&db_id) else { return false };
        self.deadlines.schedule(db_id, &mut tenancy.due, at)
    }

    /// The databases due by `now`, out of the queue until their visit schedules them again.
    fn take_due(&mut self, now: Instant) -> Vec<LineageDbId> {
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

struct Parking { agent: Weak<Agent>, db_id: LineageDbId, version: u64 }

impl Drop for Parking {
    fn drop(&mut self) {
        let Some(agent) = self.agent.upgrade() else { return };
        if let Some(tenancy) = agent.holdings.lock().get_mut(&self.db_id)
            && tenancy.version == self.version && tenancy.usage == Usage::Parking
        {
            tenancy.usage = Usage::Serving(0);
        }
    }
}

/// Keeps a database in use until an admitted operation releases it.
pub struct InUse { agent: Weak<Agent>, db_id: LineageDbId, attachment: Weak<DatabaseHandle> }

impl Drop for InUse {
    fn drop(&mut self) {
        let Some(agent) = self.agent.upgrade() else { return };
        let serving = agent.holdings.lock().leave(self.db_id, &self.attachment, agent.clock.runtime_now().into());
        let Some(serving) = serving else { return };
        agent.visit_soon(self.db_id);
        // After an append error: an operation that ends on a writer whose segment a member fenced, or whose member
        // was lost, reseals now rather than at the next tick.
        if serving.control().try_lock().is_ok_and(|database| database.seat_status().needs_reseal())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let db = Db(self.db_id.0);
            runtime.spawn(async move { agent.reseal(db).await });
        }
    }
}

pub struct Agent {
    clock: &'static dyn rtdb_types::HostClock,
    me: Weak<Agent>,
    /// This node's id as its certificate names it.
    node_id: String,
    pool: Pool,
    member: MemberNode,
    membership: Arc<crate::membership::Membership>,
    registers: Registers,
    /// Dials the node a planned move hands a database to, so that it seals the head to itself.
    dialer: Dialer,
    databases: Arc<dyn WriterDatabases>,
    jobs: Arc<JobDispatcher>,
    /// The source kinds this node runs for the databases it writes.
    sources: SourceFactories,
    node: Arc<dyn AgentNode>,
    /// This node's own pool's log.
    log: PoolLog,
    /// One fresh probe per database, so the node's fresh reads of it share rounds.
    fresh: FreshProbes,
    cell: Arc<CellLifecycle>,
    /// The key a `Hot` head names this node by.
    writer_key: KeyDigest,
    /// The peer address this node advertises on its member record.
    addr: String,
    options: AgentOptions,
    /// The certificate's renewal standing (P6): `Expiring` moves everything away and refuses wakes until `Serving`.
    standing: Receiver<Standing>,
    holdings: Mutex<Tenancies>,
    /// Woken when a database's next visit becomes the writer tick's earliest deadline.
    rescheduled: Notify,
    admission: Admission,
    draining: AtomicBool,
    /// Eager flushes after an open (`Agent::cover_rolled`) that failed; each leaves its drop to the next flush.
    cover_failures: AtomicU64,
    /// Cancelled when the node must exit: drained, or certificate expired.
    exit: CancellationToken,
}

/// Executes lifecycle acts on this node and follows the current writer inside its pool.
pub struct PoolActs {
    agent: OnceLock<Weak<Agent>>,
    dialer: Dialer,
}

impl PoolActs {
    pub fn new(identity: &NodeIdentity, clock: &'static dyn rtdb_types::HostClock) -> Result<Self> {
        Ok(Self {
            agent: OnceLock::new(),
            dialer: Dialer::new(identity.clone(), crate::control::ACT_TIMEOUT, Arc::new(clock))?,
        })
    }

    pub fn install(&self, agent: &Arc<Agent>) { let _ = self.agent.set(Arc::downgrade(agent)); }

    fn agent(&self, pool: &Pool) -> Result<Arc<Agent>> {
        let agent = self.agent.get().and_then(Weak::upgrade)
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", "The pool node is not serving yet"))?;
        if agent.pool() != pool {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-pool", format!("This node cannot act in {pool}")));
        }
        Ok(agent)
    }
}

impl crate::control::Acts for PoolActs {
    fn act<'a>(&'a self, pool: &'a Pool, _db: Option<Db>, act: &'a crate::wire::Act) -> Fut<'a, crate::wire::Acted> {
        Box::pin(async move {
            let agent = self.agent(pool)?;
            let mut answer = crate::wire::run(agent.cell(), act.clone()).await?;
            for _ in 0..3 {
                let Outcome::Redirect { writer } = answer.outcome.outcome()? else { return Ok(answer); };
                let addr = agent.node_of(writer).await.and_then(|member| member.addr)
                    .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-unlisted", "The writing member has no address"))?;
                let (reply, _, peer) = self.dialer.request(&addr, &Request::Act(act.clone())).await?;
                if peer.scope.pool() != pool.as_str() || peer.key != writer {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-moving", "The writer address changed; retry"));
                }
                answer = match reply {
                    Answer::Acted(answer) => answer,
                    Answer::Refused { code, message } => return Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
                    _ => return Err(Anomaly::fault("rtdb.multi/act-answer", "A node answered a lifecycle act with something else")),
                };
            }
            Ok(answer)
        })
    }

    fn writer<'a>(&'a self, pool: &'a Pool, writer: KeyDigest) -> Fut<'a, Option<NodeRef>> {
        Box::pin(async move { Ok(self.agent(pool)?.node_of(writer).await) })
    }
}

/// Publishes writer attachments in the local serving catalog and owns its open reservations.
#[async_trait::async_trait]
pub trait AgentNode: Send + Sync {
    fn available_memory(&self) -> u64;
    fn reserve_open(&self) -> Result<Option<PlacedOpenPermit>>;
    fn reopen(&self, name: &str) -> Box<dyn Send>;
    fn attached(&self, name: &str) -> bool;

    async fn attach(
        &self, name: String, handle: Arc<DatabaseHandle>, placement: PlacementAt, permit: PlacedOpenPermit,
        access: Option<rtdb_types::tenant_access::TenantAccess>, pool: String, feed_key: Vec<u8>,
    ) -> Result<()>;

    async fn detach(&self, name: String) -> Result<()>;
}

pub enum AdapterWriter {
    Local { catalog: String, hold: InUse },
    Peer(Box<dyn crate::peer::Transport>),
}

pub struct AgentParts {
    pub clock: &'static dyn rtdb_types::HostClock,
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub logs: crate::lifecycle::LifecycleLogs,
    pub databases: Arc<dyn WriterDatabases>,
    pub sources: SourceFactories,
    pub node: Arc<dyn AgentNode>,
    pub addr: String,
    pub standing: Receiver<Standing>,
    pub options: AgentOptions,
}

impl Agent {
    pub fn new(parts: AgentParts) -> Result<Arc<Self>> {
        let AgentParts { clock, identity, registers, logs, databases, sources, node, addr, standing, options } = parts;
        let node_id = identity.node().to_string();
        let pool = crate::peer::own_pool(&identity.scope())?;
        let writer_key: KeyDigest = identity.key().digest();
        let member = MemberNode::new(node_id.clone());
        let workers = databases.workers().unwrap_or_else(|| MemberWorkers::new(Arc::default(), pool.clone(), clock));
        let membership = Arc::clone(workers.membership());
        let jobs = Arc::new(JobDispatcher::new(
            databases.storage().clone(),
            workers,
            worker_client_tls(&identity)?,
        ));
        let storage = Arc::new(NodeStorage { agent: OnceLock::new() });
        let ports = LifecycleStorage {
            birth: storage.clone(), seat: storage.clone(), parked: storage.clone(),
            forks: storage.clone(), restore: storage.clone(), loss: storage.clone(), disposal: storage.clone(),
            source_watch: Some(storage.clone()), fork_seals: Some(storage.clone()),
        };
        let cell = CellLifecycle::new(registers.clone(), logs, ports, CellOptions {
            cell: rtdb_store::directory::Cell::new(identity.scope().cell.to_string()),
            pool: pool.clone(),
            node: member.clone(),
            me: writer_key,
            timing: options.timing,
        }, clock)?;
        let log = cell.log().clone();
        let dialer = Dialer::new(identity.clone(), TAKEOVER_WITHIN, Arc::new(clock))?;
        let admission = Admission::new(options.admission, clock);
        let agent = Arc::new_cyclic(|me| Self {
            me: me.clone(), node_id, pool, member, membership, registers, dialer, databases, jobs, sources, node,
            fresh: FreshProbes::new(log.clone()), log, cell,
            clock, writer_key, addr, options, standing, holdings: Default::default(), rescheduled: Notify::new(), admission,
            draining: AtomicBool::new(false), cover_failures: AtomicU64::new(0), exit: CancellationToken::new(),
        });
        let _ = storage.agent.set(Arc::downgrade(&agent));
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { &self.node_id }
    pub fn pool(&self) -> &Pool { &self.pool }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn is_draining(&self) -> bool { self.draining.load(Ordering::Acquire) }

    /// How many eager flushes after an open (`Agent::cover_rolled`) failed. None withdrew its writer.
    pub fn cover_failures(&self) -> u64 { self.cover_failures.load(Ordering::Relaxed) }
    pub fn databases(&self) -> &Arc<dyn WriterDatabases> { &self.databases }
    pub fn cell(&self) -> &Arc<CellLifecycle> { &self.cell }
    /// The node's admission: what every activation here is admitted against, and what it decided
    /// ([`Admission::observed`]).
    pub fn admission(&self) -> &Admission { &self.admission }

    /// `db`'s fresh probe on this node: every fresh read of `db` here, its writer's included, shares its rounds
    /// (`cell::fresh::position`).
    pub fn fresh_probe(&self, db: Db) -> FreshProbe { self.fresh.of(db) }

    /// The commit-time timer sink storage's writers arm through before they acknowledge (`cell::timers`).
    pub fn timer_sink(registers: Registers, pool: Pool, node: &str) -> Arc<TimerSink> { TimerSink::new(registers, pool, node) }

    /// The databases this node writes, with the head versions its CAS installed.
    pub fn held(&self) -> BTreeMap<LineageDbId, u64> { self.holdings.lock().held.iter().map(|(db_id, tenancy)| (*db_id, tenancy.version)).collect() }

    /// Runs the node's background duties until cancelled: the member record, the certificate standing, the storage
    /// domain's collection, the node's share of the pool's `due/` timers and the writer tick, which parks idle
    /// databases too.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            Arc::clone(&self).run_member(cancellation.clone()),
            Arc::clone(&self).run_standing(cancellation.clone()),
            Arc::clone(&self).run_timers(cancellation.clone()),
            Arc::clone(&self).run_writer_tick(cancellation.clone()),
            Arc::clone(&self).run_audit(cancellation),
        );
    }

    async fn run_timers(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            self.timer_runner().run(self.options.timers_every, self.clock, &self.membership, cancellation.clone()),
            self.restore_drop_timers(cancellation.clone()),
            crate::source_watch::run(self.registers.clone(), self.cell.cell().clone(), self.pool.clone(), self.timer_runner().me.clone(),
                self.sources.clone(), self.clock, &self.membership, cancellation),
        );
    }

    /// Restores timers for drop records left by nodes that cleared the timer as soon as the files went.
    async fn restore_drop_timers(&self, cancellation: CancellationToken) {
        let mut after = None;
        loop {
            let restored = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                result = restore_drop_timer_page(&self.registers, &self.pool, self.member.as_str(), after, 64) => result,
            };
            match restored {
                Ok(Some(last)) => after = Some(last),
                Ok(None) => return,
                Err(error) => tracing::warn!(code = %error.code, "Could not restore a page of drop timers; retrying"),
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(self.options.timers_every) => {}
            }
        }
    }

    /// This node's runner of its pool's `due/` timers, as its timer loop runs it: a test or a tool fires one marker
    /// through it ([`Runner::fire`]).
    pub fn timer_runner(&self) -> Arc<Runner> {
        Arc::new(Runner {
            registers: self.registers.clone(), pool: self.pool.clone(),
            me: MemberKey { ring: ring_position(self.member_record().rank_id(&self.member)), node: self.member.clone() },
            log: self.log.clone(),
            requests: Arc::new(self.cell.timer_requests()),
            awake: self.options.timing.awake, batch: 64,
        })
    }

    /// Marks the database `db_id` in use for an operation, if this node writes it.
    /// A database storage's adapter handoff withdrew ([`handed_off`]) is not held: the request goes on to activation,
    /// which redirects it.
    pub fn use_holding(&self, db_id: LineageDbId) -> Option<(InUse, u64)> {
        let (attachment, version) = self.holdings.lock().enter(db_id, self.clock.runtime_now().into())?;
        Some((InUse { agent: self.me.clone(), db_id, attachment }, version))
    }

    pub async fn admit_adapter_database(
        &self, name: &str, user: Option<&str>,
    ) -> Result<LineageDbId> {
        let db_id = self.cell.serving_database(name).await?
            .ok_or_else(|| Anomaly::gone("The pool has no binding for this database"))?;
        if self.tenant_access(Db(db_id.0)).await?.is_some_and(|access| !access.admits(user)) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/adapter-access", "This principal cannot access the database"));
        }
        Ok(db_id)
    }

    pub async fn adapter_reader(&self, db_id: LineageDbId) -> Result<DatabaseHandle> {
        self.cell.open_adapter_reader(self.databases.as_ref(), db_id).await
    }

    pub async fn adapter_writer(
        &self, db_id: LineageDbId, certificate: Option<[u8; 32]>, remote: Option<SocketAddr>, relayed: bool,
    ) -> Result<AdapterWriter> {
        let local = || self.use_holding(db_id).map(|(hold, _)| AdapterWriter::Local {
            catalog: crate::peer::catalog_name(db_id),
            hold,
        });
        if let Some(target) = local() { return Ok(target); }
        if relayed { return Err(not_held()); }
        let verdict = if let Some(writer) = self.cell.remote_writer(Db(db_id.0)).await?
            && let Some(to) = self.node_of(writer).await
        {
            Verdict::Redirect { to: Some(to) }
        } else {
            self.wake_verdict(db_id).await?
        };
        match verdict {
            Verdict::Accept { .. } => local().ok_or_else(not_held),
            Verdict::Redirect { to: Some(NodeRef { node, addr: Some(addr) }) } => {
                let (answer, stream, peer) = self.dialer.request(&addr, &Request::Adapter {
                    client_certificate: certificate, client_addr: remote,
                }).await?;
                if !peer.scope.same_pool(&self.dialer.identity().scope()) || peer.node.to_string() != node
                    || answer != Answer::AdapterReady
                {
                    return Err(crate::peer::unauthenticated());
                }
                Ok(AdapterWriter::Peer(Box::new(stream)))
            }
            Verdict::Gone { .. } => Err(Anomaly::gone("The database no longer serves in this pool")),
            _ => Err(not_held()),
        }
    }

    async fn tenant_access(&self, db: Db) -> Result<Option<rtdb_types::tenant_access::TenantAccess>> {
        use crate::registers::name::NameRecord;
        use rtdb_types::tenant_access::TenantAccess;
        let Some(named) = self.registers.shared().named_records().binding(self.cell.cell(), db).await? else { return Ok(None); };
        let Some(provisioned) = named.provisioned else { return Ok(None); };
        let bound = self.registers.names().name(&self.pool, &named.name).await?
            .and_then(|name| NameRecord::serving(&name.value)) == Some(db);
        Ok(Some(if bound { provisioned.access } else { TenantAccess::Hidden }))
    }

    /// Serves `db_id` here if this node writes it, wakes it if it is parked, fails it over if its writer is silent, and
    /// otherwise redirects to its writer. `Accept` carries the serving scope this node installed.
    pub async fn wake_verdict(&self, db_id: LineageDbId) -> Result<Verdict> {
        if matches!(self.tenant_access(Db(db_id.0)).await?, Some(rtdb_types::tenant_access::TenantAccess::Hidden)) {
            return Ok(Verdict::Gone { rescope: None });
        }
        self.wake_with(db_id, false).await
    }

    /// A planned move's second half: the old writer stopped and fenced its segment and asks this node to seal the head
    /// to itself (`Hot{old} → Hot{me}`), since a seal installs only the sealer's own key.
    pub async fn take_over(&self, db_id: LineageDbId) -> Result<Verdict> { self.wake_with(db_id, true).await }

    async fn wake_with(&self, db_id: LineageDbId, takeover: bool) -> Result<Verdict> {
        if self.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        let db = Db(db_id.0);
        self.registers.shared().quarantines().require_clear(self.cell.cell(), db).await?;
        if let Some(verdict) = self.held_verdict(db_id).await { return verdict; }
        let failover = takeover || self.writer_silent(db).await?;
        let admitted = match self.admit(if failover { Activation::Failover } else { Activation::Wake }, db).await {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        let outcome = self.cell.wake(db, failover).await;
        drop(admitted);
        self.verdict(db, outcome).await
    }

    /// An adapter handoff's successor seal (`CellLifecycle::seal_handoff`): the old writer of `db_id` replied
    /// `last_writer` and the epoch `handed + 1`, and withdrew; this node seals the head to itself expecting `handed`.
    /// Admitted as a failover. A head that moved since the handoff answers as an activation would.
    pub async fn seal_handoff(&self, db_id: LineageDbId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict> {
        if self.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        let db = Db(db_id.0);
        self.registers.shared().quarantines().require_clear(self.cell.cell(), db).await?;
        if let Some(verdict) = self.held_verdict(db_id).await {
            self.cell.registers().shared().suspensions().admission(self.cell.cell(), db).await?.require_unsuspended(&self.log.database(db.0).db)?;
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

    /// The verdict for `db_id` when this node holds it: `Accept`, unless storage's adapter handoff withdrew its writer
    /// ([`handed_off`]). Then never `Accept`: a redirect to the writer the checked head names, once the successor
    /// sealed over it, else the retryable not-held refusal while the head still names this node. `handed_off` reads false
    /// while the database's lock is busy, so this is a hint; the writer tick's drop stays the backstop. `None` when
    /// this node does not hold `db_id`.
    async fn held_verdict(&self, db_id: LineageDbId) -> Option<Result<Verdict>> {
        let serving = {
            let mut holdings = self.holdings.lock();
            let tenancy = holdings.get_mut(&db_id)?;
            tenancy.last_used = self.clock.runtime_now().into();
            Arc::clone(&tenancy.serving)
        };
        if !handed_off(&serving) {
            return Some(self.writing_verdict(Db(db_id.0)).await);
        }
        Some(match handed_off_writer(&self.log, Db(db_id.0), self.writer_key).await {
            Ok(Some(writer)) => Ok(Verdict::Redirect { to: self.node_of(writer).await }),
            Ok(None) => Err(not_held()),
            Err(error) => Err(error),
        })
    }

    /// The verdict a wake, takeover or handoff seal of `db` answers.
    async fn verdict(&self, db: Db, outcome: Result<Outcome>) -> Result<Verdict> {
        match outcome {
            Ok(Outcome::Writing { .. }) => self.writing_verdict(db).await,
            Ok(Outcome::Redirect { writer }) => Ok(Verdict::Redirect { to: self.node_of(writer).await }),
            Ok(Outcome::Elsewhere { pool }) => Ok(Verdict::Gone { rescope: Some(pool.to_string()) }),
            Ok(Outcome::Gone) => Ok(Verdict::Gone { rescope: None }),
            Ok(_) => Ok(Verdict::Redirect { to: None }),
            Err(error) if error.code == FORMAT_UNSUPPORTED => Ok(Verdict::Redirect { to: None }),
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
    async fn writer_silent(&self, db: Db) -> Result<bool> {
        let writer = match self.log.database(db.0).head().await {
            Ok(Versioned { value: Head::Hot { writer, .. }, .. }) if writer != self.writer_key => writer,
            _ => return Ok(false),
        };
        let now = self.clock.unix_millis();
        let advertised = self.registers.members().member_by_writer(&self.pool, &writer_digest(writer)).await.ok().flatten();
        Ok(!advertised.is_some_and(|(_, record)| record.expires_at > now))
    }

    /// The member advertising writer key `writer`, as a redirect names it.
    async fn node_of(&self, writer: KeyDigest) -> Option<NodeRef> {
        let (key, record) = self.registers.members().member_by_writer(&self.pool, &writer_digest(writer)).await.ok()??;
        (record.role == crate::registers::member::MemberRole::Node && record.expires_at > self.clock.unix_millis())
            .then(|| NodeRef { node: key.node.to_string(), addr: Some(record.addr) })
    }

    /// The writer key and address of the member whose node id is `node`.
    async fn member_named(&self, node: &str) -> Option<(KeyDigest, String)> {
        let (_, record) = self.registers.members().member_by_node(&self.pool, &MemberNode::new(node)).await.ok()??;
        Some((parse_writer(&record.key_digest)?, record.addr))
    }

    /// Node admission over the node's budgets (`admission::decide`): a recovery queues where a wake refuses.
    async fn admit(&self, activation: Activation, db: Db) -> std::result::Result<Admitted<'_>, OverloadCause> {
        self.admission.admit(activation, db.0, store_prefix(db.0), || self.load()).await
    }

    /// The node's own load, as admission reads it.
    fn load(&self) -> Load {
        let holdings = self.holdings.lock();
        Load {
            memory_available: self.node.available_memory(),
            open: holdings.len(),
            writes_in_flight: holdings.requests,
        }
    }

    /// Rolls `db` if its writer must (`CellLifecycle::reseal`), in place unless its segment may be fenced, logging a
    /// failure: the writer tick's and an append error's check. A roll covers the segment it left at once, as an open does.
    pub(crate) async fn reseal(&self, db: Db) {
        // A roll is not a move: a session on the database reads on across the reopen of its serving attachment.
        let name = catalog_name(LineageDbId(db.0));
        match self.cell.reseal_reopening(db, || self.node.reopen(&name)).await {
            Ok(true) => {
                tracing::info!(%db, "The writer rolled onto a fresh segment");
                let serving = self.holdings.lock().get(&LineageDbId(db.0)).map(|tenancy| Arc::clone(&tenancy.serving));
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
        let current = self.holdings.lock().get(&LineageDbId(db.0)).is_some_and(|tenancy| Arc::ptr_eq(&tenancy.serving, &serving));
        if !current { return }
        let flushed = Box::pin(async { serving.control().lock().await.flush_writer().flush().await }).await;
        if let Err(error) = flushed {
            self.cover_failures.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%db, code = %error.code, message = ?error.message,
                "The fenced segment below the new writer was not covered and dropped; the next flush drops it");
        }
    }

    /// The successor `parent`'s head names as the one it was lost to: `Some` only for a lost `End` that passes
    /// `checked`. A declaration Logkeeper refused leaves `parent` un-ended, so its successor is named by nothing.
    async fn lost_to(&self, parent: uuid::Uuid) -> Result<Option<uuid::Uuid>> {
        Ok(self.lost_end(parent).await?.map(rtdb_types::lost_end::LostEnd::successor))
    }

    /// The witness of `db`'s declared loss, from its checked head: `None` unless its `End` names a successor.
    async fn lost_end(&self, db: uuid::Uuid) -> Result<Option<rtdb_types::lost_end::LostEnd>> {
        let log = self.log.database(db);
        let head = match log.head().await {
            Ok(versioned) => versioned.value,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        checked(&log, &head)?;
        Ok(rtdb_types::lost_end::LostEnd::checked(db, &head).ok())
    }

    /// Whether `db` may serve, given the parent it succeeds as a declared loss, if any (storage's
    /// `MultiDatabase::lost_parent`): only once the parent's checked `End` names it as its lost successor.
    async fn loss_declared(&self, db: Db, lost_parent: Option<uuid::Uuid>) -> Result<bool> {
        let Some(parent) = lost_parent else { return Ok(true) };
        let log = self.log.database(db.0);
        if log.scoped_heads.is_some() {
            let observed = log.observe_head().await.map_err(log_error)?;
            return Ok(observed.checked_loss_basis(&log.db).map_err(log_error)?
                .is_some_and(|(_, proof)| proof.predecessor == parent.into_bytes()));
        }
        Ok(self.lost_to(parent).await? == Some(db.0))
    }

    /// Opens a writer on the `Hot` head `won` this node's CAS installed, and attaches it to the serving node.
    ///
    /// - A wake opens from the `Cold` head it sealed, with no tail.
    /// - A failover or planned move opens from the newest root object, with the fenced segments above it.
    ///
    /// `writer` is the capability the CAS's seal returned (`Sealed::Hot`): the only one that appends to the segment `won`
    /// names. Any refusal here drops it, which zeroizes its keys; the head stays `Hot{me}` with no writer, which the
    /// next request self-seals or the `awake` timer fails over.
    async fn open(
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
        if let Head::Cold { through, chain, .. } = &previous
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
            cold @ Head::Cold { .. } => Won {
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
    async fn open_won(&self, db: Db, won: Won, admission: WriterAdmission) -> Result<Arc<WriterPorts>> {
        let db_id = LineageDbId(db.0);
        let version = won.version;
        let segment = won.segment().id.0;
        let feed_key = won.segment().genesis.feed_key.as_bytes().to_vec();
        // A roll, a failover or a move: fenced segments lie below the new one. A pending flush cut of another writer's
        // carries its committed seal, so the new writer covers and drops them as it would its own.
        let rolled = !won.tail.is_empty();
        let permit = self.node.reserve_open()?.ok_or_else(|| {
            Anomaly::overloaded_with(OverloadCause::AwakeState, "The node has no free database open slot")
        })?;
        let mut database = self.databases.writer_database(db_id).await?;
        database.seat_lifecycle().read_fresh(self.fresh.of(db));
        database.seat_lifecycle().admit_writes(admission);
        database.seat_lifecycle().open_writer(won).await?;
        if !self.loss_declared(db, database.lost_parent()).await? {
            return Err(loss_undeclared(db));
        }
        let access = self.tenant_access(db).await?;
        let agent = self.me.clone();
        database.on_local_progress(move || {
            if let Some(agent) = agent.upgrade() {
                agent.appended(db_id, version.0);
            }
        });
        let serving = Arc::new(DatabaseHandle::open(database));
        let placement = PlacementAt { database: db_id.0, version: version.0, segment };
        self.node.attach(catalog_name(db_id), Arc::clone(&serving), placement, permit, access, self.pool.to_string(), feed_key).await?;
        let now = Instant::from_std(self.clock.runtime_now());
        self.holdings.lock().insert(db_id, Tenancy {
            version: version.0, serving: Arc::clone(&serving), last_used: now, usage: Usage::Serving(0), due: None, appended: None,
            jobs: JobPlan::Deferred { recovering: rolled },
        }, now);
        self.rescheduled.notify_one();
        // A suspended writer commits no ingested batch: its source starts with the writer a resume opens.
        if matches!(admission, WriterAdmission::Serving { .. }) {
            self.run_source(db_id, &serving).await;
        }
        if rolled && let Some(agent) = self.me.upgrade() {
            let serving = Arc::clone(&serving);
            tokio::spawn(async move { agent.cover_rolled(db, serving).await });
        }
        let writer = Arc::new(NodeWriter { agent: self.me.clone(), db_id, serving });
        Ok(Arc::new(WriterPorts {
            seat: writer.clone(), park: writer.clone(), forks: writer.clone(), restore: writer.clone(),
            disposal: writer.clone(), source: writer.clone(), suspension: writer.clone(),
            maintenance: Some(writer.clone()), parked_source: Some(writer),
        }))
    }

    async fn run_jobs(&self, db_id: LineageDbId, serving: &DatabaseHandle, demand: Arc<Notify>) {
        let pacing = JobPacing { every: self.options.job_every, backstop: self.options.job_every * JOB_BACKSTOP };
        if let Err(error) = serving.run_jobs(Arc::clone(&self.jobs), pacing, demand).await {
            tracing::warn!(%db_id, code = %error.code, "The job loop did not start; the database serves without compaction");
        }
    }

    /// Starts the database's source ingest, if it runs a source. Like the job loop it is not on the open's path: a source
    /// that does not start is logged and the database serves without ingesting it.
    async fn run_source(&self, db_id: LineageDbId, serving: &DatabaseHandle) {
        if let Err(error) = serving.run_source(&self.sources).await {
            tracing::warn!(%db_id, code = %error.code, "The source did not start; the database serves without ingesting it");
        }
    }

    /// Closes the node's view of `db_id`: it stops answering for it once the detach returns.
    async fn close_view(&self, db_id: LineageDbId) {
        let name = catalog_name(db_id);
        if self.node.attached(&name)
            && let Err(error) = self.node.detach(name).await
        {
            tracing::warn!(%db_id, code = %error.code, "The local detach failed");
        }
    }

    /// Ends this node's serving of `db_id` after a seal moved its head away (or a failed one left it `Hot{me}` with no
    /// writer): out of the map, view closed, write pipeline and jobs stopped.
    async fn retire(&self, db_id: LineageDbId) {
        let removed = self.holdings.lock().remove(&db_id);
        self.close_view(db_id).await;
        if let Some(tenancy) = removed
            && let Err(error) = tenancy.serving.shutdown_writer().await
        {
            tracing::warn!(%db_id, code = %error.code, "The writer did not shut down cleanly");
        }
    }

    /// A planned move (`Hot{me} → Hot{to}`), or with no `to`, a park. Nothing happens unless this node writes `db_id`.
    pub async fn hand_off(&self, db_id: LineageDbId, to: Option<String>) -> Result<()> {
        let db = Db(db_id.0);
        match to {
            Some(to) => {
                let (key, addr) = self.member_named(&to).await.ok_or_else(|| {
                    Anomaly::incorrect("rtdb.multi/move-to", format!("{to} advertises no member record"))
                })?;
                self.hand_over(db, key, &addr).await
            }
            None => self.cell.park(db).await.map(drop),
        }
    }

    /// Park when idle (`Hot{me} → Cold{root, through: E}`): storage's `park_cold`, the timers it owes, `seal_parked`.
    pub async fn park(&self, db_id: LineageDbId) -> Result<()> {
        self.cell.park_if(Db(db_id.0), || {
            let mut holdings = self.holdings.lock();
            let tenancy = holdings.get_mut(&db_id)?;
            if tenancy.usage != Usage::Serving(0) { return None; }
            tenancy.usage = Usage::Parking;
            Some(Parking { agent: self.me.clone(), db_id, version: tenancy.version })
        }).await.map(drop)
    }

    /// A planned move to the member `to` at `addr`: this node stops, drains and fences its segment, then asks `to` to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db: Db, to: KeyDigest, addr: &str) -> Result<()> {
        if self.cell.move_writer(db, to).await? != (Outcome::Redirect { writer: to }) { return Ok(()); }
        let db_id = LineageDbId(db.0);
        match self.dialer.request(addr, &Request::Takeover { db_id }).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            other => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/takeover",
                format!("{addr} did not take {db_id} over ({other:?}); it fails over after q"))),
        }
    }

    /// Drain: member `draining`, then each database moves to its `rank` successor, most unflushed bytes first, at the
    /// drain rate; then the member record goes. Databases left at the stop timeout fail over after `q`.
    pub async fn drain(&self) -> Result<()> {
        self.draining.store(true, Ordering::Release);
        let key = match self.registers.members().advertise_member(&self.pool, &self.member, &self.member_record()).await {
            Ok(key) => Some(key),
            Err(error) => {
                tracing::warn!(code = %error.code, "Could not mark the member draining; moving anyway");
                None
            }
        };
        if let Err(error) = self.refresh_membership().await {
            tracing::warn!(code = %error.code, "Could not publish changed pool membership");
        }
        self.move_all().await;
        if let Some(key) = key
            && let Err(error) = self.registers.members().withdraw_member(&self.pool, &key).await
        {
            tracing::warn!(code = %error.code, "Could not delete the member record; it expires on its own");
        }
        self.exit.cancel();
        Ok(())
    }

    fn ranked_successors(&self, db: Db, now: Millis) -> Vec<rank::Candidate> {
        self.membership.pool(&self.pool).into_iter()
            .flat_map(|snapshot| snapshot.rank(&db.to_string(), now, None))
            .filter(|candidate| candidate.key.node != self.member).collect()
    }

    /// Moves every written database to its `rank` successor, most unflushed bytes first (§9 Q7), paced by the drain
    /// rate; one with no successor parks.
    async fn move_all(&self) {
        let pace = Duration::from_secs(1) / self.options.drain_per_second.max(1);
        for db in self.cell.storm_order() {
            let now = self.clock.unix_millis();
            let ranked = self.ranked_successors(db, now);
            let successor = ranked.iter()
                .find_map(|candidate| Some((parse_writer(&candidate.record.key_digest)?, candidate.record.addr.clone())));
            let moved = match successor {
                Some((to, addr)) => self.hand_over(db, to, &addr).await,
                None => self.cell.park(db).await.map(drop),
            };
            if let Err(error) = moved {
                tracing::warn!(%db, code = %error.code, "A drain move failed; the database fails over after q");
            }
            tokio::time::sleep(pace).await;
        }
    }

    /// Advances disposal and then expiry of the drop record, as the `dispose` timer asks.
    /// `Some(at)` asks the timer to fire again at `at` (milliseconds).
    pub async fn dispose_until(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let db = Db(ended.db());
        if self.registers.shared().quarantines().quarantine(self.cell.cell(), db).await?.is_some_and(|record| record.active())
            && matches!(self.log.database(db.0).head().await.map_err(log_error)?.value, Head::End { root: None, .. })
        {
            self.page_unfinished_drop(db.0).await;
            return Ok(Some(self.clock.unix_millis() + DISPOSAL_RETRY_MS));
        }
        let step = self.dispose_step(ended).await;
        if !matches!(step, Ok(None)) {
            self.page_unfinished_drop(ended.db()).await;
            return step;
        }
        let now = self.clock.unix_millis();
        if self.databases.storage().disposed(ended.db()).await? {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        let witnesses = KeeperWitness::new(&self.log.database(ended.db()));
        collect_drop_record(&self.registers, &self.pool, Db(ended.db()), now, &witnesses).await
    }

    /// Pages `db`'s unfinished disposal against the deadline its drop act recorded in this pool, or unconditionally where
    /// that record cannot be read.
    async fn page_unfinished_drop(&self, db: uuid::Uuid) {
        let collector = Collector::over(&self.databases.storage());
        match self.registers.shared().drops().dropped(&self.pool, Db(db)).await {
            Ok(Some(record)) => {
                collector.page_unfinished_drop(db, Some(Timestamp(record.unreadable_by_micros))).await;
            }
            Ok(None) => tracing::warn!(%db, "A disposal runs for a database whose drop records no deadline in this pool"),
            Err(error) => {
                tracing::warn!(%db, code = %error.code, "A drop's deadline is unread; the unfinished disposal pages");
                collector.page_unfinished_drop(db, None).await;
            }
        }
    }

    async fn dispose_step(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let reclamation = Reclamation::over(self.databases.storage());
        let disposed = async {
            if let Some(predecessor) = reclamation.lost_predecessor(ended.db()).await?
                && let Some(lost) = self.lost_end(predecessor).await?
            {
                reclamation.release_lost_to_dropped(lost, ended).await?;
            }
            self.databases.dispose(ended).await
        }.await;
        let now = self.clock.unix_millis();
        if let Some(retry) = disposal_deferred(disposed, now)? {
            return Ok(Some(retry));
        }
        match reclamation.collect_disposed(ended.db()).await {
            Ok(DisposalProgress::Gone) => Ok(None),
            Ok(DisposalProgress::Remaining { until }) => Ok(Some(until.0.div_euclid(1_000).max(now + 1_000))),
            Err(error) if error.code == "rtdb/not-disposed" || error.code == rtdb_erasure::DISPOSAL_AWAITS_DESTROY => Ok(Some(now + DISPOSAL_RETRY_MS)),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn member_record(&self) -> MemberRecord {
        let held = self.holdings.lock().len();
        MemberRecord {
            role: crate::registers::member::MemberRole::Node,
            zone: self.options.zone.clone(),
            addr: self.addr.clone(),
            key_digest: writer_digest(self.writer_key),
            peer_cache: self.options.peer_cache.clone(),
            cache: self.options.cache.clone(),
            reads_up_to: rtdb_fold_persisted::catalog::roots::FormatFloor::READ.v as u32,
            draining: self.is_draining(),
            utilization: (held as f64 / self.options.admission.max_open.max(1) as f64).min(1.0),
            expires_at: self.clock.unix_millis() + self.options.member_ttl.as_millis() as i64,
        }
    }
}

/// How long a disposal deferred for an owed custody key destroy or a predicate erase's pending resolution waits before
/// its `dispose` marker fires again.
pub(crate) const DISPOSAL_RETRY_MS: Millis = 30_000;

/// Collects the deadline after the completed drop's final retry window, as judged by the keepers.
async fn collect_drop_record(
    registers: &Registers, pool: &Pool, db: Db, now: Millis, witnesses: &dyn WitnessSource,
) -> Result<Option<Millis>> {
    let drops = registers.shared().drops();
    let Some(record) = drops.dropped(pool, db).await? else { return Ok(None) };
    let retain_through = drop_deadline_retained_through(record);
    let next = retain_through.div_euclid(1_000) + 1;
    if now < next { return Ok(Some(next)); }
    if witnesses.bounded_time().await?.lower.0 <= retain_through {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    drops.forget_drop(pool, db).await?;
    Ok(None)
}

fn drop_deadline_retained_through(record: DropRecord) -> i64 {
    let retry_micros = i64::try_from(crate::control::RETRY_FOR.as_micros()).unwrap_or(i64::MAX);
    record.unreadable_by_micros.saturating_add(retry_micros)
}

async fn restore_drop_timer_page(
    registers: &Registers, pool: &Pool, node: &str, after: Option<Db>, limit: usize,
) -> Result<Option<Db>> {
    let drops = registers.shared().drops();
    let ids = drops.drop_ids(pool, after, limit).await?;
    for &db in &ids {
        let Some(record) = drops.dropped(pool, db).await? else { continue };
        let at = drop_deadline_retained_through(record).div_euclid(1_000) + 1;
        let marker = DueMarker::of_db(pool.clone(), at, DueKind::Dispose, db);
        registers.timers().arm(&marker, node).await?;
    }
    Ok(ids.last().copied().filter(|_| ids.len() == limit))
}

/// When the `dispose` marker fires again after storage's disposal answered `disposed` at `now`: `Some` while it waits for
/// a destroy or a resolution, `None` once it went ahead. Only the disposal waits; the erase's other obligations run on
/// their own timers.
pub(crate) fn disposal_deferred(disposed: Result<()>, now: Millis) -> Result<Option<Millis>> {
    match disposed {
        Ok(()) => Ok(None),
        Err(error) if error.code == rtdb_erasure::DISPOSAL_AWAITS_RESOLUTION || error.code == rtdb_erasure::DISPOSAL_AWAITS_DESTROY => {
            Ok(Some(now + DISPOSAL_RETRY_MS))
        }
        Err(error) => Err(error),
    }
}

fn micros_to_millis(at: Timestamp) -> Millis { at.0.div_euclid(1_000) }

fn owed(owing: &rtdb_store::directory::obligations::Owing) -> Vec<Owed> {
    crate::due::due(owing).into_iter().map(|due| Owed { kind: due.kind, at: micros_to_millis(due.at) }).collect()
}

fn fork_from(at: ForkAt) -> ForkFrom {
    match at {
        ForkAt::Head => ForkFrom::Head,
        ForkAt::AsOf(micros) => ForkFrom::AsOf(Timestamp(micros)),
        ForkAt::Position(position) | ForkAt::Exact { position, .. } => ForkFrom::Position(position),
    }
}

async fn prepared_filtered_fork(
    storage: &rtdb_writer::DomainStorage, parent: Db, child: Db, selection: &ForkSelection,
) -> Result<Option<ForkPoint>> {
    let buffers = storage.buffers();
    let Some(cold) = rtdb_fold_persisted::placed_roots::birth_object(buffers.object_store().as_ref(), child.0).await? else { return Ok(None); };
    if let ColdRoot::Fork(fork) = cold.decode()?
        && fork.parent == parent.0
        && fork.filtered.as_ref().is_some_and(|image| image.owner == child.0 && image.position == selection.position
            && image.time.0 == selection.time_micros)
        && storage.open_staged_fork_filter(child.0, &fork).await?.as_ref() == Some(&selection.filter)
        && let logkeeper_contract::RootBasis::Fork { parent, .. } = &cold.basis
        && let Some(image) = fork.checkpoint_image(parent)?
    {
        storage.parent_roots().remember_object(parent.db.clone(), &image);
        return Ok(Some(ForkPoint { fork_root: cold.root, basis: cold.basis }));
    }
    Err(Anomaly::new(AnomalyCategory::Forbidden, crate::decide::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
}

async fn write_fork_birth(
    database: &mut MultiDatabase, storage: &rtdb_writer::DomainStorage, child: Db,
    origin: rtdb_writer::ForkOrigin, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>,
) -> Result<ForkPoint> {
    let window = window.of(origin.point.window);
    let parent = Db(uuid::Uuid::from_u128(origin.parent.db.db.0));
    let cold = match &selection {
        None => origin.cold(window)?,
        Some(selection) => {
            let cut = rtdb_types::applied_cut::Cut {
                basis: rtdb_types::rtdb_v1::Basis::new(*parent.0.as_bytes(), selection.position),
                system_time: Timestamp(selection.time_micros),
            };
            database.forks().filtered_birth(child.0, &origin, window, &selection.filter, cut).await?
        }
    };
    let cold = if let ForkAt::Exact { position, time_micros } = at {
        let ColdRoot::Fork(mut fork) = cold.decode()? else { return Err(rtdb_types::seal_pack::malformed()); };
        fork.cut = rtdb_fold_persisted::placed_roots::ForkCut::Exact { position, time: Timestamp(time_micros), cap: fork.as_of() };
        rtdb_fold_persisted::placed_roots::ColdImage::of(&ColdRoot::Fork(fork), cold.basis)?
    } else { cold };
    let buffers = storage.buffers();
    match rtdb_fold_persisted::placed_roots::put_birth_root(buffers.object_store().as_ref(), child.0, &cold).await {
        Ok(()) => Ok(ForkPoint { fork_root: cold.root, basis: cold.basis }),
        Err(error) => {
            if let Some(selection) = selection
                && let Some(point) = prepared_filtered_fork(storage, parent, child, &selection).await?
            {
                return Ok(point);
            }
            Err(error)
        }
    }
}

/// The cell lifecycle's storage seam over this node: storage's domain and the serving node.
struct NodeStorage {
    agent: OnceLock<Weak<Agent>>,
}

impl NodeStorage {
    fn agent(&self) -> Result<Arc<Agent>> {
        self.agent.get().and_then(Weak::upgrade).ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb.multi/stopping", "The node is stopping"))
    }
}

impl BirthStorage for NodeStorage {
    fn empty_root(&self, db: Db, window: Duration) -> Fut<'_, Bytes> {
        Box::pin(async move {
            let cold = ColdImage::empty(window)?;
            // Before `Log::create`: a failover finds the birth window only in this object.
            let buffers = self.agent()?.databases.storage().buffers();
            rtdb_fold_persisted::placed_roots::put_birth_root(buffers.object_store().as_ref(), db.0, &cold).await?;
            Ok(cold.root)
        })
    }

    fn born(&self, db: Db) -> Fut<'_, bool> {
        Box::pin(async move { Ok(self.agent()?.databases.storage().newest_root(db.0).await?.is_some()) })
    }

    fn birth_origin(&self, db: Db) -> Fut<'_, Option<rtdb_log::scoped_head::BirthOrigin>> {
        Box::pin(async move {
            use rtdb_keys::storage::crypt::lineage::{Birth, lineage};
            use rtdb_log::scoped_head::BirthOrigin;

            let agent = self.agent()?;
            let buffers = agent.databases.storage().buffers();
            let manifest = lineage(buffers.object_store().as_ref(), db.0).await?;
            Ok(manifest.born_of.map(|parent| match parent.birth {
                Birth::Fork { .. } => BirthOrigin::Fork(parent.database),
                Birth::DeclaredLoss => BirthOrigin::DeclaredLoss(parent.database),
            }))
        })
    }

    fn birth_cut(&self, db: Db) -> Fut<'_, SurvivingCut> {
        Box::pin(async move {
            let mut database = self.agent()?.databases.reader_database(LineageDbId(db.0)).await?;
            database.forks().load_birth_root().await?;
            let cut = database.head().cut();
            let position = cut.basis.position();
            Ok(SurvivingCut { position, time_micros: (position > 0).then_some(cut.system_time.0) })
        })
    }
}

impl SeatStorage for NodeStorage {
    fn open_writer(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, admission: WriterAdmission,
    ) -> Fut<'_, Arc<WriterPorts>> {
        Box::pin(async move { self.agent()?.open(db, log, won, writer, previous, admission).await })
    }

    /// The self-seal of the writer `withdrawn` took out of its database ([`SeatWriter::withdraw`]): its capability seals
    /// the segment onto fresh members ([`Withdrawn::reseal`]) and a fresh database opens on the `Won` it returns. When
    /// Logkeeper refused before it sent any fence, the capability comes back and the old segment is still writable:
    /// the writer reopens on it and the next tick reseals again. Otherwise the reseal's refusal stands, the capability is
    /// gone, and the head stays `Hot{me}` with no writer here, which the next request or the `awake` timer seals onward.
    fn reseal_writer(&self, db: Db, withdrawn: Withdrawn, admission: WriterAdmission) -> Fut<'_, (HeadVersion, Arc<WriterPorts>)> {
        Box::pin(async move {
            let agent = self.agent()?;
            let buffers = agent.databases.storage().buffers();
            let store = buffers.object_store();
            let won = match withdrawn.reseal(store.as_ref()).await {
                Ok(won) => won,
                Err(ResealRefused { anomaly, withdrawn: Some(kept) }) => {
                    tracing::warn!(%db, code = %anomaly.code, "A self-seal was refused before any fence; the writer reopens on its segment");
                    let head = kept.log.head().await.map_err(log_error)?;
                    Won::failover(kept.log, kept.writer, store.as_ref(), head).await?
                }
                Err(ResealRefused { anomaly, withdrawn: None }) => return Err(anomaly),
            };
            let version = won.version;
            Ok((version, agent.open_won(db, won, admission).await?))
        })
    }
}

impl ParkedStorage for NodeStorage {
    fn cold_cut_time(&self, db: Db, position: u64) -> Fut<'_, Option<i64>> {
        Box::pin(async move {
            let mut database = self.agent()?.databases.reader_database(LineageDbId(db.0)).await?;
            database.forks().load_newest_root().await?;
            Ok(database.fork_history().restore_cap_time(position).await?.map(|time| time.0))
        })
    }

    fn puncture_parked_records<'a>(
        &'a self, log: &'a DatabaseLog, segment: &'a logkeeper_contract::SegmentRef, coverage: &'a logkeeper_contract::Checkpoint,
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            let agent = self.agent()?;
            let database = agent.databases.reader_database(LineageDbId(log.database())).await?;
            database.write_view().puncture_parked_records(log, segment, coverage).await
        })
    }
}

impl ForkStorage for NodeStorage {
    fn cold_fork_root(&self, parent: Db, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let agent = self.agent()?;
            let mut database = agent.databases.reader_database(LineageDbId(parent.0)).await?;
            let basis = database.forks().cold_fork_point(child.0, fork_from(at)).await?;
            write_fork_birth(&mut database, agent.databases.storage(), child, basis, at, window, selection).await
        })
    }

    fn prepared_filtered_fork<'a>(&'a self, parent: Db, child: Db, selection: &'a ForkSelection) -> Fut<'a, Option<ForkPoint>> {
        Box::pin(async move {
            let agent = self.agent()?;
            prepared_filtered_fork(agent.databases.storage(), parent, child, selection).await
        })
    }

    fn child_birth(&self, parent: Db, child: Db) -> Fut<'_, ChildBirth> {
        Box::pin(async move {
            let agent = self.agent()?;
            let buffers = agent.databases.storage().buffers();
            rtdb_keys::storage::crypt::lineage::child_birth(buffers.object_store().as_ref(), parent.0, child.0).await
        })
    }

    /// From the parent's lineage manifest alone, whether the parent is awake here, elsewhere or parked.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            let agent = self.agent()?;
            Reclamation::over(agent.databases.storage()).close_fork_edge(&agent.log.database(parent.0), child.0).await
        })
    }
}

impl RestoreStorage for NodeStorage {
    fn resolve_restore_time(&self, log: DatabaseLog, head: Versioned<Head>, as_of_micros: i64) -> Fut<'_, TerminalCut> {
        Box::pin(async move {
            let agent = self.agent()?;
            let storage = agent.databases.storage();
            let buffers = storage.buffers();
            let database = storage.reader_at_head(log.clone(), head, buffers.object_store().as_ref(), None).await?;
            database.fork_history().resolve_restore_time(&log, Timestamp(as_of_micros)).await
        })
    }

    fn recorded_restore(&self, db: Db, retry: [u8; 32]) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let database = self.agent()?.databases.reader_database(LineageDbId(db.0)).await?;
            database.fork_history().recorded_restore(retry).await
        })
    }

    fn check_restore(&self, log: DatabaseLog, head: Versioned<Head>, to: TerminalCut) -> Fut<'_, RestoreCheck> {
        Box::pin(async move {
            let agent = self.agent()?;
            let storage = agent.databases.storage();
            let buffers = storage.buffers();
            let database = storage.reader_at_head(log.clone(), head, buffers.object_store().as_ref(), None).await?;
            let history = database.fork_history();
            history.exact_restore_cut(&log, to).await?;
            Ok(if history.at_restore_head(to.position) { RestoreCheck::AtHead } else { RestoreCheck::Rewind })
        })
    }

    fn cold_restore(
        &self, db: Db, log: DatabaseLog, to: TerminalCut, expected: HeadVersion, scope_change: RestoreScopeChange,
    ) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let mut database = self.agent()?.databases.reader_database(LineageDbId(db.0)).await?;
            let (_, restored) = database.forks().restore_cold_cut(&log, to, expected, scope_change).await?;
            Ok(restored)
        })
    }
}

impl LossStorage for NodeStorage {
    /// The parent a `Cold` root's fold would name (`MultiDatabase::lost_parent`) is its `ForkRoot`'s, when the cut is
    /// a declared loss; [`Agent::open_won`] checks the opened fold again.
    fn may_serve(&self, db: Db, root: &Bytes) -> Fut<'_, bool> {
        let root = ColdRoot::decode(root);
        Box::pin(async move {
            let root = root?;
            let agent = self.agent()?;
            agent.loss_declared(db, root.lost()).await
        })
    }

    fn durable(&self, db: Db) -> Fut<'_, Option<crate::seam::Durable>> {
        Box::pin(async move {
            let agent = self.agent()?;
            let buffers = agent.databases.storage().buffers();
            let store = buffers.object_store();
            Ok(rtdb_fold_persisted::placed_roots::durable_point(store.as_ref(), db.0).await?.map(|(point, root)| crate::seam::Durable { point, root }))
        })
    }

    fn loss_successor_root(&self, lost: Db, durable: DurablePoint, successor: Db) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let agent = self.agent()?;
            let (cold, basis) = match &durable {
                DurablePoint::Checkpoint(checkpoint) => {
                    agent.databases.reader_database(LineageDbId(lost.0)).await?.forks().fork_lost(checkpoint, successor.0).await?
                }
                DurablePoint::Fork { .. } | DurablePoint::Empty => {
                    let buffers = agent.databases.storage().buffers();
                    let store = buffers.object_store();
                    rtdb_fold_persisted::placed_roots::put_unflushed_loss_successor(store.as_ref(), lost.0, successor.0).await?
                }
            };
            if let logkeeper_contract::RootBasis::Fork { parent, .. } = &basis
                && let ColdRoot::Fork(fork) = cold.decode()?
                && let Some(image) = fork.checkpoint_image(parent)?
            {
                agent.databases.storage().parent_roots().remember_object(parent.db.clone(), &image);
            }
            Ok(ForkPoint { fork_root: cold.root, basis })
        })
    }
}

impl DisposalStorage for NodeStorage {
    fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> {
        Box::pin(async move { self.agent()?.dispose_until(ended).await })
    }

    fn disposed(&self, db: Db) -> Fut<'_, bool> {
        Box::pin(async move { self.agent()?.databases.storage().disposed(db.0).await })
    }

    /// A declared-loss successor's pass also releases the database it succeeds, once that database's checked `End`
    /// names its successor. An owed obligation fails the pass, so the marker fires again; a successor with no root of its
    /// own yet leaves the release to the `collect` its first root cut arms.
    fn collect(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            let agent = self.agent()?;
            let storage = agent.databases.storage();
            let reclamation = Reclamation::over(&storage);
            reclamation.collect_db(&agent.log.database(db.0)).await?;
            let Some(lost) = reclamation.lost_predecessor(db.0).await? else { return Ok(()) };
            let Some(ended) = agent.lost_end(lost).await? else { return Ok(()) };
            match reclamation.release_lost(ended).await {
                Ok(_) => Ok(()),
                Err(error) if error.code == rtdb_erasure::LOSS_SUCCESSOR_UNROOTED => Ok(()),
                Err(error) => Err(error),
            }
        })
    }

    fn erase(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move { Collector::over(&self.agent()?.databases.storage()).run_erasures(db.0).await.map(drop) })
    }
}

impl SourceWatch for NodeStorage {
    fn watch_source(&self, db: Db, epoch: u64, binding: SourceBinding, cursor: Option<SourceCursor>) -> Fut<'_, ()> {
        Box::pin(async move {
            let agent = self.agent()?;
            crate::source_watch::subscribe(&agent.registers, &agent.pool, &agent.sources, db, epoch, &binding, cursor.as_ref()).await
        })
    }

    fn restore_source_watch(&self, db: Db, epoch: u64) -> Fut<'_, ()> {
        Box::pin(async move {
            let agent = self.agent()?;
            let database = agent.databases.reader_database(LineageDbId(db.0)).await?;
            let handle = crate::database_handle::DatabaseHandle::open(database);
            if let Some((binding, cursor)) = handle.source_at_newest_root().await? {
                self.watch_source(db, epoch, binding, cursor).await?;
            }
            Ok(())
        })
    }
}

impl RetainedForkSeals for NodeStorage {
    fn kept_fork_seal(&self, db: Db, position: u64) -> Fut<'_, Option<rtdb_types::writer_seal::WriterSeal>> {
        Box::pin(async move {
            let agent = self.agent()?;
            let storage = agent.databases.storage();
            let kept = rtdb_writer::read_kept_cut(storage.buffers().object_store().as_ref(), storage.domain_name(), db.0, Lsn(position)).await?;
            Ok(kept.map(|(_, seal)| seal))
        })
    }
}

/// One database this node writes, as the cell lifecycle acts on it.
struct NodeWriter {
    agent: Weak<Agent>,
    db_id: LineageDbId,
    serving: Arc<DatabaseHandle>,
}

impl NodeWriter {
    fn agent(&self) -> Result<Arc<Agent>> { self.agent.upgrade().ok_or_else(not_held) }

    fn settled_head(&self) -> Fut<'_, Option<SettledHead>> {
        Box::pin(async move {
            let database = self.serving.control().lock().await;
            let Some((position, frame)) = database.write_view().settled_frame().await? else { return Ok(None) };
            let sealed = database.write_view().exact_seal(position).await?;
            Ok(Some(SettledHead { position, frame, sealed }))
        })
    }
}

impl SeatWriter for NodeWriter {
    fn fence_for_move(&self) -> Fut<'_, Lsn> {
        Box::pin(async move {
            self.agent()?.close_view(self.db_id).await;
            self.serving.shutdown_writer().await?;
            self.serving.control().lock().await.seat_lifecycle().fence_for_move().await
        })
    }

    /// A database busy under its lock reads as not needing it; the next tick looks again.
    fn needs_reseal(&self) -> bool {
        self.serving.control().try_lock().is_ok_and(|database| database.seat_status().needs_reseal())
    }

    fn roll(&self) -> Fut<'_, Roll> {
        Box::pin(async move { self.serving.control().lock().await.seat_lifecycle().roll().await })
    }

    /// Storage's adapter handoff fenced and withdrew this writer (`SeatStatus::handed_off`).
    fn withdrawn(&self) -> bool { handed_off(&self.serving) }

    /// Takes the capability to write the segment out of the database for its self-seal, once every append and
    /// checkpoint in flight returned (`SeatLifecycle::withdraw`): the database writes nothing more. `None` when it
    /// holds none, as after an adapter handoff or an earlier withdrawal.
    fn withdraw(&self) -> Fut<'_, Option<Withdrawn>> {
        Box::pin(async move { Ok(self.serving.control().lock().await.seat_lifecycle().withdraw().await) })
    }

    fn owed(&self) -> Fut<'_, Vec<Owed>> {
        Box::pin(async move { Ok(owed(&self.serving.control().lock().await.erasure().owing(false).await?)) })
    }

    /// The drain order (§9 Q7). A database busy under its lock reads as zero rather than wait.
    fn unflushed_bytes(&self) -> u64 {
        self.serving.control().try_lock().map_or(0, |database| database.write_view().unflushed_bytes())
    }

    fn close(&self) -> Fut<'_, ()> {
        Box::pin(async move {
            self.agent()?.retire(self.db_id).await;
            Ok(())
        })
    }
}

impl ParkWriter for NodeWriter {
    fn prepare_park(&self) -> Fut<'_, PreparedPark<'_>> {
        Box::pin(async move {
            let parked = self.serving.control().lock().await.seat_lifecycle().park_cold().await?;
            Ok(PreparedPark {
                owed: owed(&parked.owing),
                settled_head: self.settled_head(),
                seal: Box::pin(async move {
                    self.serving.control().lock().await.seat_lifecycle().seal_parked(parked).await
                }),
            })
        })
    }
}

impl ForkWriter for NodeWriter {
    fn fork_root(&self, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let mut database = self.serving.control().lock().await;
            let basis = database.forks().fork_root(child.0, fork_from(at)).await?;
            let agent = self.agent()?;
            write_fork_birth(&mut database, agent.databases.storage(), child, basis, at, window, selection).await
        })
    }
}

impl RestoreWriter for NodeWriter {
    fn cut_time(&self, position: u64) -> Fut<'_, Option<i64>> {
        Box::pin(async move {
            let database = self.serving.control().lock().await;
            Ok(database.fork_history().restore_cap_time(position).await?.map(|time| time.0))
        })
    }

    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        Box::pin(async move {
            let mut database = self.serving.control().lock().await;
            if database.history_window() == window { return Ok(()); }
            database.set_history_window(window).await
        })
    }

    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        Box::pin(async move {
            let database = self.serving.control().lock().await;
            let range = database.fork_history().restorable_range().await?;
            Ok(RestorePoints {
                readable_floor: ReadableFloor { system_time_micros: database.history_floor().0, history_window_secs: database.history_window().as_secs() },
                restorable: RestorableRange { from_micros: range.from.0, through_micros: range.through.0 },
            })
        })
    }
}

impl DisposalWriter for NodeWriter {
    fn reclaim(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.control().lock().await.erasure_work().reclaim_keys().await.map(drop) })
    }

    /// A database busy under its lock reads as not owing; the next tick looks again.
    fn reclaim_due(&self) -> bool {
        self.serving.control().try_lock().is_ok_and(|database| database.erasure().revocation_owed())
    }
}

impl SourceWriter for NodeWriter {
    /// The binding is owned by this database, so it runs here and on no fork child.
    fn bind_source(&self, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<SourceCursor>) -> Fut<'_, u64> {
        Box::pin(async move {
            let agent = self.agent()?;
            let SourceDeclaration { kind, settings, credential } = source;
            let binding = SourceBinding {
                owner: self.db_id.0.into_bytes(), kind, settings, credential, rewound: false, bound_at: 0, snapshot_until: None,
            };
            self.serving.bind_source(&agent.sources, retry_key, binding, cursor).await
        })
    }

    fn unbind_source(&self, retry_key: Vec<u8>) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.unbind_source(retry_key).await })
    }
}

impl SuspensionWriter for NodeWriter {
    fn read_suspended(&self, to: rtdb_writer::ReadTo, retry_from: Option<u64>) -> Fut<'_, Option<rtdb_writer::SegmentReading>> {
        Box::pin(async move {
            let reading = self.serving.control().lock().await.write_view().read_suspended(to, retry_from).await?;
            if let Some(rtdb_writer::SegmentReading::Unread { end, erase_by: Some(erase_by), .. }) = reading {
                let agent = self.agent()?;
                rtdb_erasure::raise_if_suspended_segment_late(agent.databases.storage(), self.db_id.0, end, erase_by).await;
            }
            Ok(reading)
        })
    }

    fn release_segments(&self, through: u64) -> Fut<'_, ()> {
        Box::pin(async move {
            self.serving.control().lock().await.seat_lifecycle().release_segments(through);
            Ok(())
        })
    }
}

impl MaintenanceWriter for NodeWriter {
    /// A database busy under its lock is appending, which folds the witness anyway; the next tick looks again.
    fn witness_beacon_due(&self, beta: Duration) -> bool {
        self.serving.control().try_lock().is_ok_and(|database| database.write_view().witness_beacon_due(beta))
    }

    fn witness_beacon(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.control().lock().await.writes().witness_beacon().await })
    }

    fn scan_store_closure(&self) -> Fut<'_, bool> {
        Box::pin(async move { self.serving.scan_store_closure().await })
    }
}

impl ParkedSource for NodeWriter {
    fn parked_source(&self) -> Fut<'_, Option<(SourceBinding, Option<SourceCursor>)>> {
        Box::pin(async move { Ok(self.serving.source_at_head().await) })
    }
}

/// Storage's adapter handoff fenced and withdrew this database's writer (`SeatStatus::handed_off`). A database
/// busy under its lock reads as not handed off: a hint, not a guard.
fn handed_off(serving: &DatabaseHandle) -> bool {
    serving.control().try_lock().is_ok_and(|database| database.seat_status().handed_off())
}

/// The writer a request for a handed-off database goes to: the one `db`'s checked head names, if not `me`. `None`
/// while the head still names `me` (the successor has not sealed yet).
pub(crate) async fn handed_off_writer(log: &PoolLog, db: Db, me: KeyDigest) -> Result<Option<KeyDigest>> {
    let log = log.database(db.0);
    let current = log.head().await.map_err(log_error)?;
    checked(&log, &current.value)?;
    Ok(match current.value {
        Head::Hot { writer, .. } if writer != me => Some(writer),
        _ => None,
    })
}

pub(crate) fn not_held() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "This node does not write the database")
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
async fn request_counts_follow_the_owning_attachment() {
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| Timestamp(10)));
    let db = LineageDbId(uuid::Uuid::from_u128(1));
    cell.create(db.0).await;
    let now = Instant::now();
    let tenancy = |database| Tenancy {
        serving: Arc::new(DatabaseHandle::open(database)),
        version: 1,
        last_used: now,
        usage: Usage::Serving(0),
        due: None,
        appended: None,
        jobs: JobPlan::Deferred { recovering: false },
    };
    let mut holdings = Tenancies::default();
    holdings.insert(db, tenancy(cell.reader(db.0).await), now);
    let (old, _) = holdings.enter(db, now).unwrap();
    assert_eq!(holdings.requests, 1);

    holdings.insert(db, tenancy(cell.reader(db.0).await), now);
    let (replacement, _) = holdings.enter(db, now).unwrap();
    assert!(holdings.leave(db, &old, now).is_none());
    assert_eq!(holdings.requests, 1);
    assert!(holdings.leave(db, &replacement, now).is_some());
    assert_eq!(holdings.requests, 0);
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
            PoolLog::new(Arc::new(handle), verifier.clone(), None, scope.clone())
        };
        let (old, successor) = (node(old_key), node(new_key));
        let db = Db(uuid::Uuid::new_v4());
        let (old_db, successor_db) = (old.database(db.0), successor.database(db.0));
        let created = old.heads.create(&old_db.db, Bytes::from_static(b"empty")).await.expect("create");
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
