//! The node side of serving a database (IDEAL draft 4 §2, SPEC r4 §3): wake, failover, park, planned move, drain and
//! the certificate's release standing, all through the head register.
//!
//! Authority is only the head register's: this node writes a database once its own CAS installed `Hot{segment, me}`
//! ([`crate::cell::lifecycle::CellLifecycle`]), and its writer appends only to that segment (storage's
//! `MultiDatabase::open_writer(Won)`). There is no claim, no release, no lease, no read fence and no serving watchdog:
//! a writer that goes silent is fenced by the keepers and sealed over by another node after `q` (S1), and a fresh read
//! anywhere asks the keepers for the head's segment (`cell::fresh`).
//!
//! This module is the node's adapter for the cell lifecycle's storage seam (`cell::seam`): [`NodeStorage`] opens a
//! writer over the storage domain and attaches it to the serving node, and [`NodeWriter`] parks, restores and forks
//! through the database it serves.

mod collect;
mod member;
mod watch;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_db::{ColdImage, ColdParked, ColdRoot, DisposalProgress, DomainStorage, ForkFrom, JobDispatcher, MultiDatabase, Won};
use rtdb_directory::{Db, MemberRecord, Millis, NodeId as MemberNode, Pool, Registers, now_ms};
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_journal_logkeeper::log::{DbId, Head, HeadVersion, Log, LogError, Lsn, Predecessor, Versioned, WriterKey};
use rtdb_node::{ApplicationPlacement, Database, MultiServing, Node};
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result, Timestamp};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::residence::{MemberWorkers, worker_client_tls};
use crate::cell::edge::writer_digest;
use crate::cell::lifecycle::{CellLifecycle, Options as CellOptions, Outcome, Timing, checked, log_error, loss_undeclared};
use crate::cell::seam::{ChildWindow, ForkAt, ForkPoint, Fut, Owed, ReadableFloor, RestorableRange, RestoreMark, RestorePoints, Rooted, Storage, Writer};
use crate::cell::wire::parse_writer;
use crate::cell::timers::{LocalRequests, Runner, TimerSink};
use crate::cell::{Logs, rank};
use crate::peer::{Answer, Dialer, Inc, NodeRef, Request, Verdict, catalog_name};

/// The install refusal for a record or page format this binary cannot read. Never a poison.
pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

/// How long a planned move waits for its target to take the database over.
const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub struct AgentOptions {
    /// This node's zone, written to its member records.
    pub zone: String,
    /// Activations in flight on this node at once; admission refuses `Overloaded{WakesInFlight}` above it.
    pub activations_in_flight: usize,
    /// The share of `activations_in_flight` only failovers may use (O5: 20%).
    pub failover_share: f32,
    /// The most databases this node writes; `None` leaves only memory admission.
    pub max_holdings: Option<usize>,
    /// Park a database nobody has used for this long (the idle policy).
    pub park_after: Option<Duration>,
    /// How far ahead a member record's `expires_at` is set; it is refreshed every third of it.
    pub member_ttl: Duration,
    /// Databases a drain moves per second, most unflushed bytes first (§9 Q7).
    pub drain_per_second: u32,
    /// How often, before jitter, the node considers an audit of its storage domain's collection.
    pub collection_every: Duration,
    /// How often each written database plans and dispatches its compaction jobs.
    pub job_every: Duration,
    /// How often the node runs its share of the pool's `due/` timers.
    pub timers_every: Duration,
    /// The writer tick: how often each written database is checked for a self-seal (`MultiDatabase::needs_reseal`).
    pub reseal_every: Duration,
    /// β: how long a written database's pending keeper witness may wait for an append before the writer tick appends a
    /// `Beacon` to fold it (`MultiDatabase::witness_beacon_due`). The tick runs at least this often.
    pub witness_beacon_every: Duration,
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
            activations_in_flight: 64,
            failover_share: 0.2,
            max_holdings: None,
            park_after: Some(Duration::from_secs(300)),
            member_ttl: Duration::from_secs(30),
            drain_per_second: 20,
            collection_every: Duration::from_secs(600),
            job_every: Duration::from_secs(30),
            timers_every: Duration::from_secs(5),
            reseal_every: Duration::from_secs(1),
            witness_beacon_every: Duration::from_secs(1),
            timing: Timing::default(),
            cache: None,
            peer_cache: None,
        }
    }
}

/// What the node needs from storage to build and dispose of databases.
#[async_trait::async_trait]
pub trait Residences: Send + Sync {
    /// A database over `inc`'s storage, not yet seated: `MultiDatabase::open_writer` seats it on a head this node won.
    async fn residence(&self, inc: Inc) -> Result<MultiDatabase>;
    /// A database over `inc` that never writes: a cold restore's, a cold fork's and the drill's.
    async fn scratch(&self, inc: Inc) -> Result<MultiDatabase>;
    /// Disposal of an ended database by reachability. Idempotent.
    async fn dispose(&self, inc: Inc) -> Result<()>;
    /// The newest root object of `inc` (`rtdb_db::newest_root`), from which a failover or a move opens.
    async fn newest_root(&self, inc: Inc) -> Result<Option<ColdImage>>;
    /// The storage domain itself: the node collects it and dispatches its writers' jobs over it.
    fn storage(&self) -> &DomainStorage;
}

/// Which admission share an activation draws on (A6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Takeover { Wake, Failover }

#[derive(Default)]
struct Admission { wakes: usize, failovers: usize }

/// One admitted activation, counted until it installs or fails.
struct Admitted<'a> { agent: &'a Agent, kind: Takeover }

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        let mut admission = self.agent.admission.lock();
        match self.kind { Takeover::Wake => admission.wakes -= 1, Takeover::Failover => admission.failovers -= 1 }
    }
}

/// One database this node writes and serves: the head version its CAS installed.
struct Tenancy {
    version: u64,
    serving: Arc<MultiServing>,
    database: Weak<Database>,
    last_used: Instant,
    /// Open splices and calls; a database in use is never idle.
    in_use: usize,
}

/// Keeps a database in use while a splice or call runs on it.
pub struct InUse { agent: Weak<Agent>, inc: Inc, version: u64 }

impl Drop for InUse {
    fn drop(&mut self) {
        let Some(agent) = self.agent.upgrade() else { return };
        let serving = match agent.holdings.lock().get_mut(&self.inc).filter(|tenancy| tenancy.version == self.version) {
            Some(tenancy) => {
                tenancy.in_use -= 1;
                tenancy.last_used = Instant::now();
                Arc::clone(&tenancy.serving)
            }
            None => return,
        };
        // After an append error: a splice or call that ends on a writer whose segment a member fenced, or whose member
        // was lost, reseals now rather than at the next tick.
        if serving.database().try_lock().is_ok_and(|database| database.needs_reseal())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let db = Db(self.inc.0);
            runtime.spawn(async move { agent.reseal(db).await });
        }
    }
}

pub struct Agent {
    me: Weak<Agent>,
    identity: NodeIdentity,
    /// This node's id as its certificate names it.
    node_id: String,
    pool: Pool,
    member: MemberNode,
    registers: Registers,
    /// Dials the node a planned move hands a database to, so that it seals the head to itself.
    dialer: Dialer,
    residences: Arc<dyn Residences>,
    jobs: Arc<JobDispatcher>,
    node: Node,
    /// This node's own pool's head registers.
    log: Arc<dyn Log>,
    cell: Arc<CellLifecycle>,
    /// The key a `Hot` head names this node by.
    writer_key: WriterKey,
    /// The peer address this node advertises on its member record.
    addr: String,
    options: AgentOptions,
    /// The certificate's renewal standing (P6): `Release` moves everything away and refuses wakes until `Serving`.
    standing: watch::Receiver<Standing>,
    holdings: Mutex<BTreeMap<Inc, Tenancy>>,
    admission: Mutex<Admission>,
    draining: AtomicBool,
    /// Cancelled when the node must exit: drained, or certificate expired.
    exit: CancellationToken,
}

pub struct AgentParts {
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub logs: Arc<dyn Logs>,
    pub residences: Arc<dyn Residences>,
    pub node: Node,
    pub addr: String,
    pub standing: watch::Receiver<Standing>,
    pub options: AgentOptions,
}

impl Agent {
    pub fn new(parts: AgentParts) -> Result<Arc<Self>> {
        let AgentParts { identity, registers, logs, residences, node, addr, standing, options } = parts;
        let node_id = identity.node().to_string();
        let pool = crate::peer::own_pool(&identity.scope())?;
        let writer_key = WriterKey(identity.key().digest());
        let member = MemberNode::new(node_id.clone());
        let jobs = Arc::new(JobDispatcher::new(
            residences.storage().clone(), MemberWorkers::new(registers.clone(), pool.clone()), worker_client_tls(&identity)?,
        ));
        let storage = Arc::new(NodeStorage { agent: OnceLock::new() });
        let cell = CellLifecycle::new(registers.clone(), logs, Arc::clone(&storage) as Arc<dyn Storage>, CellOptions {
            cell: rtdb_directory::Cell::new(identity.scope().cell.to_string()),
            pool: pool.clone(),
            node: member.clone(),
            me: writer_key,
            timing: options.timing,
        })?;
        let log = Arc::clone(cell.log());
        let dialer = Dialer::new(identity.clone(), TAKEOVER_WITHIN)?;
        let agent = Arc::new_cyclic(|me| Self {
            me: me.clone(), identity, node_id, pool, member, registers, dialer, residences, jobs, node, log, cell,
            writer_key, addr, options, standing, holdings: Default::default(), admission: Default::default(),
            draining: AtomicBool::new(false), exit: CancellationToken::new(),
        });
        let _ = storage.agent.set(Arc::downgrade(&agent));
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { &self.node_id }
    pub fn pool(&self) -> &Pool { &self.pool }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn is_draining(&self) -> bool { self.draining.load(Ordering::Acquire) }
    pub fn residences(&self) -> &Arc<dyn Residences> { &self.residences }
    pub fn cell(&self) -> &Arc<CellLifecycle> { &self.cell }

    /// The commit-time timer sink storage's writers arm through before they acknowledge (`cell::timers`).
    pub fn timer_sink(registers: Registers, pool: Pool, node: &str) -> Arc<TimerSink> { TimerSink::new(registers, pool, node) }

    /// The databases this node writes, with the head versions its CAS installed.
    pub fn held(&self) -> BTreeMap<Inc, u64> { self.holdings.lock().iter().map(|(inc, tenancy)| (*inc, tenancy.version)).collect() }

    /// Runs the node's background duties until cancelled: the member record, idle parking, the certificate standing,
    /// the storage domain's collection, the node's share of the pool's `due/` timers and the writer tick's self-seal.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            Arc::clone(&self).run_member(cancellation.clone()),
            Arc::clone(&self).run_idle(cancellation.clone()),
            Arc::clone(&self).run_standing(cancellation.clone()),
            Arc::clone(&self).run_timers(cancellation.clone()),
            Arc::clone(&self).run_reseal(cancellation.clone()),
            Arc::clone(&self).run_audit(cancellation),
        );
    }

    async fn run_timers(self: Arc<Self>, cancellation: CancellationToken) {
        let storage: Arc<dyn Storage> = Arc::new(NodeStorage { agent: OnceLock::from(self.me.clone()) });
        let runner = Arc::new(Runner {
            registers: self.registers.clone(), pool: self.pool.clone(), me: self.member.clone(), log: Arc::clone(&self.log),
            requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&self.cell), storage }),
            awake: self.options.timing.awake, batch: 64,
        });
        runner.run(self.options.timers_every, cancellation).await;
    }

    /// Marks the database `inc` in use for a splice or call, if this node writes it.
    /// A database storage's adapter handoff withdrew ([`handed_off`]) is not held: the request goes on to activation,
    /// which redirects it.
    pub fn use_holding(&self, inc: Inc) -> Option<(InUse, u64)> {
        let mut holdings = self.holdings.lock();
        let tenancy = holdings.get_mut(&inc)?;
        if handed_off(&tenancy.serving) { return None; }
        tenancy.in_use += 1;
        tenancy.last_used = Instant::now();
        Some((InUse { agent: self.me.clone(), inc, version: tenancy.version }, tenancy.version))
    }

    /// Serves `inc` here if this node writes it, wakes it if it is parked, fails it over if its writer is silent, and
    /// otherwise redirects to its writer. `Accept{epoch}` carries the head version this node's CAS installed.
    pub async fn activate_verdict(&self, inc: Inc) -> Result<Verdict> { self.activate_with(inc, false).await }

    /// A planned move's second half: the old writer stopped and fenced its segment and asks this node to seal the head
    /// to itself (`Hot{old} → Hot{me}`), since a seal installs only the sealer's own key.
    pub async fn take_over(&self, inc: Inc) -> Result<Verdict> { self.activate_with(inc, true).await }

    async fn activate_with(&self, inc: Inc, takeover: bool) -> Result<Verdict> {
        if self.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        if let Some(verdict) = self.held_verdict(inc).await { return verdict; }
        let db = Db(inc.0);
        let failover = takeover || self.writer_silent(db).await?;
        let admitted = match self.admit(if failover { Takeover::Failover } else { Takeover::Wake }) {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        let outcome = self.cell.wake(db, failover).await;
        drop(admitted);
        self.verdict(db, outcome).await
    }

    /// An adapter handoff's successor claim (`CellLifecycle::claim_handoff`): the old writer of `inc` replied
    /// `last_writer` and the epoch `handed + 1`, and withdrew; this node seals the head to itself expecting `handed`.
    /// Admitted as a failover. A head that moved since the handoff answers as an activation would.
    pub async fn claim_handoff(&self, inc: Inc, handed: HeadVersion, last_writer: WriterKey) -> Result<Verdict> {
        if self.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        if let Some(verdict) = self.held_verdict(inc).await { return verdict; }
        let db = Db(inc.0);
        let admitted = match self.admit(Takeover::Failover) {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        let outcome = self.cell.claim_handoff(db, handed, last_writer).await;
        drop(admitted);
        self.verdict(db, outcome).await
    }

    /// The verdict for `inc` when this node holds it: `Accept`, unless storage's adapter handoff withdrew its writer
    /// ([`handed_off`]). Then never `Accept`: a redirect to the writer the checked head names, once the successor
    /// claimed it, else the retryable not-held refusal while the head still names this node. `handed_off` reads false
    /// while the database's lock is busy, so this is a hint; the writer tick's release stays the backstop. `None` when
    /// this node does not hold `inc`.
    async fn held_verdict(&self, inc: Inc) -> Option<Result<Verdict>> {
        let (epoch, serving) = {
            let mut holdings = self.holdings.lock();
            let tenancy = holdings.get_mut(&inc)?;
            tenancy.last_used = Instant::now();
            (tenancy.version, Arc::clone(&tenancy.serving))
        };
        if !handed_off(&serving) { return Some(Ok(Verdict::Accept { epoch })); }
        Some(match handed_off_writer(self.log.as_ref(), Db(inc.0), self.writer_key).await {
            Ok(Some(writer)) => Ok(Verdict::Redirect { to: self.node_of(writer).await }),
            Ok(None) => Err(not_held()),
            Err(error) => Err(error),
        })
    }

    /// The verdict a wake, takeover or claim of `db` answers.
    async fn verdict(&self, db: Db, outcome: Result<Outcome>) -> Result<Verdict> {
        match outcome {
            Ok(Outcome::Writing { .. }) => match self.cell.version(db) {
                Some(version) => Ok(Verdict::Accept { epoch: version.0 }),
                None => Ok(Verdict::Redirect { to: None }),
            },
            Ok(Outcome::Redirect { writer }) => Ok(Verdict::Redirect { to: self.node_of(writer).await }),
            Ok(Outcome::Elsewhere { pool }) => Ok(Verdict::Gone { rescope: Some(pool.to_string()) }),
            Ok(Outcome::Gone) => Ok(Verdict::Gone { rescope: None }),
            Ok(_) => Ok(Verdict::Redirect { to: None }),
            Err(error) if error.code == FORMAT_UNSUPPORTED => Ok(Verdict::Redirect { to: None }),
            Err(error) => Err(error),
        }
    }

    /// Whether `db`'s head names a writer that no unexpired member of the pool advertises: a failover candidate. The
    /// keepers decide (S1): a writer that is in fact alive refuses the fence, and the wake answers a redirect.
    async fn writer_silent(&self, db: Db) -> Result<bool> {
        let writer = match self.log.head(DbId(db.0)).await {
            Ok(Versioned { head: Head::Hot { writer, .. }, .. }) if writer != self.writer_key => writer,
            _ => return Ok(false),
        };
        let now = now_ms();
        let digest = writer_digest(writer);
        let members = self.registers.members(&self.pool).await.unwrap_or_default();
        Ok(!members.iter().any(|(_, record)| record.key_digest == digest && record.expires_at > now))
    }

    /// The member advertising writer key `writer`, as a redirect names it.
    async fn node_of(&self, writer: WriterKey) -> Option<NodeRef> {
        let digest = writer_digest(writer);
        self.registers.members(&self.pool).await.ok()?.into_iter()
            .find(|(_, record)| record.key_digest == digest)
            .map(|(key, record)| NodeRef { node: key.node.to_string(), addr: Some(record.addr) })
    }

    /// The writer key and address of the member whose node id is `node`.
    async fn member_named(&self, node: &str) -> Option<(WriterKey, String)> {
        let (_, record) = self.registers.members(&self.pool).await.ok()?.into_iter().find(|(key, _)| key.node.as_str() == node)?;
        Some((parse_writer(&record.key_digest)?, record.addr))
    }

    /// Node admission, with a reserved failover share (SPEC §4.5, O5).
    fn admit(&self, takeover: Takeover) -> std::result::Result<Admitted<'_>, OverloadCause> {
        if self.options.max_holdings.is_some_and(|max| self.holdings.lock().len() >= max) { return Err(OverloadCause::AwakeState); }
        if self.node.memory().available_bytes() == 0 { return Err(OverloadCause::AwakeState); }
        let limit = self.options.activations_in_flight.max(1);
        let reserved = ((limit as f32) * self.options.failover_share.clamp(0.0, 1.0)).ceil() as usize;
        let mut admission = self.admission.lock();
        let total = admission.wakes + admission.failovers;
        match takeover {
            Takeover::Wake if total >= limit.saturating_sub(reserved) => return Err(OverloadCause::WakesInFlight),
            Takeover::Failover if total >= limit => return Err(OverloadCause::WakesInFlight),
            Takeover::Wake => admission.wakes += 1,
            Takeover::Failover => admission.failovers += 1,
        }
        Ok(Admitted { agent: self, kind: takeover })
    }

    /// Self-seals `db` if its writer must (`CellLifecycle::reseal`), logging a failure: the writer tick's and an
    /// append error's check.
    pub(crate) async fn reseal(&self, db: Db) {
        match self.cell.reseal(db).await {
            Ok(true) => tracing::info!(%db, "The writer resealed onto fresh members"),
            Ok(false) => {}
            Err(error) => tracing::warn!(%db, code = %error.code, "A self-seal failed; the next request or the awake timer seals onward"),
        }
    }

    /// The successor `parent`'s head names as the one it was lost to: `Some` only for a lost `End` that passes
    /// `checked`. A declaration Logkeeper refused leaves `parent` un-ended, so its successor is named by nothing.
    async fn lost_to(&self, parent: uuid::Uuid) -> Result<Option<uuid::Uuid>> {
        let head = match self.log.head(DbId(parent)).await {
            Ok(versioned) => versioned.head,
            Err(LogError::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        checked(self.log.as_ref(), &head)?;
        Ok(match head {
            Head::End { successor: Some((_, successor)), lost: true, .. } => Some(successor.0),
            _ => None,
        })
    }

    /// Whether `db` may serve, given the parent it succeeds as a declared loss, if any (storage's
    /// `MultiDatabase::lost_parent`): only once the parent's checked `End` names it as its lost successor.
    async fn loss_declared(&self, db: Db, lost_parent: Option<uuid::Uuid>) -> Result<bool> {
        let Some(parent) = lost_parent else { return Ok(true) };
        Ok(self.lost_to(parent).await? == Some(db.0))
    }

    /// Opens a writer on the `Hot` head `won` this node's CAS installed, and attaches it to the serving node.
    ///
    /// - A wake opens from the `Cold` head it sealed, with no tail.
    /// - A failover or planned move opens from the newest root object, with the fenced segments above it.
    async fn open(&self, db: Db, log: Arc<dyn Log>, won: Versioned, previous: Head) -> Result<Arc<dyn Writer>> {
        let Some(segment) = won.head.segment() else {
            return Err(Anomaly::fault("rtdb.multi/open", "A writer opens only on a Hot head"));
        };
        // The wake checked the parked head before its CAS (`CellLifecycle::head`); check the value it opens from again.
        checked(log.as_ref(), &previous)?;
        // The woken segment continues the parked end and chain the certificate admits: Logkeeper's seal from `Cold`
        // names it as `Predecessor::Root{through, chain}`. Storage checks the root object's own chain against it.
        if let Head::Cold { through, chain, .. } = &previous
            && !matches!(&segment.genesis.predecessor, Predecessor::Root { through: from, chain: continued, .. }
                if from == through && continued == chain)
        {
            return Err(Anomaly::fault("rtdb/root-mismatch", "The woken segment does not continue the parked head's end and chain"));
        }
        let won = match previous {
            Head::Cold { root, through, last_masking, .. } => Won {
                log, db: DbId(db.0), version: won.version, segment, root: ColdImage { root, through, last_masking }, tail: Vec::new(),
            },
            // A failover or planned move: storage walks the genesis predecessors down to the newest root object, and the
            // fenced segments above it are the tail.
            Head::Hot { .. } => {
                let store = self.residences.storage().buffers();
                Won::failover(log, store.object_store().as_ref(), DbId(db.0), won).await?
            }
            Head::End { .. } => return Err(Anomaly::fault("rtdb.multi/open", "An ended head has no writer to open")),
        };
        self.open_won(db, won).await
    }

    /// Opens a fresh residence of `db` on `won` and attaches it to the serving node. A declared-loss successor whose
    /// parent's checked `End` does not name it is refused `rtdb.multi/loss-undeclared` (the fold's marker outlives its
    /// `ForkRoot`, so this holds after the successor cut roots of its own).
    async fn open_won(&self, db: Db, won: Won) -> Result<Arc<dyn Writer>> {
        let inc = Inc(db.0);
        let version = won.version;
        let permit = self.node.try_reserve_placed_open()?.ok_or_else(|| {
            Anomaly::overloaded_with(OverloadCause::AwakeState, "The node has no free database open slot")
        })?;
        let mut database = self.residences.residence(inc).await?;
        database.open_writer(won).await?;
        if !self.loss_declared(db, database.lost_parent()).await? {
            return Err(loss_undeclared(db));
        }
        let serving = Arc::new(MultiServing::new(database, Arc::clone(self.node.memory()), self.residences.storage().buffers()));
        let placement = ApplicationPlacement { installation: inc.0, directory_epoch: version.0 };
        let attached = self.node.attach_multi(catalog_name(inc), Arc::clone(&serving), placement, permit).await?;
        self.run_jobs(inc, &serving).await;
        self.holdings.lock().insert(inc, Tenancy {
            version: version.0, serving: Arc::clone(&serving), database: Arc::downgrade(&attached), last_used: Instant::now(), in_use: 0,
        });
        Ok(Arc::new(NodeWriter { agent: self.me.clone(), inc, serving, parked: Mutex::new(None) }))
    }

    /// Starts the database's job loop on the node's dispatcher. Compaction is not on the open's path: a loop that does
    /// not start is logged and the database serves without it.
    async fn run_jobs(&self, inc: Inc, serving: &MultiServing) {
        if let Err(error) = serving.run_jobs(Arc::clone(&self.jobs), self.options.job_every).await {
            tracing::warn!(%inc, code = %error.code, "The job loop did not start; the database serves without compaction");
        }
    }

    /// Closes the node's view of `inc`: it stops answering for it.
    async fn close_view(&self, inc: Inc) {
        let name = catalog_name(inc);
        if self.node.catalog().database(&name).is_ok()
            && let Err(error) = self.node.detach_local(name.clone()).await
        {
            tracing::warn!(%inc, code = %error.code, "The local detach failed");
        }
        tokio::select! {
            _ = self.node.catalog().detached(&name) => {}
            _ = self.node.cancellation().cancelled() => {}
        }
    }

    /// Ends this node's serving of `inc` after a seal moved its head away (or a failed one left it `Hot{me}` with no
    /// writer): out of the map, view closed, write pipeline and jobs stopped.
    async fn retire(&self, inc: Inc) {
        let removed = self.holdings.lock().remove(&inc);
        self.close_view(inc).await;
        if let Some(tenancy) = removed
            && let Err(error) = tenancy.serving.shutdown_writer().await
        {
            tracing::warn!(%inc, code = %error.code, "The writer did not shut down cleanly");
        }
    }

    /// A planned move (`Hot{me} → Hot{to}`), or with no `to`, a park. Nothing happens unless this node writes `inc`.
    pub async fn release(&self, inc: Inc, to: Option<String>) -> Result<()> {
        let db = Db(inc.0);
        match to {
            Some(to) => {
                let (key, addr) = self.member_named(&to).await.ok_or_else(|| {
                    Anomaly::incorrect("rtdb.multi/release-to", format!("{to} advertises no member record"))
                })?;
                self.hand_over(db, key, &addr).await
            }
            None => self.cell.park(db).await.map(drop),
        }
    }

    /// Park when idle (`Hot{me} → Cold{root, through: E}`): storage's `park_cold`, the timers it owes, `seal_parked`.
    pub async fn park(&self, inc: Inc) -> Result<()> {
        if self.holdings.lock().get(&inc).is_none_or(|tenancy| tenancy.in_use != 0) { return Ok(()); }
        self.cell.park(Db(inc.0)).await.map(drop)
    }

    /// A planned move to the member `to` at `addr`: this node stops, drains and fences its segment, then asks `to` to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db: Db, to: WriterKey, addr: &str) -> Result<()> {
        if self.cell.move_writer(db, to).await? != (Outcome::Redirect { writer: to }) { return Ok(()); }
        let inc = Inc(db.0);
        match self.dialer.request(addr, &Request::Takeover { inc }).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            other => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/takeover",
                format!("{addr} did not take {inc} over ({other:?}); it fails over after q"))),
        }
    }

    /// Drain: member `draining`, then each database moves to its `rank` successor, most unflushed bytes first, at the
    /// drain rate; then the member record goes. Databases left at the stop timeout fail over after `q`.
    pub async fn drain(&self) -> Result<()> {
        self.draining.store(true, Ordering::Release);
        let key = match self.registers.advertise_member(&self.pool, &self.member, &self.member_record()).await {
            Ok(key) => Some(key),
            Err(error) => {
                tracing::warn!(code = %error.code, "Could not mark the member draining; moving anyway");
                None
            }
        };
        self.move_all().await;
        if let Some(key) = key
            && let Err(error) = self.registers.withdraw_member(&self.pool, &key).await
        {
            tracing::warn!(code = %error.code, "Could not delete the member record; it expires on its own");
        }
        self.exit.cancel();
        Ok(())
    }

    /// Moves every written database to its `rank` successor, most unflushed bytes first (§9 Q7), paced by the drain
    /// rate; one with no successor parks.
    async fn move_all(&self) {
        let pace = Duration::from_secs(1) / self.options.drain_per_second.max(1);
        for db in self.cell.storm_order() {
            let now = now_ms();
            let ranked = rank::successors(&self.registers, &self.pool, &db.to_string(), &self.member, now).await.unwrap_or_default();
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

    /// Disposal of an ended database by reachability, as its `dispose` timer asks. `Some(at)`: files remain, fire again
    /// at `at` (milliseconds).
    pub async fn dispose_until(&self, inc: Inc) -> Result<Option<Millis>> {
        self.residences.dispose(inc).await?;
        match self.residences.storage().collect_disposed(inc.0).await {
            Ok(DisposalProgress::Gone) => Ok(None),
            Ok(DisposalProgress::Remaining { until }) => Ok(Some(until.0.div_euclid(1_000).max(now_ms() + 1_000))),
            Err(error) if error.code == "rtdb/not-disposed" => Ok(Some(now_ms() + 30_000)),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn member_record(&self) -> MemberRecord {
        let held = self.holdings.lock().len();
        MemberRecord {
            role: rtdb_directory::MemberRole::Node,
            zone: self.options.zone.clone(),
            addr: self.addr.clone(),
            key_digest: writer_digest(self.writer_key),
            peer_cache: self.options.peer_cache.clone(),
            cache: self.options.cache.clone(),
            reads_up_to: rtdb_db::FormatFloor::READ.v as u32,
            draining: self.is_draining(),
            utilization: self.options.max_holdings.map_or(0.0, |max| (held as f64 / max.max(1) as f64).min(1.0)),
            expires_at: now_ms() + self.options.member_ttl.as_millis() as i64,
        }
    }
}

fn micros_to_millis(at: Timestamp) -> Millis { at.0.div_euclid(1_000) }

fn owed(due: Vec<rtdb_db::Due>) -> Vec<Owed> {
    due.into_iter().map(|due| Owed { kind: due.kind, at: micros_to_millis(due.at) }).collect()
}

/// A fork asked at a commit position lands exactly there, or is refused before its child exists.
fn exact_fork(at: ForkAt, landed: u64) -> Result<()> {
    match at {
        ForkAt::Position(position) if position != landed => Err(Anomaly::unsupported(
            "rtdb.multi/fork-position",
            format!("No root is exact at position {position} (the nearest is at {landed}); fork at a flushed position"),
        ).with_context("feature", "fork.position".into())),
        _ => Ok(()),
    }
}

/// The fold's newest restore as its marker, when the fold holds more restores than `before` or the newest goes back to
/// `as_of_micros` (a retry of a restore that landed), with the system time of the batch at its cap. `None` when the
/// restore changed nothing.
async fn restore_mark(database: &MultiDatabase, before: usize, as_of_micros: i64) -> Result<Option<RestoreMark>> {
    let head = database.head();
    let restores = head.meta.restores();
    let Some(newest) = restores.last().filter(|newest| restores.len() > before || newest.cap.0 == as_of_micros) else {
        return Ok(None);
    };
    let (cap, at) = (newest.position, newest.at);
    let cap_time_micros = database.restore_cap_time(cap).await?.map(|time| time.0);
    Ok(Some(RestoreMark { cap, at, cap_time_micros }))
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

impl Storage for NodeStorage {
    fn empty_root(&self, db: Db, window: Duration) -> Fut<'_, Bytes> {
        Box::pin(async move {
            let cold = ColdImage::empty(window)?;
            // Before `Log::create`: a failover finds the birth window only in this object.
            let buffers = self.agent()?.residences.storage().buffers();
            rtdb_db::put_birth_root(buffers.object_store().as_ref(), db.0, &cold).await?;
            Ok(cold.root)
        })
    }

    fn open_writer(&self, db: Db, log: Arc<dyn Log>, won: Versioned, previous: Head) -> Fut<'_, Arc<dyn Writer>> {
        Box::pin(async move { self.agent()?.open(db, log, won, previous).await })
    }

    fn reseal_writer(&self, db: Db, log: Arc<dyn Log>) -> Fut<'_, (HeadVersion, Arc<dyn Writer>)> {
        Box::pin(async move {
            let agent = self.agent()?;
            let buffers = agent.residences.storage().buffers();
            let won = Won::reseal(log, buffers.object_store().as_ref(), DbId(db.0)).await?;
            let version = won.version;
            Ok((version, agent.open_won(db, won).await?))
        })
    }

    /// The parent a `Cold` root's fold would name (`MultiDatabase::lost_parent`) is its `ForkRoot`'s, when the cut is
    /// a declared loss; [`Agent::open_won`] checks the opened fold again.
    fn may_serve(&self, db: Db, root: &Bytes) -> Fut<'_, bool> {
        let root = ColdRoot::decode(root);
        Box::pin(async move {
            let root = root?;
            let agent = self.agent()?;
            let lost_end = match &root {
                ColdRoot::Fork(fork) if fork.cut == rtdb_db::ForkCut::DeclaredLoss => agent.lost_to(fork.parent).await?,
                _ => None,
            };
            Ok(agent.residences.storage().admits_cold_root(db.0, &root, lost_end))
        })
    }

    fn cold_restore(&self, db: Db, log: Arc<dyn Log>, as_of_micros: i64) -> Fut<'_, Option<RestoreMark>> {
        Box::pin(async move {
            let mut database = self.agent()?.residences.scratch(Inc(db.0)).await?;
            // The scratch residence opens with no fold to count restores in: a restore that sealed a new head is new.
            let before = log.head(DbId(db.0)).await.ok().map(|head| head.version);
            let (after, _) = database.restore_cold(log.as_ref(), DbId(db.0), Timestamp(as_of_micros)).await?;
            let restored = before != Some(after.version);
            restore_mark(&database, if restored { 0 } else { usize::MAX }, as_of_micros).await
        })
    }

    fn cold_fork_root(&self, parent: Db, from: Rooted, child: Db, at: ForkAt, window: ChildWindow) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let mut database = self.agent()?.residences.scratch(Inc(parent.0)).await?;
            let image = ColdImage { root: from.root, through: from.through, last_masking: from.last_masking };
            let as_of = match at { ForkAt::AsOf(micros) => Some(Timestamp(micros)), ForkAt::Head | ForkAt::Position(_) => None };
            let point = database.cold_fork_point(&image, &child.to_string(), as_of).await?;
            exact_fork(at, point.at)?;
            let cold = point.cold(parent.0, window.of(point.window))?;
            // Before the child's `Log::create`: its failover finds the fork root by digest.
            let buffers = self.agent()?.residences.storage().buffers();
            rtdb_db::put_birth_root(buffers.object_store().as_ref(), child.0, &cold).await?;
            Ok(ForkPoint { fork_root: cold.root })
        })
    }

    fn loss_successor_root(&self, lost: Db, successor: Db) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let agent = self.agent()?;
            let newest = agent.residences.newest_root(Inc(lost.0)).await?.ok_or_else(|| {
                Anomaly::unsupported("rtdb/fork-unrooted", format!("{lost} has no root to continue from"))
            })?;
            let mut database = agent.residences.scratch(Inc(lost.0)).await?;
            let cold = database.fork_lost(&newest, successor.0).await?;
            Ok(ForkPoint { fork_root: cold.root })
        })
    }

    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            let agent = self.agent()?;
            let held = agent.holdings.lock().get(&Inc(parent.0)).map(|tenancy| Arc::clone(&tenancy.serving));
            match held {
                Some(serving) => serving.database().lock().await.close_fork_edge(&child.to_string()).await,
                None => agent.residences.scratch(Inc(parent.0)).await?.close_fork_edge(&child.to_string()).await,
            }
        })
    }

    fn dispose(&self, db: Db) -> Fut<'_, Option<Millis>> {
        Box::pin(async move { self.agent()?.dispose_until(Inc(db.0)).await })
    }

    fn collect(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            self.agent()?.residences.storage().collect_db(db.0).await?;
            Ok(())
        })
    }

    fn disposed(&self, db: Db) -> Fut<'_, bool> {
        Box::pin(async move { self.agent()?.residences.storage().disposed(db.0).await })
    }

    fn erase(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move { self.agent()?.residences.storage().run_erasures(db.0).await.map(drop) })
    }
}

/// One database this node writes, as the cell lifecycle acts on it.
struct NodeWriter {
    agent: Weak<Agent>,
    inc: Inc,
    serving: Arc<MultiServing>,
    /// What `park_cold` cut, for `seal_parked`.
    parked: Mutex<Option<ColdParked>>,
}

impl NodeWriter {
    fn agent(&self) -> Result<Arc<Agent>> { self.agent.upgrade().ok_or_else(not_held) }
}

impl Writer for NodeWriter {
    fn stop(&self) -> Fut<'_, ()> {
        Box::pin(async move {
            self.agent()?.close_view(self.inc).await;
            self.serving.shutdown_writer().await
        })
    }

    fn fence_for_move(&self) -> Fut<'_, Lsn> {
        Box::pin(async move {
            self.agent()?.close_view(self.inc).await;
            self.serving.shutdown_writer().await?;
            self.serving.database().lock().await.fence_for_move().await
        })
    }

    /// A database busy under its lock reads as not needing it; the next tick looks again.
    fn needs_reseal(&self) -> bool {
        self.serving.database().try_lock().is_ok_and(|database| database.needs_reseal())
    }

    /// Storage's adapter handoff fenced and withdrew this writer (`MultiDatabase::handed_off`).
    fn withdrawn(&self) -> bool { handed_off(&self.serving) }

    fn park_cold(&self) -> Fut<'_, Vec<Owed>> {
        Box::pin(async move {
            self.serving.shutdown_writer().await?;
            let parked = self.serving.database().lock().await.park_cold().await?;
            let due = owed(parked.due.clone());
            *self.parked.lock() = Some(parked);
            Ok(due)
        })
    }

    fn seal_parked(&self) -> Fut<'_, Versioned> {
        Box::pin(async move {
            let parked = self.parked.lock().take().ok_or_else(|| Anomaly::fault("rtdb.multi/park", "seal_parked before park_cold"))?;
            self.serving.database().lock().await.seal_parked(parked).await
        })
    }

    fn restore_to(&self, as_of_micros: i64) -> Fut<'_, Option<RestoreMark>> {
        Box::pin(async move {
            let mut database = self.serving.database().lock().await;
            let before = database.head().meta.restores().len();
            if !database.last_restored().is_some_and(|done| done.cap.0 == as_of_micros) {
                database.restore_to(Timestamp(as_of_micros), None).await?;
            }
            restore_mark(&database, before, as_of_micros).await
        })
    }

    fn fork_root(&self, child: Db, at: ForkAt, window: ChildWindow) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let mut database = self.serving.database().lock().await;
            let from = match at {
                ForkAt::Head => ForkFrom::Root(None),
                ForkAt::AsOf(micros) => ForkFrom::AsOf(Timestamp(micros)),
                // At the head, the root after a flush is exact there; below it, the newest retained root at or below.
                ForkAt::Position(position) if position >= database.head().cut().basis.position() => ForkFrom::Root(None),
                ForkAt::Position(position) => ForkFrom::Root(Some(position)),
            };
            let point = database.fork_root(&child.to_string(), from).await?;
            drop(database);
            exact_fork(at, point.at)?;
            let cold = point.cold(self.inc.0, window.of(point.window))?;
            // Before the child's `Log::create`: its failover finds the fork root by digest. A restore's kept fork comes
            // through here too.
            let buffers = self.agent()?.residences.storage().buffers();
            rtdb_db::put_birth_root(buffers.object_store().as_ref(), child.0, &cold).await?;
            Ok(ForkPoint { fork_root: cold.root })
        })
    }

    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        Box::pin(async move {
            let mut database = self.serving.database().lock().await;
            if database.history_window() == window { return Ok(()); }
            database.set_history_window(window).await
        })
    }

    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        Box::pin(async move {
            let database = self.serving.database().lock().await;
            let range = database.restorable_range().await?;
            Ok(RestorePoints {
                readable_floor: ReadableFloor { system_time_micros: database.history_floor().0, history_window_secs: database.history_window().as_secs() },
                restorable: RestorableRange { from_micros: range.from.0, through_micros: range.through.0 },
            })
        })
    }

    fn owed(&self) -> Fut<'_, Vec<Owed>> {
        Box::pin(async move { Ok(owed(self.serving.database().lock().await.due(false).await?)) })
    }

    /// The drain order (§9 Q7). A database busy under its lock reads as zero rather than wait.
    fn unflushed_bytes(&self) -> u64 {
        self.serving.database().try_lock().map_or(0, |database| database.unflushed_bytes())
    }

    /// A database busy under its lock is appending, which folds the witness anyway; the next tick looks again.
    fn witness_beacon_due(&self, beta: Duration) -> bool {
        self.serving.database().try_lock().is_ok_and(|database| database.witness_beacon_due(beta))
    }

    fn witness_beacon(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.database().lock().await.witness_beacon().await })
    }

    fn close(&self) -> Fut<'_, ()> {
        Box::pin(async move {
            self.agent()?.retire(self.inc).await;
            Ok(())
        })
    }
}

/// Storage's adapter handoff fenced and withdrew this database's writer (`MultiDatabase::handed_off`). A database
/// busy under its lock reads as not handed off: a hint, not a guard.
fn handed_off(serving: &MultiServing) -> bool {
    serving.database().try_lock().is_ok_and(|database| database.handed_off())
}

/// The writer a request for a handed-off database goes to: the one `db`'s checked head names, if not `me`. `None`
/// while the head still names `me` (the successor has not claimed yet).
pub(crate) async fn handed_off_writer(log: &dyn Log, db: Db, me: WriterKey) -> Result<Option<WriterKey>> {
    let current = log.head(DbId(db.0)).await.map_err(log_error)?;
    checked(log, &current.head)?;
    Ok(match current.head {
        Head::Hot { writer, .. } if writer != me => Some(writer),
        _ => None,
    })
}

pub(crate) fn not_held() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, "This node does not write the database")
}

#[cfg(test)]
mod handoff_tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use rtdb_directory::Db;
    use rtdb_journal_logkeeper::log::memory::MemoryLog;
    use rtdb_journal_logkeeper::log::{DbId, Log, Next, WriterKey};

    use super::handed_off_writer;

    /// Right after an adapter handoff the old node answers no `Accept`: while the head still names it (the successor
    /// has not claimed), it answers not-held, and once the successor's claim sealed the head, a redirect to it.
    #[tokio::test]
    async fn a_handed_off_database_sends_requests_to_the_head_not_to_the_old_writer() {
        let (old_key, new_key) = (WriterKey([1; 32]), WriterKey([2; 32]));
        let shared = MemoryLog::default();
        let old: Arc<dyn Log> = Arc::new(shared.as_writer(old_key));
        let successor: Arc<dyn Log> = Arc::new(shared.as_writer(new_key));
        let db = Db(uuid::Uuid::new_v4());
        let created = old.create(DbId(db.0), Bytes::from_static(b"empty")).await.expect("create");
        let woken = old.seal(DbId(db.0), created.version, Next::Hot { writer: old_key }).await.expect("wake");
        // The handoff fenced the old writer's segment and withdrew it; the claim has not landed.
        old.fence(&woken.head.segment().expect("hot")).await.expect("fence");
        assert_eq!(handed_off_writer(old.as_ref(), db, old_key).await.expect("head"), None, "not held: retry");
        // The successor claims the handed-off version.
        successor.seal(DbId(db.0), woken.version, Next::Hot { writer: new_key }).await.expect("claim");
        assert_eq!(handed_off_writer(old.as_ref(), db, old_key).await.expect("head"), Some(new_key), "redirected to the claimant");
    }
}
