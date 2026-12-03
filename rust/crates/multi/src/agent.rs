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
use rtdb_directory::{Db, MemberRecord, Millis, NodeId as MemberNode, Pool, Registers, Table};
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_journal_logkeeper::log::{DbId, Head, Log, Versioned, WriterKey};
use rtdb_lineage::Digest;
use rtdb_node::{ApplicationPlacement, Database, MultiServing, Node};
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result, Timestamp};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::application::port::{Activation, Fut, Holding, Kept, ReadableFloor, RestorableRange, RestorePoints, Restored};
use crate::application::{RosterWorkers, worker_client_tls};
use crate::candidates::now_ms;
use crate::cell::edge::writer_digest;
use crate::cell::lifecycle::{CellLifecycle, Options as CellOptions, Outcome, Timing};
use crate::cell::seam::{ForkPoint, Owed, Rooted, Storage, Writer};
use crate::cell::timers::{LocalRequests, Runner, TimerSink};
use crate::cell::{Logs, rank};
use crate::peer::{Inc, NodeRef, Verdict, catalog_name};

/// The install refusal for a record or page format this binary cannot read. Never a poison.
pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

/// The binary version the member item carries for information.
pub(crate) const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");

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
    /// How often, before jitter, the node considers a collection pass over its storage domain.
    pub collection_every: Duration,
    /// How often each written database plans and dispatches its compaction jobs.
    pub job_every: Duration,
    /// How often the node runs its share of the pool's `due/` timers.
    pub timers_every: Duration,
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
        if let Some(tenancy) = agent.holdings.lock().get_mut(&self.inc).filter(|tenancy| tenancy.version == self.version) {
            tenancy.in_use -= 1;
            tenancy.last_used = Instant::now();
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
    /// The P4 table: the member item only, a hint the pre-draft-4 ingress and roster still read.
    table: Arc<dyn Table>,
    registers: Registers,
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
    pub table: Arc<dyn Table>,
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
        let AgentParts { identity, table, registers, logs, residences, node, addr, standing, options } = parts;
        let node_id = identity.node().to_string();
        let pool = crate::candidates::own_pool(&identity.scope())?;
        let writer_key = WriterKey(identity.key().digest());
        let member = MemberNode::new(node_id.clone());
        let jobs = Arc::new(JobDispatcher::new(
            residences.storage().clone(), RosterWorkers::new(Arc::clone(&table)), worker_client_tls(&identity)?,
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
        let agent = Arc::new_cyclic(|me| Self {
            me: me.clone(), identity, node_id, pool, member, table, registers, residences, jobs, node, log, cell,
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
    /// the storage domain's collection and the node's share of the pool's `due/` timers.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            Arc::clone(&self).run_member(cancellation.clone()),
            Arc::clone(&self).run_idle(cancellation.clone()),
            Arc::clone(&self).run_standing(cancellation.clone()),
            Arc::clone(&self).run_timers(cancellation.clone()),
            Arc::clone(&self).run_collect(cancellation),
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
    pub fn use_holding(&self, inc: Inc) -> Option<(InUse, u64)> {
        let mut holdings = self.holdings.lock();
        let tenancy = holdings.get_mut(&inc)?;
        tenancy.in_use += 1;
        tenancy.last_used = Instant::now();
        Some((InUse { agent: self.me.clone(), inc, version: tenancy.version }, tenancy.version))
    }

    /// Activation for the lifecycle: the database to act through, or where to send the step.
    pub async fn activate(&self, inc: Inc) -> Result<Activation> {
        match self.activate_verdict(inc).await? {
            Verdict::Accept { epoch } => Ok(Activation::Held(Arc::new(Held { agent: self.me.clone(), inc, version: epoch }))),
            Verdict::Redirect { to } => Ok(Activation::Redirect(to.map(|to| to.node))),
            Verdict::HolderActive { holder } => Ok(Activation::Redirect(holder.map(|holder| holder.node))),
            Verdict::Overloaded { dim } => Err(match OverloadCause::from_dimension(&dim) {
                Some(cause) => Anomaly::overloaded_with(cause, format!("This node refused the activation: {dim}")),
                None => Anomaly::fault("rtdb.multi/unknown-overload", format!("This node refused the activation on an unknown dimension: {dim}")),
            }),
            Verdict::Gone { .. } => Ok(Activation::Gone),
        }
    }

    /// Serves `inc` here if this node writes it, wakes it if it is parked, fails it over if its writer is silent, and
    /// otherwise redirects to its writer. `Accept{epoch}` carries the head version this node's CAS installed.
    pub async fn activate_verdict(&self, inc: Inc) -> Result<Verdict> {
        if self.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        if let Some(tenancy) = self.holdings.lock().get_mut(&inc) {
            tenancy.last_used = Instant::now();
            return Ok(Verdict::Accept { epoch: tenancy.version });
        }
        let db = Db(inc.0);
        let failover = self.writer_silent(db).await?;
        let admitted = match self.admit(if failover { Takeover::Failover } else { Takeover::Wake }) {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        let outcome = self.cell.wake(db, failover).await;
        drop(admitted);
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

    /// The writer key of the member whose node id is `node`.
    async fn key_of(&self, node: &str) -> Option<WriterKey> {
        let (_, record) = self.registers.members(&self.pool).await.ok()?.into_iter().find(|(key, _)| key.node.as_str() == node)?;
        parse_digest(&record.key_digest)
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

    /// Opens a writer on the `Hot` head `won` this node's CAS installed, and attaches it to the serving node.
    ///
    /// - A wake opens from the `Cold` head it sealed, with no tail.
    /// - A failover or planned move opens from the newest root object, with the fenced segments above it.
    async fn open(&self, db: Db, log: Arc<dyn Log>, won: Versioned, previous: Head) -> Result<Arc<dyn Writer>> {
        let inc = Inc(db.0);
        let Head::Hot { segment, .. } = won.head else {
            return Err(Anomaly::fault("rtdb.multi/open", "A writer opens only on a Hot head"));
        };
        let (root, tail) = match previous {
            Head::Cold { root, through } => (ColdImage { root, through }, Vec::new()),
            Head::Hot { segment: predecessor, .. } => {
                let root = match self.residences.newest_root(inc).await? {
                    Some(root) => root,
                    // TODO(r4-api): a database that never cut a root opens from its first `Cold` head; storage names
                    // where that is kept.
                    None => ColdImage::of(&ColdRoot::Empty)?,
                };
                // TODO(r4-api): walk `Log::genesis(segment).predecessor` down to `root.through` for every fenced
                // segment above the root, oldest first. Until the mirror has it, only the sealed predecessor is named.
                (root, vec![predecessor])
            }
            Head::End { .. } => return Err(Anomaly::fault("rtdb.multi/open", "An ended head has no writer to open")),
        };
        let permit = self.node.try_reserve_placed_open()?.ok_or_else(|| {
            Anomaly::overloaded_with(OverloadCause::AwakeState, "The node has no free database open slot")
        })?;
        let mut database = self.residences.residence(inc).await?;
        database.open_writer(Won { log, db: DbId(db.0), version: won.version, segment, root, tail }).await?;
        let serving = Arc::new(MultiServing::new(database, Arc::clone(self.node.memory()), self.residences.storage().buffers()));
        let placement = ApplicationPlacement { installation: inc.0, directory_epoch: won.version.0 };
        let attached = self.node.attach_multi(catalog_name(inc), Arc::clone(&serving), placement, permit).await?;
        self.run_jobs(inc, &serving).await;
        self.holdings.lock().insert(inc, Tenancy {
            version: won.version.0, serving: Arc::clone(&serving), database: Arc::downgrade(&attached), last_used: Instant::now(), in_use: 0,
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
                let key = self.key_of(&to).await.ok_or_else(|| {
                    Anomaly::incorrect("rtdb.multi/release-to", format!("{to} advertises no member record"))
                })?;
                self.cell.move_writer(db, key).await.map(drop)
            }
            None => self.cell.park(db).await.map(drop),
        }
    }

    /// Park when idle (`Hot{me} → Cold{root, through: E}`): storage's `park_cold`, the timers it owes, `seal_parked`.
    pub async fn park(&self, inc: Inc) -> Result<()> {
        if self.holdings.lock().get(&inc).is_none_or(|tenancy| tenancy.in_use != 0) { return Ok(()); }
        self.cell.park(Db(inc.0)).await.map(drop)
    }

    /// The database an act under this node's writer runs on.
    fn serving(&self, inc: Inc, version: u64) -> Result<Arc<MultiServing>> {
        self.holdings.lock().get(&inc).filter(|tenancy| tenancy.version == version)
            .map(|tenancy| Arc::clone(&tenancy.serving)).ok_or_else(not_held)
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
        if let Err(error) = self.table.advertise_member(&self.pool, &self.member, self.member_item()).await {
            tracing::debug!(code = %error.code, "Could not mark the table's member item draining");
        }
        self.move_all().await;
        if let Some(key) = key
            && let Err(error) = self.registers.withdraw_member(&self.pool, &key).await
        {
            tracing::warn!(code = %error.code, "Could not delete the member record; it expires on its own");
        }
        let _ = self.table.withdraw_member(&self.pool, &self.member).await;
        self.exit.cancel();
        Ok(())
    }

    /// Moves every written database to its `rank` successor, most unflushed bytes first (§9 Q7), paced by the drain
    /// rate; one with no successor parks.
    async fn move_all(&self) {
        let pace = Duration::from_secs(1) / self.options.drain_per_second.max(1);
        for db in self.cell.storm_order() {
            let now = now_ms();
            let ranked = rank::rank(&self.registers, &self.pool, &db.to_string(), rank::K, now, None).await.unwrap_or_default();
            let successor = ranked.iter().filter(|candidate| candidate.key.node != self.member)
                .find_map(|candidate| parse_digest(&candidate.record.key_digest));
            let moved = match successor {
                Some(to) => self.cell.move_writer(db, to).await,
                None => self.cell.park(db).await,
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

    /// The pre-draft-4 `Dispose` peer request: one disposal pass.
    pub async fn dispose(&self, inc: Inc) -> Result<()> { self.dispose_until(inc).await.map(drop) }

    /// The pre-draft-4 `Destroy` peer request: key destruction goes with disposal (`collect_disposed`), so this only
    /// reports how far it got.
    pub async fn destroy(&self, inc: Inc) -> Result<()> {
        match self.residences.storage().collect_disposed(inc.0).await {
            Err(error) if error.code == "rtdb/not-disposed" => Ok(()),
            progress => progress.map(drop),
        }
    }

    pub(crate) fn member_record(&self) -> MemberRecord {
        let held = self.holdings.lock().len();
        MemberRecord {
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

fn parse_digest(hex: &str) -> Option<WriterKey> {
    if hex.len() != 64 { return None; }
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(WriterKey(key))
}

fn micros_to_millis(at: Timestamp) -> Millis { at.0.div_euclid(1_000) }

fn owed(due: Vec<rtdb_db::Due>) -> Vec<Owed> {
    due.into_iter().map(|due| Owed { kind: due.kind, at: micros_to_millis(due.at) }).collect()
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
    fn empty_root(&self) -> Bytes {
        // `ColdRoot::Empty` has a fixed encoding; it cannot fail.
        ColdImage::of(&ColdRoot::Empty).map(|image| image.root).unwrap_or_default()
    }

    fn open_writer(&self, db: Db, log: Arc<dyn Log>, won: Versioned, previous: Head) -> Fut<'_, Arc<dyn Writer>> {
        Box::pin(async move { self.agent()?.open(db, log, won, previous).await })
    }

    fn may_serve(&self, _db: Db, _root: &Bytes) -> Fut<'_, bool> {
        // TODO(r4-api): a declared-loss successor's `ForkRoot` must serve only once `lost/<parent>` names it; storage
        // has no reader of `lost/` yet (`DomainStorage::lost_successor(parent)`).
        Box::pin(async { Ok(true) })
    }

    fn cold_restore(&self, db: Db, log: Arc<dyn Log>, as_of_micros: i64) -> Fut<'_, ()> {
        Box::pin(async move {
            let mut database = self.agent()?.residences.scratch(Inc(db.0)).await?;
            database.restore_cold(log.as_ref(), DbId(db.0), Timestamp(as_of_micros)).await.map(drop)
        })
    }

    fn cold_fork_root(&self, parent: Db, from: Rooted, child: Db, as_of_micros: Option<i64>) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let mut database = self.agent()?.residences.scratch(Inc(parent.0)).await?;
            let image = ColdImage { root: from.root, through: from.through };
            let cold = database.fork_cold(&image, &child.to_string(), as_of_micros.map(Timestamp)).await?;
            Ok(ForkPoint { fork_root: cold.root })
        })
    }

    fn loss_successor_root(&self, lost: Db, successor: Db) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let agent = self.agent()?;
            let newest = agent.residences.newest_root(Inc(lost.0)).await?.ok_or_else(|| {
                Anomaly::unsupported("rtdb/fork-unrooted", format!("{lost} has no root to continue from"))
            })?;
            // TODO(r4-api): mark the root as a declared loss's successor, which `may_serve` holds until lost/ names it.
            let mut database = agent.residences.scratch(Inc(lost.0)).await?;
            let cold = database.fork_cold(&newest, &successor.to_string(), None).await?;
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

    fn declare_lost(&self, from: Db, successor: Db) -> Fut<'_, ()> {
        Box::pin(async move { self.agent()?.residences.storage().declare_lost(from.0, successor.0).await })
    }

    fn dispose(&self, db: Db) -> Fut<'_, Option<Millis>> {
        Box::pin(async move { self.agent()?.dispose_until(Inc(db.0)).await })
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

    fn restore_to(&self, as_of_micros: i64) -> Fut<'_, ()> {
        Box::pin(async move {
            let mut database = self.serving.database().lock().await;
            if database.last_restored().is_some_and(|done| done.cap.0 == as_of_micros) { return Ok(()); }
            database.restore_to(Timestamp(as_of_micros), None).await.map(drop)
        })
    }

    fn fork_root(&self, child: Db, as_of_micros: Option<i64>) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let from = match as_of_micros { Some(at) => ForkFrom::AsOf(Timestamp(at)), None => ForkFrom::Root(None) };
            let mut database = self.serving.database().lock().await;
            let point = database.fork_root(&child.to_string(), from).await?;
            Ok(ForkPoint { fork_root: point.cold(self.inc.0)?.root })
        })
    }

    fn owed(&self) -> Fut<'_, Vec<Owed>> {
        Box::pin(async move { Ok(owed(self.serving.database().lock().await.due(false).await?)) })
    }

    fn unflushed_bytes(&self) -> u64 {
        // TODO(r4-api): storage's measure of the bytes above the newest root; until then the drain order is arbitrary.
        0
    }

    fn close(&self) -> Fut<'_, ()> {
        Box::pin(async move {
            self.agent()?.retire(self.inc).await;
            Ok(())
        })
    }
}

/// A written database as the pre-draft-4 lifecycle handler acts through it. Every act checks that this node still
/// writes `inc` at `version`.
struct Held { agent: Weak<Agent>, inc: Inc, version: u64 }

impl Held {
    fn agent(&self) -> Result<Arc<Agent>> { self.agent.upgrade().ok_or_else(not_held) }
    fn serving(&self) -> Result<Arc<MultiServing>> { self.agent()?.serving(self.inc, self.version) }
}

impl Holding for Held {
    fn fork_root(&self, child: &str, from: ForkFrom) -> Fut<'_, (u64, Digest, Option<i64>)> {
        let child = child.to_owned();
        Box::pin(async move {
            let serving = self.serving()?;
            let mut database = serving.database().lock().await;
            let point = database.fork_root(&child, from).await?;
            Ok((point.at, point.root, point.cap.map(|cap| cap.0)))
        })
    }

    fn close_fork_edge(&self, child: &str) -> Fut<'_, ()> {
        let child = child.to_owned();
        Box::pin(async move { self.serving()?.database().lock().await.close_fork_edge(&child).await })
    }

    fn fork(&self, child: Inc, at: u64) -> Fut<'_, (u64, Digest)> {
        Box::pin(async move { self.serving()?.database().lock().await.fork(child, at).await })
    }

    /// Drop step 2: `seal(End)`, the `dispose` timer armed first.
    fn end(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.agent()?.cell.end(Db(self.inc.0)).await.map(drop) })
    }

    /// Pool move steps 1 and 2: `End{root, successor: (pool, db)}`. The new pool adopts the head from it.
    fn extend(&self, _cell: &str, pool: &str) -> Fut<'_, ()> {
        let pool = Pool::new(pool);
        Box::pin(async move { self.agent()?.cell.move_db_out(Db(self.inc.0), &pool).await.map(drop) })
    }

    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        Box::pin(async move {
            let serving = self.serving()?;
            let mut database = serving.database().lock().await;
            if database.history_window() == window { return Ok(()); }
            database.set_history_window(window).await
        })
    }

    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        Box::pin(async move {
            let serving = self.serving()?;
            let database = serving.database().lock().await;
            let readable_floor = ReadableFloor {
                system_time_micros: database.history_floor().0,
                history_window_secs: database.history_window().as_secs(),
            };
            let range = database.restorable_range().await?;
            let restorable = RestorableRange { from_micros: range.from.0, through_micros: range.through.0 };
            Ok(RestorePoints { readable_floor, restorable })
        })
    }

    fn cut_time(&self, cut: u64) -> Fut<'_, i64> {
        Box::pin(async move {
            let serving = self.serving()?;
            let mut database = serving.database().lock().await;
            let (at, _) = database.retained_root(Some(cut)).await?;
            let basis = rtdb_types::rtdb_v1::Basis::new(database.incarnation(), at);
            Ok(database.basis_time(basis).await?.0)
        })
    }

    /// Hot restore: an append of `Restored` under this node's writer, no seal. A repeat at the same time answers the
    /// head's last `Restored`.
    fn restore_to(&self, as_of_micros: i64, keep_undone: Option<String>) -> Fut<'_, Restored> {
        Box::pin(async move {
            let serving = self.serving()?;
            let mut database = serving.database().lock().await;
            if let Some(done) = database.last_restored().filter(|done| done.cap.0 == as_of_micros) {
                return Ok(restored_answer(&done));
            }
            let restored = database.restore_to(Timestamp(as_of_micros), keep_undone).await?;
            Ok(restored_answer(&restored))
        })
    }
}

fn restored_answer(restored: &rtdb_db::Restored) -> Restored {
    Restored {
        cap: restored.cap.0, at: restored.at, root: restored.root,
        kept: restored.kept.as_ref().map(|kept| Kept { inc: Inc(kept.child), name: kept.name.clone() }),
    }
}

pub(crate) fn not_held() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, "This node does not write the database")
}
