//! The node side of serving a database (IDEAL draft 4 §2, SPEC r4 §3): wake, failover, park, planned move, drain and
//! the certificate's expiry standing, all through the head register.
//!
//! Wires the serving node to the cell lifecycle, whose head seals decide writer authority.

pub mod admission;
mod collect;
mod deadlines;
mod disposal;
mod member;
mod watch;

pub mod mover;
mod node_ports;
pub mod residency;

use std::{sync::{Arc, OnceLock, Weak}, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{Clock as _, NodeIdentity, Standing};
use rtdb_store::directory::{Db, Domain, NodeId as MemberNode, Pool};
use rtdb_tx::external_source::SourceFactories;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::sync::watch::Receiver;
use tokio_util::sync::CancellationToken;

use crate::{
    databases::{MemberWorkers, WriterDatabases, worker_client_tls},
    decide::Outcome, lifecycle::{CellLifecycle, Options as CellOptions, Timing},
    peer::{Answer, Dialer, NodeRef, Request},
    registers::{Registers, due::{DueKind, DueMarker}},
    seam::{Fut, LifecycleStorage}, timers::{Runner, TimerSink},
};
use rtdb_writer::JobDispatcher;

use admission::AdmissionOptions;
use disposal::{DisposalRunner, drop_deadline_retained_through};
use member::MemberPresence;
use mover::Mover;
use node_ports::{NodeSeat, NodeStorage};
use residency::{JOB_BACKSTOP, LocalAttachments, Residency};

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
    /// Databases a drain moves per second.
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
    /// `Beacon` to fold it (`rtdb_writer::WritePipeline::witness_beacon_due`). An append's database is visited β after it.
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

pub struct Agent {
    clock: &'static dyn rtdb_types::HostClock,
    presence: Arc<MemberPresence>,
    residency: Arc<Residency>,
    mover: Mover,
    registers: Registers,
    databases: Arc<dyn WriterDatabases>,
    sources: SourceFactories,
    options: AgentOptions,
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
                let addr = agent.presence.node_of(writer).await.and_then(|member| member.addr)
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
        Box::pin(async move { Ok(self.agent(pool)?.presence.node_of(writer).await) })
    }
}

pub struct AgentParts {
    pub clock: &'static dyn rtdb_types::HostClock,
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub logs: crate::lifecycle::LifecycleLogs,
    pub databases: Arc<dyn WriterDatabases>,
    pub sources: SourceFactories,
    pub attachments: Arc<dyn LocalAttachments>,
    pub addr: String,
    pub standing: Receiver<Standing>,
    pub options: AgentOptions,
}

impl Agent {
    pub fn new(parts: AgentParts) -> Result<Arc<Self>> {
        let AgentParts { clock, identity, registers, logs, databases, sources, attachments, addr, standing, options } = parts;
        let pool = crate::peer::own_pool(&identity.scope())?;
        let writer_key: KeyDigest = identity.key().digest();
        let member = MemberNode::new(identity.node().to_string());
        let workers = databases.workers().unwrap_or_else(|| MemberWorkers::new(Arc::default(), pool.clone(), clock));
        let membership = Arc::clone(workers.membership());
        let jobs = Arc::new(JobDispatcher::new(
            databases.storage().clone(),
            workers,
            worker_client_tls(&identity)?,
        ));
        let cell_id = rtdb_store::directory::Cell::new(identity.scope().cell.to_string());
        let log = logs.pools.of(&pool)?;
        let disposal = Arc::new(DisposalRunner::new(
            clock, cell_id.clone(), pool.clone(), registers.clone(), log.clone(), databases.clone(),
        ));
        let storage = Arc::new(NodeStorage {
            registers: registers.clone(), pool: pool.clone(), log: log.clone(), databases: databases.clone(),
            sources: sources.clone(),
        });
        let domain = Domain::new(databases.storage().domain().as_str());
        let presence = Arc::new(MemberPresence::new(clock, pool.clone(), member, membership, registers.clone(), domain, writer_key, addr, &options));
        let residency = Arc::new_cyclic(|me| {
            let ports = LifecycleStorage {
                birth: storage.clone(),
                seat: Arc::new(NodeSeat { residency: me.clone(), storage: databases.storage().clone() }),
                parked: storage.clone(), forks: storage.clone(), restore: storage.clone(), loss: storage.clone(),
                disposal, source_watch: Some(storage.clone()), fork_seals: Some(storage),
            };
            let cell = CellLifecycle::with_pool_log(registers.clone(), logs, ports, CellOptions {
                cell: cell_id, pool, node: presence.node().clone(), me: writer_key, timing: options.timing,
            }, clock, log);
            Residency::new(
                me.clone(), clock, cell, presence.clone(), standing, databases.clone(),
                jobs, sources.clone(), attachments, &options,
            )
        });
        let exit = CancellationToken::new();
        let mover = Mover::new(identity, clock, residency.clone(), presence.clone(), options.drain_per_second, exit.clone())?;
        let agent = Arc::new(Self { clock, presence, residency, mover, registers, databases, sources, options, exit });
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { self.presence.node().as_str() }
    pub fn pool(&self) -> &Pool { self.cell().pool() }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn cell(&self) -> &Arc<CellLifecycle> { self.residency.cell() }
    pub fn residency(&self) -> &Arc<Residency> { &self.residency }
    pub fn mover(&self) -> &Mover { &self.mover }

    /// Arms a writer's obligations before it acknowledges a commit.
    pub fn timer_sink(registers: Registers, pool: Pool, node: &str) -> Arc<TimerSink> { TimerSink::new(registers, pool, node) }

    /// Runs the node's background duties until cancelled: the member record, the certificate standing, the storage
    /// domain's collection, the node's share of the pool's `due/` timers and the writer tick, which parks idle
    /// databases too.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            member::run_heartbeat(&self.presence, || self.residency.holding_count(), &self.exit, cancellation.clone()),
            mover::watch_standing(&self.mover, cancellation.clone()),
            Arc::clone(&self).run_timers(cancellation.clone()),
            watch::run_writer_tick(&self.residency, &self.exit, cancellation.clone()),
            self.run_head_publication(cancellation.clone()),
            self.run_head_summary(cancellation.clone()),
            Arc::clone(&self).run_audit(cancellation),
        );
    }

    async fn run_head_publication(&self, cancellation: CancellationToken) {
        use futures::{StreamExt, stream};
        use rtdb_log::head_feed::{REPAIR_LANES, repair_prefix};

        let Some(feed) = self.cell().head_feed() else { return; };
        let objects = self.registers.shared().objects();
        let scope = &self.cell().log().scope;
        let node = self.presence.node();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tick.tick() => {}
            }
            let Some(members) = self.presence.membership().pool(self.pool()) else { continue; };
            let now = self.clock.unix_millis();
            let mut visit = (0..REPAIR_LANES).map(|lane| repair_prefix(&scope.pool, lane))
                .filter(|prefix| members.ranks_first(node, prefix, now))
                .map(|prefix| (prefix, None::<String>)).collect::<Vec<_>>();
            while !visit.is_empty() {
                let listings = stream::iter(visit.drain(..).map(|(prefix, after)| async move {
                    let page = objects.list(&prefix, after.as_deref(), 64).await;
                    (prefix, page)
                })).buffer_unordered(8).collect::<Vec<_>>();
                let pages = tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = self.exit.cancelled() => return,
                    pages = listings => pages,
                };
                let mut keys = Vec::new();
                for (prefix, page) in pages {
                    match page {
                        Ok(page) => {
                            if page.len() == 64 { visit.push((prefix, page.last().cloned())); }
                            keys.extend(page);
                        }
                        Err(error) => tracing::warn!(code = %error.code, "Could not list pending head publications"),
                    }
                }
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = self.exit.cancelled() => return,
                    result = feed.repair(scope, &keys, u64::try_from(self.clock.unix_millis() / 1000).unwrap_or_default()) => if let Err(error) = result {
                        tracing::warn!(?error, "Could not repair pending head publications");
                    },
                }
            }
        }
    }

    async fn run_head_summary(&self, cancellation: CancellationToken) {
        let Some(feed) = self.cell.head_feed() else { return; };
        let pool = &self.log.scope.pool;
        let prefix = rtdb_log::head_feed::summary_repair_prefix(pool);
        let objects = self.registers.shared().objects();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tick.tick() => {}
            }
            let Some(members) = self.presence.membership().pool(&self.pool) else { continue; };
            if !members.ranks_first(self.presence.node(), &prefix, self.clock.unix_millis()) { continue; }
            let mut after = None::<String>;
            loop {
                let batch = async {
                    let keys = objects.list(&prefix, after.as_deref(), 256).await?;
                    if let Err(error) = feed.repair_summary(pool, &keys).await {
                        tracing::warn!(?error, "Could not advance the head feed summary");
                    }
                    Ok::<_, Anomaly>((keys.len() == 256).then(|| keys.last().cloned()).flatten())
                };
                match tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = self.exit.cancelled() => return,
                    result = batch => result,
                } {
                    Ok(Some(last)) => after = Some(last),
                    Ok(None) => break,
                    Err(error) => {
                        tracing::warn!(code = %error.code, "Could not list head feed summary updates");
                        break;
                    }
                }
            }
        }
    }

    async fn run_timers(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            self.timer_runner().run(self.options.timers_every, self.clock, self.presence.membership(), cancellation.clone()),
            self.restore_drop_timers(cancellation.clone()),
            crate::source_watch::run(self.registers.clone(), self.cell().cell().clone(), self.pool().clone(), self.timer_runner().me.clone(),
                self.sources.clone(), self.clock, self.presence.membership(), cancellation),
        );
    }

    /// Restores timers for drop records left by nodes that cleared the timer as soon as the files went.
    async fn restore_drop_timers(&self, cancellation: CancellationToken) {
        let mut after = None;
        loop {
            let restored = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                result = restore_drop_timer_page(&self.registers, self.pool(), self.presence.node().as_str(), after, 64) => result,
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
            registers: self.registers.clone(), pool: self.pool().clone(),
            me: self.presence.key(),
            log: self.cell().log().clone(),
            requests: Arc::new(self.cell().timer_requests()),
            awake: self.options.timing.awake, batch: 64,
        })
    }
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
