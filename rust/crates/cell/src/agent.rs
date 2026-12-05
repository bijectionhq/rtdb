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

pub mod residency;
mod node_ports;

use std::{cmp::Reverse, net::SocketAddr, sync::{Arc, OnceLock, Weak}, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{Clock as _, NodeIdentity, Standing};
use rtdb_store::directory::{Db, Domain, Millis, NodeId as MemberNode, Pool};
use rtdb_tx::external_source::SourceFactories;
use rtdb_types::{Anomaly, AnomalyCategory, Result, lineage::LineageDbId};
use tokio::sync::watch::Receiver;
use tokio_util::sync::CancellationToken;

use crate::{
    databases::{MemberWorkers, WriterDatabases, worker_client_tls},
    decide::Outcome, lifecycle::{CellLifecycle, Options as CellOptions, Timing},
    peer::{Answer, Dialer, NodeRef, Request, Verdict},
    rank, registers::{Registers, due::{DueKind, DueMarker}},
    seam::{Fut, LifecycleStorage}, timers::{Runner, TimerSink}, wire::parse_writer,
};
use rtdb_writer::JobDispatcher;

use admission::AdmissionOptions;
use disposal::{DisposalRunner, drop_deadline_retained_through};
use member::MemberPresence;
use node_ports::{NodeSeat, NodeStorage};
use residency::{InUse, JOB_BACKSTOP, LocalAttachments, Residency, WakeKind, not_held};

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
    registers: Registers,
    dialer: Dialer,
    databases: Arc<dyn WriterDatabases>,
    sources: SourceFactories,
    options: AgentOptions,
    standing: Receiver<Standing>,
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
                me.clone(), clock, cell, presence.clone(), standing.clone(), databases.clone(),
                jobs, sources.clone(), attachments, &options,
            )
        });
        let dialer = Dialer::new(identity, TAKEOVER_WITHIN, Arc::new(clock))?;
        let agent = Arc::new(Self { clock, presence, residency, registers, dialer, databases, sources, options, standing, exit: CancellationToken::new() });
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { self.presence.node().as_str() }
    pub fn pool(&self) -> &Pool { self.cell().pool() }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn cell(&self) -> &Arc<CellLifecycle> { self.residency.cell() }
    pub fn residency(&self) -> &Arc<Residency> { &self.residency }

    /// Arms a writer's obligations before it acknowledges a commit.
    pub fn timer_sink(registers: Registers, pool: Pool, node: &str) -> Arc<TimerSink> { TimerSink::new(registers, pool, node) }

    /// Runs the node's background duties until cancelled: the member record, the certificate standing, the storage
    /// domain's collection, the node's share of the pool's `due/` timers and the writer tick, which parks idle
    /// databases too.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            member::run_heartbeat(&self.presence, || self.residency.holding_count(), &self.exit, cancellation.clone()),
            Arc::clone(&self).run_standing(cancellation.clone()),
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

    pub async fn adapter_writer(
        &self, db_id: LineageDbId, certificate: Option<[u8; 32]>, remote: Option<SocketAddr>, relayed: bool,
    ) -> Result<AdapterWriter> {
        let local = || self.residency.use_holding(db_id).map(|hold| AdapterWriter::Local {
            catalog: crate::peer::catalog_name(db_id),
            hold,
        });
        if let Some(target) = local() { return Ok(target); }
        if relayed { return Err(not_held()); }
        let verdict = if let Some(writer) = self.cell().remote_writer(Db(db_id.0)).await?
            && let Some(to) = self.presence.node_of(writer).await
        {
            Verdict::Redirect { to: Some(to) }
        } else {
            self.residency.wake(db_id, WakeKind::Demand).await?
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

    /// A planned move (`Hot{me} → Hot{to}`), or with no `to`, a park. Nothing happens unless this node writes `db_id`.
    pub async fn hand_off(&self, db_id: LineageDbId, to: Option<String>) -> Result<()> {
        let db = Db(db_id.0);
        match to {
            Some(to) => {
                let (key, addr) = self.presence.member_named(&to).await.ok_or_else(|| {
                    Anomaly::incorrect("rtdb.multi/move-to", format!("{to} advertises no member record"))
                })?;
                self.hand_over(db, key, &addr).await
            }
            None => self.cell().park(db).await.map(drop),
        }
    }

    /// A planned move to the member `to` at `addr`: this node stops, drains and fences its segment, then asks `to` to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db: Db, to: KeyDigest, addr: &str) -> Result<()> {
        if self.cell().move_writer(db, to).await? != (Outcome::Redirect { writer: to }) { return Ok(()); }
        let db_id = LineageDbId(db.0);
        match self.dialer.request(addr, &Request::Takeover { db_id }).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            other => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/takeover",
                format!("{addr} did not take {db_id} over ({other:?}); it fails over after q"))),
        }
    }

    /// Drain: member `draining`, then each database moves to its `rank` successor at the drain rate; then the member
    /// record goes. Databases left at the stop timeout fail over after `q`.
    pub async fn drain(&self) -> Result<()> {
        let held = self.residency.holding_count();
        let key = self.presence.begin_drain(held).await;
        self.move_all().await;
        self.presence.withdraw(key).await;
        self.exit.cancel();
        Ok(())
    }

    fn ranked_successors(&self, db: Db, now: Millis) -> Vec<rank::Candidate> {
        self.presence.membership().pool(self.pool()).into_iter()
            .flat_map(|snapshot| snapshot.rank(&db.to_string(), now, None))
            .filter(|candidate| &candidate.key.node != self.presence.node()).collect()
    }

    async fn move_all(&self) {
        const PAGE: usize = 32;
        let pace = Duration::from_secs(1) / self.options.drain_per_second.max(1);
        let mut cursor = None;
        loop {
            let mut page = self.residency.held_page(cursor, PAGE);
            let Some(&(last, _)) = page.last() else { return };
            cursor = Some(last);
            page.sort_unstable_by_key(|&(id, bytes)| (Reverse(bytes), id));
            for (id, _) in page {
                let db = Db(id.0);
                let now = self.clock.unix_millis();
                let ranked = self.ranked_successors(db, now);
                let successor = ranked.iter()
                    .find_map(|candidate| Some((parse_writer(&candidate.record.key_digest)?, candidate.record.addr.clone())));
                let moved = match successor {
                    Some((to, addr)) => self.hand_over(db, to, &addr).await,
                    None => self.cell().park(db).await.map(drop),
                };
                if let Err(error) = moved {
                    tracing::warn!(%db, code = %error.code, "A drain move failed; the database fails over after q");
                }
                tokio::time::sleep(pace).await;
            }
        }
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
