//! The node side of serving a database (IDEAL draft 4 §2, SPEC r4 §3): wake, failover, park, planned move, drain and
//! the certificate's expiry standing, all through the head register.
//!
//! Wires the serving node to the cell lifecycle, whose head seals decide writer authority.

pub mod admission;
mod deadlines;
mod disposal;
mod member;

pub mod mover;
mod node_ports;
pub mod residency;
pub mod timer_host;

use std::{sync::{Arc, OnceLock, Weak}, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_store::directory::{Db, Domain, NodeId as MemberNode, Pool};
use rtdb_tx::external_source::SourceFactories;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::sync::watch::Receiver;
use tokio_util::sync::CancellationToken;

use crate::{
    databases::{MemberWorkers, WriterDatabases, worker_client_tls},
    decide::Outcome, lifecycle::{CellLifecycle, Options as CellOptions, Timing},
    peer::{Answer, Dialer, NodeRef, Request},
    registers::Registers,
    seam::{Fut, LifecycleStorage},
};
use rtdb_writer::JobDispatcher;

use admission::AdmissionOptions;
use disposal::DisposalRunner;
use member::MemberPresence;
use mover::Mover;
use node_ports::{NodeSeat, NodeStorage};
use residency::{JOB_BACKSTOP, LocalAttachments, Residency};
use timer_host::TimerHost;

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
    presence: Arc<MemberPresence>,
    residency: Arc<Residency>,
    mover: Mover,
    timers: TimerHost,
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
                disposal: disposal.clone(), source_watch: Some(storage.clone()), fork_seals: Some(storage),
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
        let timers = TimerHost::new(clock, presence.clone(), residency.clone(), disposal, sources, &options, exit.clone());
        let agent = Arc::new(Self { presence, residency, mover, timers, exit });
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { self.presence.node().as_str() }
    pub fn pool(&self) -> &Pool { self.cell().pool() }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn cell(&self) -> &Arc<CellLifecycle> { self.residency.cell() }
    pub fn residency(&self) -> &Arc<Residency> { &self.residency }
    pub fn mover(&self) -> &Mover { &self.mover }

    pub fn timers(&self) -> &TimerHost { &self.timers }

    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            member::run_heartbeat(&self.presence, || self.residency.holding_count(), &self.exit, cancellation.clone()),
            mover::watch_standing(&self.mover, cancellation.clone()),
            self.timers.run(cancellation),
        );
    }
}
