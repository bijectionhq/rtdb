//! Wires the serving node to the cell lifecycle, whose head seals decide writer authority.

pub mod admission;
mod disposal;
mod member;
pub mod mover;
mod node_ports;
pub mod pool_acts;
pub mod residency;
pub mod timer_host;

use std::{sync::Arc, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_store::directory::{Domain, NodeId as MemberNode, Pool};
use rtdb_tx::ingest::SourceRuntime;
use rtdb_value::error::Result;
use tokio::sync::watch::Receiver;
use tokio_util::sync::CancellationToken;

use crate::{
    databases::{MemberWorkers, WriterDatabases, worker_client_tls},
    lifecycle::{CellLifecycle, Options as CellOptions, Timing},
    registers::Registers,
    seam::LifecycleStorage,
};
use rtdb_writer::JobDispatcher;

use admission::AdmissionOptions;
use disposal::DisposalRunner;
use member::MemberPresence;
use mover::Mover;
use node_ports::{NodeSeat, NodeStorage};
use pool_acts::PoolActs;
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
    /// The least time between job passes once a recovered or written attachment has a job root.
    /// The planner retries after [`JOB_BACKSTOP`] intervals without a new root.
    pub job_every: Duration,
    /// How often the node repairs its pool timer shards.
    pub timers_every: Duration,
    /// The writer tick's step: how soon after an append, a use or a failed chore the tick visits a database.
    pub reseal_every: Duration,
    /// β: how long a written database's pending keeper witness may wait for an append before the writer tick appends a
    /// `Beacon` to fold it (`rtdb_writer::WriterHandle::witness_beacon_due`). An append's database is visited β after it.
    pub witness_beacon_every: Duration,
    /// How often the writer tick visits a database that parks on no timer here (`park_after` unset, or in use).
    pub quiet_visit_every: Duration,
    /// The create and fork timers' bound, and the `awake` cover.
    pub timing: Timing,
    /// Per-pool history window cap and default (Pass C §3.1, T6).
    pub history_policy: crate::records::HistoryPolicy,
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
            history_policy: crate::records::HistoryPolicy::default(),
            cache: None,
            peer_cache: None,
        }
    }
}

pub struct Agent {
    presence: Arc<MemberPresence>,
    membership_client: crate::membership::MembershipClient,
    residency: Arc<Residency>,
    mover: Mover,
    timers: TimerHost,
    /// Cancelled when the node must exit: drained, or certificate expired.
    exit: CancellationToken,
}

pub struct AgentParts {
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub logs: crate::lifecycle::LifecycleLogs,
    pub databases: Arc<dyn WriterDatabases>,
    pub sources: Arc<dyn SourceRuntime>,
    pub retries: Option<Arc<crate::lifecycle_directory::CellLifecycle>>,
    pub attachments: Arc<dyn LocalAttachments>,
    pub addr: String,
    pub standing: Receiver<Standing>,
    pub options: AgentOptions,
}

impl Agent {
    pub fn new(parts: AgentParts) -> Result<Arc<Self>> {
        let AgentParts { monotonic, wall, identity, registers, logs, databases, sources, retries, attachments, addr, standing, options } = parts;
        let pool = crate::peer::own_pool(&identity.scope())?;
        let writer_key: KeyDigest = identity.key().digest();
        let member = MemberNode::new(identity.node().to_string());
        let workers = databases.workers().unwrap_or_else(|| MemberWorkers::new(Arc::default(), pool.clone(), Arc::clone(&databases.storage().options().wall)));
        let membership = Arc::clone(workers.membership());
        let jobs = Arc::new(JobDispatcher::new(
            databases.storage().clone(),
            workers,
            worker_client_tls(&identity)?,
        ));
        let cell_id = rtdb_store::directory::Cell::new(identity.scope().cell.to_string());
        let membership_client = crate::membership::MembershipClient::new(cell_id.as_str(), identity.trust().clone())?;
        let log = logs.pools.of(&pool)?;
        let disposal = Arc::new(DisposalRunner::new(
            Arc::clone(&wall), cell_id.clone(), pool.clone(), registers.clone(), log.clone(), databases.clone(),
        ));
        let storage = Arc::new(NodeStorage {
            registers: registers.clone(), pool: pool.clone(), log: log.clone(), databases: databases.clone(),
        });
        let domain = Domain::new(databases.storage().domain().as_str());
        let presence = Arc::new(MemberPresence::new(Arc::clone(&wall), pool.clone(), member, membership, registers.clone(), domain, writer_key, addr, &options));
        let residency = Arc::new_cyclic(|me| {
            let ports = LifecycleStorage {
                birth: storage.clone(),
                seat: Arc::new(NodeSeat { residency: me.clone(), storage: databases.storage().clone() }),
                parked: storage.clone(), forks: storage.clone(), restore: storage.clone(), loss: storage.clone(),
                disposal: disposal.clone(), fork_seals: Some(storage),
            };
            let cell = CellLifecycle::with_pool_log(registers.clone(), logs, ports, CellOptions {
                cell: cell_id, pool, node: presence.node().clone(), me: writer_key, timing: options.timing,
                history_policy: options.history_policy,
            }, Arc::clone(&monotonic), Arc::clone(&wall), log);
            Residency::new(
                me.clone(), Arc::clone(&monotonic), cell, presence.clone(), standing, databases.clone(),
                jobs, sources.clone(), attachments, &options,
            )
        });
        let exit = CancellationToken::new();
        let timer_dialer = crate::peer::Dialer::new(identity.clone(), Duration::from_secs(2), Arc::clone(&wall))?;
        let mover = Mover::new(identity, Arc::clone(&wall), residency.clone(), presence.clone(), options.drain_per_second, exit.clone())?;
        let timers = TimerHost::new(monotonic, wall, presence.clone(), residency.clone(), disposal, retries, &options, exit.clone(), timer_dialer);
        let agent = Arc::new(Self { presence, membership_client, residency, mover, timers, exit });
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { self.presence.node().as_str() }
    pub fn pool(&self) -> &Pool { self.cell().pool() }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn cell(&self) -> &Arc<CellLifecycle> { self.residency.cell() }
    pub fn residency(&self) -> &Residency { &self.residency }
    pub fn mover(&self) -> &Mover { &self.mover }
    pub fn timers(&self) -> &TimerHost { &self.timers }

    pub fn bind_pool_acts(&self, acts: &PoolActs) {
        acts.install(self.cell(), &self.presence);
    }

    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            member::run_heartbeat(&self.presence, || self.residency.utilization(), &self.exit, cancellation.clone()),
            member::run_membership(&self.presence, &self.membership_client, cancellation.clone()),
            mover::watch_standing(&self.mover, cancellation.clone()),
            self.timers.run(cancellation),
        );
    }
}
