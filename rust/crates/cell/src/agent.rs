//! Wires the serving node to the cell lifecycle. The log decides who may write a database, and its standing who has the seat.

mod admitted_names;
pub mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod agent_step;
mod asked_passes;
pub mod key_watch;
pub mod mover;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pass_step;
pub mod pool_acts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod queue_step;
pub mod residency;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod residency_step;
mod seat_watch_types;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wait_step;

use std::sync::{
    Arc, OnceLock, Weak,
};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream;
use bijection_effects::WallClock;
use rtdb_effects::actor::run_passes;
use rtdb_identity::{NodeIdentity, Standing, network_caps::{self, MemberDialer}};
use rtdb_identity_records::issuer_records::StorageBinding;
use rtdb_store::register::{Cell, Db, NodeId as MemberNode, Pool};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::watch::Receiver;
use rtdb_cell_registers::passes::Ticks;
use tokio_util::sync::CancellationToken;

use crate::{databases::{MemberWorkers, WriterDatabases}, maintenance::executor::{ControlRegisterDisposal, EndedDisposal, NodeDueExecutor, NodeDueParts, NodePoolDueWork}, peer::NodeRef};
use rtdb_cell_registers::passes::{Due, Job, run_job};
use crate::passes::{every, stopped_by};
use crate::lifecycle::{Timing, acts::LifecycleActs, node_heads::NodeHeads, pool_heads::PoolHeads, seats::{Seats, SeatsParts}};
use crate::maintenance::{due_runner::{DueClaims, DueRunner, DueRunnerConfig, DueRunnerParts}, due_store::DueStore};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::{self, HomeWriter, HotWriter, Membership, MembershipClient, NamedWriter, WriterPeer, agent::{DisplacedDrain, MembershipAgent, MembershipConfig, PresenceState, WriterLoad}}, rank::MemberKey};
use rtdb_cell_registers::{pool_logs::ScopedLog, records::MemberRole, registers::ring_position, timing::ValidatedClockBounds};
use rtdb_maintenance::jobs::JobDispatcher;

use admission::AdmissionOptions;
use mover::Mover;
use pool_acts::PoolActs;
use rtdb_database::attached::LocalAttachments;
use residency::{JOB_RETRY_INTERVALS, NodeServing};

const DISPLACED_PARK_DEADLINE: Duration = Duration::from_secs(30);
/// How long a node waits to reach one control replica before it tries the next.
const CONTROL_DIAL: Duration = Duration::from_secs(2);
/// Cadence at which a live pool node reports X-7 keeper-witnessed lower bounds to Control even when zero databases are held.
const IDLE_RECLAMATION_INTERVAL: Duration = Duration::from_secs(60);
const IDLE_RECLAIM_LIMIT: u32 = 64;
/// The least time between two reports of a node, whatever lifetime its member record is given.
const LEAST_PERIOD: Duration = Duration::from_millis(100);

fn paced(period: Duration) -> Duration {
    if agent_step::is_too_short(period.as_nanos()) { LEAST_PERIOD } else { period }
}

/// Reports of a node that Control has not deleted the expired key births for [`KEY_BIRTHS_LATE`], one a minute while it lasts.
pub const KEY_BIRTHS_LATE_TOTAL: &str = "rtdb_key_births_late_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, rtdb_value::error::Code); 1] = [(KEY_BIRTHS_LATE_TOTAL, rtdb_cell_registers::errors::DUE_EXECUTOR)];

/// Control sweeps every 30 seconds, and a key lives an hour at most.
const KEY_BIRTHS_LATE: Duration = Duration::from_secs(3_600);

/// Hook handed to [`MembershipAgent`] so a foreign-tag `Displaced` transition immediately stops
/// node admission and parks every held database within the bounded deadline (Pass C §3.3, T25a).
struct NodeDisplacedDrain {
    due_claims: Arc<DueClaims>,
    residency: OnceLock<Weak<NodeServing>>,
}

impl NodeDisplacedDrain {
    fn new(due_claims: Arc<DueClaims>) -> Self {
        Self { due_claims, residency: OnceLock::new() }
    }

    fn bind_residency(&self, residency: Weak<NodeServing>) {
        let _ = self.residency.set(residency);
    }
}

#[async_trait]
impl DisplacedDrain for NodeDisplacedDrain {
    async fn stop_admitting_and_park_all(&self, _deadline: Duration) {
        self.due_claims.close();
        let Some(residency) = self.residency.get().and_then(Weak::upgrade) else { return };
        const PAGE: usize = 32;
        let mut cursor = None;
        loop {
            let page = residency.held_page(cursor, PAGE);
            let Some(&(last, _)) = page.last() else { return };
            cursor = Some(last);
            for (db_id, _) in page {
                if let Err(error) = residency.park(db_id).await {
                    tracing::warn!(%db_id, code = error.code.name, "Displaced park failed; the successor's open fences the writer");
                }
            }
        }
    }
}

/// Thin node-side presence handle delegating advertisement to [`MembershipAgent`] and lookups to
/// [`Membership`] / [`ControlRecords`].
pub(super) struct NodePresence {
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn WallClock>,
    pool: Pool,
    node: MemberNode,
    rank_id: String,
    membership: Arc<Membership>,
    registers: DueStore,
    agent: Arc<MembershipAgent>,
    drain: Arc<NodeDisplacedDrain>,
    ttl: Duration,
    /// Closed once the node drains.
    due_claims: Arc<DueClaims>,
}

impl NodePresence {
    pub(super) fn new(
        entropy: &dyn bijection_effects::Entropy,
        monotonic: Arc<dyn bijection_effects::Monotonic>, wall: Arc<dyn WallClock>, pool: Pool, node: MemberNode, membership: Arc<Membership>,
        registers: DueStore, opened: StorageBinding, writer: [u8; 32], certified: rtdb_identity_records::PoolRole, addr: String,
        options: &AgentOptions, writer_load: Option<Arc<dyn WriterLoad>>,
        read_placement: Option<Arc<rtdb_cell_membership::membership::agent::ObserveReadPlacement>>,
        schemas: rtdb_history::admission::AdvertisedSchemas,
    ) -> Result<Self> {
        let rank_id = options.cache.clone().unwrap_or_else(|| node.as_str().to_owned());
        let ttl = paced(options.member_ttl);
        let config = MembershipConfig::new(ttl, DISPLACED_PARK_DEADLINE)?;
        let role = MemberRole::Node {
            writer_key: writer,
            addr,
            client: options.client.clone(),
            serves_cache: options.serves_cache,
            cache: options.cache.clone(),
            schemas,
            draining: false,
        };
        let due_claims = Arc::new(DueClaims::default());
        let drain = Arc::new(NodeDisplacedDrain::new(Arc::clone(&due_claims)));
        let agent = Arc::new(MembershipAgent::new(
            entropy,
            Arc::clone(&monotonic),
            Arc::clone(&wall),
            pool.clone(),
            node.clone(),
            options.zone.clone(),
            role,
            certified,
            config,
            registers.control_records(),
            Arc::clone(&drain) as Arc<dyn DisplacedDrain>,
        )?.with_opened(opened).with_writer_load(writer_load).with_read_placement(read_placement));
        Ok(Self { monotonic, wall, pool, node, rank_id, membership, registers, agent, drain, ttl, due_claims })
    }

    pub(super) fn bind_residency(&self, residency: Weak<NodeServing>) {
        self.drain.bind_residency(residency);
    }

    pub(super) fn node(&self) -> &MemberNode { &self.node }

    pub(super) fn membership(&self) -> &Arc<Membership> { &self.membership }
    pub(super) fn is_draining(&self) -> bool { self.due_claims.closed() }
    /// The claims of this node's due runner.
    pub(super) fn due_claims(&self) -> &Arc<DueClaims> { &self.due_claims }

    pub(super) fn key(&self) -> MemberKey {
        MemberKey { ring: ring_position(&self.rank_id), node: self.node.clone() }
    }

    fn heartbeat(&self) -> Duration { paced(self.ttl / 3) }

    fn sync_role(&self, utilization: f64) {
        self.agent.set_draining(self.is_draining());
        self.agent.update_utilization(utilization);
    }

    async fn publish(&self, utilization: f64) -> Result<PresenceState> {
        self.sync_role(utilization);
        let state = self.agent.renew_once().await;
        if matches!(state, PresenceState::Displaced) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::MEMBER_DISPLACED, "Member key conflicted with a foreign tag"));
        }
        Ok(state)
    }

    pub(super) async fn begin_drain(&self, utilization: f64) {
        self.due_claims.close();
        if let Err(error) = self.publish(utilization).await {
            tracing::warn!(code = error.code.name, "Could not mark the member draining; moving anyway");
        }
    }

    /// Whether the writer that has the seat of a database of this pool is live, within the caller's budget.
    pub(super) async fn writer_standing(&self, cell: &Cell, subject: HotWriter, budget: &DispatchBudget) -> NamedWriter {
        if budget.expired() { return NamedWriter::Unknown; }
        self.membership.writer_standing(
            &self.registers.control_records(), cell, &self.pool, subject, self.wall.as_ref(), budget,
        ).await
    }

    /// The member advertising writer key `writer`, as a redirect names it.
    pub(super) async fn node_of(&self, cell: &Cell, writer: [u8; 32], budget: &DispatchBudget) -> Option<NodeRef> {
        let member = self.writer_peer(cell, writer, budget).await?;
        Some(NodeRef { node: member.node().to_string(), addr: Some(member.addr().to_owned()) })
    }

    pub(super) async fn writer_peer(
        &self, cell: &Cell, writer: [u8; 32], deadline: &DispatchBudget,
    ) -> Option<WriterPeer> {
        match self.membership.resolve_local_writer(
            &self.registers.control_records(), cell, &self.pool, writer, self.wall.as_ref(), deadline,
        ).await.ok()? {
            HomeWriter::Live(member) => Some(member),
            HomeWriter::Unknown => None,
        }
    }

    pub(super) async fn member_named(
        &self, cell: &Cell, node: &MemberNode, deadline: &DispatchBudget,
    ) -> Option<WriterPeer> {
        self.membership.resolve_named_writer(
            &self.registers.control_records(), cell, &self.pool, node, self.wall.as_ref(), deadline,
        ).await
    }

    /// Advertises this node and waits until its pool is confirmed to have the media it opened ([`MembershipAgent::enter`]).
    async fn enter(&self, utilization: f64, cancellation: &CancellationToken) -> Result<bool> {
        self.sync_role(utilization);
        self.agent.enter(cancellation).await
    }

    async fn run_agent(
        &self,
        utilization: impl Fn() -> f64,
        exit: &CancellationToken,
        cancellation: CancellationToken,
    ) {
        let refresh = self.heartbeat();
        let stop = cancellation.child_token();
        let stop_on_exit = stop.clone();
        let exit_watcher = exit.clone();
        let agent = Arc::clone(&self.agent);
        let run_fut = agent.run(stop);
        tokio::pin!(run_fut);
        let outcome = loop {
            self.sync_role(utilization());
            tokio::select! {
                biased;
                _ = exit_watcher.cancelled() => {
                    stop_on_exit.cancel();
                    break run_fut.await;
                }
                outcome = &mut run_fut => break outcome,
                _ = self.monotonic.sleep(refresh) => {}
            }
        };
        if let Err(error) = outcome {
            tracing::error!(code = error.code.name, "The node may no longer be a member of its pool; exiting");
            exit.cancel();
        }
    }

    async fn run_membership(&self, client: &MembershipClient, cancellation: CancellationToken) {
        let heartbeat = self.heartbeat();
        let refresh = MembershipRefresh {
            presence: self, client, heartbeat,
            ticks: Ticks::new(self.monotonic.as_ref(), heartbeat.min(membership::POLL_EVERY)),
            bootstrap: Ticks::new(self.monotonic.as_ref(), Duration::from_millis(200)),
        };
        run_job(refresh, cancellation.cancelled()).await;
    }
}

/// Keeps the node's view of its pool current. It looks more often until the summary of the pool is complete.
struct MembershipRefresh<'a> {
    presence: &'a NodePresence,
    client: &'a MembershipClient,
    heartbeat: Duration,
    ticks: Ticks<'a>,
    bootstrap: Ticks<'a>,
}

impl Job for MembershipRefresh<'_> {
    async fn due(&mut self) -> Due {
        let presence = self.presence;
        let needs_summary = agent_step::needs_summary(presence.membership.pool(&presence.pool).map(|view| view.coverage().is_complete()));
        tokio::select! {
            biased;
            _ = self.ticks.tick() => {}
            _ = self.bootstrap.tick(), if needs_summary => {}
        }
        Due::Pass
    }

    async fn pass(&mut self) {
        let presence = self.presence;
        if let Err(error) = presence.membership.refresh_node(
            presence.registers.directory(), self.client, &presence.pool, &presence.node, presence.wall.as_ref(), self.heartbeat,
            presence.is_draining(),
        ).await {
            tracing::warn!(code = error.code.name, pool = %presence.pool, "Could not refresh pool membership");
        }
    }
}

#[derive(Clone, Debug)]
pub struct AgentOptions {
    /// This node's zone, written to its member records.
    pub zone: String,
    /// The node's budgets and paces, which every activation is admitted against (`admission::decide`).
    pub admission: AdmissionOptions,
    /// How far ahead a member record's `expires_at` is set; it is refreshed every third of it.
    pub member_ttl: Duration,
    /// Databases a drain moves per second.
    pub drain_per_second: u32,
    /// The least time between job passes once a recovered or written attachment has a job root.
    /// An outstanding pass retries after [`JOB_RETRY_INTERVALS`] intervals without new demand.
    pub job_every: Duration,
    /// How often the node repairs its pool timer shards.
    /// The writer tick's step: how soon after an append, a use or a failed chore the tick visits a database.
    pub reseal_every: Duration,
    /// How long an idle serving writer stays warm after its last active request before parking.
    pub idle_park: Duration,
    /// The create and fork timers' bound, and the `awake` cover.
    pub timing: Timing,
    /// Per-pool history window cap and default (Pass C §3.1, T6).
    pub history_policy: rtdb_cell_registers::records::HistoryPolicy,
    /// The member record's `cache`, `serves_cache` and `client` (`process::start_node` fills them).
    pub cache: Option<String>,
    pub serves_cache: bool,
    pub client: Option<String>,
}

impl Default for AgentOptions {
    fn default() -> Self {
        Self {
            zone: "local".into(),
            admission: AdmissionOptions::default(),
            member_ttl: Duration::from_secs(30),
            drain_per_second: 20,
            job_every: Duration::from_secs(30),
            reseal_every: Duration::from_secs(1),
            idle_park: Duration::from_secs(60),
            timing: Timing::default(),
            history_policy: rtdb_cell_registers::records::HistoryPolicy::default(),
            cache: None,
            serves_cache: false,
            client: None,
        }
    }
}

pub struct Agent {
    residency: Arc<NodeServing>,
    presence: Arc<NodePresence>,
    membership_client: rtdb_cell_membership::membership::MembershipClient,
    mover: Arc<Mover>,
    due_runner: Arc<DueRunner>,
    awaited_births: Arc<crate::lifecycle::awaited_births::AwaitedBirths>,
    pending_retirements: Arc<rtdb_erasure::PendingRetirements>,
    untaken_jobs: Arc<rtdb_maintenance::jobs::UntakenJobs>,
    store_admitted: Receiver<bool>,
    /// Cancelled when the node must exit: drained, excluded by the store admission, or certificate expired.
    exit: CancellationToken,
}

pub struct AgentParts {
    pub due_budget: crate::maintenance::due_runner::DueBudget,
    pub network: Arc<dyn rtdb_net::Network>,
    pub job_client: MemberDialer<network_caps::Job>,
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
    pub wall: Arc<dyn bijection_effects::WallClock>,
    pub identity: NodeIdentity,
    pub registers: DueStore,
    pub logs: rtdb_cell_registers::pool_logs::LifecycleLogs<rtdb_fold_persisted::durable_roots::ParentRoots>,
    pub databases: Arc<dyn WriterDatabases>,
    /// Disposes of the ended databases of the pool, over the same `databases`.
    pub disposal: Arc<dyn EndedDisposal>,
    /// The storage domain and media that `databases` are opened over.
    pub opened: StorageBinding,
    pub attachments: Arc<dyn LocalAttachments>,
    pub addr: String,
    pub standing: Receiver<Standing>,
    /// Whether the cell admits this node's build to write ([`crate::store_admission::StoreAdmission::admitted`]).
    pub store_admitted: Receiver<bool>,
    pub options: AgentOptions,
    /// The acts of the whole pool. The new agent serves those of this node.
    pub pool_acts: Arc<PoolActs>,
    /// What the node's writers measured of their appends, which its member record advertises.
    pub writer_load: Option<Arc<dyn WriterLoad>>,
    pub read_placement: Option<Arc<rtdb_cell_membership::membership::agent::ObserveReadPlacement>>,
    /// The node's one cut-view opener, shared with its retained-history reads.
    pub views: crate::cut_views::CutViews,
}

/// Presence, shard ownership and job dispatch must observe the same membership.
struct MemberWiring {
    membership: Arc<Membership>,
    ownership: Arc<crate::maintenance::due_runner::MemberShardOwnership>,
    jobs: Arc<JobDispatcher>,
}

fn member_wiring(
    databases: &dyn WriterDatabases, pool: &Pool, member: &MemberNode,
    job_client: MemberDialer<network_caps::Job>, wall: &Arc<dyn WallClock>,
) -> MemberWiring {
    let membership = databases.membership().unwrap_or_default();
    let ownership = crate::maintenance::due_runner::MemberShardOwnership::new(Arc::clone(&membership), pool.clone(), member.clone());
    let workers = MemberWorkers::new(job_client, Arc::clone(&membership), Arc::clone(wall));
    let jobs = Arc::new(JobDispatcher::new(Arc::clone(databases.jobs()), Arc::new(workers)));
    MemberWiring { membership, ownership, jobs }
}

/// What the timers of a node run over.
struct DueWiring<'a> {
    budget: crate::maintenance::due_runner::DueBudget,
    cell: Cell,
    pool: Pool,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn WallClock>,
    registers: DueStore,
    log: ScopedLog,
    databases: Arc<dyn WriterDatabases>,
    disposal: Arc<dyn EndedDisposal>,
    ownership: Arc<dyn crate::maintenance::due_runner::ShardOwnership>,
    register_disposal: Arc<ControlRegisterDisposal>,
    pool_acts: Arc<PoolActs>,
    residency: &'a NodeServing,
    mover: &'a Arc<Mover>,
    presence: &'a NodePresence,
}

impl DueWiring<'_> {
    /// The node's due runner, and the unborn births that its executor sees.
    fn runner(self) -> Result<(Arc<DueRunner>, Arc<crate::lifecycle::awaited_births::AwaitedBirths>)> {
        let Self { budget, cell, pool, monotonic, wall, registers, log, databases, disposal, ownership, register_disposal, pool_acts, residency, mover, presence } = self;
        let memory = Arc::clone(&databases.opener().settings().memory);
        let incidents = Arc::clone(databases.collection().incidents());
        let work = Arc::new(NodePoolDueWork::new(
            cell.clone(), pool.clone(), registers.clone(), log.clone(), databases, disposal, Arc::clone(residency.acts()),
        ).with_family_peers(mover.clone()));
        let config = DueRunnerConfig::standard(ValidatedClockBounds::DEFAULT.into())?;
        let executor = Arc::new(NodeDueExecutor::new(NodeDueParts {
            cell: cell.clone(), pool: pool.clone(), acts: Arc::clone(residency.acts()), pool_acts,
            monotonic: Arc::clone(&monotonic), registers: registers.clone(), memory, log, work, wall: Arc::clone(&wall), disposal: register_disposal, incidents,
        }));
        let awaited_births = Arc::clone(executor.awaited_births());
        let runner = Arc::new(DueRunner::new(DueRunnerParts {
            budget,
            cell, pool, node: presence.node().clone(), monotonic, wall, config, registers, executor, ownership,
            claims: Arc::clone(presence.due_claims()),
        }));
        Ok((runner, awaited_births))
    }
}

impl Agent {
    pub async fn new(parts: AgentParts) -> Result<Arc<Self>> {
        let AgentParts {
            due_budget,
            network, job_client, monotonic, wall, identity, registers, logs, databases, disposal, opened,
            attachments, addr, standing, store_admitted, options, pool_acts, writer_load, read_placement, views,
        } = parts;
        let pool = crate::peer::own_pool(&identity.scope())?;
        let writer_key: [u8; 32] = identity.key().digest();
        let member = MemberNode::new(identity.node().to_string());
        let MemberWiring { membership, ownership, jobs } = member_wiring(databases.as_ref(), &pool, &member, job_client, &wall);
        let untaken_jobs = Arc::clone(jobs.untaken());
        let cell_id = rtdb_store::register::Cell::new(identity.scope().cell.to_string());
        // A node's role cannot delete a disposed database's cell-scope registers; the control process disposes them.
        let register_disposal = Arc::new(ControlRegisterDisposal::new(
            registers.directory().clone(), crate::peer::Dialer::new(network.clone(), identity.clone(), CONTROL_DIAL, Arc::clone(&wall))?, Arc::clone(&wall),
        ));
        let membership_client = rtdb_cell_membership::membership::MembershipClient::new(network.clone(), identity.certified().subject(), identity.trust().clone(), &wall)?;
        let log = logs.pools.of(&pool).await?;
        let presence = Arc::new(NodePresence::new(
            databases.opener().store().keys().entropy().as_ref(),
            Arc::clone(&monotonic), Arc::clone(&wall), pool.clone(), member, membership, registers.clone(), opened, writer_key, identity.role(), addr, &options,
            writer_load, read_placement, databases.opener().read_schemas()?.advertised(),
        )?);
        // The agent's `Admission` bounds the node's residency (memory, opens, writes in flight); the tenancy
        // registry adds none of its own.
        let tenancies = Arc::new(crate::residency::Residency::new(usize::MAX, usize::MAX).with_attachments(Arc::clone(&attachments)));
        let route_control = Arc::new(crate::peer::control_client::ControlLifecycleClient::new(
            registers.control_records(),
            crate::peer::Dialer::new(network.clone(), identity.clone(), rtdb_cell_registers::timing::ACT_TIMEOUT, Arc::clone(&wall))?,
            Arc::clone(&wall),
        ));
        // Complete registration before installing any pool acts, serving traffic or
        // advertising membership. A binding alone carries no clock authority.
        route_control.register_receipt_policy(ValidatedClockBounds::DEFAULT).await?;
        let asked_passes = Arc::new(asked_passes::AskedPasses::default());
        let residency = Arc::new_cyclic(|me| {
            presence.bind_residency(me.clone());
            let seats = Arc::new(Seats::new(SeatsParts {
                cell: cell_id.clone(), pool: pool.clone(), node: presence.node().clone(), me: writer_key, own: log.clone(),
                databases: databases.clone(), registers: registers.clone(), residency: Arc::clone(&tenancies),

            }));
            let heads = PoolHeads::new(cell_id.clone(), pool.clone(), log.clone(), registers.control_records());
            let node_heads = Arc::new(NodeHeads::new(heads, Arc::clone(&seats), Arc::clone(&logs.pools), Arc::clone(&monotonic), Arc::clone(&wall)));
            let reporter = crate::maintenance::due_runner::CellDueReporter::new(registers.clone(), cell_id.clone(), pool.clone(), presence.node().as_str());
            let acts = Arc::new(LifecycleActs::new(Arc::clone(&monotonic),
                cell_id.clone(), pool.clone(), Arc::clone(&tenancies),
                registers.control_records().with_route_control(Arc::clone(&route_control) as Arc<dyn rtdb_cell_registers::records::RoutePublication>), reporter, node_heads,
                databases.opener().legal_erasure_bound(),
            ));
            NodeServing::new(
                me.clone(), Arc::clone(&monotonic), acts, seats, presence.clone(), standing, databases.clone(),
                jobs, Arc::clone(&asked_passes), attachments, route_control, &options, views,
            )
        });
        let exit = CancellationToken::new();
        let mover = Arc::new(Mover::new(network, identity, Arc::clone(&wall), residency.clone(), presence.clone(), asked_passes, options.drain_per_second, exit.clone())?);
        let pending_retirements = Arc::clone(databases.collection().pending_retirements());
        pool_acts.install(residency.acts(), &presence);
        let (due_runner, awaited_births) = DueWiring {
            budget: due_budget,
            cell: cell_id, pool, monotonic, wall, registers, log, databases, disposal, ownership, register_disposal, pool_acts,
            residency: &residency, mover: &mover, presence: &presence,
        }.runner()?;
        Ok(Arc::new(Self {
            residency,
            presence,
            membership_client,
            mover,
            due_runner,
            awaited_births,
            pending_retirements,
            untaken_jobs,
            store_admitted,
            exit,
        }))
    }

    pub fn node_id(&self) -> &str { self.presence.node().as_str() }
    pub fn pool(&self) -> &Pool { self.residency.seats().pool() }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    /// The node's lifecycle acts, which the pool's lifecycle desk dispatches to.
    pub fn acts(&self) -> &Arc<LifecycleActs> { self.residency.acts() }
    /// The node's writer-bound head authority: what this node writes, and its pool's logs and records.
    pub fn seats(&self) -> &Arc<Seats> { self.residency.seats() }
    pub async fn admits_control(&self, peer: &rtdb_identity_records::Certified) -> Result<bool> {
        Membership::admits_control(
            &self.presence.registers.control_records(), self.seats().cell(), self.presence.wall.as_ref(), peer,
        ).await
    }

    pub async fn admits_pool_node(&self, peer: &rtdb_identity_records::Certified) -> Result<bool> {
        Membership::admits_data_peer(
            &self.presence.registers.control_records(), self.seats().cell(), self.pool(), self.presence.wall.as_ref(), peer,
        ).await
    }
}

#[async_trait]
impl crate::peer::idle_owner::IdleAgentPort for Agent {
    async fn admits_pool_node(&self, peer: &rtdb_identity_records::Certified) -> Result<bool> {
        Agent::admits_pool_node(self, peer).await
    }

    fn held(&self, db: Db) -> Option<Arc<crate::seat::Seat>> { self.seats().held(db) }
}

#[async_trait::async_trait]
impl crate::peer::node::PeerNode for Agent {
    fn pool(&self) -> &Pool { Agent::pool(self) }
    fn seats(&self) -> &Arc<Seats> { Agent::seats(self) }
    fn acts(&self) -> &Arc<LifecycleActs> { Agent::acts(self) }
    fn residency(&self) -> &dyn crate::peer::node::NodeServingPort { Agent::residency(self) }
    async fn admits_pool_node(&self, peer: &rtdb_identity_records::Certified) -> Result<bool> {
        Agent::admits_pool_node(self, peer).await
    }
    async fn maintain_here(
        &self, db: Db, work: &crate::maintenance::due_types::MaintenanceWork, claimant: &rtdb_store::register::NodeId,
    ) -> Result<crate::peer::MaintenanceProgress> {
        self.mover().maintain_here(db, work, claimant).await
    }
    async fn scope_job_here(
        &self, db: Db, due: &rtdb_history::attachment::due::ScopeJobDue, claimant: &rtdb_store::register::NodeId,
    ) -> Result<crate::peer::HoldCloseOutcome> {
        self.mover().scope_job_here(db, due, claimant).await
    }
}

impl Agent {
    pub fn residency(&self) -> &NodeServing { &self.residency }
    pub fn mover(&self) -> &Mover { &self.mover }
    pub fn due_runner(&self) -> &Arc<DueRunner> { &self.due_runner }
    /// The unborn births that wait for their callers, as this node's timers last saw them.
    pub fn awaited_births(&self) -> &Arc<crate::lifecycle::awaited_births::AwaitedBirths> { &self.awaited_births }
    /// The erases of this node's databases that wait for their retirement.
    pub fn pending_retirements(&self) -> &Arc<rtdb_erasure::PendingRetirements> { &self.pending_retirements }
    /// The jobs of this node's databases that no worker took.
    pub fn untaken_jobs(&self) -> &Arc<rtdb_maintenance::jobs::UntakenJobs> { &self.untaken_jobs }
    /// The placement-owner resolver the pool's fired-index check reads a row's slot through (SHARD-v2 R12).

    /// Advertises this node and waits until its pool is confirmed to have the media it opened. No other part of the node
    /// starts before this answers `true`; it answers `false` when it was cancelled first.
    pub async fn enter(&self, cancellation: &CancellationToken) -> Result<bool> {
        self.presence.enter(self.residency.utilization(), cancellation).await
    }

    /// Ends the process once its certificate expired or its cell no longer admits its build. It does no work, so it runs
    /// beside [`Self::run`] from the start, while the process waits to enter its pool too.
    pub async fn watch(&self, cancellation: CancellationToken) {
        futures::join!(
            mover::watch_standing(&self.mover, cancellation.clone()),
            mover::watch_store_admission(&self.mover, self.store_admitted.clone(), cancellation),
        );
    }

    /// Runs the node until it is cancelled. It enters its pool first where the process did not.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        match self.enter(&cancellation).await {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                tracing::error!(code = error.code.name, "The node did not enter its pool; exiting");
                self.exit.cancel();
                return;
            }
        }
        futures::join!(
            self.presence.run_agent(|| self.residency.utilization(), &self.exit, cancellation.clone()),
            self.presence.run_membership(&self.membership_client, cancellation.clone()),
            key_watch::watch_segment_keys(&self.mover, cancellation.clone()),
            self.run_due_runner(cancellation.clone()),
            self.run_idle_reclamation(cancellation.clone()),
            self.run_writer_tick(cancellation.clone()),
            self.run_unread_seats(cancellation),
        );
    }

    /// Runs the due runner until cancellation, then gives in-flight claims a bounded window to
    /// return before dropping the runner so `HostDriver::stop_components` finishes within
    /// `STOP_WITHIN` even when registers or peers are partitioned.
    /// See `RTDB.Cell.AgentSchedule.drop_after_recall`.
    async fn run_due_runner(&self, cancellation: CancellationToken) {
        const DUE_RUNNER_STOP_WITHIN: Duration = Duration::from_secs(2);
        let running = Arc::clone(&self.due_runner).run(cancellation.clone());
        tokio::pin!(running);
        tokio::select! {
            biased;
            () = &mut running => return,
            () = cancellation.cancelled() => {
                self.presence.due_claims().ask_back();
            }
        }
        tokio::select! {
            biased;
            () = running => {}
            () = self.residency.monotonic().sleep(DUE_RUNNER_STOP_WITHIN) => {}
        }
    }

    /// Reports X-7 keeper-witnessed lower bounds to Control even when zero databases, writers, forks,
    /// or installations are held on this pool node.
    /// See `RTDB.Cell.AgentSchedule.incident_after_report`.
    async fn run_idle_reclamation(&self, cancellation: CancellationToken) {
        let stop = stopped_by(&cancellation, &self.exit);
        run_passes(every(self.residency.monotonic(), IDLE_RECLAMATION_INTERVAL), stop, || {
            let cancellation = cancellation.clone();
            async move {
                if self.presence.is_draining() { return; }
                let outcome = tokio::select! {
                    biased;
                    () = stopped_by(&cancellation, &self.exit) => return,
                    outcome = self.report_keeper_floor() => outcome,
                };
                if let Err(error) = outcome {
                    tracing::debug!(code = error.code.name, "Could not report idle keeper floor to Control");
                }
                let behind = self.residency.control().receipt_births_behind();
                if behind > KEY_BIRTHS_LATE {
                    let detail = format!("The expired key births of the cell are not known to be deleted for {} minutes", agent_step::whole_minutes(behind.as_secs()));
                    self.residency.incidents().record(rtdb_observe::Incident::new(
                        KEY_BIRTHS_LATE_TOTAL, rtdb_cell_registers::errors::DUE_EXECUTOR.name, detail,
                    ));
                }
            }
        }).await;
    }

    async fn report_keeper_floor(&self) -> Result<()> {
        let witness = self.residency.seats().fork_time(ValidatedClockBounds::DEFAULT).await?;
        self.residency.control().reclaim_expired_receipt_births(witness, IDLE_RECLAIM_LIMIT).await.map(drop)
    }

    async fn run_unread_seats(&self, cancellation: CancellationToken) {
        let due = stream::unfold((), |()| async {
            self.residency.monotonic().sleep(residency::UNREAD_SEATS_EVERY).await;
            Some(((), ()))
        });
        run_passes(due, stopped_by(&cancellation, &self.exit), || async move {
            self.residency.release_unread();
            self.residency.park_left();
        }).await;
    }

    /// See `RTDB.Cell.AgentSchedule.visits_in_order`.
    async fn visit_due(&self, cancellation: &CancellationToken) {
        for db_id in self.residency.take_due() {
            if agent_step::stops_visits(cancellation.is_cancelled(), self.exit.is_cancelled()) { return; }
            tokio::select! {
                biased;
                () = stopped_by(cancellation, &self.exit) => return,
                () = self.residency.visit(db_id) => {}
            }
        }
    }

    async fn run_writer_tick(&self, cancellation: CancellationToken) {
        let cancellation = &cancellation;
        let due = stream::unfold((), |()| async move {
            loop {
                let next = self.residency.next_deadline();
                let due_at = async move {
                    match next {
                        Some(at) => self.residency.monotonic().sleep_until(bijection_effects::Tick::from_std(at.into_std())).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    biased;
                    () = self.residency.rescheduled() => {}
                    () = due_at => return Some(((), ())),
                }
            }
        });
        run_passes(due, stopped_by(cancellation, &self.exit), || async move {
            self.visit_due(cancellation).await;
        }).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn member_identity_stays_on_its_cache_ring_and_publishes_conditionally() {
        let mut options = AgentOptions::default();
        options.cache = Some("cache-life".into());
        let registers = DueStore::in_memory();
        let presence = NodePresence::new(
            rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), Pool::new("p"), MemberNode::new("n"), Arc::default(),
            registers.clone(), StorageBinding::in_memory("d"),
            [1; 32], rtdb_identity_records::PoolRole::Member, "localhost:1".into(), &options, None, None, Default::default(),
        ).unwrap();
        assert!(matches!(presence.publish(0.5).await.unwrap(), PresenceState::Active { .. }));
        let before = registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().unwrap().value;
        assert_eq!(before.utilization(), 0.5);
        assert!(!before.draining());
        presence.begin_drain(1.0).await;
        let after = registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().unwrap().value;
        assert_eq!(after.utilization(), 1.0);
        assert!(after.draining());
        assert_eq!(before.rank_id(), after.rank_id());
        assert_eq!(presence.key().ring, ring_position("cache-life"));
        presence.agent.withdraw().await;
        assert!(registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn displaced_drain_marks_node_draining() {
        let due_claims = Arc::new(DueClaims::default());
        let drain = NodeDisplacedDrain::new(Arc::clone(&due_claims));
        assert!(!due_claims.closed());
        drain.stop_admitting_and_park_all(Duration::from_secs(5)).await;
        assert!(due_claims.closed());
    }
}
