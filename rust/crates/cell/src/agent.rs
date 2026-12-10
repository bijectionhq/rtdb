//! Wires the serving node to the cell lifecycle, whose head seals decide writer authority.

pub mod admission;
pub(crate) mod disposal;
pub mod mover;
pub mod pool_acts;
pub mod residency;

use std::sync::{
    Arc, OnceLock, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use async_trait::async_trait;
use logkeeper_contract::KeyDigest;
use rtdb_effects::WallClock;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_log::append_capacity::AppendCapacity;
use rtdb_store::register::{Db, Domain, NodeId as MemberNode, Pool};
use rtdb_tx::ingest::SourceRuntime;
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::sync::watch::Receiver;
use tokio_util::sync::CancellationToken;

use crate::{
    databases::{MemberWorkers, WriterDatabases},
    due_runner::{ControlRegisterDisposal, DueRunner, DueRunnerConfig, DueRunnerParts, NodeDueExecutor, NodeDueParts, NodePoolDueWork, SourceDuePort},
    lifecycle::{
        Timing,
        acts::LifecycleActs,
        node_heads::NodeHeads,
        pool_heads::PoolHeads,
        seats::{Seats, SeatsParts},
    },
    membership::{
        self, MemberStatus, Membership, MembershipClient,
        agent::{DisplacedDrain, MembershipAgent, MembershipConfig, MembershipExit, PresenceState},
    },
    peer::NodeRef,
    rank::MemberKey,
    records::MemberRole,
    registers::{Registers, ring_position},
};
use rtdb_maintenance::jobs::JobDispatcher;

use admission::AdmissionOptions;
use disposal::DisposalRunner;
use mover::Mover;
use pool_acts::PoolActs;
use rtdb_database::attached::LocalAttachments;
use residency::{JOB_BACKSTOP, Residency, ServingEnd};

const DISPLACED_PARK_DEADLINE: Duration = Duration::from_secs(30);
/// How long a node waits to reach one control replica before it tries the next.
const CONTROL_DIAL: Duration = Duration::from_secs(2);

/// Hook handed to [`MembershipAgent`] so a foreign-tag `Displaced` transition immediately stops
/// node admission and parks every held database within the bounded deadline (Pass C §3.3, T25a).
struct NodeDisplacedDrain {
    draining: Arc<AtomicBool>,
    residency: OnceLock<Weak<Residency>>,
}

impl NodeDisplacedDrain {
    fn new(draining: Arc<AtomicBool>) -> Self {
        Self { draining, residency: OnceLock::new() }
    }

    fn bind_residency(&self, residency: Weak<Residency>) {
        let _ = self.residency.set(residency);
    }
}

#[async_trait]
impl DisplacedDrain for NodeDisplacedDrain {
    async fn stop_admitting_and_park_all(&self, _deadline: Duration) {
        self.draining.store(true, Ordering::Release);
        let Some(residency) = self.residency.get().and_then(Weak::upgrade) else { return };
        const PAGE: usize = 32;
        let mut cursor = None;
        loop {
            let page = residency.held_page(cursor, PAGE);
            let Some(&(last, _)) = page.last() else { return };
            cursor = Some(last);
            for (db_id, _) in page {
                if let Err(error) = residency.park(db_id).await {
                    tracing::warn!(%db_id, code = %error.code.name, "Displaced park failed; successor seals will fence");
                }
            }
        }
    }
}

/// Thin node-side presence handle delegating advertisement to [`MembershipAgent`] and lookups to
/// [`Membership`] / [`ControlRecords`].
pub(super) struct NodePresence {
    wall: Arc<dyn WallClock>,
    pool: Pool,
    node: MemberNode,
    rank_id: String,
    membership: Arc<Membership>,
    registers: Registers,
    domain: Domain,
    agent: Arc<MembershipAgent>,
    drain: Arc<NodeDisplacedDrain>,
    ttl: Duration,
    draining: Arc<AtomicBool>,
}

impl NodePresence {
    pub(super) fn new(
        wall: Arc<dyn WallClock>, pool: Pool, node: MemberNode, membership: Arc<Membership>,
        registers: Registers, domain: Domain, writer: KeyDigest, addr: String, options: &AgentOptions,
        append_capacity: Option<Arc<AppendCapacity>>,
        read_placement: Option<Arc<crate::membership::agent::ObserveReadPlacement>>,
    ) -> Self {
        let rank_id = options.cache.clone().unwrap_or_else(|| node.as_str().to_owned());
        let ttl = options.member_ttl.max(Duration::from_millis(100));
        let config = MembershipConfig::new(ttl, DISPLACED_PARK_DEADLINE).expect("non-zero membership config");
        let role = MemberRole::Node {
            writer_key: writer,
            addr,
            peer_cache: options.peer_cache.clone(),
            cache: options.cache.clone(),
            schemas: rtdb_fold_persisted::catalog::roots::host_inventory().advertised(),
            draining: false,
        };
        let draining = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(NodeDisplacedDrain::new(Arc::clone(&draining)));
        let agent = Arc::new(MembershipAgent::new(
            Arc::clone(&wall),
            pool.clone(),
            node.clone(),
            options.zone.clone(),
            role,
            config,
            registers.control_records(),
            Arc::clone(&drain) as Arc<dyn DisplacedDrain>,
        ).with_append_capacity(append_capacity).with_read_placement(read_placement));
        Self { wall, pool, node, rank_id, membership, registers, domain, agent, drain, ttl, draining }
    }

    pub(super) fn bind_residency(&self, residency: Weak<Residency>) {
        self.drain.bind_residency(residency);
    }

    pub(super) fn node(&self) -> &MemberNode { &self.node }

    /// Whether `peer` is a current node of this pool: its certificate names this pool, and an unexpired member record
    /// advertises its writer key.
    pub(super) async fn admits_pool_node(&self, peer: &rtdb_identity::Certified) -> bool {
        let now = crate::wall_millis(self.wall.as_ref());
        self.registers.control_records().admits_pool_node(&self.pool, now, peer).await
    }
    pub(super) fn membership(&self) -> &Arc<Membership> { &self.membership }
    pub(super) fn is_draining(&self) -> bool { self.draining.load(Ordering::Acquire) }

    pub(super) fn key(&self) -> MemberKey {
        MemberKey { ring: ring_position(&self.rank_id), node: self.node.clone() }
    }

    fn heartbeat(&self) -> Duration { (self.ttl / 3).max(Duration::from_millis(100)) }

    fn sync_role(&self, utilization: f64) {
        let draining = self.is_draining();
        self.agent.update_role(|role| {
            if let MemberRole::Node { draining: d, .. } = role {
                *d = draining;
            }
        });
        self.agent.update_utilization(utilization);
    }

    async fn publish(&self, utilization: f64) -> Result<PresenceState> {
        self.sync_role(utilization);
        let state = self.agent.renew_once().await;
        if matches!(state, PresenceState::Displaced) {
            return Err(Anomaly::from_code(crate::errors::MEMBER_DISPLACED, "Member key conflicted with a foreign tag"));
        }
        Ok(state)
    }

    pub(super) async fn begin_drain(&self, utilization: f64) {
        self.draining.store(true, Ordering::Release);
        if let Err(error) = self.publish(utilization).await {
            tracing::warn!(code = %error.code.name, "Could not mark the member draining; moving anyway");
        }
    }

    pub(super) async fn withdraw(&self) {
        if let PresenceState::Active { tag, .. } = self.agent.state() {
            let records = self.registers.control_records();
            if let Ok(key) = records.member_key(&self.pool, &self.node)
                && let Err(error) = records.members().delete_tagged(&key, &tag).await
            {
                tracing::warn!(code = %error.code.name, "Could not delete the member record; it expires on its own");
            }
        }
    }

    pub(super) async fn writer_advertised(&self, writer: KeyDigest) -> bool {
        let now = crate::wall_millis(self.wall.as_ref());
        // A writer that joined after the view was published is absent from it: only the register settles it.
        if let Some(view) = self.membership.pool(&self.pool)
            && matches!(view.by_writer_key(writer, now), MemberStatus::Live(_))
        {
            return true;
        }
        self.registers.control_records().member_by_writer(&self.pool, writer, now).await.ok().flatten().is_some()
    }

    /// The member advertising writer key `writer`, as a redirect names it.
    pub(super) async fn node_of(&self, writer: KeyDigest) -> Option<NodeRef> {
        let now = crate::wall_millis(self.wall.as_ref());
        if let Some(view) = self.membership.pool(&self.pool)
            && let MemberStatus::Live(record) = view.by_writer_key(writer, now)
        {
            return Some(NodeRef { node: record.node.to_string(), addr: Some(record.addr().to_owned()) });
        }
        let record = self.registers.control_records().member_by_writer(&self.pool, writer, now).await.ok()??;
        (record.is_node() && record.expires_at_millis > now)
            .then(|| NodeRef { node: record.node.to_string(), addr: Some(record.addr().to_owned()) })
    }

    /// The writer key and address of the member whose node id is `node`.
    pub(super) async fn member_named(&self, node: &str) -> Option<(KeyDigest, String)> {
        let node = MemberNode::new(node);
        let now = crate::wall_millis(self.wall.as_ref());
        if let Some(view) = self.membership.pool(&self.pool)
            && let MemberStatus::Live(record) = view.by_node(&node, now)
        {
            return Some((record.writer_key()?, record.addr().to_owned()));
        }
        let record = self.registers.control_records().read_member(&self.pool, &node).await.ok()??;
        Some((record.writer_key()?, record.addr().to_owned()))
    }

    async fn run_agent(
        &self,
        utilization: impl Fn() -> f64,
        exit: &CancellationToken,
        cancellation: CancellationToken,
    ) {
        let refresh = self.heartbeat();
        let records = self.registers.control_records();
        loop {
            if exit.is_cancelled() || cancellation.is_cancelled() || self.is_draining() { return; }
            match records.bind_pool_domain(&self.pool, &self.domain).await {
                Ok(()) => break,
                Err(error) if error.category() == AnomalyCategory::Incorrect => {
                    tracing::error!(code = %error.code, message = ?error.message, "This node serves another storage domain than its pool; exiting");
                    exit.cancel();
                    return;
                }
                Err(error) => tracing::warn!(code = %error.code.name, "Could not bind the pool to its storage domain"),
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = exit.cancelled() => return,
                _ = tokio::time::sleep(refresh) => {}
            }
        }
        let stop = cancellation.child_token();
        let stop_on_exit = stop.clone();
        let exit_watcher = exit.clone();
        let agent = Arc::clone(&self.agent);
        let run_fut = agent.run(|| false, stop);
        tokio::pin!(run_fut);
        let outcome = loop {
            self.sync_role(utilization());
            tokio::select! {
                outcome = &mut run_fut => break outcome,
                _ = exit_watcher.cancelled() => {
                    stop_on_exit.cancel();
                    break run_fut.await;
                }
                _ = tokio::time::sleep(refresh) => {}
            }
        };
        if matches!(outcome, MembershipExit::Displaced) {
            tracing::error!("Node member advertisement displaced by foreign tag; exiting");
            exit.cancel();
        }
    }

    async fn run_membership(&self, client: &MembershipClient, cancellation: CancellationToken) {
        let heartbeat = self.heartbeat();
        let mut ticks = membership::interval(heartbeat.min(membership::POLL_EVERY));
        cancellation.run_until_cancelled(async {
            loop {
                ticks.tick().await;
                if let Err(error) = self.membership.refresh_node(
                    &self.registers, client, &self.pool, &self.node, self.wall.as_ref(), heartbeat, self.is_draining(),
                ).await {
                    tracing::warn!(code = %error.code, pool = %self.pool, "Could not refresh pool membership");
                }
            }
        }).await;
    }
}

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
            quiet_visit_every: Duration::from_secs(60),
            timing: Timing::default(),
            history_policy: crate::records::HistoryPolicy::default(),
            cache: None,
            peer_cache: None,
        }
    }
}

pub struct Agent {
    residency: Arc<Residency>,
    presence: Arc<NodePresence>,
    membership_client: crate::membership::MembershipClient,
    disposal: Arc<DisposalRunner>,
    mover: Arc<Mover>,
    due_runner: Arc<DueRunner>,
    pool_work: Arc<NodePoolDueWork>,
    audit_every: Duration,
    /// Cancelled when the node must exit: drained, or certificate expired.
    exit: CancellationToken,
}

pub struct AgentParts {
    pub network: Arc<dyn rtdb_net::Network>,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub identity: NodeIdentity,
    pub registers: Registers,
    pub logs: crate::lifecycle::LifecycleLogs,
    pub databases: Arc<dyn WriterDatabases>,
    pub sources: Arc<dyn SourceRuntime>,
    pub source_dues: Arc<dyn SourceDuePort>,
    pub attachments: Arc<dyn LocalAttachments>,
    pub addr: String,
    pub standing: Receiver<Standing>,
    pub options: AgentOptions,
    pub read_placement: Option<Arc<crate::membership::agent::ObserveReadPlacement>>,
}

impl Agent {
    pub fn new(parts: AgentParts) -> Result<Arc<Self>> {
        let AgentParts {
            network, monotonic, wall, identity, registers, logs, databases, sources, source_dues,
            attachments, addr, standing, options, read_placement,
        } = parts;
        let pool = crate::peer::own_pool(&identity.scope())?;
        let writer_key: KeyDigest = identity.key().digest();
        let member = MemberNode::new(identity.node().to_string());
        let membership = databases.membership().unwrap_or_default();
        let ownership = crate::due_runner::MemberShardOwnership::new(Arc::clone(&membership), pool.clone(), member.clone());
        let workers = MemberWorkers::new(network.clone(), membership.clone(), &identity, Arc::clone(&wall))?;
        let jobs = Arc::new(JobDispatcher::new(Arc::clone(databases.jobs()), Arc::new(workers)));
        let cell_id = rtdb_store::register::Cell::new(identity.scope().cell.to_string());
        // A node's role cannot delete a disposed database's cell-scope registers; the control process disposes them.
        let register_disposal = Arc::new(ControlRegisterDisposal::new(
            registers.clone(), crate::peer::Dialer::new(network.clone(), identity.clone(), CONTROL_DIAL, Arc::clone(&wall))?, Arc::clone(&wall),
        ));
        let membership_client = crate::membership::MembershipClient::new(network.clone(), cell_id.as_str(), identity.trust().clone())?;
        let log = logs.pools.of(&pool)?;
        let disposal = Arc::new(DisposalRunner::new(
            Arc::clone(&wall), cell_id.clone(), pool.clone(), registers.clone(), log.clone(), databases.clone(),
        ));
        let domain = Domain::new(databases.opener().domain_name());
        let presence = Arc::new(NodePresence::new(
            Arc::clone(&wall), pool.clone(), member, membership, registers.clone(), domain, writer_key, addr, &options,
            log.append_capacity().cloned(), read_placement,
        ));
        // The agent's `Admission` bounds the node's residency (memory, opens, writes in flight); the tenancy
        // registry adds none of its own.
        let tenancies = Arc::new(crate::residency::Residency::new(usize::MAX, usize::MAX));
        let route_control = Arc::new(crate::control::ControlLifecycleClient::new(
            registers.control_records(),
            crate::peer::Dialer::new(network.clone(), identity.clone(), crate::control::ACT_TIMEOUT, Arc::clone(&wall))?,
            Arc::clone(&wall),
        ));
        let residency = Arc::new_cyclic(|me| {
            presence.bind_residency(me.clone());
            let seats = Arc::new(Seats::new(SeatsParts {
                cell: cell_id.clone(), pool: pool.clone(), node: presence.node().clone(), me: writer_key, own: log.clone(),
                databases: databases.clone(), registers: registers.clone(), residency: Arc::clone(&tenancies),
                sources: sources.clone(), ends: Arc::new(ServingEnd(me.clone())),
            }));
            let heads = PoolHeads::new(cell_id.clone(), pool.clone(), log.clone(), Arc::clone(&logs.pools), registers.control_records());
            let node_heads = Arc::new(NodeHeads::new(heads, Arc::clone(&seats), Arc::clone(&logs.pools), Arc::clone(&monotonic)));
            let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), presence.node().as_str());
            let acts = Arc::new(LifecycleActs::new(
                cell_id.clone(), pool.clone(), Arc::clone(&tenancies),
                registers.control_records().with_route_control(route_control), reporter, node_heads,
                databases.opener().legal_erasure_bound(),
            ));
            Residency::new(
                me.clone(), Arc::clone(&monotonic), acts, seats, presence.clone(), standing, databases.clone(),
                jobs, sources.clone(), attachments, &options,
            )
        });
        let exit = CancellationToken::new();
        let mover = Arc::new(Mover::new(network, identity, Arc::clone(&wall), residency.clone(), presence.clone(), options.drain_per_second, exit.clone())?);
        // The scoped-erase jobs' files are read through the node's store, and whether every owner scanned from the pool's due
        // registers (SHARD-v2 §5.1 R56).
        let scope_grounds = Arc::new(crate::due_runner::NodeScopeGrounds::new(
            databases.opener().units().clone(), Arc::clone(&databases.opener().settings().memory), registers.clone(), pool.clone(),
        ));
        let pool_work = Arc::new(NodePoolDueWork::new(
            Arc::clone(&wall),
            cell_id.clone(),
            pool.clone(),
            writer_key,
            registers.clone(),
            log.clone(),
            databases,
            Arc::clone(residency.acts()),
        ).with_family_peers(Arc::clone(&mover)).with_scope_grounds(scope_grounds));
        let executor = Arc::new(NodeDueExecutor::new(NodeDueParts {
            cell: cell_id,
            pool: pool.clone(),
            acts: Arc::clone(residency.acts()),
            registers: registers.clone(),
            log,
            sources: source_dues,
            work: pool_work.clone(),
            disposal: register_disposal,
        }));
        let due_runner = Arc::new(DueRunner::new(DueRunnerParts {
            pool,
            node: presence.node().clone(),
            monotonic,
            wall,
            config: DueRunnerConfig::default(),
            registers: registers.clone(),
            executor,
            ownership,
        }));
        let agent = Arc::new(Self {
            residency,
            presence,
            membership_client,
            disposal,
            mover,
            due_runner,
            pool_work,
            audit_every: options.collection_every,
            exit,
        });
        Ok(agent)
    }

    pub fn node_id(&self) -> &str { self.presence.node().as_str() }
    pub fn pool(&self) -> &Pool { self.residency.seats().pool() }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    /// The node's lifecycle acts, which the pool's lifecycle desk dispatches to.
    pub fn acts(&self) -> &Arc<LifecycleActs> { self.residency.acts() }
    /// The node's writer-bound head authority: what this node writes, and its pool's logs and records.
    pub fn seats(&self) -> &Arc<Seats> { self.residency.seats() }
    pub async fn admits_pool_node(&self, peer: &rtdb_identity::Certified) -> bool { self.presence.admits_pool_node(peer).await }
    pub fn residency(&self) -> &Residency { &self.residency }
    pub fn mover(&self) -> &Mover { &self.mover }
    pub fn due_runner(&self) -> &Arc<DueRunner> { &self.due_runner }
    /// The placement-owner resolver the pool's fired-index check reads a row's slot through (SHARD-v2 R12).
    pub fn deadline_owners(&self) -> Arc<dyn crate::head_access::DeadlineOwners> { self.pool_work.clone() }

    pub fn bind_pool_acts(&self, acts: &PoolActs) {
        acts.install(self.acts(), &self.presence);
    }

    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            self.presence.run_agent(|| self.residency.utilization(), &self.exit, cancellation.clone()),
            self.presence.run_membership(&self.membership_client, cancellation.clone()),
            mover::watch_standing(&self.mover, cancellation.clone()),
            Arc::clone(&self.due_runner).run(cancellation.clone()),
            self.run_writer_tick(cancellation.clone()),
            self.run_audit(cancellation),
        );
    }

    async fn run_writer_tick(&self, cancellation: CancellationToken) {
        loop {
            let next = self.residency.next_deadline();
            let due_at = async move {
                match next {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                () = self.residency.rescheduled() => continue,
                () = due_at => {}
            }
            for db_id in self.residency.take_due() {
                if cancellation.is_cancelled() || self.exit.is_cancelled() { return; }
                self.residency.visit(db_id).await;
            }
        }
    }

    async fn run_audit(&self, cancellation: CancellationToken) {
        let every = jittered(self.audit_every);
        let mut cursor = None;
        loop {
            let delay = audit_delay(every, self.residency.holding_count());
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            if self.presence.is_draining() { return; }
            let next = self.residency.next_audit(cursor);
            cursor = next;
            let Some(id) = next else { continue };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                () = self.disposal.audit(id) => {}
            }
        }
    }
}

fn audit_delay(every: Duration, holdings: usize) -> Duration {
    let holdings = u32::try_from(holdings).unwrap_or(u32::MAX).max(1);
    (every / holdings).max(Duration::from_millis(1))
}

/// `base` scaled by a factor drawn from [0.5, 1.5), so auditors of different pools do not list in step.
fn jittered(base: Duration) -> Duration {
    let fraction = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    base / 2 + base * fraction / 1_000
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn member_identity_stays_on_its_cache_ring_and_publishes_conditionally() {
        let mut options = AgentOptions::default();
        options.cache = Some("cache-life".into());
        let registers = Registers::in_memory();
        let presence = NodePresence::new(
            rtdb_effects::system::wall(), Pool::new("p"), MemberNode::new("n"), Arc::default(),
            registers.clone(), Domain::new("d"),
            [1; 32], "localhost:1".into(), &options, None, None,
        );
        assert!(matches!(presence.publish(0.5).await.unwrap(), PresenceState::Active { .. }));
        let before = registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().unwrap();
        assert_eq!(before.utilization(), 0.5);
        assert!(!before.draining());
        presence.begin_drain(1.0).await;
        let after = registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().unwrap();
        assert_eq!(after.utilization(), 1.0);
        assert!(after.draining());
        assert_eq!(before.rank_id(), after.rank_id());
        assert_eq!(presence.key().ring, ring_position("cache-life"));
        presence.withdraw().await;
        assert!(registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn displaced_drain_marks_node_draining() {
        let draining = Arc::new(AtomicBool::new(false));
        let drain = NodeDisplacedDrain::new(Arc::clone(&draining));
        assert!(!draining.load(Ordering::Acquire));
        drain.stop_admitting_and_park_all(Duration::from_secs(5)).await;
        assert!(draining.load(Ordering::Acquire));
    }

    #[test]
    fn the_audit_interval_is_spread_over_the_current_holdings() {
        let every = Duration::from_secs(60);
        assert_eq!(audit_delay(every, 0), every);
        assert_eq!(audit_delay(every, 3), Duration::from_secs(20));
        assert_eq!(audit_delay(every, usize::MAX), Duration::from_millis(1));
    }
}
