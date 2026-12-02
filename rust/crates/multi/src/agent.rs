//! A node's agent: the member that claims, opens, watches, parks and gives up deployments on one node (`Claim`, `OpenHolding`, `Park`, `DeposeOnRefusedAppend`, `ParkUnderPressure`, `CountActivationCrash`).
//!
//! The directory assigns the deployment. The signed application stream grants the writer epoch.

mod warm;
mod funding;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_directory::{DeploymentRecord, Directory, MemberId, MemberRecord, MemberState, ReplaceOutcome, Version, claim, effective_holder, park, suspend_holding};
use rtdb_node::{Database, Node, PlacedOpenPermit};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::{sync::{CancellationToken, DropGuard}, task::AbortOnDropHandle};

use crate::application::{ApplicationResidence, CellApplication, DirectoryAssignment, HoldingPlacement, ResidenceRegistration};
use crate::writer_quiescence::{OwnedWriterClose, QuiescedWriter};
use crate::control::{ACTIVATION_RATE_LIMITED, CLAIM_CONTENDED, Handler, MoveTicket, NODE_UNDER_PRESSURE, ParkedApplication, RegionalSource, RegionalWriterRequest, NOT_CLAIMABLE, Request, Response};
use crate::deployment::CellStorage;
use crate::lease::MemberLease;
use crate::placement_capacity::{CapacityGrant, Ledger, PlacementCapacity, PlacementCapacityPlan};

#[derive(Clone, Debug)]
pub struct AgentOptions {
    pub storage: CellStorage,
    /// How long an activation may take to reach confirmed leadership.
    pub activation_timeout: Duration,
    /// How many new deployment opens may start within one second.
    pub activations_per_second: NonZeroUsize,
    /// Cadence for placement watch fallback and idle housekeeping.
    pub watch_interval: Duration,
    /// Park a deployment nobody has touched for this long.
    pub park_after: Option<Duration>,
    /// Release an idle application's writer while retaining its node assignment.
    pub resident_idle_after: Option<Duration>,
    pub min_residency: Duration,
    /// The most deployments this node keeps active.
    pub max_active: Option<usize>,
    pub placement_capacity_plan: Option<Arc<PlacementCapacityPlan>>,
    pub placement_capacity: Option<rtdb_directory::PlacementResources>,
    pub warm_replica_bytes: Option<NonZeroUsize>,
    pub application_grants: bool,
}

impl AgentOptions {
    pub fn new(storage: CellStorage) -> Self {
        Self {
            storage,
            activation_timeout: Duration::from_secs(30),
            activations_per_second: NonZeroUsize::new(200).unwrap(),
            watch_interval: Duration::from_millis(250),
            park_after: None,
            resident_idle_after: None,
            min_residency: Duration::ZERO,
            max_active: None,
            placement_capacity_plan: None,
            placement_capacity: None,
            warm_replica_bytes: None,
            application_grants: false,
        }
    }
}

const PRESSURE_WAIT: Duration = Duration::from_millis(500);
const PRESSURE_PARKS_PER_PASS: usize = 8;
const RESIDENT_IDLE_PER_PASS: usize = 8;
const DRAIN_HANDOFFS_PER_PASS: usize = 8;
const DRAIN_CONCURRENT_HANDOFFS: usize = 1;
const CONCURRENT_CHECKPOINT_MAINTENANCE: usize = 8;
const ACTIVE_DRAIN_WINDOW: Duration = Duration::from_secs(60);
const WRITER_PLACEMENT_READ_TIMEOUT: Duration = Duration::from_millis(250);

struct ReservedOpen {
    replay_slot: PlacedOpenPermit,
    capacity: Option<CapacityGrant>,
    revision: Option<u64>,
}

struct PendingPlacement {
    incarnation: u64,
    intent: rtdb_directory::PlacementMove,
    open: ReservedOpen,
}

impl PendingPlacement {
    fn matches(&self, record: &DeploymentRecord, intent: &rtdb_directory::PlacementMove) -> bool {
        self.incarnation == record.slot_generation && &self.intent == intent
    }
}

struct LocalHolding {
    id: String,
    epoch: u64,
    active_calls: usize,
    last_touch: Instant,
    opened: Instant,
    database: std::sync::Weak<Database>,
    application: Arc<ApplicationResidence>,
    claimed_version: Version,
    placement: tokio::sync::watch::Receiver<Option<DeploymentRecord>>,
    _stop_writer_check: DropGuard,
    maintenance: Option<AbortOnDropHandle<()>>,
}

async fn writer_check_due(
    placement: &mut tokio::sync::watch::Receiver<Option<DeploymentRecord>>,
    delay: Duration, stop: &CancellationToken,
) -> bool {
    let updated = async {
        if placement.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        _ = tokio::time::sleep(delay.max(Duration::from_millis(10))) => true,
        _ = updated => true,
    }
}

struct HoldingCall {
    agent: Weak<NodeAgent>,
    name: String,
    attachment: Weak<Database>,
    _admission: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
}

impl Drop for HoldingCall {
    fn drop(&mut self) {
        let Some(agent) = self.agent.upgrade() else { return };
        let mut holdings = agent.holdings.lock();
        if let Some(holding) = holdings.get_mut(&self.name).filter(|holding| holding.database.ptr_eq(&self.attachment)) {
            holding.active_calls -= 1;
            holding.last_touch = Instant::now();
        }
    }
}

type Turns = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;

#[derive(Default)]
struct ActivationWindow { starts: VecDeque<Instant> }

impl ActivationWindow {
    fn admit(&mut self, now: Instant, limit: NonZeroUsize) -> bool {
        while self.starts.front().is_some_and(|start| now.duration_since(*start) >= Duration::from_secs(1)) {
            self.starts.pop_front();
        }
        if self.starts.len() >= limit.get() { return false; }
        self.starts.push_back(now);
        true
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct ResidentDeadline {
    at_ms: i64,
    name: String,
    deployment: String,
    epoch: u64,
}

struct DeploymentTurn<'a> {
    turns: &'a Turns,
    name: &'a str,
    gate: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl<'a> DeploymentTurn<'a> {
    fn new(turns: &'a Turns, name: &'a str) -> Self {
        let mut entries = turns.lock();
        let gate = match entries.get(name) {
            Some(gate) => gate.clone(),
            None => entries.entry(name.to_owned()).or_default().clone(),
        };
        Self { turns, name, gate: Some(gate) }
    }

    async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.gate.as_ref().expect("the turn still holds its gate").lock().await
    }

    fn try_lock(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.gate.as_ref().expect("the turn still holds its gate").try_lock().ok()
    }
}

impl Drop for DeploymentTurn<'_> {
    fn drop(&mut self) {
        let mut turns = self.turns.lock();
        // Drop this reference under the registry lock so simultaneous departures can see the last one.
        drop(self.gate.take());
        if turns.get(self.name).is_some_and(|gate| Arc::strong_count(gate) == 1) {
            turns.remove(self.name);
        }
    }
}
/// `fragments` keeps a replica open for the fragments other nodes send it, whatever the deployment's read width.
pub struct NodeAgent {
    self_weak: Weak<Self>,
    storage_namespaces: rtdb_directory::StorageNamespaces,
    directory: Arc<dyn Directory>,
    node: Node,
    lease: Arc<MemberLease>,
    address: String,
    flight_endpoint: Option<String>,
    options: AgentOptions,
    application: Arc<CellApplication>,
    holdings: Mutex<BTreeMap<String, LocalHolding>>,
    placement_pressure: Mutex<crate::load::PressureSamples>,
    /// The cell's secret, which the requests that read a deployment's data or publish for it must carry a grant under.
    secret: Arc<crate::capability::CellSecret>,
    /// One activation, subscription or park at a time per deployment name.
    turns: Turns,
    activations: Mutex<ActivationWindow>,
    placement_capacity: Option<PlacementCapacity>,
    capacity_ledger: Option<Arc<Ledger>>,
    warm: Option<warm::WarmReplicas>,
    pending_placements: Mutex<BTreeMap<String, PendingPlacement>>,
    resident_deadlines: Mutex<BTreeSet<ResidentDeadline>>,
    memory_relief: tokio::sync::Mutex<()>,
    checkpoint_maintenance: Arc<tokio::sync::Semaphore>,
    work_gate: Option<Arc<rtdb_node::WriterWorkGate>>,
    writer_census: tokio::sync::Mutex<Option<QuiescedWriter>>,
}

impl NodeAgent {
    pub(crate) fn new(
        directory: Arc<dyn Directory>, node: Node, lease: Arc<MemberLease>, address: String,
        flight_endpoint: Option<String>, options: AgentOptions, placement_capacity: Option<PlacementCapacity>, storage_namespaces: rtdb_directory::StorageNamespaces,
        secret: Arc<crate::capability::CellSecret>, application: Arc<CellApplication>,
    ) -> Arc<Self> {
        let work_gate = lease.record().assigned_writer.is_some().then(|| Arc::new(rtdb_node::WriterWorkGate::default()));
        let capacity_ledger = options.placement_capacity.map(Ledger::new);
        let warm = options.warm_replica_bytes.map(warm::WarmReplicas::new);
        Arc::new_cyclic(|self_weak| Self {
            self_weak: self_weak.clone(),
            directory, node, lease, address, flight_endpoint, options, application, storage_namespaces, secret, placement_capacity,
            capacity_ledger, warm, pending_placements: Default::default(),
            holdings: Default::default(), placement_pressure: Default::default(), turns: Default::default(), activations: Default::default(),
            resident_deadlines: Default::default(), memory_relief: Default::default(), work_gate,
            checkpoint_maintenance: Arc::new(tokio::sync::Semaphore::new(CONCURRENT_CHECKPOINT_MAINTENANCE)),
            writer_census: Default::default(),
        })
    }

    pub fn member(&self) -> MemberId { self.lease.id() }
    pub fn held(&self) -> BTreeMap<String, u64> { self.holdings.lock().iter().map(|(name, holding)| (name.clone(), holding.epoch)).collect() }

    fn work_permit(&self) -> Result<Option<tokio::sync::OwnedRwLockReadGuard<()>>> {
        self.work_gate.as_ref().map(|gate| gate.enter()).transpose()
    }

    fn writer_is_closing(&self) -> bool {
        self.work_gate.as_ref().is_some_and(|gate| gate.is_closed())
    }

    fn holding_loads(&self, measure_query_cpu: bool) -> Vec<crate::load::HoldingLoad> {
        self.holdings.lock().iter().filter_map(|(name, holding)| {
            let database = holding.database.upgrade()?;
            Some(crate::load::HoldingLoad {
                name: name.clone(),
                deployment: holding.id.clone(),
                epoch: holding.epoch,
                load: crate::load::LoadVector { tail_bytes: database.live_batch_bytes(), cache_bytes: database.cache_bytes(), ..Default::default() },
                submitted_bytes: Some(database.submitted_bytes()),
                query_cpu_nanos: if measure_query_cpu { database.observe_query_cpu() } else { None },
            })
        }).collect()
    }

    fn turn<'a>(&'a self, name: &'a str) -> DeploymentTurn<'a> {
        DeploymentTurn::new(&self.turns, name)
    }

    async fn members(&self) -> Result<BTreeMap<MemberId, MemberRecord>> {
        Ok(self.directory.members().await?.into_iter().map(|member| (member.id.clone(), member)).collect())
    }

    async fn claim_members(&self, record: &DeploymentRecord, claimant: &MemberId) -> Result<BTreeMap<MemberId, MemberRecord>> {
        let mut ids = BTreeSet::from([claimant.clone()]);
        ids.extend(record.holder.iter().cloned());
        ids.extend(record.active_move(self.lease.now_ms()).map(|intent| intent.target.clone()));
        let fetched = futures::future::try_join_all(ids.iter().map(|id| self.directory.member(id))).await?;
        Ok(fetched.into_iter().flatten().map(|member| (member.id.clone(), member)).collect())
    }

    async fn record(&self, name: &str) -> Result<DeploymentRecord> {
        let record = self.directory.deployment_by_name(name).await?
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/unknown-deployment", format!("No deployment is named {name}")))?;
        crate::deployment::require_storage_namespaces(&record, self.storage_namespaces)?;
        Ok(record)
    }

    pub async fn activate(&self, name: &str) -> Result<Response> {
        self.activate_holding(name, None).await
    }

    async fn prepare_regional_writer(&self, request: &RegionalWriterRequest) -> Result<Response> {
        use crate::application::not_held;
        if request.challenge.is_nil() || !self.application.regional_writer_starting(request).await? {
            return Err(not_held());
        }
        let response = self.activate(&request.name).await?;
        let Response::Held { epoch, .. } = response else { return Ok(response); };
        let current = self.record(&request.name).await?;
        if current.epoch != epoch || current.holder.as_ref() != Some(&self.member()) ||
            current.regional_placement.is_none_or(|placement| {
                placement.operation != request.wake.operation_id
                    || request.wake.park.serving_epoch.checked_add(1) != Some(placement.epoch.get())
            })
        {
            return Err(not_held());
        }
        let application = self.holdings.lock().get(&request.name).filter(|holding| holding.epoch == epoch
            && holding.application.incarnation() == request.wake.park.binding.incarnation
            && holding.application.activation_revision == request.wake.park.binding.revision)
            .map(|holding| holding.application.clone()).ok_or_else(not_held)?;
        let writer_epoch = application.driver.local_writer_epoch().await.ok_or_else(not_held)?;
        Ok(Response::RegionalWriterReady {
            directory_epoch: epoch, writer_epoch, proof: self.secret.sign_route(&request.confirmation(epoch, writer_epoch)),
        })
    }

    async fn activate_holding(&self, name: &str, moving: Option<&MoveTicket>) -> Result<Response> {
        let _admitted = self.work_permit()?;
        let turn = self.turn(name);
        let me = self.member();
        let mut attempted_relief = false;
        let mut admitted = false;
        for _ in 0..4 {
            let active_turn = turn.lock().await;
            let funded = self.holdings.lock().get(name)
                .filter(|holding| holding.application.driver.application_funding().is_some())
                .map(|holding| (holding.epoch, holding.application.clone()));
            let funded_warm = self.warm.as_ref().is_some_and(|warm| {
                warm.matches(name, |residence| residence.driver.application_funding().is_some())
            });
            if moving.is_some() && (funded.is_some() || funded_warm) {
                return Err(stale_handoff(name));
            }
            if let Some((epoch, application)) = funded {
                drop(active_turn);
                self.confirm_application(&application).await?;
                self.touch(name);
                return Ok(Response::Held { epoch, address: self.address.clone() });
            }
            if funded_warm { return Err(crate::application::not_held()); }
            let record = self.record(name).await?;
            if moving.is_some_and(|ticket| ticket.deployment != record.id) {
                return Err(stale_handoff(name));
            }
            let locally_open = |holding: &LocalHolding| {
                holding.id == record.id && holding.epoch == record.epoch
                    && !self.lease.lost().is_cancelled()
                    && holding.application.placement.assignment(
                        holding.application.incarnation(), Some(&record), &self.lease.record(), self.lease.now_ms(),
                    ).is_some()
                    && self.node.catalog().database(name).is_ok_and(|database| std::ptr::eq(holding.database.as_ptr(), Arc::as_ptr(&database)))
            };
            let reuse_local = || {
                let mut holdings = self.holdings.lock();
                let holding = holdings.get_mut(name).filter(|holding| locally_open(holding))?;
                holding.last_touch = Instant::now();
                Some(Response::Held { epoch: record.epoch, address: self.address.clone() })
            };
            let can_reuse = record.holder.as_ref() == Some(&me) && self.holdings.lock().get(name).is_some_and(locally_open);
            if can_reuse
                && self.directory.member(&me).await.ok().flatten().is_some_and(|member| record.may_hold_on(&member, self.lease.now_ms()))
                && let Some(held) = reuse_local()
            {
                return Ok(held);
            }
            let members = self.claim_members(&record, &me).await?;
            let now = self.lease.now_ms();
            let holder = effective_holder(&record, &members, now);
            if holder == Some(&me) && let Some(held) = reuse_local() { return Ok(held); }
            if moving.is_some_and(|ticket| !record.active_move(now).is_some_and(|intent| intent.request == ticket.request && intent.target == me)) {
                return Err(stale_handoff(name));
            }
            if let Some(holder) = holder {
                if *holder != me {
                    let address = members.get(holder).map(|member| member.address.clone()).unwrap_or_default();
                    return Ok(Response::Redirect { holder: holder.to_string(), address });
                }
            }
            let Some(mut next) = claim(&record, &me, &members, now) else {
                return Err(Anomaly::new(AnomalyCategory::Conflict, NOT_CLAIMABLE, format!("{name} cannot be claimed by this member now")));
            };
            if record.storage_namespaces.is_some() {
                crate::deployment::require_storage_namespaces(&record, self.storage_namespaces)?;
            }
            if self.execution_memory_pressured() {
                if attempted_relief {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, NODE_UNDER_PRESSURE, "The node has no execution-memory headroom for another deployment"));
                }
                drop(active_turn);
                self.relieve_execution_memory(Some(name)).await;
                attempted_relief = true;
                continue;
            }
            let move_intent = record.active_move(now).filter(|intent| intent.target == me);
            let pending = {
                let mut pending = self.pending_placements.lock();
                pending.retain(|_, reservation| reservation.intent.expires_at_ms > now);
                pending.remove(&record.id).filter(|pending| move_intent.is_some_and(|intent| pending.matches(&record, intent)))
            };
            let open = match pending {
                Some(pending) => pending.open,
                None => self.reserve_application_open(&record).await?,
            };
            let reserved_here = move_intent.is_some();
            if !admitted && !reserved_here {
                let mut activations = self.activations.lock();
                if !activations.admit(Instant::now(), self.options.activations_per_second) {
                    return Err(Anomaly::new(AnomalyCategory::Busy, ACTIVATION_RATE_LIMITED, "The node has reached its deployment activation rate"));
                }
                admitted = true;
            }
            next.storage_namespaces = Some(self.storage_namespaces);
            match self.claim_application(next, open.revision).await {
                ReplaceOutcome::Applied(held) => {
                    if let Some(previous) = record.holder.as_ref().filter(|holder| *holder != &me)
                        && let Some(previous_member) = members.get(previous)
                    {
                        tracing::debug!(target: "rtdb_multi::failover", deployment = %held.id, member = %me,
                            predecessor = %previous, directory_epoch = held.epoch, predecessor_state = ?previous_member.state,
                            predecessor_lease_expires_at_ms = previous_member.lease_expires_at_ms,
                            "Claimed placement after a holder became unavailable");
                    }
                    self.cancel_resident_deadline(&record);
                    self.stop_running(&held.name).await;
                    let result = self.open_application(&held, open).await;
                    if let Err(error) = &result {
                        tracing::debug!(target: "rtdb_multi::failover", database = name, epoch = held.epoch,
                            code = %error.code, message = ?error.message, "The claimed writer could not open");
                        self.release_failed_holding(&held.id, held.epoch).await;
                    }
                    return result;
                }
                ReplaceOutcome::Conflict(_) => continue,
                ReplaceOutcome::Refused(error) if error.code == "rtdb.directory/placement-revision" => continue,
                ReplaceOutcome::Refused(error) | ReplaceOutcome::Unknown(error) => return Err(error),
            }
        }
        Err(Anomaly::new(AnomalyCategory::Conflict, CLAIM_CONTENDED, format!("{name} kept changing while being claimed")))
    }

    async fn claim_application(&self, proposed: DeploymentRecord, revision: Option<u64>) -> ReplaceOutcome<DeploymentRecord> {
        if let Err(error) = self.lease.admit_writer_claim().await { return ReplaceOutcome::Refused(error); }
        let claim = HoldingPlacement::new(&proposed);
        let version = proposed.version;
        let outcome = match self.lease.record().assigned_writer {
            Some(writer) => self.directory.claim_owned_deployment(proposed, version, &writer.assignment).await,
            None => match revision {
                Some(revision) => self.directory.claim_with_capacity(proposed, version, revision).await,
                None => self.directory.replace_deployment(proposed, version).await,
            },
        };
        let ReplaceOutcome::Unknown(error) = outcome else { return outcome; };
        match self.directory.deployment(&claim.deployment).await {
            Ok(Some(observed)) if claim.confirms_claim(&observed, &self.member(), self.storage_namespaces) => {
                ReplaceOutcome::Applied(observed)
            }
            _ => ReplaceOutcome::Unknown(error),
        }
    }

    fn reserve_placed_open(&self) -> Result<PlacedOpenPermit> {
        self.node.try_reserve_placed_open()?.ok_or_else(|| Anomaly::new(
            AnomalyCategory::Unavailable, NODE_UNDER_PRESSURE, "The node has no free deployment replay slot",
        ))
    }

    async fn reserve_application_open(&self, record: &DeploymentRecord) -> Result<ReservedOpen> {
        let (capacity, revision) = if let Some(ledger) = &self.capacity_ledger {
            let admission = self.directory.capacity_admission(&record.id, record.slot_generation, &self.member()).await?
                .ok_or_else(crate::placement_capacity::not_planned)?;
            (Some(ledger.reserve(admission.demand)?), Some(admission.revision))
        } else if let Some(capacity) = &self.placement_capacity {
            let members = if capacity.is_backup(record) { self.members().await? } else { BTreeMap::new() };
            (Some(capacity.reserve(record, &members, self.lease.now_ms())?), None)
        } else {
            (None, None)
        };
        Ok(ReservedOpen { replay_slot: self.reserve_placed_open()?, capacity, revision })
    }

    async fn reserve_for_move(&self, name: &str, ticket: &MoveTicket) -> Result<Response> {
        let _admitted = self.work_permit()?;
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let record = self.record(name).await?;
        let me = self.member();
        let member = self.directory.member(&me).await?.ok_or_else(|| stale_handoff(name))?;
        let now = self.lease.now_ms();
        let intent = record.active_move(now).filter(|intent| record.id == ticket.deployment && intent.request == ticket.request
            && intent.target == me && record.holder.as_ref() != Some(&me) && record.may_place_on(&member, now))
            .ok_or_else(|| stale_handoff(name))?;
        {
            let mut pending = self.pending_placements.lock();
            pending.retain(|_, reservation| reservation.intent.expires_at_ms > now);
            if pending.get(&record.id).is_some_and(|reservation| reservation.matches(&record, intent)) {
                return Ok(Response::Done);
            }
            pending.remove(&record.id);
        }
        if self.execution_memory_pressured() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, NODE_UNDER_PRESSURE,
                "The target has no execution-memory headroom for this move"));
        }
        let open = self.reserve_application_open(&record).await?;
        if intent.expires_at_ms <= self.lease.now_ms() { return Err(stale_handoff(name)); }
        let intent = intent.clone();
        self.pending_placements.lock().insert(record.id, PendingPlacement { incarnation: record.slot_generation, intent, open });
        Ok(Response::Done)
    }

    async fn cancel_move_reservation(&self, name: &str, ticket: &MoveTicket) -> Response {
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let mut pending = self.pending_placements.lock();
        if pending.get(&ticket.deployment).is_some_and(|reservation| reservation.intent.request == ticket.request) {
            pending.remove(&ticket.deployment);
        }
        Response::Done
    }

    async fn require_move_destination(&self, record: &DeploymentRecord, epoch: u64, ticket: &MoveTicket) -> Result<()> {
        let now = self.lease.now_ms();
        let intent = record.active_move(now).filter(|intent| record.id == ticket.deployment && record.epoch == epoch
            && record.holder.as_ref() == Some(&self.member()) && intent.target != self.member() && intent.request == ticket.request)
            .ok_or_else(|| stale_handoff(&record.name))?;
        let address = self.directory.member(&intent.target).await?
            .filter(|member| record.may_place_on(member, self.lease.now_ms()))
            .and_then(|member| member.control_address).ok_or_else(|| stale_handoff(&record.name))?;
        let request = Request::ReserveForMove { name: record.name.clone(), ticket: ticket.clone() };
        match crate::control::call(&address, &request, Duration::from_secs(3), &crate::control::ControlKey(self.secret.clone())).await? {
            Response::Done => Ok(()),
            Response::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            _ => Err(stale_handoff(&record.name)),
        }
    }

    async fn open_application(&self, record: &DeploymentRecord, open: ReservedOpen) -> Result<Response> {
        let ReservedOpen { replay_slot, mut capacity, revision } = open;
        let started = Instant::now();
        let demand = revision.and_then(|_| capacity.as_ref().map(CapacityGrant::demand));
        let warm = self.take_warm_residence(record, demand).await;
        let reused = warm.is_some();
        let mut residence = match warm {
            Some(residence) => residence,
            None => self.open_residence(record, demand).await?,
        };
        let prepared = Instant::now();
        let ready = async {
            self.await_application_writer(&residence).await?;
            let writer_ready = Instant::now();
            let assignment = self.application_assignment(&residence).await?;
            let installation = uuid::Uuid::parse_str(&record.id).map_err(|_| crate::application::not_held())?;
            let database = self.node.attach_multi(record.name.clone(), residence.driver.clone(), rtdb_node::ApplicationPlacement {
                installation, directory_epoch: record.epoch,
            }, replay_slot).await?;
            Ok((database, writer_ready, assignment))
        }.await;
        let (database, writer_ready, assignment) = match ready {
            Ok(database) => database,
            Err(error) => { let _ = self.application.close_residence(&record.name, &residence).await; return Err(error); }
        };
        if let Some(grant) = &mut capacity { grant.replay_complete(); }
        residence.placement_capacity = capacity;
        let placement = rtdb_directory::watch_deployment(self.directory.clone(), record.id.clone(), self.options.watch_interval);
        let opened = Instant::now();
        let assignment = rtdb_db::Assigned::resolve(&assignment, residence.incarnation());
        self.register_holding(&record.name, residence, &database, placement, assignment);
        tracing::debug!(target: "rtdb_multi::failover", deployment = %record.id, member = %self.member(), directory_epoch = record.epoch,
            prepare_ms = (prepared - started).as_secs_f64()*1000.0,
            signed_writer_ms = (writer_ready - prepared).as_secs_f64()*1000.0,
            attach_ms = (opened - writer_ready).as_secs_f64()*1000.0, warm_reused = reused,
            "Installed a serving writer");
        if let Some(placement) = record.regional_placement {
            tracing::info!(database = record.name, operation = %placement.operation, serving_epoch = placement.epoch.get(),
                writer_prepare_ms = (prepared - started).as_millis() as u64,
                writer_claim_ms = (writer_ready - prepared).as_millis() as u64,
                writer_attach_ms = (opened - writer_ready).as_millis() as u64,
                "Regional writer opened");
        }
        Ok(Response::Held { epoch: record.epoch, address: self.address.clone() })
    }

    fn register_holding(
        &self, name: &str, residence: ApplicationResidence, database: &Arc<Database>,
        placement: tokio::sync::watch::Receiver<Option<DeploymentRecord>>, assignment: rtdb_db::Assigned,
    ) {
        let residence = Arc::new(residence);
        let opened = Instant::now();
        let stop_writer_check = CancellationToken::new();
        self.holdings.lock().insert(name.to_owned(), LocalHolding {
            id: residence.placement.deployment.clone(), epoch: residence.placement.epoch(), active_calls: 0, last_touch: opened, opened,
            database: Arc::downgrade(database), application: residence.clone(),
            claimed_version: residence.placement.version(), placement: placement.clone(),
            _stop_writer_check: stop_writer_check.clone().drop_guard(), maintenance: None,
        });
        tokio::spawn(Self::watch_live_writer(
            self.self_weak.clone(), name.to_owned(), residence, placement, assignment,
            self.options.watch_interval, stop_writer_check,
        ));
    }

    fn attach_funded_standby(&self, name: &str, mut residence: ApplicationResidence, database: &Arc<Database>, mut capacity: CapacityGrant) {
        capacity.replay_complete();
        residence.placement_capacity = Some(capacity);
        self.register_holding(name, residence, database, tokio::sync::watch::channel(None).1,
            rtdb_db::Assigned { preferred: None, known: false });
    }

    async fn open_residence(&self, record: &DeploymentRecord, demand: Option<rtdb_directory::PlacementResources>) -> Result<ApplicationResidence> {
        let memory = match demand {
            Some(demand) => self.node.memory().scope_with_limit(demand.memory_bytes as usize),
            None => self.node.memory().clone(),
        };
        let mut residence = self.application.open(record, memory, self.work_gate.clone(), demand).await?;
        if record.serving_residences.is_some() {
            let address = self.lease.record().control_address.ok_or_else(crate::application::not_held)?;
            residence.registration = ResidenceRegistration::enroll(self.directory.clone(), record, address).await?;
        }
        Ok(residence)
    }

    async fn await_application_writer(&self, residence: &ApplicationResidence) -> Result<()> {
        self.await_writer(residence, || self.application_assignment(residence)).await
    }

    async fn await_writer<F>(&self, residence: &ApplicationResidence, assignment: impl Fn() -> F) -> Result<()>
    where F: std::future::Future<Output = Result<DirectoryAssignment>> {
        tokio::time::timeout(self.options.activation_timeout, async {
            let started = Instant::now();
            let mut attempts = 0;
            let mut journal_retries = 0u32;
            let mut waiting = Duration::ZERO;
            loop {
                let assignment = assignment().await?;
                attempts += 1;
                match residence.tick(&assignment).await {
                    Ok(rtdb_db::Role::Writer(_)) => {
                        let elapsed = started.elapsed();
                        tracing::debug!(target: "rtdb_multi::failover", incarnation = %residence.incarnation(), attempts,
                            grant_wait_ms = waiting.as_secs_f64()*1000.0,
                            replay_and_grant_ms = elapsed.saturating_sub(waiting).as_secs_f64()*1000.0,
                            "Acquired the signed application writer grant");
                        return Ok(());
                    }
                    Ok(rtdb_db::Role::Follower) => journal_retries = 0,
                    Err(error) if error.code == "rtdb/journal-unavailable" && journal_retries < 2 => {
                        journal_retries += 1;
                    }
                    Err(error) => return Err(error),
                }
                let delay = residence.driver.next_deadline(&assignment).await
                    .unwrap_or(self.options.watch_interval).min(self.options.watch_interval);
                let before_sleep = Instant::now();
                tokio::time::sleep(delay.max(Duration::from_millis(10))).await;
                waiting += before_sleep.elapsed();
            }
        }).await.map_err(|_| crate::application::not_held())?
    }

    async fn application_assignment(&self, residence: &ApplicationResidence) -> Result<DirectoryAssignment> {
        if self.lease.lost().is_cancelled() { return Err(crate::application::not_held()); }
        let observed = self.directory.deployment(&residence.placement.deployment).await?;
        residence.placement.assignment(residence.incarnation(), observed.as_ref(), &self.lease.record(), self.lease.now_ms())
            .ok_or_else(crate::application::not_held)
    }

    async fn watch_live_writer(
        agent: Weak<Self>, name: String, residence: Arc<ApplicationResidence>,
        mut placement: tokio::sync::watch::Receiver<Option<DeploymentRecord>>, assignment: rtdb_db::Assigned,
        fallback: Duration, stop: CancellationToken,
    ) {
        let initial = stop.run_until_cancelled(residence.driver.next_deadline(&assignment)).await;
        let Some(initial) = initial else { return; };
        let mut next = initial.unwrap_or(fallback);
        while writer_check_due(&mut placement, next, &stop).await {
            let Some(agent) = agent.upgrade() else { return; };
            let turn = agent.turn(&name);
            let Some(_turn) = stop.run_until_cancelled(turn.lock()).await else { return; };
            if !agent.holdings.lock().get(&name).is_some_and(|holding| Arc::ptr_eq(&holding.application, &residence)) {
                return;
            }
            let Ok(_admitted) = agent.work_permit() else { next = fallback; continue; };
            if residence.driver.application_funding().is_some() {
                let assignment = rtdb_db::Assigned { preferred: None, known: false };
                let observed = stop.run_until_cancelled(residence.tick(&assignment)).await;
                if observed.is_none() { return; }
                if residence.driver.application_funding_closed() {
                    if agent.retire_funded_holding(&name, &residence).await.is_ok() { return; }
                    next = fallback;
                    continue;
                }
                next = residence.driver.next_deadline(&assignment).await.unwrap_or(fallback).min(fallback);
                continue;
            }
            if agent.lease.lost().is_cancelled() { return; }
            let checked = stop.run_until_cancelled(async {
                let observed = tokio::time::timeout(WRITER_PLACEMENT_READ_TIMEOUT,
                    agent.directory.deployment(&residence.placement.deployment)).await;
                if stop.is_cancelled() { return None; }
                if agent.options.application_grants && let Ok(Ok(Some(record))) = &observed
                    && record.epoch == residence.placement.epoch()
                    && let Some(candidate) = residence.funding_residence()
                    && matches!(tokio::time::timeout(Duration::from_secs(2), agent.reconcile_funding(record, candidate)).await, Ok(Ok(true)))
                {
                    return Some(Duration::ZERO);
                }
                let member = agent.lease.record();
                let now = agent.lease.now_ms();
                let application = residence.incarnation();
                let assignment = {
                    let watched = placement.borrow();
                    match observed {
                        Ok(Ok(record)) => {
                            let record = record.as_ref()?;
                            let current = watched.as_ref().filter(|watched| watched.version > record.version).unwrap_or(record);
                            let assignment = residence.placement.assignment(application, Some(current), &member, now)?;
                            rtdb_db::Assigned::resolve(&assignment, application)
                        }
                        Ok(Err(error)) if !matches!(error.category, AnomalyCategory::Unavailable | AnomalyCategory::Busy) => return None,
                        _ if residence.placement.permits_unobserved_renewal(watched.as_ref(), &member, now) => {
                            rtdb_db::Assigned { preferred: None, known: false }
                        }
                        _ => return None,
                    }
                };
                if stop.is_cancelled() { return None; }
                match residence.tick(&assignment).await {
                    Ok(rtdb_db::Role::Writer(_)) => Some(residence.driver.next_deadline(&assignment).await.unwrap_or(fallback)),
                    _ => None,
                }
            }).await;
            match checked {
                None => return,
                Some(Some(delay)) => next = delay,
                Some(None) if stop.is_cancelled() => return,
                Some(None) => {
                    let id = &residence.placement.deployment;
                    if agent.work_gate.is_some() && match agent.directory.deployment(id).await {
                        Ok(current) => current.is_some_and(|record| record.has_current_writer_handoff_pin()),
                        Err(_) => true,
                    } {
                        next = fallback;
                        continue;
                    }
                    let epoch = agent.holdings.lock().get(&name).expect("the placement turn protects the holding").epoch;
                    agent.stop_running(&name).await;
                    agent.release_failed_holding(id, epoch).await;
                    return;
                }
            }
        }
    }

    /// Confirms the directory assignment and the signed stream's writer epoch before a read.
    pub async fn confirm_read(&self, name: &str) -> Result<()> {
        let residence = self.holdings.lock().get(name)
            .map(|holding| holding.application.clone())
            .ok_or_else(crate::application::not_held)?;
        self.confirm_application(&residence).await
    }

    pub async fn confirm_hosted_read(&self, database: &Database) -> Result<String> {
        let (id, residence) = self.holdings.lock().get(database.name())
            .filter(|holding| std::ptr::eq(holding.database.as_ptr(), database))
            .map(|holding| (holding.id.clone(), holding.application.clone()))
            .ok_or_else(crate::application::not_held)?;
        self.confirm_application(&residence).await?;
        Ok(id)
    }

    pub(crate) async fn confirm_read_attachment(&self, database: &Database) -> Result<()> {
        let _admitted = self.work_permit()?;
        let residence = self.holdings.lock().get(database.name())
            .filter(|holding| std::ptr::eq(holding.database.as_ptr(), database))
            .map(|holding| holding.application.clone())
            .ok_or_else(crate::application::not_held)?;
        if residence.driver.application_funding().is_some() {
            return self.confirm_application(&residence).await.map_err(|error| {
                if error.code == "rtdb/no-writer" { crate::application::not_held() } else { error }
            });
        }
        self.application_assignment(&residence).await?;
        Ok(())
    }

    async fn confirm_application(&self, residence: &ApplicationResidence) -> Result<()> {
        let _admitted = self.work_permit()?;
        if residence.driver.application_funding().is_some() {
            return residence.driver.confirm_application_writer().await.map(drop);
        }
        self.application_assignment(residence).await?;
        residence.driver.confirm_linearizable().await?;
        if !residence.driver.is_writer().await { return Err(crate::application::not_held()); }
        Ok(())
    }

    async fn release_failed_holding(&self, id: &str, epoch: u64) {
        let _ = self.release_directory_holding(id, epoch).await;
    }

    async fn release_directory_holding(&self, id: &str, epoch: u64) -> Result<()> {
        let member = self.member();
        for _ in 0..4 {
            let Some(record) = self.directory.deployment(id).await? else { return Ok(()); };
            if record.epoch != epoch || record.holder.as_ref() != Some(&member) { return Ok(()); }
            let next = park(&record, &member, epoch).ok_or_else(crate::application::not_held)?;
            match self.directory.replace_deployment(next, record.version).await {
                ReplaceOutcome::Applied(_) => return Ok(()),
                ReplaceOutcome::Refused(error) => return Err(error),
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
            }
        }
        Err(crate::application::not_held())
    }

    /// Stops running `name` on this node, waiting for its resources to drain so the name can be opened again.
    async fn stop_running(&self, name: &str) {
        self.stop_serving(name).await;
        self.wait_until_detached(name).await;
    }

    /// Waits for the node to finish tearing `name` down, or to shut down, which clears every teardown.
    async fn wait_until_detached(&self, name: &str) {
        tokio::select! {
            _ = self.node.catalog().detached(name) => {}
            _ = self.node.cancellation().cancelled() => {}
        }
    }

    async fn detach_holding(&self, name: &str) -> Option<Arc<ApplicationResidence>> {
        let application = self.holdings.lock().remove(name).map(|holding| holding.application);
        if self.node.catalog().database(name).is_ok()
            && let Err(error) = self.node.detach_local(name.to_owned()).await
        {
            tracing::warn!(database = name, code = %error.code, "The local detach failed");
        }
        application
    }

    async fn stop_serving(&self, name: &str) {
        if let Some(application) = self.detach_holding(name).await
            && let Err(error) = self.application.close_residence(name, &application).await
        {
            tracing::warn!(database = name, code = %error.code, "The application writer release failed");
        }
    }

    async fn retire_funded_holding(&self, name: &str, residence: &Arc<ApplicationResidence>) -> Result<()> {
        if self.node.catalog().database(name).is_ok() {
            self.node.detach_local(name.to_owned()).await?;
        }
        self.application.close_residence(name, residence).await?;
        let mut holdings = self.holdings.lock();
        if holdings.get(name).is_some_and(|holding| Arc::ptr_eq(&holding.application, residence)) {
            holdings.remove(name);
        }
        Ok(())
    }

    async fn stop_released_holding(&self, name: &str, application: &ApplicationResidence) {
        self.detach_holding(name).await;
        application.drain_provider_io().await;
        self.wait_until_detached(name).await;
    }

    async fn forget_released_residence(&self, name: &str, application: &ApplicationResidence) {
        if let Err(error) = application.release_registration().await {
            tracing::warn!(database = name, code = %error.code, "Serving residence release deferred");
        }
    }

    async fn maintain_application(&self, name: &str, parked: Option<ParkedApplication>) -> Result<Response> {
        let _admitted = self.work_permit()?;
        let application = self.application.as_ref();
        let turn = self.turn(name);
        let placement_turn = turn.lock().await;
        let record = self.record(name).await?;
        if let Some(expected) = &parked {
            if record.storage_namespaces != Some(self.storage_namespaces)
                || !expected.matches(&record, self.lease.now_ms())
                || application.maintenance_incarnation(name).await? != Some(expected.application)
            {
                return Err(crate::application::not_held());
            }
        }
        let minimum_retained = if parked.is_some() { rtdb_db::JOURNAL_CHECKPOINT_RECORDS } else { 2 };
        let attached = self.holdings.lock().get(name).map(|holding| holding.application.clone());
        if let Some(attached) = attached {
            if parked.is_some() { return Err(crate::application::not_held()); }
            self.application_assignment(&attached).await?;
            application.release_published_recovery_hold(name, &attached.driver).await?;
            drop(placement_turn);
            let manifest = attached.driver.checkpoint_journal(minimum_retained).await?.map(|id| id.to_string());
            return Ok(Response::ApplicationMaintained { manifest });
        }
        if record.holder.is_some() { return Err(crate::application::not_held()); }
        let open = if self.capacity_ledger.is_some() {
            self.reserve_application_open(&record).await?
        } else {
            ReservedOpen { replay_slot: self.reserve_placed_open()?, capacity: None, revision: None }
        };
        let member = self.member();
        let members = self.claim_members(&record, &member).await?;
        let claimed = claim(&record, &member, &members, self.lease.now_ms()).ok_or_else(crate::application::not_held)?;
        let held = self.claim_application(claimed, open.revision).await.into_applied()?
            .ok_or_else(crate::application::not_held)?;
        let demand = open.revision.and_then(|_| open.capacity.as_ref().map(CapacityGrant::demand));
        let residence = match self.open_residence(&held, demand).await {
            Ok(residence) => residence,
            Err(error) => {
                self.release_failed_holding(&held.id, held.epoch).await;
                return Err(error);
            }
        };
        if parked.as_ref().is_some_and(|expected| expected.application != residence.incarnation()) {
            let closed = application.close_residence(name, &residence).await;
            self.release_failed_holding(&held.id, held.epoch).await;
            closed?;
            return Err(crate::application::not_held());
        }
        let checkpoint = async {
            self.await_application_writer(&residence).await?;
            application.release_published_recovery_hold(name, &residence.driver).await?;
            residence.driver.checkpoint_journal(minimum_retained).await
        }.await;
        if let Err(error) = application.close_residence(name, &residence).await {
            self.release_failed_holding(&held.id, held.epoch).await;
            return Err(error);
        }

        let complete = (checkpoint.is_ok() && residence.driver.released_journal_within_checkpoint_bounds(minimum_retained).await)
            .then_some(residence.activation_revision);
        if !self.park_application(&held.id, held.epoch, complete, |current| current.slot_generation == held.slot_generation).await? {
            return Err(crate::application::not_held());
        }
        let manifest = checkpoint?.map(|id| id.to_string());
        Ok(Response::ApplicationMaintained { manifest })
    }

    async fn park_application(
        &self, id: &str, epoch: u64, completed_activation_revision: Option<u64>, matches: impl Fn(&DeploymentRecord) -> bool,
    ) -> Result<bool> {
        let parked = async {
            let Some(current) = self.directory.deployment(id).await?.filter(matches) else { return Ok(false); };
            let Some(mut next) = park(&current, &self.member(), epoch) else { return Ok(false); };
            if let Some(revision) = completed_activation_revision { next.complete_parked_application_checkpoint(revision); }
            self.directory.replace_deployment(next, current.version).await.into_applied().map(|stored| stored.is_some())
        }.await;
        if !matches!(&parked, Ok(true)) {
            self.release_failed_holding(id, epoch).await;
        }
        parked
    }

    pub async fn park(&self, name: &str) -> Result<Response> { self.park_holding(name, None).await }

    async fn release_regional_source(&self, source: &RegionalSource) -> Result<Response> {
        use crate::application::not_held;
        if source.challenge.is_nil() { return Err(not_held()); }
        let turn = self.turn(&source.name);
        let _turn = turn.lock().await;
        let current = self.record(&source.name).await?;
        if !source.matches(&current) || current.storage_namespaces != Some(self.storage_namespaces)
            || !self.application.regional_source_closing(source, &current.org).await?
        {
            return Err(not_held());
        }
        self.release_source_residence(&current, source.park.binding, source.park.serving_epoch, source.residence, false).await?;
        Ok(Response::RegionalSourceReleased { proof: self.secret.sign_route(&source.confirmation()) })
    }

    async fn release_prepared_source(
        &self, work: &rtdb_server::multi::activation::HostedSourceDrainWork, instance: uuid::Uuid,
    ) -> Result<Response> {
        use crate::application::not_held;
        let turn = self.turn(&work.database);
        let _turn = turn.lock().await;
        let current = self.record(&work.database).await?;
        if current.storage_namespaces != Some(self.storage_namespaces)
            || current.serving_residences.as_ref().is_none_or(|cohort| !cohort.iter().any(|entry| entry.instance == instance))
            || !self.application.prepared_source_draining(work, &current).await?
        { return Err(not_held()); }
        self.release_source_residence(&current, work.source.order.predecessor, work.source.serving_epoch, instance, true).await?;
        Ok(Response::Done)
    }

    async fn release_source_residence(
        &self, current: &DeploymentRecord, binding: rtdb_server::multi::activation::Binding, serving_epoch: u64, instance: uuid::Uuid,
        release_holding: bool,
    ) -> Result<()> {
        let name = &current.name;
        let matches = |residence: &ApplicationResidence| {
            residence.placement.deployment == current.id
                && residence.incarnation() == binding.incarnation
                && residence.activation_revision == binding.revision
                && residence.serving_epoch == serving_epoch
                && residence.registration.as_ref().is_some_and(|registered| registered.instance() == instance)
        };
        let active = self.holdings.lock().get(name).filter(|local| matches(&local.application))
            .map(|local| (local.epoch, local.application.clone()));
        if let Some((epoch, residence)) = active {
            residence.driver.drain_residence().await?;
            if release_holding { self.release_directory_holding(&current.id, epoch).await?; }
            residence.driver.shutdown_writer().await?;
            self.stop_released_holding(name, &residence).await;
            residence.release_registration().await?;
        } else {
            let warm = self.warm.as_ref().filter(|warm| warm.matches(name, matches)).ok_or_else(crate::application::not_held)?;
            warm.close(name).await?;
        }
        Ok(())
    }

    async fn park_holding(&self, name: &str, moving: Option<(u64, &MoveTicket)>) -> Result<Response> {
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        self.park_with_turn(name, moving).await
    }

    async fn park_with_turn(&self, name: &str, moving: Option<(u64, &MoveTicket)>) -> Result<Response> {
        let _admitted = self.work_permit()?;
        self.release_holding(name, moving, None).await
    }

    async fn quiesce_owned_writer(&self, request: OwnedWriterClose, challenge: uuid::Uuid) -> Result<Response> {
        use crate::writer_quiescence::refused;
        let secret = &self.secret;
        let gate = self.work_gate.as_ref().ok_or_else(refused)?;
        if challenge.is_nil() || request.assignment.member() != self.member() { return Err(refused()); }
        let member = request.closing_member(self.directory.as_ref()).await?;
        request.require_successor(self.directory.as_ref(), &member).await?;
        let mut saved = self.writer_census.lock().await;
        if saved.is_none() {
            gate.close();
            gate.wait_drained().await;
            let records = self.directory.deployments().await?;
            let member = request.closing_member(self.directory.as_ref()).await?;
            let observed_at_ms = self.lease.now_ms();
            if !request.matches(&member, observed_at_ms) { return Err(refused()); }
            let mut holdings = Vec::new();
            for record in records.into_iter().filter(|record| record.holder.as_ref() == Some(&member.id)) {
                let authority = uuid::Uuid::parse_str(&record.id).map_err(|_| refused())?;
                if authority.is_nil() || record.slot_generation == 0 || record.epoch == 0 || record.version == 0
                    || record.storage_namespaces != Some(self.storage_namespaces)
                {
                    return Err(refused());
                }
                holdings.push(crate::admin::HolderObservation {
                    authority, incarnation: record.slot_generation, epoch: record.epoch, holder: member.id.clone(),
                    engine_version: member.engine_version.clone(), directory_version: record.version, member_version: member.version,
                    observed_at_ms, lease_expires_at_ms: member.lease_expires_at_ms,
                });
            }
            let covered: BTreeMap<_, _> = holdings.iter().map(|holding| (holding.authority.to_string(), holding.epoch)).collect();
            if self.holdings.lock().values().any(|holding| covered.get(&holding.id) != Some(&holding.epoch)) {
                return Err(refused());
            }
            holdings.sort_by_key(|holding| holding.authority);
            *saved = Some(QuiescedWriter { request: request.clone(), holdings });
        }
        let census = saved.as_ref().filter(|census| census.request == request).ok_or_else(refused)?.clone();
        request.closing_member(self.directory.as_ref()).await?;
        let proof = secret.sign_route(&census.confirmation_message(challenge));
        Ok(Response::OwnedWriterQuiesced { census, proof })
    }

    async fn park_for_holding_handoff(&self, name: &str, holding: &crate::holder_handoff_evidence::HoldingMove) -> Result<Response> {
        use crate::holder_handoff_evidence::conflict;
        let (_admitted, closing) = match self.work_permit() {
            Ok(admitted) => (admitted, None),
            Err(_) => {
                let census = self.writer_census.lock().await;
                let census = census.as_ref().filter(|census| census.request.operation == holding.operation
                    && census.request.successor == holding.target && census.holdings.iter().any(|entry| entry.authority == holding.installation
                        && entry.incarnation == holding.incarnation && entry.epoch == holding.source_epoch)).ok_or_else(conflict)?;
                (None, Some(census.request.clone()))
            }
        };
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let current = self.record(name).await?;
        if holding.source != self.member() || self.lease.record().assigned_writer.is_none()
            || !holding.authorizes_park(&current)
        {
            return Err(conflict());
        }
        if current.is_resident_idle() || !self.holdings.lock().contains_key(name) {
            let ticket = MoveTicket { deployment: holding.installation.to_string(), request: holding.operation };
            self.require_move_destination(&current, holding.source_epoch, &ticket).await?;
            let closing = closing.as_ref().ok_or_else(conflict)?;
            return self.release_detached_holding(&current, holding, closing).await;
        }
        let ticket = MoveTicket { deployment: holding.installation.to_string(), request: holding.operation };
        self.release_holding(name, Some((holding.source_epoch, &ticket)), Some(holding)).await
    }

    async fn release_detached_holding(&self, record: &DeploymentRecord, holding: &crate::holder_handoff_evidence::HoldingMove,
                                      closing: &OwnedWriterClose) -> Result<Response> {
        use crate::holder_handoff_evidence::{conflict, pinned};
        if record.has_current_writer_handoff_pin() { return Err(pinned()); }
        if self.holdings.lock().contains_key(&record.name) { return Err(conflict()); }
        closing.closing_member(self.directory.as_ref()).await?;
        let _replay = self.reserve_placed_open()?;
        let residence = self.open_residence(record, None).await?;
        let read_assignment = || async {
            let current = self.record(&record.name).await?;
            let member = closing.closing_member(self.directory.as_ref()).await?;
            residence.placement.assignment_for_detached_handoff(residence.incarnation(), &current, &member, holding, closing, self.lease.now_ms())
                .ok_or_else(conflict)
        };
        let result = async {
            read_assignment().await?;
            if let Some(release) = residence.driver.previous_holding_release(holding.hold()).await? {
                residence.driver.shutdown_writer().await?;
                return Ok(release);
            }
            self.await_writer(&residence, &read_assignment).await?;
            read_assignment().await?;
            residence.driver.shutdown_writer_for_handoff(holding.hold()).await
        }.await;
        let release = match result {
            Ok(release) => { residence.drain_provider_io().await; release }
            Err(error) => { let _ = self.application.close_residence(&record.name, &residence).await; return Err(error); }
        };
        self.forget_released_residence(&record.name, &residence).await;
        closing.closing_member(self.directory.as_ref()).await?;
        self.park_certified_holding(holding, None).await?;
        Ok(Response::HoldingReleased { release })
    }

    async fn park_certified_holding(&self, holding: &crate::holder_handoff_evidence::HoldingMove,
                                    completed_activation_revision: Option<u64>) -> Result<()> {
        use crate::holder_handoff_evidence::conflict;
        let id = holding.installation.to_string();
        for _ in 0..8 {
            let current = self.directory.deployment(&id).await?.ok_or_else(conflict)?;
            if holding.authorizes_resume(&current) || holding.confirms_target(&current) {
                self.cancel_resident_deadline(&current);
                return Ok(());
            }
            if !holding.authorizes_park(&current) { return Err(conflict()); }
            let mut parked = park(&current, &self.member(), holding.source_epoch).ok_or_else(conflict)?;
            if let Some(revision) = completed_activation_revision { parked.complete_parked_application_checkpoint(revision); }
            match self.directory.replace_deployment(parked, current.version).await {
                ReplaceOutcome::Applied(_) => { self.cancel_resident_deadline(&current); return Ok(()); }
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => continue,
                ReplaceOutcome::Refused(error) => return Err(error),
            }
        }
        Err(conflict())
    }

    async fn confirm_holding_handoff(&self, name: &str, holding: &crate::holder_handoff_evidence::HoldingMove, challenge: uuid::Uuid) -> Result<Response> {
        use crate::holder_handoff_evidence::{conflict, confirmation_message};
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let secret = &self.secret;
        if challenge.is_nil() || holding.target != self.member() || self.lease.record().assigned_writer.is_none()
            || !self.record(name).await.is_ok_and(|record| holding.confirms_target(&record))
        {
            return Err(conflict());
        }
        let local = self.holdings.lock().get(name).filter(|local| {
            local.id == holding.installation.to_string() && holding.source_epoch.checked_add(2) == Some(local.epoch)
        }).map(|local| local.application.clone()).ok_or_else(conflict)?;
        self.application_assignment(&local).await?;
        let release = local.driver.confirm_released_holding(holding.hold()).await?;
        self.application_assignment(&local).await?;
        self.retain_holding_pin(holding).await?;
        self.application_assignment(&local).await?;
        let proof = secret.sign_route(&confirmation_message(holding, challenge, &release));
        Ok(Response::HoldingConfirmed { release, proof })
    }

    async fn retain_holding_pin(&self, holding: &crate::holder_handoff_evidence::HoldingMove) -> Result<()> {
        use crate::holder_handoff_evidence::conflict;
        let pin = holding.pin()?;
        let installation = holding.installation.to_string();
        for _ in 0..8 {
            let mut observed = self.directory.deployment(&installation).await?.filter(|record| holding.confirms_target(record))
                .ok_or_else(conflict)?;
            match &observed.writer_handoff_pin {
                Some(existing) if existing == &pin => return Ok(()),
                Some(_) => return Err(conflict()),
                None => observed.writer_handoff_pin = Some(pin.clone()),
            }
            let version = observed.version;
            match self.directory.replace_deployment(observed, version).await {
                ReplaceOutcome::Applied(_) => return Ok(()),
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => continue,
                ReplaceOutcome::Refused(error) => return Err(error),
            }
        }
        Err(conflict())
    }

    async fn confirm_repaired_holding(&self, name: &str, epoch: u64,
        proof: &crate::writer_retirement::completion::HoldingRepairProof, challenge: uuid::Uuid) -> Result<Response> {
        use crate::holder_handoff_evidence::{conflict, repair_confirmation_message, same_writer_owner};
        let _admitted = self.work_permit()?;
        let secret = &self.secret;
        let repaired = self.application.verify_repaired_holding(proof).await?;
        if challenge.is_nil() || epoch == 0 || repaired.replacement != self.member() || repaired.failed == repaired.replacement {
            return Err(conflict());
        }
        let original = repaired.original;
        let release = original.release;
        let placement = original.placement;
        let member = self.directory.member(&repaired.replacement).await?.filter(|member| member.may_receive_placements(self.lease.now_ms()))
            .ok_or_else(conflict)?;
        let assignment = member.assigned_writer.filter(|writer| writer.assignment.slot == repaired.slot)
            .ok_or_else(conflict)?.assignment;
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let record = self.record(name).await?;
        if !placement.owns_installation(&record) || record.epoch != epoch || record.holder.as_ref() != Some(&repaired.replacement) {
            return Err(conflict());
        }
        let application = self.holdings.lock().get(name).filter(|holding| holding.id == record.id && holding.epoch == epoch)
            .map(|holding| holding.application.clone()).ok_or_else(conflict)?;
        self.application_assignment(&application).await?;
        if application.driver.confirm_released_holding(release.hold).await? != release { return Err(conflict()); }
        let replacement = rtdb_directory::WriterHandoffPin {
            operation: placement.operation, source: placement.source.clone(), source_epoch: placement.source_epoch,
            target: repaired.replacement.clone(), target_epoch: epoch, hold: release.hold,
        };
        for _ in 0..8 {
            self.application_assignment(&application).await?;
            let current = self.record(name).await?;
            if !placement.owns_installation(&current) || current.epoch != epoch || current.holder.as_ref() != Some(&repaired.replacement) {
                return Err(conflict());
            }
            let previous = current.writer_handoff_pin.as_ref().filter(|pin| pin.operation == replacement.operation
                && pin.source == replacement.source && pin.source_epoch == replacement.source_epoch && pin.hold == replacement.hold)
                .ok_or_else(conflict)?;
            if previous == &replacement {
                let proof = secret.sign_route(&repair_confirmation_message(challenge, &replacement));
                return Ok(Response::HoldingRepinned { pin: replacement, proof });
            }
            let prior_member = self.directory.member(&previous.target).await?.ok_or_else(conflict)?;
            if !prior_member.assigned_writer.as_ref().is_some_and(|writer| writer.assignment.slot == repaired.slot
                && same_writer_owner(&writer.assignment, &assignment))
            {
                return Err(conflict());
            }
            match self.directory.repin_writer_handoff(&current.id, current.version, previous, &replacement).await {
                ReplaceOutcome::Applied(_) | ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => continue,
                ReplaceOutcome::Refused(error) => return Err(error),
            }
        }
        Err(conflict())
    }

    async fn settle_owned_holding(&self, name: &str, proof: &crate::writer_retirement::completion::HoldingCompletionProof) -> Result<Response> {
        use crate::holder_handoff_evidence::conflict;
        let completed = self.application.verify_holding_completion(proof).await?;
        let placement = completed.placement;
        let pin = completed.pin;
        if completed.release.hold != pin.hold { return Err(conflict()); }
        let original = self.record(name).await?;
        if !placement.owns_installation(&original) { return Err(conflict()); }
        match &original.writer_handoff_pin {
            None => return Ok(Response::Done),
            Some(known) if known == &pin => (),
            Some(_) => return Err(conflict()),
        }
        if original.holder.as_ref() != Some(&self.member()) || original.is_resident_idle() {
            if !matches!(self.activate_holding(name, None).await?, Response::Held { .. }) { return Err(conflict()); }
        }
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let record = self.record(name).await?;
        if !placement.owns_installation(&record) { return Err(conflict()); }
        if record.writer_handoff_pin.is_none() { return Ok(Response::Done); }
        if record.writer_handoff_pin.as_ref() != Some(&pin) || record.holder.as_ref() != Some(&self.member()) {
            return Err(conflict());
        }
        let application = self.holdings.lock().get(name).filter(|holding| holding.id == record.id && holding.epoch == record.epoch)
            .map(|holding| holding.application.clone()).ok_or_else(conflict)?;
        self.application_assignment(&application).await?;
        application.driver.settle_released_holding(completed.release).await?;
        self.application_assignment(&application).await?;
        for _ in 0..8 {
            let current = self.record(name).await?;
            if !placement.owns_installation(&current) { return Err(conflict()); }
            if current.writer_handoff_pin.is_none() { return Ok(Response::Done); }
            if current.writer_handoff_pin.as_ref() != Some(&pin) || current.holder != record.holder || current.epoch != record.epoch {
                return Err(conflict());
            }
            match self.directory.clear_writer_handoff_pin(&current.id, current.version, &pin).await {
                ReplaceOutcome::Applied(_) => return Ok(Response::Done),
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => continue,
                ReplaceOutcome::Refused(error) => return Err(error),
            }
        }
        Err(conflict())
    }

    async fn release_holding(&self, name: &str, moving: Option<(u64, &MoveTicket)>, certified: Option<&crate::holder_handoff_evidence::HoldingMove>) -> Result<Response> {
        if self.holdings.lock().get(name).is_some_and(|holding| holding.application.driver.application_funding().is_some()) {
            return Err(stale_handoff(name));
        }
        let current = self.record(name).await?;
        if self.options.application_grants && self.directory.committed_placement(&current.id, current.slot_generation).await?
            .is_some_and(|placement| placement.funding.is_some())
        {
            return Err(stale_handoff(name));
        }
        if current.has_current_writer_handoff_pin() { return Err(crate::holder_handoff_evidence::pinned()); }
        if let Some((epoch, ticket)) = moving {
            self.require_move_destination(&current, epoch, ticket).await?;
        }
        let local = self.holdings.lock().get(name)
            .map(|holding| (holding.id.clone(), holding.epoch, holding.application.clone()));
        let Some((id, epoch, application)) = local else {
            if certified.is_some() { return Err(stale_handoff(name)); }
            if !current.is_resident_idle() || current.holder.as_ref() != Some(&self.member()) {
                return Err(crate::application::not_held());
            }
            return self.park_resident(name, moving, Some((&current.id, current.epoch))).await;
        };
        let is_requested = |record: &DeploymentRecord| {
            if let Some(certified) = certified { return certified.authorizes_park(record); }
            moving.is_none_or(|(epoch, ticket)| {
                record.id == ticket.deployment && record.epoch == epoch && record.holder.as_ref() == Some(&self.member())
                    && record.active_move(self.lease.now_ms()).is_some_and(|intent| intent.request == ticket.request)
            })
        };
        if let Some((move_epoch, ticket)) = moving {
            if id != ticket.deployment || epoch != move_epoch || !is_requested(&current)
            {
                return Err(stale_handoff(name));
            }
        }
        let recovery_released = if application.driver.written_stream().await.is_some() {
            match self.application.release_published_recovery_hold(name, &application.driver).await {
                Ok(()) => true,
                Err(error) => {
                    tracing::warn!(database = name, code = %error.code, "Recovery custody release deferred");
                    false
                }
            }
        } else {
            false
        };
        application.driver.drain_residence().await?;
        let released = match certified {
            Some(certified) => application.driver.shutdown_writer_for_handoff(certified.hold()).await.map(Some),
            None => application.driver.shutdown_writer().await.map(|()| None),
        };
        let complete = (recovery_released && released.is_ok() && application.driver
            .released_journal_within_checkpoint_bounds(rtdb_db::JOURNAL_CHECKPOINT_RECORDS).await)
            .then_some(application.activation_revision);
        if released.is_ok() {
            self.stop_released_holding(name, &application).await;
            self.forget_released_residence(name, &application).await;
        }
        else { self.stop_running(name).await; }
        let released = match released {
            Ok(released) => released,
            Err(error) => {
                if certified.is_none() { self.release_failed_holding(&id, epoch).await; }
                return Err(error);
            }
        };
        if let Some(holding) = certified {
            self.park_certified_holding(holding, complete).await?;
        } else if !self.park_application(&id, epoch, complete, is_requested).await? {
            return Err(stale_handoff(name));
        }
        Ok(released.map_or(Response::Done, |release| Response::HoldingReleased { release }))
    }

    fn resident_deadline(&self, record: &DeploymentRecord) -> Option<ResidentDeadline> {
        let period = self.options.park_after?;
        let idle = record.resident_idle.filter(|_| record.is_resident_idle())?;
        let at_ms = idle.last_activity_at_ms.saturating_add(period.as_millis().min(i64::MAX as u128) as i64);
        Some(ResidentDeadline { at_ms, name: record.name.clone(), deployment: record.id.clone(), epoch: idle.epoch })
    }

    fn cancel_resident_deadline(&self, record: &DeploymentRecord) {
        if let Some(deadline) = self.resident_deadline(record) {
            self.resident_deadlines.lock().remove(&deadline);
        }
    }

    async fn park_due_residents(&self) {
        let Ok(_admitted) = self.work_permit() else { return };
        let mut due = Vec::new();
        {
            let now = self.lease.now_ms();
            let mut deadlines = self.resident_deadlines.lock();
            while due.len() < RESIDENT_IDLE_PER_PASS && deadlines.first().is_some_and(|deadline| deadline.at_ms <= now) {
                due.push(deadlines.pop_first().expect("a due deadline exists"));
            }
        }
        for deadline in due {
            let turn = self.turn(&deadline.name);
            let _turn = turn.lock().await;
            if self.park_resident(&deadline.name, None, Some((&deadline.deployment, deadline.epoch))).await.is_err() {
                self.resident_deadlines.lock().insert(deadline.clone());
            }
        }
    }

    pub(crate) async fn park_for_shutdown(self: &Arc<Self>) {
        let mut parking = tokio::task::JoinSet::new();
        for name in self.held().into_keys() {
            if parking.len() >= DRAIN_HANDOFFS_PER_PASS { let _ = parking.join_next().await; }
            let agent = Arc::clone(self);
            parking.spawn(async move { let _ = agent.park(&name).await; });
        }
        if self.options.resident_idle_after.is_some()
            && let Ok(records) = self.directory.deployments_held_by(&self.member()).await
        {
            for record in records.into_iter().filter(DeploymentRecord::is_resident_idle) {
                if parking.len() >= DRAIN_HANDOFFS_PER_PASS { let _ = parking.join_next().await; }
                let agent = Arc::clone(self);
                parking.spawn(async move { let _ = agent.park_if_resident(&record).await; });
            }
        }
        while parking.join_next().await.is_some() {}
    }

    async fn park_if_resident(&self, expected: &DeploymentRecord) -> Result<Response> {
        let _admitted = self.work_permit()?;
        let turn = self.turn(&expected.name);
        let _turn = turn.lock().await;
        self.park_resident(&expected.name, None, Some((&expected.id, expected.epoch))).await
    }

    async fn park_resident(&self, name: &str, moving: Option<(u64, &MoveTicket)>, expected: Option<(&str, u64)>) -> Result<Response> {
        let member = self.member();
        for _ in 0..8 {
            let Some(record) = self.directory.deployment_by_name(name).await? else { return Ok(Response::Done) };
            if !record.is_resident_idle() || record.holder.as_ref() != Some(&member) { return Ok(Response::Done); }
            if record.has_current_writer_handoff_pin() { return Err(crate::holder_handoff_evidence::pinned()); }
            if expected.is_some_and(|(id, epoch)| record.id != id || record.epoch != epoch) { return Ok(Response::Done); }
            if moving.is_some_and(|(epoch, ticket)| record.id != ticket.deployment || record.epoch != epoch
                || !record.active_move(self.lease.now_ms()).is_some_and(|intent| intent.request == ticket.request))
            {
                return Err(stale_handoff(name));
            }
            let parked = park(&record, &member, record.epoch).expect("the resident holder matches");
            if self.directory.replace_deployment(parked, record.version).await.into_applied()?.is_some() {
                self.cancel_resident_deadline(&record);
                return Ok(Response::Done);
            }
        }
        Err(Anomaly::new(AnomalyCategory::Conflict, CLAIM_CONTENDED, format!("{name} kept changing while it was parked")))
    }

    async fn suspend_if_idle(&self, name: &str, expected: &DeploymentRecord, last_touch: Instant, residence: &ApplicationResidence) -> Result<()> {
        let _admitted = self.work_permit()?;
        let member = self.member();
        let now = self.lease.now_ms();
        let last_activity = now.saturating_sub(last_touch.elapsed().as_millis().min(i64::MAX as u128) as i64);
        let Some(suspended) = suspend_holding(expected, &member, expected.epoch, now, last_activity) else { return Ok(()) };
        if self.work_gate.is_some() && self.directory.deployment(&expected.id).await?.is_none_or(|current| {
            current.version != expected.version || current.has_current_writer_handoff_pin()
        }) {
            return Ok(());
        }
        let unchanged = self.holdings.lock().get(name).is_some_and(|holding| {
            holding.id == expected.id && holding.epoch == expected.epoch
                && holding.last_touch == last_touch && holding.active_calls == 0
        });
        if !unchanged { return Ok(()) }
        let released = residence.driver.shutdown_writer().await;
        if released.is_ok() { self.stop_released_holding(name, residence).await; }
        else { self.stop_running(name).await; }
        let stored = async {
            released?;
            self.directory.replace_deployment(suspended, expected.version).await.into_applied()
        }.await;
        match stored {
            Ok(Some(suspended)) => {
                if let Some(deadline) = self.resident_deadline(&suspended) {
                    self.resident_deadlines.lock().insert(deadline);
                }
                Ok(())
            }
            result => {
                self.release_failed_holding(&expected.id, expected.epoch).await;
                result.map(|_| ())
            }
        }
    }

    fn execution_memory_pressured(&self) -> bool {
        let budget = self.node.memory();
        budget.used_bytes() >= budget.limit_bytes() - budget.limit_bytes() / 5
    }

    async fn relieve_execution_memory(&self, protected: Option<&str>) {
        if !self.execution_memory_pressured() { return; }
        let member = self.member();
        let Ok(Some(local_member)) = self.directory.member(&member).await else { return };
        let draining = local_member.state == MemberState::Draining;
        if draining && local_member.drain_target_engine.is_some() { return; }
        let Ok(_relief) = tokio::time::timeout(PRESSURE_WAIT, self.memory_relief.lock()).await else { return };
        if !self.execution_memory_pressured() { return; }
        let budget = self.node.memory();
        let target = budget.limit_bytes() - budget.limit_bytes() / 4;
        self.relieve_warm_memory(protected, target).await;
        if budget.used_bytes() <= target { return; }
        let mut candidates: Vec<_> = self.holdings.lock().iter()
            .filter(|(name, holding)| Some(name.as_str()) != protected
                && holding.application.driver.application_funding().is_none()
                && holding.opened.elapsed() >= self.options.min_residency)
            .map(|(name, holding)| (holding.last_touch, name.clone(), holding.id.clone(), holding.epoch))
            .collect();
        candidates.sort_unstable();
        let mut attempted = 0;
        for (touched, name, id, epoch) in candidates {
            if budget.used_bytes() <= target || attempted == PRESSURE_PARKS_PER_PASS { break; }
            let turn = self.turn(&name);
            let Some(_turn) = turn.try_lock() else { continue };
            let same_activity = || self.holdings.lock().get(&name).is_some_and(|holding| {
                holding.id == id && holding.epoch == epoch && holding.last_touch == touched
            });
            if !same_activity() { continue; }
            attempted += 1;
            match self.directory.deployment(&id).await {
                Ok(Some(record)) if record.epoch == epoch && record.holder.as_ref() == Some(&member) => {
                    if draining && record.engine_pin.is_some() { continue; }
                    if same_activity() { let _ = self.park_with_turn(&name, None).await; }
                }
                Ok(_) => self.stop_running(&name).await,
                Err(_) => continue,
            }
        }
    }

    pub(crate) fn hold_active_call(self: &Arc<Self>, database: &Database) -> Option<Box<dyn Send + Sync>> {
        let admission = self.work_permit().ok()?;
        let mut holdings = self.holdings.lock();
        let holding = holdings.get_mut(database.name()).filter(|holding| std::ptr::eq(holding.database.as_ptr(), database))?;
        holding.active_calls += 1;
        holding.last_touch = Instant::now();
        Some(Box::new(HoldingCall { agent: Arc::downgrade(self), name: database.name().into(), attachment: holding.database.clone(), _admission: admission }))
    }

    pub fn touch(&self, name: &str) {
        if let Some(holding) = self.holdings.lock().get_mut(name) { holding.last_touch = Instant::now(); }
    }

    /// Reconciles holdings and replicas with the directory, handing off recently used holdings when draining.
    pub async fn reconcile(&self) {
        let now = self.lease.now_ms();
        self.pending_placements.lock().retain(|_, pending| pending.intent.expires_at_ms > now);
        self.application.expire_prepared_checkpoints();
        self.relieve_execution_memory(None).await;
        let local_member = self.lease.record();
        if let Some(gate) = &self.work_gate
            && local_member.assigned_writer.as_ref().is_some_and(|writer| matches!(writer.admission, rtdb_directory::WriterAdmission::Closing { .. }))
        {
            gate.close();
        }
        let draining = local_member.state == MemberState::Draining && !self.writer_is_closing();
        let target_engine = local_member.drain_target_engine.as_deref();
        let me = self.member();
        let destinations = if draining { self.members().await.ok() } else { None };
        let active_within = self.options.park_after.map_or(ACTIVE_DRAIN_WINDOW, |after| after.min(ACTIVE_DRAIN_WINDOW));
        let choose_drain_target = |record: &DeploymentRecord| {
            let now = self.lease.now_ms();
            let candidates: Vec<_> = destinations.as_ref()?.values().filter(|member| member.id != me
                && member.control_address.is_some() && record.may_place_on(member, now)
                && target_engine.is_none_or(|target| member.engine_version == target)
                && record.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces))).collect();
            rtdb_affinity::rank(&record.storage_identity(), &candidates, |member| member.id.as_str())
                .first().map(|target| target.id.clone())
        };
        let mut handoffs = Vec::new();
        let mut suspended = 0;
        let mut held: Vec<_> = self.holdings.lock().iter().map(|(name, holding)| {
            (name.clone(), holding.epoch, holding.last_touch, holding.claimed_version, holding.placement.clone(), holding.opened, holding.application.clone())
        }).collect();
        held.sort_by_key(|(_, _, touched, _, _, _, _)| std::cmp::Reverse(*touched));
        for (rank, (name, epoch, last_touch, claimed_version, placement, opened, application)) in held.into_iter().enumerate() {
            let current = placement.borrow().as_ref().filter(|record| record.version >= claimed_version).cloned();
            let placed_here = |record: &DeploymentRecord| record.epoch == epoch && record.holder.as_ref() == Some(&me);
            let turn = self.turn(&name);
            let _turn = turn.lock().await;
            let active_calls = self.holdings.lock().get(&name)
                .filter(|holding| Arc::ptr_eq(&holding.application, &application))
                .map(|holding| holding.active_calls);
            let Some(active_calls) = active_calls else { continue; };
            let Ok(_admitted) = self.work_permit() else { continue };
            let funded = application.driver.application_funding().is_some();
            if draining && !funded {
                if let Some(record) = current.as_ref().filter(|record| placed_here(record)) {
                    if target_engine.is_none() && record.engine_pin.is_none()
                        && active_calls == 0 && last_touch.elapsed() >= active_within
                    {
                        let _ = self.park_with_turn(&name, None).await;
                    } else if handoffs.len() < DRAIN_HANDOFFS_PER_PASS && let Some(target) = choose_drain_target(record) {
                        handoffs.push((name.clone(), epoch, target));
                    }
                }
                continue;
            }
            let over = self.options.max_active.is_some_and(|limit| rank >= limit);
            let idle = self.options.park_after.is_some_and(|after| last_touch.elapsed() >= after);
            if !funded && active_calls == 0 && (over || idle) {
                let _ = self.park_with_turn(&name, None).await;
            } else if !funded && active_calls == 0 && suspended < RESIDENT_IDLE_PER_PASS
                && self.options.resident_idle_after.is_some_and(|after| last_touch.elapsed() >= after)
                && opened.elapsed() >= self.options.min_residency
                && let Some(record) = current.as_ref().filter(|record| placed_here(record))
            {
                suspended += 1;
                let _ = self.suspend_if_idle(&name, record, last_touch, &application).await;
            } else {
                let mut holdings = self.holdings.lock();
                let holding = holdings.get_mut(&name).expect("the placement turn protects the holding");
                if holding.maintenance.as_ref().is_none_or(AbortOnDropHandle::is_finished) {
                    let cell = Arc::clone(&self.application);
                    let name = name.clone();
                    let maintenance = Arc::clone(&self.checkpoint_maintenance);
                    let gate = self.work_gate.clone();
                    holding.maintenance = Some(AbortOnDropHandle::new(tokio::spawn(async move {
                        let Ok(_slot) = maintenance.acquire_owned().await else { return; };
                        let Ok(_admitted) = gate.as_ref().map(|gate| gate.enter()).transpose() else { return; };
                        if let Err(error) = cell.release_published_recovery_hold(&name, &application.driver).await {
                            tracing::warn!(database = name, code = %error.code, "Recovery custody release deferred");
                        }
                        if let Err(error) = application.driver.maintain_journal_bound().await {
                            tracing::warn!(database = name, code = %error.code, "The application checkpoint was deferred");
                        }
                    })));
                }
            }
        }
        if self.options.park_after.is_some() {
            self.park_due_residents().await;
        }
        if self.options.resident_idle_after.is_some() && draining
            && let Ok(residents) = self.directory.deployments_held_by(&me).await
        {
            for record in residents.into_iter().filter(DeploymentRecord::is_resident_idle) {
                if target_engine.is_none() && record.engine_pin.is_none() {
                    let _ = self.park_if_resident(&record).await;
                } else if handoffs.len() < DRAIN_HANDOFFS_PER_PASS && let Some(target) = choose_drain_target(&record) {
                    handoffs.push((record.name, record.epoch, target));
                }
            }
        }
        if !handoffs.is_empty() {
            use futures::StreamExt;

            let control = crate::control::ControlKey(self.secret.clone());
            let control = &control;
            let source = &me;
            futures::stream::iter(handoffs.into_iter().map(|(name, epoch, target)| async move {
                let Ok(_admitted) = self.work_permit() else { return };
                let _ = crate::admin::move_from_holding(self.directory.as_ref(), &name, &target, Some((source, epoch)), control).await;
            })).buffer_unordered(DRAIN_CONCURRENT_HANDOFFS).for_each(|()| async {}).await;
        }
    }

    pub(crate) async fn close_application_residences(&self) {
        self.close_warm_residences().await;
        let names: Vec<_> = self.holdings.lock().keys().cloned().collect();
        for name in names {
            let turn = self.turn(&name);
            let _turn = turn.lock().await;
            self.stop_serving(&name).await;
        }
    }

    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        let lost = self.lease.lost();
        let mut directory_lease = true;
        let mut ticker = tokio::time::interval(self.options.watch_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = lost.cancelled(), if directory_lease => {
                    directory_lease = false;
                    let names: Vec<_> = self.holdings.lock().iter().filter(|(_, holding)| {
                        holding.application.driver.application_funding().is_none()
                    }).map(|(name, _)| name.clone()).collect();
                    for name in names {
                        let turn = self.turn(&name);
                        let _turn = turn.lock().await;
                        if self.holdings.lock().get(&name)
                            .is_some_and(|holding| holding.application.driver.application_funding().is_none())
                        {
                            self.stop_running(&name).await;
                        }
                    }
                }
                _ = ticker.tick(), if directory_lease => {
                    if cancellation.run_until_cancelled(self.reconcile()).await.is_none() { return; }
                },
            }
        }
    }
}

fn stale_handoff(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/stale-handoff", format!("The requested holding of {name} has changed"))
}

#[async_trait]
impl Handler for NodeAgent {
    async fn handle(&self, request: Request) -> Response {
        let result = match request {
            Request::Activate { name } => self.activate(&name).await,
            Request::ActivateForMove { name, ticket } => self.activate_holding(&name, Some(&ticket)).await,
            Request::ReserveForMove { name, ticket } => self.reserve_for_move(&name, &ticket).await,
            Request::CancelMoveReservation { name, ticket } => Ok(self.cancel_move_reservation(&name, &ticket).await),
            Request::Park { name } => self.park(&name).await,
            Request::ParkForMove { name, epoch, ticket } => self.park_holding(&name, Some((epoch, &ticket))).await,
            Request::ConfirmRepairedHolding { name, epoch, proof, challenge } => self.confirm_repaired_holding(&name, epoch, &proof, challenge).await,
            Request::SettleOwnedHolding { name, proof } => self.settle_owned_holding(&name, &proof).await,
            Request::QuiesceOwnedWriter { request, challenge } => self.quiesce_owned_writer(request, challenge).await,
            Request::ParkForHoldingHandoff { name, holding } => self.park_for_holding_handoff(&name, &holding).await,
            Request::ReleaseRegionalSource { source } => self.release_regional_source(&source).await,
            Request::ReleasePreparedSource { work, residence } => self.release_prepared_source(&work, residence).await,
            Request::PrepareRegionalWriter { request } => self.prepare_regional_writer(&request).await,
            Request::WarmRecovery { name, order, offer } => async {
                let record = self.record(&name).await?;
                let _permit = self.work_permit()?;
                self.application.prewarm_recovery(&record, order, &offer).await?;
                Ok(Response::Done)
            }.await,
            Request::ConfirmHoldingHandoff { name, holding, challenge } => self.confirm_holding_handoff(&name, &holding, challenge).await,
            Request::Touch { name } => { self.touch(&name); Ok(Response::Done) }
            Request::Ping => Ok(Response::Done),
            Request::OpenPgwire => Err(Anomaly::unsupported("rtdb.multi/control-request", "This control endpoint does not provide Pgwire")),
            Request::HoldingLoads { measure_query_cpu } => Ok(Response::HoldingLoads { holdings: self.holding_loads(measure_query_cpu) }),
            Request::WarmReplicaStatus { name } => {
                let replica = self.warm.as_ref().and_then(|warm| warm.status(&name, self.flight_endpoint.clone()));
                Ok(Response::WarmReplicaStatus { replica })
            }
            Request::LocateWarmReplica { name } => {
                let replica = self.warm.as_ref().and_then(|warm| warm.status(&name, self.flight_endpoint.clone()));
                Ok(Response::LocatedWarmReplica { member: self.member(), replica })
            }
            Request::ApplicationFundingCandidate { name, installation, directory_epoch } => {
                self.inspect_funding_candidate(&name, installation, directory_epoch).await
            }
            Request::OrderApplicationFunding { name, placement, administrator } => {
                self.order_funding_roster(&name, placement, administrator).await
            }
            Request::ApplicationFundingReady { name, installation, directory_epoch } => {
                self.funding_ready(&name, installation, directory_epoch).await
            }
            Request::LocateFundedWriter(request) => self.locate_funded_writer(&request).await,
            Request::CapacityDemand { name, epoch } => {
                let residence = self.holdings.lock().get(&name)
                    .filter(|holding| holding.epoch == epoch && holding.application.placement_capacity.is_some())
                    .map(|holding| holding.application.clone());
                match residence {
                    Some(residence) => {
                        let (memory_bytes, cpu_millis_per_second, replay_bytes) = residence.driver.placement_usage();
                        Ok(Response::CapacityDemand { usage: rtdb_directory::PlacementResources { memory_bytes, cpu_millis_per_second, replay_bytes } })
                    }
                    None => Err(crate::application::not_held()),
                }
            }
            Request::PlacementPressure { measure } => {
                let mut samples = self.placement_pressure.lock();
                let holdings = self.holding_loads(measure.query_cpu);
                Ok(Response::PlacementPressure { sample: samples.observe(holdings, Instant::now(), measure) })
            }
            Request::PlacementCandidates { generation, dimension, limit } => {
                Ok(Response::PlacementCandidates { holdings: self.placement_pressure.lock().candidates(generation, dimension, limit) })
            }
            Request::FlightEndpoint => self.flight_endpoint.clone().map(|address| Response::FlightEndpoint { address })
                .ok_or_else(|| Anomaly::incorrect("rtdb.multi/no-flight-endpoint", "The holder does not have a Flight SQL endpoint")),
            Request::MaintainApplication { name, parked } => self.maintain_application(&name, parked).await,
        };
        result.unwrap_or_else(|error| Response::refused(&error))
    }
}


#[cfg(test)]
mod tests {
    use rtdb_directory::DeploymentRecord;
    use tokio_util::sync::CancellationToken;

    use super::{ActivationWindow, DeploymentTurn, Duration, Instant, NonZeroUsize, Turns, writer_check_due};

    #[test]
    fn the_activation_window_counts_the_last_second_across_clock_boundaries() {
        let mut window = ActivationWindow::default();
        let limit = NonZeroUsize::new(2).unwrap();
        let first = Instant::now();
        assert!(window.admit(first, limit));
        assert!(window.admit(first + Duration::from_millis(600), limit));
        assert!(!window.admit(first + Duration::from_millis(999), limit));
        assert!(window.admit(first + Duration::from_secs(1), limit));
        assert!(!window.admit(first + Duration::from_millis(1599), limit));
        assert!(window.admit(first + Duration::from_millis(1600), limit));
    }

    #[tokio::test]
    async fn a_deployment_turn_survives_while_another_operation_uses_it() {
        let turns = Turns::default();
        let first = DeploymentTurn::new(&turns, "shop");
        let held = first.lock().await;
        let second = DeploymentTurn::new(&turns, "shop");
        assert!(second.gate.as_ref().unwrap().try_lock().is_err());
        drop(held);
        drop(first);
        assert_eq!(turns.lock().len(), 1);
        drop(second.lock().await);
        drop(second);
        assert!(turns.lock().is_empty());
    }

    #[tokio::test]
    async fn writer_check_is_due_on_placement_change_or_lease_deadline_until_cancelled() {
        let (send, mut placement) = tokio::sync::watch::channel(None);
        let long_lease = Duration::from_secs(30);
        let stop = CancellationToken::new();
        let update = async {
            tokio::task::yield_now().await;
            send.send(Some(DeploymentRecord::new("shop", "owner", 0))).unwrap();
        };
        let (due, ()) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(1), writer_check_due(&mut placement, long_lease, &stop)),
            update,
        );
        assert!(due.unwrap());
        drop(send);
        assert!(tokio::time::timeout(Duration::from_millis(1), writer_check_due(&mut placement, long_lease, &stop)).await.is_err());
        assert!(writer_check_due(&mut placement, Duration::ZERO, &stop).await);
        stop.cancel();
        assert!(!writer_check_due(&mut placement, long_lease, &stop).await);
    }

    #[test]
    fn departing_operations_reclaim_their_turn_under_contention() {
        let turns = Turns::default();
        for index in 0..100 {
            let name = format!("deployment-{index}");
            let first = DeploymentTurn::new(&turns, &name);
            let second = DeploymentTurn::new(&turns, &name);
            std::thread::scope(|scope| {
                scope.spawn(move || drop(first));
                scope.spawn(move || drop(second));
            });
            assert!(turns.lock().is_empty());
        }
    }
}
