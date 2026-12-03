//! The node side of `activate` (SPEC §5.1, A5 to A9) and of every way a holding ends: park, planned release, drain,
//! the serving watchdog and the certificate's release standing.
//!
//! Authority is only the log's (R1): the agent claims and releases through the keepers and installs from the newest
//! `Announce`. The table carries hints the agent writes best-effort (route, member) and reads to redirect. No lease,
//! no placer and no directory record decides anything here.
//!
//! Release order (R-BREAK-7, T9): a holding leaves the node's map, then its view closes and its appends stop, and only
//! then is `release` sent. A sent release is irrevocable, so the agent never serves again under that tenure.

mod collect;
mod member;
mod owed;
mod watch;

pub use owed::OwedSink;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rtdb_db::{DisposalProgress, DomainStorage, JobDispatcher, MultiDatabase};
use rtdb_directory::{
    Condition, Domain, DueItem, DueKey, DueKind, Key, NodeId as MemberNode, Pool, Quarantine, Read, RouteItem, RouteState, Table,
    Value, Versioned,
};
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_journal_logkeeper::{
    CellId, Classification, Epoch, HeadLin, JournalError, Keepers, LogHandle, NodeId, Placement, PoolId, Scope as LogScope,
    node_name, parse_node,
};
use rtdb_lineage::Digest;
use rtdb_node::{ApplicationPlacement, Database, MultiServing, Node};
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::application::port::{Activation, Fut, Holding, ReadableFloor, RestorableRange, RestorePoints, Restored};
use crate::application::{RosterWorkers, worker_client_tls};
use crate::candidates::{self, Member, node_ref, now_ms};
use crate::peer::{Dialer, Inc, Verdict, catalog_name, incarnation, parse_inc, stream};

/// The typed install refusal a deterministic fold bug produces on every process (SPEC §5.14). Only it quarantines.
pub const DETERMINISTIC_REFUSAL: &str = "rtdb.fold/install-refused";
/// The install refusal for a record or page format this binary cannot read. Never a poison.
pub const FORMAT_UNSUPPORTED: &str = "rtdb.fold/format-unsupported";

/// How soon a `dispose` item fires again after a pass that could not tell how long collection has left.
const DISPOSE_RETRY: Duration = Duration::from_secs(30);

/// The binary version quarantines are keyed to, and the member item's informational revision.
pub(crate) const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Clone, Debug)]
pub struct AgentOptions {
    /// This node's zone, written to its member and route items.
    pub zone: String,
    /// The record and page formats this binary reads (OD-SP22), advertised on the member item.
    pub formats: Vec<u32>,
    /// Activations in flight on this node at once; admission refuses `Overloaded{WakesInFlight}` above it.
    pub activations_in_flight: usize,
    /// The share of `activations_in_flight` only failovers may use (O5: 20%).
    pub failover_share: f32,
    /// The most databases this node holds; `None` leaves only memory admission.
    pub max_holdings: Option<usize>,
    /// Park a holding nobody has used for this long (the holder idle policy, SPEC §5.6).
    pub park_after: Option<Duration>,
    /// The gray-failure watchdog: a holding that cannot confirm its tenure for this long is released.
    pub w_serve: Duration,
    /// How far ahead a member item's `expires_at` is set; it is refreshed every third of it.
    pub member_ttl: Duration,
    /// Holdings a drain releases per second, most active first.
    pub drain_per_second: u32,
    /// The cap a reader puts on a quarantine's expiry (R-BREAK-5).
    pub quarantine_ttl_max: Duration,
    /// How long a candidate waits to reach a holder before treating it as unreachable (A6).
    pub reach_timeout: Duration,
    /// How often, before jitter, the node considers a collection pass over its storage domain
    /// (`domainStorage.collectionInterval`).
    pub collection_every: Duration,
    /// How often each holding plans and dispatches its compaction jobs (`domainStorage.jobInterval`).
    pub job_every: Duration,
    /// The member item's `cache` and `peer_cache`: this node's disk-cache lifetime and where it serves that cache to
    /// its zone's peers (`process::start_node` fills both).
    pub cache: Option<String>,
    pub peer_cache: Option<String>,
}

impl Default for AgentOptions {
    fn default() -> Self {
        Self {
            zone: "local".into(),
            formats: Vec::new(),
            activations_in_flight: 64,
            failover_share: 0.2,
            max_holdings: None,
            park_after: Some(Duration::from_secs(300)),
            w_serve: Duration::from_secs(10),
            member_ttl: Duration::from_secs(30),
            drain_per_second: 20,
            quarantine_ttl_max: Duration::from_secs(600),
            reach_timeout: Duration::from_millis(500),
            collection_every: Duration::from_secs(600),
            job_every: Duration::from_secs(30),
            cache: None,
            peer_cache: None,
        }
    }
}

/// What the node needs from storage and lifecycle to build and dispose of databases. The lifecycle lane implements it
/// over the storage domain's object store and key service.
#[async_trait::async_trait]
pub trait Residences: Send + Sync {
    /// A database over `inc`'s log as claimed at `epoch`, with its storage domain's objects and keys, not yet installed.
    async fn residence(&self, inc: Inc, log: LogHandle, epoch: Epoch) -> Result<MultiDatabase>;
    /// A database over `inc`'s log that never claims or appends: the drill's scratch install (SPEC §5.11, step 6).
    async fn scratch(&self, inc: Inc) -> Result<MultiDatabase>;
    /// Disposal of an ended incarnation by reachability (SPEC §5.8, step 5). Idempotent.
    async fn dispose(&self, inc: Inc) -> Result<()>;
    /// The storage domain itself: the node collects it and dispatches its holders' jobs over it.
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

/// One incarnation this node holds the `Writer` tenure of and serves.
struct Tenancy {
    epoch: Epoch,
    log: LogHandle,
    serving: Arc<MultiServing>,
    database: Weak<Database>,
    last_used: Instant,
    /// Open splices and calls; a holding in use is never idle.
    in_use: usize,
    /// When the watchdog last confirmed the tenure at the keepers.
    confirmed: Instant,
}

/// Keeps a holding in use while a splice or call runs on it.
pub struct InUse { agent: Weak<Agent>, inc: Inc, epoch: Epoch }

impl Drop for InUse {
    fn drop(&mut self) {
        let Some(agent) = self.agent.upgrade() else { return };
        if let Some(tenancy) = agent.holdings.lock().get_mut(&self.inc).filter(|tenancy| tenancy.epoch == self.epoch) {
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
    table: Arc<dyn Table>,
    keepers: Keepers,
    residences: Arc<dyn Residences>,
    /// The node's one job dispatcher, shared by every holding's job loop: the domain's worker roster, reached with the
    /// node certificate.
    jobs: Arc<JobDispatcher>,
    node: Node,
    reach: Dialer,
    /// The peer address this node advertises on its member item.
    addr: String,
    options: AgentOptions,
    /// The certificate's renewal standing (P6): `Release` releases everything and refuses claims until `Serving`.
    standing: watch::Receiver<Standing>,
    holdings: Mutex<BTreeMap<Inc, Tenancy>>,
    /// Single flight per incarnation: one activation, release or park at a time.
    turns: Mutex<HashMap<Inc, Arc<tokio::sync::Mutex<()>>>>,
    admission: Mutex<Admission>,
    draining: AtomicBool,
    /// Cancelled when the node must exit: drained, certificate expired, or every watchdog fired.
    exit: CancellationToken,
}

impl Agent {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        identity: NodeIdentity, table: Arc<dyn Table>, keepers: Keepers, residences: Arc<dyn Residences>, node: Node,
        addr: String, standing: watch::Receiver<Standing>, options: AgentOptions,
    ) -> Result<Arc<Self>> {
        let reach = Dialer::new(identity.clone(), options.reach_timeout)?;
        let node_id = identity.node().to_string();
        let pool = crate::candidates::own_pool(&identity.scope())?;
        let member = MemberNode::new(node_id.clone());
        let jobs = Arc::new(JobDispatcher::new(
            residences.storage().clone(), RosterWorkers::new(Arc::clone(&table)), worker_client_tls(&identity)?,
        ));
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(), identity, node_id, pool, member, table, keepers, residences, jobs, node, reach, addr, options,
            standing, holdings: Default::default(), turns: Default::default(), admission: Default::default(),
            draining: AtomicBool::new(false), exit: CancellationToken::new(),
        }))
    }

    pub fn node_id(&self) -> &str { &self.node_id }
    pub fn pool(&self) -> &Pool { &self.pool }
    pub fn exit(&self) -> CancellationToken { self.exit.clone() }
    pub fn is_draining(&self) -> bool { self.draining.load(Ordering::Acquire) }
    pub fn residences(&self) -> &Arc<dyn Residences> { &self.residences }

    /// The incarnations this node holds, with their tenure epochs.
    pub fn held(&self) -> BTreeMap<Inc, u64> { self.holdings.lock().iter().map(|(inc, tenancy)| (*inc, tenancy.epoch.0)).collect() }

    /// Runs the node's background duties until cancelled: the member item, the watchdog, idle parking, the
    /// certificate standing, the storage domain's collection and the holdings' owed items.
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) {
        tokio::join!(
            Arc::clone(&self).run_owed(cancellation.clone()),
            Arc::clone(&self).run_member(cancellation.clone()),
            Arc::clone(&self).run_watchdog(cancellation.clone()),
            Arc::clone(&self).run_idle(cancellation.clone()),
            Arc::clone(&self).run_standing(cancellation.clone()),
            Arc::clone(&self).run_collect(cancellation),
        );
    }

    fn turn(&self, inc: Inc) -> Arc<tokio::sync::Mutex<()>> {
        let mut turns = self.turns.lock();
        turns.retain(|_, turn| Arc::strong_count(turn) > 1);
        Arc::clone(turns.entry(inc).or_default())
    }

    /// Marks the holding of `inc` in use for a splice or call, if this node holds it.
    pub fn use_holding(&self, inc: Inc) -> Option<(InUse, u64)> {
        let mut holdings = self.holdings.lock();
        let tenancy = holdings.get_mut(&inc)?;
        tenancy.in_use += 1;
        tenancy.last_used = Instant::now();
        Some((InUse { agent: self.me.clone(), inc, epoch: tenancy.epoch }, tenancy.epoch.0))
    }

    /// `activate(inc)` for the lifecycle (SPEC §5.7 to §5.12): the holding to act through, or where to send the step.
    pub async fn activate(&self, inc: Inc) -> Result<Activation> {
        match self.activate_verdict(inc).await? {
            Verdict::Accept { epoch } => Ok(Activation::Held(Arc::new(Held { agent: self.me.clone(), inc, epoch: Epoch(epoch) }))),
            Verdict::Redirect { to } => Ok(Activation::Redirect(to.map(|to| to.node))),
            Verdict::HolderActive { holder } => Ok(Activation::Redirect(holder.map(|holder| holder.node))),
            Verdict::Overloaded { dim } => Err(match OverloadCause::from_dimension(&dim) {
                Some(cause) => Anomaly::overloaded_with(cause, format!("This node refused the activation: {dim}")),
                None => Anomaly::fault("rtdb.multi/unknown-overload", format!("This node refused the activation on an unknown dimension: {dim}")),
            }),
            Verdict::Gone { .. } => Ok(Activation::Gone),
        }
    }

    /// `activate(inc)` on this node (A5 to A9). The verdict is the preamble answer; `Accept` means this node holds `inc`.
    pub async fn activate_verdict(&self, inc: Inc) -> Result<Verdict> {
        if self.is_draining() || !self.standing.borrow().may_hold() { return Ok(Verdict::Redirect { to: None }); }
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        if let Some(tenancy) = self.holdings.lock().get_mut(&inc) {
            tenancy.last_used = Instant::now();
            return Ok(Verdict::Accept { epoch: tenancy.epoch.0 });
        }
        let log = self.keepers.log(stream(inc));
        // A5: the log's own view of the tenure.
        let head = match log.head_lin().await {
            Ok(head) => head,
            Err(JournalError::NotFound | JournalError::Ended { .. }) => return Ok(Verdict::Gone { rescope: None }),
            Err(error) => return Err(log_error(error)),
        };
        if head.ended { return Ok(Verdict::Gone { rescope: None }); }
        let scope = self.identity.scope();
        if head.writer_scope.cell.as_str() != scope.cell { return Ok(Verdict::Gone { rescope: None }); }
        if head.writer_scope.pool.as_str() != scope.pool {
            return Ok(Verdict::Gone { rescope: Some(head.writer_scope.pool.as_str().to_owned()) });
        }
        let head_epoch = head.epoch.map_or(0, |epoch| epoch.0);
        if let Ok(Some(route)) = self.table.route(&self.pool, incarnation(inc), Read::Consistent).await {
            if route.value.is_forged(head_epoch) {
                self.replace_forged(inc, &route, &head).await;
            } else if route.value.quarantined(ENGINE_VERSION, now_ms(), self.options.quarantine_ttl_max.as_millis() as i64) {
                return Ok(Verdict::Redirect { to: None });
            }
        }
        // A6: classify, redirect, then admit.
        let members = candidates::members(self.table.as_ref(), &self.pool, Read::Eventual).await.unwrap_or_default();
        let me = self.keepers.node().clone();
        let reachable = match &head.holder_node {
            Some(holder) if !head.released && *holder != me => self.reachable(&node_name(holder), &members).await,
            _ => false,
        };
        let observed = head.epoch.unwrap_or(Epoch(0));
        let takeover = match head.classify(observed, &me, |_| reachable) {
            Classification::Gone => return Ok(Verdict::Gone { rescope: None }),
            Classification::Redirect { to } => return Ok(Verdict::Redirect { to: Some(node_ref(&node_name(&to), &members)) }),
            Classification::Wake => Takeover::Wake,
            Classification::Failover => Takeover::Failover,
            // This session holds a tenure it does not serve (an install that failed to release, or a holding the
            // watchdog closed): nothing was served under it since, so release it and claim the next one at once.
            Classification::Serving => {
                log.release(observed, None).await.map_err(log_error)?;
                Takeover::Wake
            }
        };
        let admitted = match self.admit(takeover) {
            Ok(admitted) => admitted,
            Err(cause) => return Ok(Verdict::Overloaded { dim: cause.dimension().into() }),
        };
        // A7: the keepers decide.
        let epoch = Epoch(head_epoch + 1);
        match log.claim_serving(epoch).await {
            Ok(_) => {}
            Err(JournalError::Active { .. }) => {
                let holder = head.holder_node.as_ref().map(|holder| node_ref(&node_name(holder), &members));
                return Ok(Verdict::HolderActive { holder });
            }
            // A competing claim sealed first: the next candidate finds its holder.
            Err(JournalError::Fenced { .. }) => return Ok(Verdict::Redirect { to: None }),
            Err(JournalError::NotFound | JournalError::Ended { .. }) => return Ok(Verdict::Gone { rescope: None }),
            Err(JournalError::Unauthorized) => return Ok(Verdict::Gone { rescope: None }),
            Err(error) => {
                // An ambiguous claim may have taken effect. Nothing was served under it, so releasing is safe and
                // spares the next candidate `q_W`.
                let _ = log.release(epoch, None).await;
                return Err(log_error(error));
            }
        }
        tracing::debug!(target: "rtdb_multi::activate", %inc, epoch = epoch.0, ?takeover, "Claimed the writer tenure");
        // A8: install from the newest Announce and catch up.
        if let Err(error) = self.install(inc, log.clone(), epoch).await {
            if error.code == DETERMINISTIC_REFUSAL {
                self.quarantine(inc, epoch, &head).await;
            }
            // Nothing served under this tenure, so releasing it at once lets the next candidate claim without `q_W`.
            if let Err(released) = log.release(epoch, None).await {
                tracing::warn!(%inc, error = ?released, "Could not release a tenure that failed to install");
            }
            if error.code == FORMAT_UNSUPPORTED { return Ok(Verdict::Redirect { to: None }); }
            return Err(error);
        }
        drop(admitted);
        // A9: best effort; a failure is retried in the background and otherwise ignored.
        self.advertise(inc, epoch, RouteState::Awake, self.member.clone(), self.options.zone.clone());
        Ok(Verdict::Accept { epoch: epoch.0 })
    }

    /// Node admission after classification, with a reserved failover share (SPEC §4.5, O5).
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

    async fn install(&self, inc: Inc, log: LogHandle, epoch: Epoch) -> Result<()> {
        let permit = self.node.try_reserve_placed_open()?.ok_or_else(|| {
            Anomaly::overloaded_with(OverloadCause::AwakeState, "The node has no free database open slot")
        })?;
        let mut database = self.residences.residence(inc, log.clone(), epoch).await?;
        // Fork children open like any database: their residence appended `Forked`, and the catalog
        // re-incarnates the parent's pages under the child (SPEC §5.7).
        database.open_from_root().await?;
        // Readers of this holding register their roots in the domain's ledger, so collection keeps what they read.
        let leases = Arc::new(rtdb_node::DomainRootLeases::new(Arc::new(self.residences.storage().clone()), inc.0));
        let serving = Arc::new(MultiServing::new(database, Arc::clone(self.node.memory()), self.residences.storage().buffers()).with_root_leases(leases));
        let placement = ApplicationPlacement { installation: inc.0, directory_epoch: epoch.0 };
        let attached = self.node.attach_multi(catalog_name(inc), Arc::clone(&serving), placement, permit).await?;
        self.run_jobs(inc, &serving).await;
        let now = Instant::now();
        self.holdings.lock().insert(inc, Tenancy {
            epoch, log, serving, database: Arc::downgrade(&attached), last_used: now, in_use: 0, confirmed: now,
        });
        // A wake may be for what the database owes (`owed`): `open_from_root` finishes a pending erasure but runs no
        // reclaim pass, so one runs now, off the activation's path, and the owed items are settled after it.
        if let Some(agent) = self.me.upgrade() {
            tokio::spawn(async move {
                if let Err(error) = agent.tend(inc, true).await {
                    tracing::warn!(%inc, code = %error.code, "Could not settle what the woken holding owes; the next pass retries");
                }
            });
        }
        Ok(())
    }

    /// Starts the holding's job loop on the node's dispatcher, every `job_every`. Compaction is not on the install's
    /// path: a loop that does not start is logged and the holding serves without it.
    async fn run_jobs(&self, inc: Inc, serving: &MultiServing) {
        if let Err(error) = serving.run_jobs(Arc::clone(&self.jobs), self.options.job_every).await {
            tracing::warn!(%inc, code = %error.code, "The holding's job loop did not start; it serves without compaction");
        }
    }

    /// Stops the holding's job loop and its write pipeline before its tenure ends without a park. A failure is logged:
    /// the view is already closed, and the release must still be sent.
    async fn shutdown_writer(&self, inc: Inc, serving: &MultiServing) {
        if let Err(error) = serving.shutdown_writer().await {
            tracing::warn!(%inc, code = %error.code, "The writer did not shut down cleanly; releasing anyway");
        }
    }

    /// A9 and park step 3: `put_if(route#, epoch ≥ stored)`, retried in the background and otherwise ignored.
    fn advertise(&self, inc: Inc, epoch: Epoch, state: RouteState, node: MemberNode, zone: String) {
        let item = RouteItem { epoch: epoch.0, node, zone, state, quarantine: None };
        let (table, pool) = (Arc::clone(&self.table), self.pool.clone());
        tokio::spawn(async move {
            for attempt in 0..5u32 {
                match table.advertise_route(&pool, incarnation(inc), item.clone()).await {
                    Ok(_) => return,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100 << attempt)).await,
                }
            }
        });
    }

    /// R-BREAK-5: a route item whose epoch is above the log's is forged; replace exactly the version observed.
    async fn replace_forged(&self, inc: Inc, observed: &Versioned<RouteItem>, head: &HeadLin) {
        let corrected = RouteItem {
            epoch: head.epoch.map_or(0, |epoch| epoch.0),
            node: head.holder_node.as_ref().map_or_else(|| observed.value.node.clone(), |holder| MemberNode::new(node_name(holder))),
            zone: String::new(),
            state: if head.released { RouteState::Parked } else { RouteState::Awake },
            quarantine: None,
        };
        if let Err(error) = self.table.replace_route(&self.pool, incarnation(inc), observed.version, corrected).await {
            tracing::warn!(code = %error.code, "Could not replace a forged route item");
        }
    }

    /// The claimer holds the newest epoch, so its quarantine passes the route's epoch condition (SPEC §5.14).
    async fn quarantine(&self, inc: Inc, epoch: Epoch, head: &HeadLin) {
        let item = RouteItem {
            epoch: epoch.0, node: self.member.clone(), zone: self.options.zone.clone(), state: RouteState::Parked,
            quarantine: Some(Quarantine {
                position: head.head.0, record: [0; 32], binary: ENGINE_VERSION.into(),
                expires_at: now_ms() + self.options.quarantine_ttl_max.as_millis() as i64,
            }),
        };
        if let Err(error) = self.table.advertise_route(&self.pool, incarnation(inc), item).await {
            tracing::warn!(code = %error.code, "Could not record a poison quarantine");
        }
    }

    /// Whether this node can reach `holder` now (A6). A node that is not a member of the pool is unreachable.
    async fn reachable(&self, holder: &str, members: &[Member]) -> bool {
        let Some(member) = members.iter().find(|member| member.node.as_str() == holder) else { return false };
        self.reach.dial(&member.item.addr).await.is_ok_and(|(_, peer)| peer.node.to_string() == holder)
    }

    /// A planned move (SPEC §5.5): route naming `to`, close the view and stop appends, then `release(to)`.
    /// If this node does not hold `inc`, nothing happens: a move never turns into a takeover.
    pub async fn release(&self, inc: Inc, to: Option<String>) -> Result<()> {
        let to = match to {
            Some(to) => Some(parse_node(&to).ok_or_else(|| {
                Anomaly::incorrect("rtdb.multi/release-to", format!("{to} is not a node id"))
            })?),
            None => None,
        };
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        let Some(tenancy) = self.holdings.lock().remove(&inc) else { return Ok(()) };
        if let Some(to) = &to {
            self.advertise(inc, tenancy.epoch, RouteState::Awake, MemberNode::new(node_name(to)), String::new());
        }
        self.end_tenancy(inc, tenancy, to, false).await
    }

    /// Park (SPEC §5.6): flush to an image-complete root, arm what the parked database owes, route `Parked`, close the
    /// view, `release(None)`, drop caches. A failed flush or arm keeps the holding serving, and so does an ancestor's
    /// erasure notice its newest registered root has not applied.
    pub async fn park(&self, inc: Inc) -> Result<()> {
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        let Some((serving, epoch)) = self.holdings.lock().get(&inc).filter(|tenancy| tenancy.in_use == 0)
            .map(|tenancy| (Arc::clone(&tenancy.serving), tenancy.epoch)) else { return Ok(()) };
        // `MultiServing::park` stops the holding's job loop first, then parks between ordered writes.
        let parked = match serving.park().await {
            Ok(parked) => parked,
            Err(error) => {
                // The holding keeps serving, so its compaction resumes.
                self.run_jobs(inc, &serving).await;
                return Err(error);
            }
        };
        // A holding woken for an ancestor's notice parks only once a registered root shows it applied: the park's flush
        // registers the root after the reclaim pass that applied it, so the next idle pass parks.
        if self.owes_notices(inc, &serving).await {
            self.run_jobs(inc, &serving).await;
            return Ok(());
        }
        // Each obligation becomes a due item before the tenure goes; without them the parked database would miss its
        // erasure deadline. An arm that fails keeps the holding serving.
        // The writes carry the parked fold's position. A commit-time arm of a commit after that fold (a `tend`'s reclaim
        // pass commits outside the turn) has a higher one, so its set stands whichever lands last. One at the same
        // position cannot displace these: exact beats cover at an equal position, so no deadline fires late.
        if let Err(error) = self.arm_owed(inc, &self.pool, &parked.obligations, false).await {
            self.run_jobs(inc, &serving).await;
            return Err(error);
        }
        drop(serving);
        tracing::debug!(target: "rtdb_multi::park", %inc, epoch = epoch.0, "Parked");
        let Some(tenancy) = self.holdings.lock().remove(&inc) else { return Ok(()) };
        self.advertise(inc, epoch, RouteState::Parked, self.member.clone(), self.options.zone.clone());
        self.end_tenancy(inc, tenancy, None, true).await
    }

    /// Ends a holding already removed from the map: close the view and stop appends, then send the irrevocable release.
    /// A holding that did not park shuts its writer down (job loop and write pipeline), then arms what it owes (`owed`;
    /// a park armed them already), before the release. When an arm fails nothing is released: the tenure fails over
    /// after `q_W`, and the items this holder armed while serving stand.
    async fn end_tenancy(&self, inc: Inc, tenancy: Tenancy, to: Option<NodeId>, parked: bool) -> Result<()> {
        // A commit-time arm starting after the removal finds the holding gone and writes nothing; `shutdown_writer` waits
        // out an in-flight one, and the fold below is at least as new as its set, so the arm below writes last or wins.
        let Tenancy { epoch, log, serving, .. } = tenancy;
        self.close_view(inc).await;
        if !parked {
            self.shutdown_writer(inc, &serving).await;
            let owed = self.owed_at_end(inc, &serving, &log).await;
            let arm = match owed {
                Ok(owed) => self.arm_owed(inc, &self.pool, &owed, false).await,
                Err(error) => Err(error),
            };
            if let Err(error) = arm {
                tracing::error!(%inc, code = %error.code, "Could not arm what the database owes; not releasing, so its tenure fails over after q_W");
                return Err(error);
            }
        }
        drop(serving);
        log.release(epoch, to).await.map_err(log_error)
    }

    /// Closes the Λ view: the node stops answering for `inc` and its write pipeline stops before anything is released.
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

    /// Removes the holding of `inc` at `epoch` from the map, closes its view and stops its writer.
    async fn take(&self, inc: Inc, epoch: Epoch) -> Result<(LogHandle, Arc<MultiServing>)> {
        let tenancy = {
            let mut holdings = self.holdings.lock();
            match holdings.get(&inc) {
                Some(tenancy) if tenancy.epoch == epoch => holdings.remove(&inc),
                _ => None,
            }
        }.ok_or_else(not_held)?;
        let Tenancy { log, serving, .. } = tenancy;
        self.close_view(inc).await;
        self.shutdown_writer(inc, &serving).await;
        Ok((log, serving))
    }

    /// SPEC §5.8 step 2: close the view, stop appends, then `end(dispose = true)` at the head.
    async fn end_log(&self, inc: Inc, epoch: Epoch) -> Result<()> {
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        // An ended log is disposed of: its keys go with its files (`dispose`), so nothing owed is armed.
        let (log, ..) = self.take(inc, epoch).await?;
        let mut size = log.head_lin().await.map_err(log_error)?.head;
        for _ in 0..3 {
            match log.end(epoch, size, true).await {
                Ok(()) | Err(JournalError::Ended { .. }) => return Ok(()),
                Err(JournalError::Conflict { head }) => size = head,
                Err(error) => return Err(log_error(error)),
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/end", "The log's head kept moving after the view closed"))
    }

    /// SPEC §5.12 step 2: under this tenure, continue the log in `{cell, pool}`, then release to nobody so a node of
    /// the new pool claims at once. The new writer scope excludes this node, so the view closes first.
    async fn extend_log(&self, inc: Inc, epoch: Epoch, cell: &str, pool: &str) -> Result<()> {
        let invalid = || Anomaly::incorrect("rtdb.multi/extend", "Invalid cell or pool name");
        let scope = LogScope {
            cell: CellId::new(cell.to_owned()).ok_or_else(invalid)?,
            pool: PoolId::new(pool.to_owned()).ok_or_else(invalid)?,
        };
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        let (log, serving) = self.take(inc, epoch).await?;
        let owed = self.owed_at_end(inc, &serving, &log).await;
        drop(serving);
        let placement = Placement { journal: self.keepers.journal(), writer_scope: scope.clone(), reader_scope: scope };
        let extended = log.extend(epoch, placement).await.map_err(log_error);
        // What the database owes wakes it where its log now admits a writer: the new pool once extended, else this one.
        let woken = if extended.is_ok() { Pool::new(pool) } else { self.pool.clone() };
        let arm = match owed {
            Ok(owed) => self.arm_owed(inc, &woken, &owed, false).await,
            Err(error) => Err(error),
        };
        if let Err(error) = arm {
            tracing::error!(%inc, code = %error.code, "Could not arm what the moved database owes; not releasing, so its tenure fails over after q_W");
            return extended.and(Err(error));
        }
        // Released either way: nothing serves under this tenure again, and a retry claims without waiting `q_W`.
        let released = log.release(epoch, None).await.map_err(log_error);
        extended.and(released)
    }

    /// SPEC §5.9, in place: under this tenure, restore `inc` on its own journal, with its own keys, as of `as_of`
    /// (UTC microseconds), then release to nobody so the next activation installs the restored head. The holder seals
    /// its tenure first: the view closes and the writer stops, so no write lands between the seal and `Restored`. A
    /// repeat whose head's last `Restored` is already at `as_of` answers that record and leaves the holding serving.
    async fn restore_log(&self, inc: Inc, epoch: Epoch, as_of: i64, keep_undone: bool) -> Result<Restored> {
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        {
            let serving = self.serving(inc, epoch)?;
            let database = serving.database();
            let database = database.lock().await;
            if let Some(done) = last_restored(&database).filter(|done| done.cap == as_of) {
                return Ok(done);
            }
        }
        let (log, serving) = self.take(inc, epoch).await?;
        let restored = {
            let database = serving.database();
            let mut database = database.lock().await;
            restore_to(&mut database, as_of, keep_undone).await
        };
        // What the database owes is read after the restore, from the head the next holder installs.
        let owed = self.owed_at_end(inc, &serving, &log).await;
        drop(serving);
        let arm = match owed {
            Ok(owed) => self.arm_owed(inc, &self.pool, &owed, false).await,
            Err(error) => Err(error),
        };
        if let Err(error) = arm {
            tracing::error!(%inc, code = %error.code, "Could not arm what the restored database owes; not releasing, so its tenure fails over after q_W");
            return restored.and(Err(error));
        }
        // Released either way: nothing serves under this tenure again, and a retry claims without waiting `q_W`.
        let released = log.release(epoch, None).await.map_err(log_error);
        let restored = restored?;
        released.map(|()| restored)
    }

    /// The database a holding serves, for steps that act on it under the holding's tenure.
    fn serving(&self, inc: Inc, epoch: Epoch) -> Result<Arc<MultiServing>> {
        self.holdings.lock().get(&inc).filter(|tenancy| tenancy.epoch == epoch)
            .map(|tenancy| Arc::clone(&tenancy.serving)).ok_or_else(not_held)
    }

    /// Drain (SPEC §5.5, OD-SP12): member `Draining`, release each holding to its `rank` successor at a local rate,
    /// most active first, then delete the member item. Holdings left at the stop timeout fail over after `q_W`.
    pub async fn drain(&self) -> Result<()> {
        self.draining.store(true, Ordering::Release);
        if let Err(error) = self.table.advertise_member(&self.pool, &self.member, self.member_item()).await {
            tracing::warn!(code = %error.code, "Could not mark the member draining; releasing anyway");
        }
        self.release_all().await;
        if let Err(error) = self.table.withdraw_member(&self.pool, &self.member).await {
            tracing::warn!(code = %error.code, "Could not delete the member item; it expires on its own");
        }
        self.exit.cancel();
        Ok(())
    }

    /// Releases every holding to its `rank` successor, most active first, at the drain rate.
    async fn release_all(&self) {
        let members = candidates::members(self.table.as_ref(), &self.pool, Read::Eventual).await.unwrap_or_default();
        let mut order: Vec<(Inc, usize, Instant)> = self.holdings.lock().iter()
            .map(|(inc, tenancy)| (*inc, tenancy.in_use, tenancy.last_used)).collect();
        order.sort_by(|left, right| right.1.cmp(&left.1).then(right.2.cmp(&left.2)));
        let pace = Duration::from_secs(1) / self.options.drain_per_second.max(1);
        let now = now_ms();
        for (inc, ..) in order {
            let to = candidates::successor(inc, &self.node_id, &members, now);
            if let Err(error) = self.release(inc, to).await {
                tracing::warn!(%inc, code = %error.code, "A release failed; the holding fails over after q_W");
            }
            tokio::time::sleep(pace).await;
        }
    }

    /// Disposal of an ended incarnation, requested by the deadlines class when its `dispose` item fires (SPEC §5.8,
    /// steps 5 to 7). Any node of the pool runs it; none needs to hold `inc`.
    ///
    /// - Step 5: `DomainStorage::dispose` tombstones `inc`'s roots and removes what nothing reaches. Idempotent.
    /// - Steps 6 and 7: `DomainStorage::collect_disposed` collects `inc` alone. Storage keeps a disposed incarnation's
    ///   files for the grace after its roots were tombstoned, so until it answers `Gone` the `dispose` item is re-armed
    ///   at the `until` it names (about one collection grace). `Gone` means storage has already deleted `inc`'s
    ///   registry, prefixes, ledgers and unit keys, so step 7 only clears the `dispose` item; the name went `Dropped`
    ///   (or `Live(successor)`) when the item was armed. A domain-wide `collect` may finish the sweep first; a later
    ///   `collect_disposed` then finds nothing left and answers `Gone`.
    /// - `rtdb/not-disposed` (the disposal tombstone is not written yet) and any other failure re-arm the item
    ///   `DISPOSE_RETRY` ahead, so the deadlines class does not fire it every pass.
    ///
    /// The item's version is read before storage is asked, and every write is conditioned on it, so a `dispose` item
    /// armed again meanwhile (a child's detach repeats step 6) is never cleared or moved by a stale pass.
    pub async fn dispose(&self, inc: Inc) -> Result<()> {
        let (key, due) = self.due_item(inc, DueKind::Dispose).await?;
        let progress = match self.residences.dispose(inc).await {
            Ok(()) => self.residences.storage().collect_disposed(inc.0).await,
            Err(error) => Err(error),
        };
        self.settle(inc, key, due, progress).await
    }

    /// A `destroy` item of `inc` fired (SPEC P5, §5.8 step 5: the destroy delay of a key generation no reachable file
    /// is wrapped under). It never disposes anything: it only asks storage how far collecting `inc` has got.
    ///
    /// Storage owns key destruction. A live incarnation's retired generations are destroyed by its holder once the
    /// retired-generation grace has passed (`destroy_retired_generation`), and a disposed incarnation's unit keys go in
    /// the same sweep as its files, which `collect_disposed` answers `Gone` for. So the item completes with that sweep:
    /// `Gone` clears it and `Remaining{until}` re-arms it at `until`. `rtdb/not-disposed` clears it too: `inc` is then
    /// not disposed, its holder's grace destroys its generations, and should it be disposed later, its `dispose`
    /// item's `Gone` covers its keys.
    pub async fn destroy(&self, inc: Inc) -> Result<()> {
        let (key, due) = self.due_item(inc, DueKind::Destroy).await?;
        let progress = match self.residences.storage().collect_disposed(inc.0).await {
            Err(error) if error.code == "rtdb/not-disposed" => Ok(DisposalProgress::Gone),
            progress => progress,
        };
        self.settle(inc, key, due, progress).await
    }

    /// `inc`'s `kind` item in this node's storage domain, read consistently with its version.
    async fn due_item(&self, inc: Inc, kind: DueKind) -> Result<(DueKey, Option<Versioned<DueItem>>)> {
        let domain = Domain::new(self.residences.storage().domain().as_str());
        let key = DueKey::new(domain, incarnation(inc), kind);
        let due = self.table.due(&key, Read::Consistent).await?;
        Ok((key, due))
    }

    /// Clears the item `due` read at `key` once `progress` is `Gone`; otherwise re-arms it at `until`, or
    /// `DISPOSE_RETRY` ahead after `rtdb/not-disposed` or a failure. Each write is conditioned on the version read.
    async fn settle(&self, inc: Inc, key: DueKey, due: Option<Versioned<DueItem>>, progress: Result<DisposalProgress>) -> Result<()> {
        let retry_at = now_ms() + DISPOSE_RETRY.as_millis() as i64;
        let (due_at, outcome) = match progress {
            Ok(DisposalProgress::Gone) => {
                if let Some(due) = due {
                    self.table.delete_if(&Key::due(key.clone()), Condition::Version(due.version)).await?;
                }
                tracing::info!(%inc, kind = key.kind.as_str(), "Collection of a disposed incarnation is complete");
                return Ok(());
            }
            // `until` is in microseconds; due items are in milliseconds.
            Ok(DisposalProgress::Remaining { until }) => (until.0.div_euclid(1_000).max(now_ms() + 1_000), Ok(())),
            Err(error) if error.code == "rtdb/not-disposed" => (retry_at, Ok(())),
            Err(error) => (retry_at, Err(error)),
        };
        if let Some(due) = due {
            let item = DueItem { obligation: due.value.obligation, due_at };
            self.table.put_if(&Key::due(key), Condition::Version(due.version), Value::Due(item)).await?;
        }
        outcome
    }

    /// Confirms at the keepers that this node still holds the tenure it serves `database` under (linearizable reads).
    async fn confirm_holding(&self, name: &str) -> Result<()> {
        let inc = parse_inc(name).map_err(|_| not_held())?;
        let (log, epoch) = self.holdings.lock().get(&inc).map(|tenancy| (tenancy.log.clone(), tenancy.epoch)).ok_or_else(not_held)?;
        let head = log.head_lin().await.map_err(log_error)?;
        if !head.holds(epoch) || head.released { return Err(not_held()); }
        Ok(())
    }
}

/// A holding as the lifecycle acts through it. Every act checks that this node still holds `inc` at `epoch`, and the
/// keepers refuse an act under a fenced tenure.
struct Held { agent: Weak<Agent>, inc: Inc, epoch: Epoch }

impl Held {
    fn agent(&self) -> Result<Arc<Agent>> { self.agent.upgrade().ok_or_else(not_held) }
}

impl Holding for Held {
    fn retained_root(&self, at: Option<u64>) -> Fut<'_, (u64, Digest)> {
        Box::pin(async move {
            let serving = self.agent()?.serving(self.inc, self.epoch)?;
            let database = serving.database();
            let mut database = database.lock().await;
            database.retained_root(at).await
        })
    }

    fn fork_point(&self, as_of: i64) -> Fut<'_, (u64, Digest, Option<i64>)> {
        Box::pin(async move {
            let serving = self.agent()?.serving(self.inc, self.epoch)?;
            let database = serving.database();
            let mut database = database.lock().await;
            let point = database.fork_point(rtdb_types::Timestamp(as_of)).await?;
            Ok((point.at, point.root, point.cap.map(|cap| cap.0)))
        })
    }

    fn fork(&self, child: Inc, at: u64) -> Fut<'_, (u64, Digest)> {
        Box::pin(async move {
            let serving = self.agent()?.serving(self.inc, self.epoch)?;
            let database = serving.database();
            let mut database = database.lock().await;
            database.fork(child, at).await
        })
    }

    fn end(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.agent()?.end_log(self.inc, self.epoch).await })
    }

    fn extend(&self, cell: &str, pool: &str) -> Fut<'_, ()> {
        let (cell, pool) = (cell.to_owned(), pool.to_owned());
        Box::pin(async move { self.agent()?.extend_log(self.inc, self.epoch, &cell, &pool).await })
    }

    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        Box::pin(async move {
            let serving = self.agent()?.serving(self.inc, self.epoch)?;
            let database = serving.database();
            let mut database = database.lock().await;
            if database.history_window() == window { return Ok(()); }
            database.set_history_window(window).await
        })
    }

    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        Box::pin(async move {
            let serving = self.agent()?.serving(self.inc, self.epoch)?;
            let database = serving.database();
            let database = database.lock().await;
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
            let serving = self.agent()?.serving(self.inc, self.epoch)?;
            let database = serving.database();
            let mut database = database.lock().await;
            let (at, _) = database.retained_root(Some(cut)).await?;
            let basis = rtdb_types::rtdb_v1::Basis::new(database.incarnation(), at);
            Ok(database.basis_time(basis).await?.0)
        })
    }

    fn restore_to(&self, as_of_micros: i64, keep_undone: bool) -> Fut<'_, Restored> {
        Box::pin(async move { self.agent()?.restore_log(self.inc, self.epoch, as_of_micros, keep_undone).await })
    }
}

// TODO(storage round 32): confirm signature. These two functions are the only calls into storage's in-place restore,
// so adopting the landed API is a change here alone. Expected shape:
// - `MultiDatabase::restore_to(&mut self, as_of: Timestamp, keep_undone: bool) -> Result<rtdb_db::Restored>`, with
//   `Restored { cap: Timestamp, at: u64, root: Digest, kept: Option<Uuid> }`. It appends `Restored{cap, at, root}`
//   under the current tenure, with the masking bit set (CONTRACT §5a: it changes answers at older cuts), on the same
//   journal and keys. With `keep_undone` it first forks the pre-restore head into the incarnation `kept`. If storage
//   fences the tenure itself, the agent's `take` before it stays as the view close; if it does not, the seal is the
//   agent's `take`, which closes the view and stops the writer.
// - `MultiDatabase::last_restored(&self) -> Option<rtdb_db::Restored>`: the head's last `Restored`, from its fold.

/// Storage's in-place restore of the holding's database as of `as_of` (UTC microseconds).
async fn restore_to(database: &mut MultiDatabase, as_of: i64, keep_undone: bool) -> Result<Restored> {
    let restored = database.restore_to(rtdb_types::Timestamp(as_of), keep_undone).await?;
    Ok(restored_answer(&restored))
}

/// The head's last `Restored`, if any: a repeat at the same time is done.
fn last_restored(database: &MultiDatabase) -> Option<Restored> {
    database.last_restored().as_ref().map(restored_answer)
}

fn restored_answer(restored: &rtdb_db::Restored) -> Restored {
    Restored { cap: restored.cap.0, at: restored.at, root: restored.root, kept: restored.kept.map(Inc) }
}

#[async_trait::async_trait]
impl rtdb_node::ReadFence for Agent {
    async fn confirm(&self, database: &str) -> Result<()> { self.confirm_holding(database).await }

    fn hold_active_call(&self, database: &Database) -> Option<Box<dyn Send + Sync>> {
        let inc = parse_inc(database.name()).ok()?;
        let held = self.holdings.lock().get(&inc).is_some_and(|tenancy| std::ptr::eq(tenancy.database.as_ptr(), database));
        if !held { return None; }
        self.use_holding(inc).map(|(in_use, _)| Box::new(in_use) as Box<dyn Send + Sync>)
    }
}

pub(crate) fn log_error(error: JournalError) -> Anomaly {
    let category = match error {
        JournalError::Unauthorized => AnomalyCategory::Forbidden,
        JournalError::NotFound | JournalError::Ended { .. } => AnomalyCategory::NotFound,
        _ => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log", format!("{error:?}"))
}

pub(crate) fn not_held() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, "This node does not hold the database")
}
