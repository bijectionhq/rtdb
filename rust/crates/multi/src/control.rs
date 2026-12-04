//! `rtdb-multi control`: the cell's control process (the cell's control pool, IDEAL draft 4 §7, SPEC r4 §3.3 and §5).
//!
//! It serves the operator's admin API and is the only writer of `route/<cell>/` ([`Control`]). It writes no head and
//! no name: IAM lets only a pool's nodes do that, so every lifecycle event runs on a node of the database's pool as a
//! [`CellLifecycle`] act ([`Act`], answered by `relay::NodeHandler`). The control process picks that node with the
//! edge's bounded `rank` over `member/<pool>/`, and follows a `Redirect` to the writer the head names, so a stale ring
//! costs a hop, never safety (T9). Every act is idempotent, so a request that fails part-way is finished by sending it
//! again.
//!
//! | Request | Route | Acts |
//! | --- | --- | --- |
//! | `create` | create-only `route → pool, tier` first | `Create{window_secs}` in the pool |
//! | `drop` | unchanged; the name answers `Dropped` | `Drop` |
//! | `fork` | `route child → parent's pool, tier` | `Fork{window_secs}` on the parent's writer |
//! | `restore` | with `keep_undone`, `route keep → pool, name's tier` | `Restore{keep_as}` on the writer |
//! | `move` | `route A → B` after `B` binds | `MoveOut` in A, `AdoptMoved` in B, then `MarkMoved` in A |
//! | `declare_loss` | unchanged | `DeclareLost`, with the operator's termination evidence |
//! | `route` | `route → pool`, once `pool` binds the name | none |
//! | `set_history_window` | unchanged; read for its tier's cap | `SetHistoryWindow` on the writer (O7) |
//! | `restore_points` | unchanged | `RestorePoints` on the writer (O7) |
//! | `set_tier` | `tier` rewritten by CAS | downgrade: `RestorePoints`, then `SetHistoryWindow(cap)` if wider |
//!
//! The tier (O7, [`Tier`]) lives on the route: `free` caps the history window at 1 day and defaults it to 1 day,
//! `standard` caps it at 35 days and defaults it to 7. The control process checks a window against the route's tier,
//! and the node that applies it checks again from the route, refusing `rtdb.multi/history-window` past the cap.
//!
//! It also serves the adapter's lifecycle actions (`lifecycle_api`): `peer::Request::Lifecycle` from the node whose
//! Flight server authenticated the client, each under its retry key per principal, over the same acts. Every database
//! a create, fork, kept fork or declared loss makes is recorded in `named/<cell>/<db>`, through which the adapter's
//! database ids resolve to names.
//!
//! It replaces the RT reconciler and the intent-state lifecycle: there are no intents to resume, because each act's
//! timers (`cell::timers`) finish or undo what a crashed act left, in the pool, without this process.

use std::sync::Arc;
use std::time::Duration;

use rtdb_store::directory::{Cell, Db, Domain, Pool, Registers};
use rtdb_identity::Clock as _;
use rtdb_store::directory::registers::name::NameRecord;
use rtdb_store::directory::registers::route::Tier;
use rtdb_identity::{Certified, NodeIdentity};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use rtdb_cell::edge::{Control, Edge, PoolSide, WindowSide};
use rtdb_cell::decide::{Outcome, check_window};
use rtdb_cell::rank::{self, Candidate, K};
use rtdb_cell::seam::Fut;
use rtdb_cell::admin::{Reply, Request};
use rtdb_cell::wire::{Act, Acted};
use crate::lifecycle_api::{self, Acts, LifecycleApi, LifecycleOptions};
use rtdb_cell::peer::{self, Answer, Dialer, Handler, NodeRef, Transport};
use logkeeper_contract::KeyDigest;

/// How many redirects one act follows before it gives up and the operator retries.
const HOPS: usize = 4;
/// How many ranked candidates one act tries when they refuse or are unreachable.
const CANDIDATES: usize = 3;
/// How long the control process caches routes and rings.
const EDGE_TTL: Duration = Duration::from_secs(5);
/// How long one act may take on a node: a fork or a move flushes first.
pub const ACT_TIMEOUT: Duration = Duration::from_secs(120);

/// The control process: routes, and acts sent to the pools' nodes.
pub struct ControlPlane {
    clock: &'static dyn rtdb_types::HostClock,
    control: Control,
    edge: Edge,
    dialer: Dialer,
}

impl ControlPlane {
    /// `dialer` presents the process's control pool certificate; nodes refuse an act from any other pool.
    pub fn new(registers: Registers, cell: Cell, dialer: Dialer, clock: &'static dyn rtdb_types::HostClock) -> Arc<Self> {
        Arc::new(Self {
            control: Control { registers: registers.clone(), cell: cell.clone() },
            edge: Edge::new(registers, cell, EDGE_TTL, None, clock),
            clock,
            dialer,
        })
    }

    fn registers(&self) -> &Registers { &self.control.registers }

    /// Answers one admin request.
    pub async fn handle(&self, request: Request) -> Result<Reply> {
        match request {
            Request::Create { name, pool, tier, window_secs } => {
                peer::data_pool(pool.as_str())?;
                rtdb_types::lineage::validate_deployment_name(&name)?;
                let tier = tier.unwrap_or_default();
                asked_window(tier, window_secs)?;
                self.control.route_new(&name, &pool, tier).await?;
                let reply = self.created(&name, self.act(&pool, None, &Act::Create { name: name.clone(), window_secs, db: None, source: None, claimed: false }).await?)?;
                self.name_born(&pool, &reply).await;
                Ok(reply)
            }
            Request::Drop { name } => {
                let pool = self.edge.route(&name).await?;
                if let Some(db) = self.bound(&pool, &name).await?
                    && self.registers().quarantines().quarantine(&self.control.cell, db).await?.is_some_and(|record| record.active())
                {
                    let acted = self.act(&pool, Some(db), &Act::DropQuarantined { name, db }).await?;
                    return match acted.outcome.outcome()? {
                        Outcome::Done | Outcome::Gone => Ok(Reply::Done),
                        other => Err(unexpected(&other)),
                    };
                }
                match lifecycle_api::drop_named(self.registers(), self, &pool, &name).await? {
                    Outcome::Done | Outcome::Gone => Ok(Reply::Done),
                    other => Err(unexpected(&other)),
                }
            }
            Request::Fork { parent, child, as_of_micros, tier, window_secs } => {
                rtdb_types::lineage::validate_deployment_name(&child)?;
                let route = self.control.route_record(&parent).await?.value;
                let tier = tier.unwrap_or(route.tier);
                asked_window(tier, window_secs)?;
                let pool = route.pool;
                let db = self.bound(&pool, &parent).await?;
                self.control.route_new(&child, &pool, tier).await?;
                let act = Act::Fork { parent, child: child.clone(), as_of_micros, window_secs, at_position: None, db: None };
                let reply = self.created(&child, self.act(&pool, db, &act).await?)?;
                self.name_born(&pool, &reply).await;
                Ok(reply)
            }
            Request::Restore { name, as_of_micros, keep_undone } => {
                let pool = self.edge.route(&name).await?;
                let db = self.bound(&pool, &name).await?;
                let resolved = self.act(&pool, db, &Act::ResolveRestoreTime { name: name.clone(), as_of_micros }).await?;
                match resolved.outcome.outcome()? {
                    Outcome::Done => {}
                    Outcome::Gone => return Ok(Reply::Gone),
                    other => return Err(unexpected(&other)),
                }
                let (scope, to) = resolved.scope.zip(resolved.restore_to)
                    .ok_or_else(|| Anomaly::fault("rtdb.multi/restore-cut", "The requested time resolved to no cut"))?;
                if db != Some(scope.r#ref.database_id) { return Ok(Reply::Gone); }
                if let Some(keep) = &keep_undone {
                    rtdb_types::lineage::validate_deployment_name(keep)?;
                    let tier = self.control.route_record(&name).await?.value.tier;
                    self.control.route_new(keep, &pool, tier).await?;
                }
                let acted = self.act(&pool, db, &Act::Restore { name: name.clone(), scope: scope.r#ref, to, retry_digest: None, keep_as: keep_undone.clone(), kept: None }).await?;
                if let (Some(keep), Some(kept)) = (&keep_undone, acted.kept) {
                    self.record_birth(&pool, kept, keep).await;
                }
                match acted.outcome.outcome()? {
                    Outcome::Done => Ok(Reply::Restored {
                        name, kept: acted.kept,
                        receipt: acted.restored.ok_or_else(|| Anomaly::fault("rtdb.multi/restore-scope", "The restore answered no scope transition"))?,
                    }),
                    Outcome::Gone => Ok(Reply::Gone),
                    other => Err(unexpected(&other)),
                }
            }
            Request::Move { name, to_pool } => {
                peer::data_pool(to_pool.as_str())?;
                let from = self.edge.route(&name).await?;
                if from == to_pool { return Ok(Reply::Done); }
                same_domain(self.registers(), &from, &to_pool).await?;
                let (a, b) = (Remote { plane: self, pool: from }, Remote { plane: self, pool: to_pool });
                self.control.pool_move(&name, &a, &b).await?;
                self.edge.forget(&name);
                Ok(Reply::Done)
            }
            Request::DeclareLoss { name, keepers, terminated, statement, confirmed } => {
                let pool = self.edge.route(&name).await?;
                let claim = lifecycle_api::LossClaim { keepers, terminated, statement, confirmed };
                match lifecycle_api::declare_loss(self.registers(), &self.control.cell, self, &pool, &name, &claim).await? {
                    (Outcome::Created { db }, Some(scope)) => Ok(Reply::Created { name, db, scope }),
                    (Outcome::Gone, _) => Ok(Reply::Gone),
                    (other, _) => Err(unexpected(&other)),
                }
            }
            Request::Route { name, pool } => {
                self.control.route_to(&name, &pool).await?;
                self.edge.forget(&name);
                Ok(Reply::Done)
            }
            Request::SetHistoryWindow { name, window_secs } => {
                let route = self.control.route_record(&name).await?.value;
                check_window(route.tier, Duration::from_secs(window_secs))?;
                let pool = route.pool;
                let db = self.bound(&pool, &name).await?;
                match self.act(&pool, db, &Act::SetHistoryWindow { name, window_secs }).await?.outcome.outcome()? {
                    Outcome::Done => Ok(Reply::Done),
                    Outcome::Gone => Ok(Reply::Gone),
                    other => Err(unexpected(&other)),
                }
            }
            Request::SetTier { name, tier } => {
                let pool = self.control.route_record(&name).await?.value.pool;
                let outcome = self.control.set_tier(&name, tier, &Remote { plane: self, pool }).await;
                self.edge.forget(&name);
                match outcome? {
                    Outcome::Done => Ok(Reply::Done),
                    Outcome::Gone => Ok(Reply::Gone),
                    other => Err(unexpected(&other)),
                }
            }
            Request::Resolve { name } => {
                rtdb_types::lineage::validate_deployment_name(&name)?;
                let route = self.registers().routes().route(&self.control.cell, &name).await?;
                let db = match route {
                    Some(route) => self.bound(&route.value.pool, &name).await?,
                    None => None,
                };
                Ok(Reply::Resolved { name, db })
            }
            Request::ReadQuarantine { name } => {
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                let incident = self.registers().quarantines().quarantine(&self.control.cell, db).await?;
                Ok(Reply::Quarantine { db, incident })
            }
            Request::AcceptQuarantine { name, db, seal } => {
                let pool = self.edge.route(&name).await?;
                let acted = self.act(&pool, Some(db), &Act::AcceptQuarantine { name, db, seal }).await?;
                match acted.outcome.outcome()? {
                    Outcome::Done => Ok(Reply::Done),
                    Outcome::Gone => Ok(Reply::Gone),
                    other => Err(unexpected(&other)),
                }
            }
            Request::RestorePoints { name } => {
                let pool = self.edge.route(&name).await?;
                let db = self.bound(&pool, &name).await?;
                let acted = self.act(&pool, db, &Act::RestorePoints { name: name.clone() }).await?;
                match (acted.outcome.outcome()?, acted.points) {
                    (Outcome::Done, Some(points)) => Ok(Reply::RestorePoints { name, points }),
                    (Outcome::Gone, _) => Ok(Reply::Gone),
                    (other, _) => Err(unexpected(&other)),
                }
            }
        }
    }

    fn created(&self, name: &str, acted: Acted) -> Result<Reply> {
        match acted.outcome.outcome()? {
            Outcome::Created { db } => Ok(Reply::Created { name: name.to_owned(), db, scope: acted.require_scope(db)?.clone() }),
            Outcome::Gone => Ok(Reply::Gone),
            other => Err(unexpected(&other)),
        }
    }

    /// Records the name a database an admin request made was born under (`named/`), so the adapter's lifecycle API
    /// resolves its id. A hint: a failure is logged, and the request still answers what it did.
    async fn name_born(&self, pool: &Pool, reply: &Reply) {
        if let Reply::Created { name, db, .. } = reply {
            self.record_birth(pool, *db, name).await;
        }
    }

    async fn record_birth(&self, pool: &Pool, db: Db, name: &str) {
        if let Err(error) = lifecycle_api::name_database(self.registers(), &self.control.cell, pool, db, name).await {
            tracing::warn!(target: "rtdb_multi::control", code = %error.code, %name, "named/ does not record the new database");
        }
    }

    /// The database `name` binds in `pool`, if any: the act is ranked for it, so it usually reaches the writer first.
    async fn bound(&self, pool: &Pool, name: &str) -> Result<Option<Db>> {
        Ok(match self.registers().names().name(pool, name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => Some(db),
            _ => None,
        })
    }

    /// Sends `act` to a node of `pool`: the ranked candidates for `db` (or for the act's name when it has none), then
    /// the writer a `Redirect` names. `Elsewhere` is answered as is; the caller decides whether to follow the pool.
    async fn act(&self, pool: &Pool, db: Option<Db>, act: &Act) -> Result<Acted> {
        let key = db.map_or_else(|| act.name().to_owned(), |db| db.to_string());
        let ranked = rank::rank(self.registers(), pool, &key, K, self.clock.unix_millis(), None).await?;
        let mut targets: Vec<Candidate> = ranked.into_iter().take(CANDIDATES).collect();
        targets.reverse();
        let request = peer::Request::Act(act.clone());
        let mut failure = None;
        let mut hops = 0;
        while let Some(target) = targets.pop() {
            let answer = match self.dialer.request(&target.record.addr, &request).await {
                Ok((answer, _, answered)) if answered.scope.pool() == pool.as_str() => answer,
                Ok(_) => {
                    failure = Some(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/peer-identity",
                        format!("{} is not a node of {pool}", target.record.addr)));
                    continue;
                }
                Err(error) => {
                    failure = Some(error);
                    continue;
                }
            };
            match answer {
                Answer::Acted(acted) => match acted.outcome.outcome()? {
                    Outcome::Redirect { writer } if hops < HOPS => {
                        hops += 1;
                        match self.edge.writer(pool, writer).await? {
                            Some(writer) => targets.push(writer),
                            None => failure = Some(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-unlisted",
                                format!("{}'s writer advertises no member record yet; retry", act.name()))),
                        }
                    }
                    Outcome::Redirect { .. } => {
                        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-moving",
                            format!("{}'s writer kept moving; retry", act.name())));
                    }
                    _ => return Ok(acted),
                },
                Answer::Refused { code, message } => {
                    let refusal = Anomaly::new(AnomalyCategory::Unavailable, code, message);
                    // A definite refusal of the act itself (a taken name, missing evidence) is the answer; a node that
                    // could not act now (overloaded, stopping) leaves the next candidate to try.
                    if !retryable(&refusal) { return Err(refusal); }
                    failure = Some(refusal);
                }
                _ => failure = Some(Anomaly::fault("rtdb.multi/act-answer", "A node answered a lifecycle act with something else")),
            }
        }
        Err(failure.unwrap_or_else(|| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", format!("No node of {pool} took {}'s act", act.name()))
        }))
    }
}

impl Acts for ControlPlane {
    fn act<'a>(&'a self, pool: &'a Pool, db: Option<Db>, act: &'a Act) -> Fut<'a, Acted> {
        Box::pin(ControlPlane::act(self, pool, db, act))
    }

    fn writer<'a>(&'a self, pool: &'a Pool, writer: KeyDigest) -> Fut<'a, Option<NodeRef>> {
        Box::pin(async move {
            Ok(self.edge.writer(pool, writer).await?.map(|candidate| NodeRef {
                node: candidate.key.node.as_str().to_owned(),
                addr: Some(candidate.record.addr.clone()),
            }))
        })
    }
}

/// Refuses a create's or fork's window past `tier`'s cap, before any route is written.
fn asked_window(tier: Tier, window_secs: Option<u64>) -> Result<()> {
    match window_secs {
        Some(secs) => check_window(tier, Duration::from_secs(secs)),
        None => Ok(()),
    }
}

/// Whether a node's refusal leaves another node of the pool to try.
fn retryable(refusal: &Anomaly) -> bool {
    matches!(refusal.code.as_str(), "rtdb.multi/stopping" | "rtdb.multi/peer-io" | "rtdb.multi/peer-unreachable"
        | rtdb_types::TERMINAL_UNSEALED)
        || refusal.code.as_str() == rtdb_types::NOT_HELD
        || refusal.code.starts_with("rtdb.overload")
}

fn unexpected(outcome: &Outcome) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/act-outcome", format!("The pool answered {outcome:?}; retry"))
}

/// One pool's side of a pool move, as the control process reaches it: each step an act on a node of the pool.
struct Remote<'a> {
    plane: &'a ControlPlane,
    pool: Pool,
}

impl Remote<'_> {
    async fn step(&self, name: &str, act: Act) -> Result<Outcome> {
        let db = self.plane.bound(&self.pool, name).await?;
        self.plane.act(&self.pool, db, &act).await?.outcome.outcome()
    }
}

impl WindowSide for Remote<'_> {
    fn history_window<'a>(&'a self, name: &'a str) -> Fut<'a, Option<Duration>> {
        Box::pin(async move {
            let db = self.plane.bound(&self.pool, name).await?;
            let acted = self.plane.act(&self.pool, db, &Act::RestorePoints { name: name.to_owned() }).await?;
            match (acted.outcome.outcome()?, acted.points) {
                (Outcome::Done, Some(points)) => Ok(Some(Duration::from_secs(points.readable_floor.history_window_secs))),
                (Outcome::Gone | Outcome::Elsewhere { .. }, _) => Ok(None),
                (other, _) => Err(unexpected(&other)),
            }
        })
    }

    fn set_history_window<'a>(&'a self, name: &'a str, window: Duration) -> Fut<'a, Outcome> {
        Box::pin(self.step(name, Act::SetHistoryWindow { name: name.to_owned(), window_secs: window.as_secs() }))
    }
}

impl PoolSide for Remote<'_> {
    fn pool(&self) -> &Pool { &self.pool }

    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> {
        Box::pin(self.step(name, Act::MoveOut { name: name.to_owned(), to: to.clone() }))
    }

    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome> {
        // `B` has no name yet: rank for the database itself, which `B`'s timers and wakes will too.
        Box::pin(async move { self.plane.act(&self.pool, Some(db), &Act::AdoptMoved { name: name.to_owned(), from: from.clone(), db }).await?.outcome.outcome() })
    }

    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> {
        Box::pin(self.step(name, Act::MarkMoved { name: name.to_owned(), to: to.clone() }))
    }
}

/// The control process's end of the peer protocol: `Admin` requests from operators' control pool certificates, and
/// `Lifecycle` requests from nodes, each for its own pool, and operators.
pub struct ControlHandler {
    pub plane: Arc<ControlPlane>,
    pub lifecycle: Arc<LifecycleApi>,
}

#[async_trait::async_trait]
impl Handler for ControlHandler {
    async fn handle(&self, peer: Certified, request: peer::Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            peer::Request::Admin(request) => {
                tracing::info!(target: "rtdb_multi::control", operator = %peer.node, ?request, "Admin request");
                match self.plane.handle(request).await {
                    Ok(reply) => Answer::Admin(reply),
                    Err(error) => Answer::refused(&error),
                }
            }
            peer::Request::Lifecycle(call) => {
                tracing::info!(target: "rtdb_multi::control", from = %peer.node, verb = ?call.verb, "Lifecycle request");
                match self.lifecycle.call(&lifecycle_api::Caller::of(&peer.scope), call).await {
                    Ok(reply) => Answer::Lifecycle(lifecycle_hex(&reply)),
                    Err(error) => Answer::refused(&error),
                }
            }
            _ => Answer::refused(&Anomaly::new(AnomalyCategory::Unsupported, "rtdb.multi/not-a-node",
                "The control process answers admin and lifecycle requests only")),
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
    }
}

fn lifecycle_hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

/// Runs the control process until cancelled: admin and lifecycle requests on `listener`, under `identity`'s control
/// pool certificate, and the retry records' expiry.
pub async fn run_control(
    identity: NodeIdentity, registers: Registers, listener: TcpListener, mut lifecycle: LifecycleOptions, clock: &'static dyn rtdb_types::HostClock, cancellation: CancellationToken,
) -> Result<()> {
    if !identity.scope().is_control() {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-pool", "The control process needs a certificate of the cell's control pool"));
    }
    // The pool an operator's create lands in is configuration, and no database lives in a reserved pool.
    if let Some(pool) = &lifecycle.pool { peer::data_pool(pool.as_str())?; }
    let cell = Cell::new(identity.scope().cell.to_string());
    let peer_clock = Arc::new(clock);
    let dialer = Dialer::new(identity.clone(), ACT_TIMEOUT, peer_clock.clone())?;
    let plane = ControlPlane::new(registers.clone(), cell.clone(), dialer, clock);
    lifecycle.armed_by = identity.node().to_string();
    let api = LifecycleApi::new(registers, cell, Arc::clone(&plane) as Arc<dyn Acts>, lifecycle, clock);
    tokio::spawn(Arc::clone(&api).run_expiry(lifecycle_api::EXPIRE_EVERY, cancellation.clone()));
    peer::serve(listener, identity, peer_clock, Arc::new(ControlHandler { plane, lifecycle: api }), cancellation).await
}

/// A pool move stays inside one storage domain: the destination's nodes open the database's objects and keys in the
/// domain they serve, so `to` must serve the domain `from` does. A pool none of whose nodes has started is unknown.
async fn same_domain(registers: &Registers, from: &Pool, to: &Pool) -> Result<()> {
    let (source, destination) = (served_domain(registers, from).await?, served_domain(registers, to).await?);
    if source == destination { return Ok(()) }
    Err(Anomaly::incorrect("rtdb.multi/move-domain",
        format!("Pool {from} serves storage domain {source} and pool {to} serves {destination}: a move stays inside one domain")))
}

async fn served_domain(registers: &Registers, pool: &Pool) -> Result<Domain> {
    registers.pool_domains().pool_domain(pool).await?.ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown",
        format!("Pool {pool} has not bound a storage domain: none of its nodes has started")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_evidence_refusals_select_the_lifecycle_retry_and_adapter_outcomes() {
        use rtdb_adapter_server::protocol::proto::{Empty, refusal::Reason};
        use rtdb_types::{TERMINAL_UNSEALED, TERMINAL_UNSEALED_FENCE_ONLY};

        let missing = Anomaly::new(AnomalyCategory::Unavailable, TERMINAL_UNSEALED, "");
        assert!(retryable(&missing));
        assert_eq!(lifecycle_api::refusal(&missing), Reason::Unavailable(Empty {}));

        let fence_only = Anomaly::new(AnomalyCategory::Unavailable, TERMINAL_UNSEALED_FENCE_ONLY, "");
        assert!(!retryable(&fence_only));
        assert_eq!(lifecycle_api::refusal(&fence_only), Reason::TerminalUnsealedFenceOnly(Empty {}));
    }

    #[tokio::test]
    async fn a_move_between_pools_of_different_storage_domains_is_refused() {
        use rtdb_store::directory::FileStore;
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let (blue, also_blue, green, unstarted) = (Pool::new("blue"), Pool::new("blue2"), Pool::new("green"), Pool::new("idle"));
        registers.pool_domains().bind_pool_domain(&blue, &Domain::new("d1")).await.unwrap();
        registers.pool_domains().bind_pool_domain(&also_blue, &Domain::new("d1")).await.unwrap();
        registers.pool_domains().bind_pool_domain(&green, &Domain::new("d2")).await.unwrap();
        same_domain(&registers, &blue, &also_blue).await.unwrap();
        assert_eq!(same_domain(&registers, &blue, &green).await.unwrap_err().code, "rtdb.multi/move-domain");
        let unknown = same_domain(&registers, &blue, &unstarted).await.unwrap_err();
        assert_eq!((unknown.category, unknown.code.as_str()), (AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown"));
    }

    #[test]
    fn the_tier_caps_match_storage() {
        assert_eq!(Tier::Standard.max_history_window(), rtdb_fold::meta::MAX_HISTORY_WINDOW);
        assert_eq!(Tier::Standard.default_history_window(), rtdb_fold::meta::DEFAULT_HISTORY_WINDOW);
        assert!(Tier::Free.max_history_window() < rtdb_fold::meta::MAX_HISTORY_WINDOW);
    }

    #[test]
    fn a_free_create_defaults_to_one_day() {
        use rtdb_cell::decide::create_window;
        let day = Duration::from_secs(86_400);
        assert_eq!(create_window(Tier::Free, None).unwrap(), day, "a free database is born at 1 d");
        assert_eq!(create_window(Tier::Standard, None).unwrap(), 7 * day, "a standard one at 7 d");
        assert_eq!(create_window(Tier::Standard, Some(35 * day)).unwrap(), 35 * day);
        assert_eq!(create_window(Tier::Free, Some(2 * day)).unwrap_err().code, "rtdb.multi/history-window");
    }

    #[test]
    fn a_free_window_past_one_day_is_refused_at_control() {
        let day = 86_400;
        assert!(asked_window(Tier::Free, None).is_ok());
        assert!(asked_window(Tier::Free, Some(day)).is_ok());
        assert_eq!(asked_window(Tier::Free, Some(2 * day)).unwrap_err().code, "rtdb.multi/history-window");
        assert!(asked_window(Tier::Standard, Some(35 * day)).is_ok());
        assert_eq!(check_window(Tier::Free, Duration::from_secs(2 * day)).unwrap_err().code, "rtdb.multi/history-window");
        assert!(check_window(Tier::Standard, Duration::from_secs(35 * day)).is_ok(), "an upgrade allows 35 d");
    }

    #[test]
    fn a_history_window_is_bounded() {
        use rtdb_cell::decide::check_history_window;
        assert!(check_history_window(Duration::from_secs(1)).is_ok());
        assert!(check_history_window(rtdb_fold::meta::MAX_HISTORY_WINDOW).is_ok());
        assert_eq!(check_history_window(Duration::ZERO).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(check_history_window(rtdb_fold::meta::MAX_HISTORY_WINDOW + Duration::from_secs(1)).unwrap_err().code, "rtdb.multi/history-window");
    }
}
