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

use rtdb_directory::{Cell, Db, Domain, LossRecord, NameRecord, Pool, Registers, Tier, now_ms};
use rtdb_identity::{Certified, NodeIdentity};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::cell::edge::{Control, Edge, PoolSide, WindowSide};
use crate::cell::lifecycle::{Outcome, check_window};
use crate::cell::rank::{self, Candidate, K};
use crate::cell::seam::{Fut, RestorePoints};
use crate::cell::wire::{Act, Acted};
use crate::lifecycle_api::{self, Acts, LifecycleApi, LifecycleOptions};
use crate::peer::{self, Answer, Dialer, Handler, NodeRef, Transport};
use rtdb_logkeeper::log::WriterKey;

/// How many redirects one act follows before it gives up and the operator retries.
const HOPS: usize = 4;
/// How many ranked candidates one act tries when they refuse or are unreachable.
const CANDIDATES: usize = 3;
/// How long the control process caches routes and rings.
const EDGE_TTL: Duration = Duration::from_secs(5);
/// How long one act may take on a node: a fork or a move flushes first.
pub const ACT_TIMEOUT: Duration = Duration::from_secs(120);

/// An operator's admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// A new, empty database named `name` in `pool`, of `tier` (default `standard`), keeping `window_secs` of history
    /// (default: the tier's, 1 day for `free`, 7 days for `standard`; at most the tier's cap).
    Create {
        name: String,
        pool: Pool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tier: Option<Tier>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
    },
    /// End the database `name` binds; disposal follows from its timer.
    Drop { name: String },
    /// A new database `child`, forked from `parent` as of `as_of_micros` or at its head, in the parent's pool. `tier`
    /// defaults to the parent's; `window_secs` to the parent's window, capped by the child's tier.
    Fork {
        parent: String,
        child: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tier: Option<Tier>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
    },
    /// Restore `name` in place to `as_of_micros`. With `keep_undone`, the undone head is first kept as a fork bound to
    /// that name, in the same pool; a taken name refuses before the restore begins.
    Restore {
        name: String,
        as_of_micros: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_undone: Option<String>,
    },
    /// Move `name` to `to_pool`, in the same storage domain: a pool in another domain is refused `rtdb.multi/move-domain`.
    Move { name: String, to_pool: Pool },
    /// Declare `name`'s awake database lost (two of its segment's three keepers gone). Operator only: `keepers` names
    /// at least two lost members of the segment (keeper ids in hex), `terminated` their instances, `statement` how the
    /// termination was established, and `confirmed` says they are terminated, not merely unreachable.
    DeclareLoss { name: String, keepers: Vec<String>, terminated: Vec<String>, statement: String, confirmed: bool },
    /// Point `name`'s route at `pool`, which must bind it: repairs a route a crashed create or move left.
    Route { name: String, pool: Pool },
    /// O7: keep `name`'s superseded versions for `window_secs` of system time: more than 0 and at most the route's
    /// tier's cap (1 day `free`, 35 days `standard`). Widening applies only going forward: history the old window
    /// already let go stays gone.
    SetHistoryWindow { name: String, window_secs: u64 },
    /// O7: set `name`'s tier on its route. A downgrade narrows a window wider than the new cap to the cap, after the
    /// route is rewritten; an upgrade changes only the route (the window widens only when set).
    SetTier { name: String, tier: Tier },
    /// O7: `name`'s readable floor and restorable range. A parked database wakes to answer.
    RestorePoints { name: String },
    /// Read the current database bound by a name without waking it.
    Resolve { name: String },
}

/// The answer to an admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Reply {
    Done,
    /// A new database (create, fork, a declared loss's successor) exists and `name` binds it.
    Created { name: String, db: Db },
    /// The restore landed; `kept` holds the undone head when `keep_undone` was given.
    Restored {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept: Option<Db>,
    },
    /// The readable floor and restorable range of `name`.
    RestorePoints { name: String, points: RestorePoints },
    /// The name no longer binds a database.
    Gone,
    /// The name and its database, when it has a current binding.
    Resolved { name: String, db: Option<Db> },
}

/// The control process: routes, and acts sent to the pools' nodes.
pub struct ControlPlane {
    control: Control,
    edge: Edge,
    dialer: Dialer,
}

impl ControlPlane {
    /// `dialer` presents the process's control pool certificate; nodes refuse an act from any other pool.
    pub fn new(registers: Registers, cell: Cell, dialer: Dialer) -> Arc<Self> {
        Arc::new(Self {
            control: Control { registers: registers.clone(), cell: cell.clone() },
            edge: Edge::new(registers, cell, EDGE_TTL, None),
            dialer,
        })
    }

    fn registers(&self) -> &Registers { &self.control.registers }

    /// Answers one admin request.
    pub async fn handle(&self, request: Request) -> Result<Reply> {
        match request {
            Request::Create { name, pool, tier, window_secs } => {
                peer::data_pool(pool.as_str())?;
                rtdb_lineage::validate_deployment_name(&name)?;
                let tier = tier.unwrap_or_default();
                asked_window(tier, window_secs)?;
                self.control.route_new(&name, &pool, tier).await?;
                let reply = self.created(&name, self.act(&pool, None, &Act::Create { name: name.clone(), window_secs, db: None }).await?)?;
                self.name_born(&pool, &reply).await;
                Ok(reply)
            }
            Request::Drop { name } => {
                let pool = self.edge.route(&name).await?;
                let db = self.bound(&pool, &name).await?;
                match self.act(&pool, db, &Act::Drop { name }).await?.outcome.outcome()? {
                    Outcome::Done | Outcome::Gone => {
                        if let Some(db) = db { lifecycle_api::forget_fork_decision(self.registers(), &self.control.cell, db).await?; }
                        Ok(Reply::Done)
                    }
                    other => Err(unexpected(&other)),
                }
            }
            Request::Fork { parent, child, as_of_micros, tier, window_secs } => {
                rtdb_lineage::validate_deployment_name(&child)?;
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
                if let Some(keep) = &keep_undone {
                    rtdb_lineage::validate_deployment_name(keep)?;
                    let tier = self.control.route_record(&name).await?.value.tier;
                    self.control.route_new(keep, &pool, tier).await?;
                }
                let acted = self.act(&pool, db, &Act::Restore { name: name.clone(), as_of_micros, keep_as: keep_undone.clone(), kept: None }).await?;
                if let (Some(keep), Some(kept)) = (&keep_undone, acted.kept) {
                    self.name_born(&pool, &Reply::Created { name: keep.clone(), db: kept }).await;
                }
                match acted.outcome.outcome()? {
                    Outcome::Done => Ok(Reply::Restored { name, kept: acted.kept }),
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
                let db = self.bound(&pool, &name).await?;
                let act = Act::DeclareLost { name: name.clone(), keepers, terminated, statement, confirmed };
                let acted = self.act(&pool, db, &act).await?;
                let surviving = acted.surviving;
                let reply = self.created(&name, acted)?;
                if let (Some(lost), Reply::Created { db: successor, .. }, Some(surviving)) = (db, &reply, surviving)
                    && let Err(error) = lifecycle_api::name_loss(self.registers(), &self.control.cell, &pool, lost, LossRecord { successor: *successor, surviving }, &name).await
                {
                    tracing::warn!(target: "rtdb_multi::control", code = %error.code, %name, "The loss is declared, but named/ does not record it; a lifecycle request for the lost database answers Gone{{REBOUND}}");
                }
                Ok(reply)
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
                rtdb_lineage::validate_deployment_name(&name)?;
                let route = self.registers().route(&self.control.cell, &name).await?;
                let db = match route {
                    Some(route) => self.bound(&route.value.pool, &name).await?,
                    None => None,
                };
                Ok(Reply::Resolved { name, db })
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
            Outcome::Created { db } => Ok(Reply::Created { name: name.to_owned(), db }),
            Outcome::Gone => Ok(Reply::Gone),
            other => Err(unexpected(&other)),
        }
    }

    /// Records the name a database an admin request made was born under (`named/`), so the adapter's lifecycle API
    /// resolves its id. A hint: a failure is logged, and the request still answers what it did.
    async fn name_born(&self, pool: &Pool, reply: &Reply) {
        if let Reply::Created { name, db } = reply
            && let Err(error) = lifecycle_api::name_database(self.registers(), &self.control.cell, pool, *db, name).await
        {
            tracing::warn!(target: "rtdb_multi::control", code = %error.code, %name, "named/ does not record the new database");
        }
    }

    /// The database `name` binds in `pool`, if any: the act is ranked for it, so it usually reaches the writer first.
    async fn bound(&self, pool: &Pool, name: &str) -> Result<Option<Db>> {
        Ok(match self.registers().name(pool, name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => Some(db),
            _ => None,
        })
    }

    /// Sends `act` to a node of `pool`: the ranked candidates for `db` (or for the act's name when it has none), then
    /// the writer a `Redirect` names. `Elsewhere` is answered as is; the caller decides whether to follow the pool.
    async fn act(&self, pool: &Pool, db: Option<Db>, act: &Act) -> Result<Acted> {
        let key = db.map_or_else(|| act.name().to_owned(), |db| db.to_string());
        let ranked = rank::rank(self.registers(), pool, &key, K, now_ms(), None).await?;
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

    fn writer<'a>(&'a self, pool: &'a Pool, writer: WriterKey) -> Fut<'a, Option<NodeRef>> {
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
    matches!(refusal.code.as_str(), "rtdb.multi/stopping" | "rtdb.multi/peer-io" | "rtdb.multi/peer-unreachable")
        || refusal.code.as_str() == rtdb_node::NOT_HELD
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
    identity: NodeIdentity, registers: Registers, listener: TcpListener, mut lifecycle: LifecycleOptions, cancellation: CancellationToken,
) -> Result<()> {
    if !identity.scope().is_control() {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-pool", "The control process needs a certificate of the cell's control pool"));
    }
    // The pool an operator's create lands in is configuration, and no database lives in a reserved pool.
    if let Some(pool) = &lifecycle.pool { peer::data_pool(pool.as_str())?; }
    let cell = Cell::new(identity.scope().cell.to_string());
    let plane = ControlPlane::new(registers.clone(), cell.clone(), Dialer::new(identity.clone(), ACT_TIMEOUT)?);
    lifecycle.armed_by = identity.node().to_string();
    let api = LifecycleApi::new(registers, cell, Arc::clone(&plane) as Arc<dyn Acts>, lifecycle);
    tokio::spawn(Arc::clone(&api).run_expiry(lifecycle_api::EXPIRE_EVERY, cancellation.clone()));
    peer::serve(listener, identity, Arc::new(ControlHandler { plane, lifecycle: api }), cancellation).await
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
    registers.pool_domain(pool).await?.ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown",
        format!("Pool {pool} has not bound a storage domain: none of its nodes has started")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_move_between_pools_of_different_storage_domains_is_refused() {
        use rtdb_directory::FileStore;
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let (blue, also_blue, green, unstarted) = (Pool::new("blue"), Pool::new("blue2"), Pool::new("green"), Pool::new("idle"));
        registers.bind_pool_domain(&blue, &Domain::new("d1")).await.unwrap();
        registers.bind_pool_domain(&also_blue, &Domain::new("d1")).await.unwrap();
        registers.bind_pool_domain(&green, &Domain::new("d2")).await.unwrap();
        same_domain(&registers, &blue, &also_blue).await.unwrap();
        assert_eq!(same_domain(&registers, &blue, &green).await.unwrap_err().code, "rtdb.multi/move-domain");
        let unknown = same_domain(&registers, &blue, &unstarted).await.unwrap_err();
        assert_eq!((unknown.category, unknown.code.as_str()), (AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown"));
    }

    #[test]
    fn admin_requests_read_as_operators_write_them() {
        let request: Request = serde_json::from_str(r#"{"operation":"restore","name":"orders","as_of_micros":5,"keep_undone":"orders-undone"}"#).unwrap();
        assert_eq!(request, Request::Restore { name: "orders".into(), as_of_micros: 5, keep_undone: Some("orders-undone".into()) });
        let request: Request = serde_json::from_str(r#"{"operation":"declare_loss","name":"orders","keepers":["1","2"],"terminated":["i-1"],"statement":"console","confirmed":true}"#).unwrap();
        assert!(matches!(request, Request::DeclareLoss { confirmed: true, .. }));
        assert!(serde_json::from_str::<Request>(r#"{"operation":"create","name":"x"}"#).is_err(), "a create names its pool");
        let request: Request = serde_json::from_str(r#"{"operation":"set_history_window","name":"orders","window_secs":86400}"#).unwrap();
        assert_eq!(request, Request::SetHistoryWindow { name: "orders".into(), window_secs: 86_400 });
        let request: Request = serde_json::from_str(r#"{"operation":"restore_points","name":"orders"}"#).unwrap();
        assert_eq!(request, Request::RestorePoints { name: "orders".into() });
        let request: Request = serde_json::from_str(r#"{"operation":"set_tier","name":"orders","tier":"free"}"#).unwrap();
        assert_eq!(request, Request::SetTier { name: "orders".into(), tier: Tier::Free });
        let request: Request = serde_json::from_str(r#"{"operation":"create","name":"x","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::Create { name: "x".into(), pool: Pool::new("p"), tier: None, window_secs: None });
        let request: Request = serde_json::from_str(r#"{"operation":"fork","parent":"x","child":"y","tier":"standard","window_secs":60}"#).unwrap();
        assert_eq!(request, Request::Fork { parent: "x".into(), child: "y".into(), as_of_micros: None, tier: Some(Tier::Standard), window_secs: Some(60) });
    }

    #[test]
    fn the_tier_caps_match_storage() {
        assert_eq!(Tier::Standard.max_history_window(), rtdb_db::MAX_HISTORY_WINDOW);
        assert_eq!(Tier::Standard.default_history_window(), rtdb_db::DEFAULT_HISTORY_WINDOW);
        assert!(Tier::Free.max_history_window() < rtdb_db::MAX_HISTORY_WINDOW);
    }

    #[test]
    fn a_free_create_defaults_to_one_day() {
        use crate::cell::lifecycle::create_window;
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
    fn restore_points_answer_the_floor_and_range_apart() {
        use crate::cell::seam::{ReadableFloor, RestorableRange};
        let points = RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: 1, history_window_secs: 604_800 },
            restorable: RestorableRange { from_micros: 2, through_micros: 3 },
        };
        let wire = serde_json::to_value(Reply::RestorePoints { name: "orders".into(), points }).unwrap();
        assert_eq!(wire, serde_json::json!({
            "outcome": "restore_points", "name": "orders",
            "points": {"readable_floor": {"system_time_micros": 1, "history_window_secs": 604_800},
                       "restorable": {"from_micros": 2, "through_micros": 3}},
        }));
    }

    #[test]
    fn a_history_window_is_bounded() {
        use crate::cell::lifecycle::check_history_window;
        assert!(check_history_window(Duration::from_secs(1)).is_ok());
        assert!(check_history_window(rtdb_db::MAX_HISTORY_WINDOW).is_ok());
        assert_eq!(check_history_window(Duration::ZERO).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(check_history_window(rtdb_db::MAX_HISTORY_WINDOW + Duration::from_secs(1)).unwrap_err().code, "rtdb.multi/history-window");
    }
}
