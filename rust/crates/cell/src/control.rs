//! `rtdb-multi control`: the cell's control process (the cell's control pool, IDEAL draft 4 §7, SPEC r4 §3.3 and §5).
//!
//! It serves the operator API and sends acts to pool nodes selected from their published membership.
//! The pool nodes change names and heads, and publish routes for the lifecycle acts they execute.
//! The operator can repair a route, set its tier, or coordinate a pool move.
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
//! Database ids resolve through `named/<cell>/<db>`, which records births and declared losses.
//!
//! It replaces the RT reconciler and the intent-state lifecycle: there are no intents to resume, because each act's
//! timers (`cell::timers`) finish or undo what a crashed act left, in the pool, without this process.

use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, stream};

use rtdb_store::directory::{Cell, Db, Domain, Pool};
use crate::registers::Registers;
use rtdb_store::PutOutcome;
use rtdb_store::directory::registers::named::{LossRecord, LossStage, NamedRecord};
use crate::registers::name::NameRecord;
use crate::registers::route::Tier;
use rtdb_identity::{Certified, Clock as _};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::edge::{Control, Edge, PoolSide, WindowSide};
use crate::decide::{LOSS_SUCCESSOR_ENDED, NOT_LOST, Outcome, check_window};
use crate::seam::Fut;
use crate::admin::{Reply, Request};
use crate::wire::{Act, Acted, LossStep, ServingScope};
use crate::peer::{self, Answer, Dialer, Handler, NodeRef, Transport};
use logkeeper_contract::KeyDigest;

/// How many redirects one act follows before it gives up and the operator retries.
const HOPS: usize = 4;
/// How many ranked candidates one act tries when they refuse or are unreachable.
const CANDIDATES: usize = 3;
const ROOT_NOTIFIERS: usize = 32;
const ROOT_NOTIFY_TIMEOUT: Duration = Duration::from_secs(1);
/// How long the control process caches routes and rings.
const EDGE_TTL: Duration = Duration::from_secs(5);
/// How long one act may take on a node: a fork or a move flushes first.
pub const RETRY_KEY_REUSED: &str = "rtdb.multi/retry-key-reused";

pub const RETRY_FOR: Duration = Duration::from_secs(24 * 3600);

pub const ACT_TIMEOUT: Duration = Duration::from_secs(120);

/// Runs one act in a pool and resolves a writer key to its peer address.
pub trait Acts: Send + Sync {
    fn act<'a>(&'a self, pool: &'a Pool, db: Option<Db>, act: &'a Act) -> Fut<'a, Acted>;
    fn writer<'a>(&'a self, pool: &'a Pool, writer: KeyDigest) -> Fut<'a, Option<NodeRef>>;
}

pub(crate) struct ControlDisposal {
    pub(crate) registers: Registers,
    pub(crate) dialer: Dialer,
    pub(crate) clock: &'static dyn rtdb_budget::runtime::HostClock,
}

impl ControlDisposal {
    pub(crate) async fn retire(&self, marker: &crate::registers::due::DueMarker) -> Result<()> {
        let control = Pool::new(rtdb_identity::CONTROL_POOL);
        let rank_key = format!("{}/{}/{}", marker.pool, marker.subject(), marker.at);
        let ring = crate::registers::ring_position(&rank_key);
        let members = self.registers.members();
        let keys = members.ring_from(&control, &ring, crate::rank::K).await?;
        let candidates = stream::iter(keys).map(|key| {
            let (members, control) = (&members, &control);
            async move {
                let record = members.member(control, &key).await?;
                Ok::<_, Anomaly>(record.map(|record| crate::rank::Candidate { key, record }))
            }
        }).buffer_unordered(crate::rank::K).collect::<Vec<_>>().await;
        let candidates = candidates.into_iter().collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
        let target = crate::rank::order(&rank_key, candidates, self.clock.unix_millis(), None).into_iter().next()
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/control-disposal", "No live control replica is available for register disposal"))?;
        let req = peer::Request::DisposeRegisters { key: marker.key() };
        let (answer, _, peer) = self.dialer.request(&target.record.addr, &req).await?;
        if !peer.scope.is_control() || peer.node.to_string() != target.key.node.as_str()
            || crate::edge::writer_digest(peer.key) != target.record.key_digest
        {
            return Err(peer::unauthenticated());
        }
        match answer {
            Answer::Done => Ok(()),
            Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            _ => Err(Anomaly::fault("rtdb.multi/control-disposal", "Expected a register disposal reply")),
        }
    }
}

/// Routes and acts sent to the pools' nodes.
pub struct ControlPlane {
    control: Control,
    grant_roots: crate::grant_roots::GrantRoots,
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    edge: Edge,
    dialer: Dialer,
}

impl ControlPlane {
    /// `dialer` presents the process's control pool certificate; nodes refuse an act from any other pool.
    pub fn new(store: Arc<dyn rtdb_store::ObjectStore>, cell: Cell, dialer: Dialer, clock: &'static dyn rtdb_budget::runtime::HostClock) -> Arc<Self> {
        let registers = Registers::new(store.clone());
        Arc::new(Self {
            grant_roots: crate::grant_roots::GrantRoots::new(store, clock),
            clock,
            control: Control { registers: registers.clone(), cell: cell.clone() },
            edge: Edge::new(registers, cell, EDGE_TTL, None, clock),
            dialer,
        })
    }

    pub fn membership(&self) -> &Arc<crate::membership::Membership> { self.edge.membership() }

    fn registers(&self) -> &Registers { &self.control.registers }

    pub async fn edit_grant_root(&self, pool: &str, version: u64, edit: rtdb_identity::capability::RootEdit) -> Result<()> {
        let pool = peer::data_pool(pool)?;
        self.grant_roots.edit(&self.control.cell, &pool, version, edit).await?;
        self.push_grant_roots(&pool, version).await;
        Ok(())
    }

    /// Answers one admin request.
    pub async fn handle(&self, request: Request) -> Result<Reply> {
        match request {
            Request::SetGrantRoots { pool, version, roots } => {
                peer::data_pool(pool.as_str())?;
                self.grant_roots.replace(&pool, version, roots).await?;
                self.push_grant_roots(&pool, version).await;
                Ok(Reply::Done)
            }
            Request::RotateGrantRoot { pool, rotation } => {
                peer::data_pool(pool.as_str())?;
                self.grant_roots.rotate(&self.control.cell, &pool, &rotation).await?;
                self.push_grant_roots(&pool, rotation.version).await;
                Ok(Reply::Done)
            }
            Request::Create { name, pool, tier, window_secs } => {
                peer::data_pool(pool.as_str())?;
                crate::deployment_name::validate_deployment_name(&name)?;
                let tier = tier.unwrap_or_default();
                asked_window(tier, window_secs)?;
                let reply = self.created(&name, self.act(&pool, None, &Act::Create { name: name.clone(), tier, window_secs, db: None, source: None, claimed: false }).await?)?;
                self.name_born(&pool, &reply).await;
                Ok(reply)
            }
            Request::Drop { name } => {
                let pool = self.edge.route(&name).await?;
                if let Some(db) = self.bound(&pool, &name).await?
                    && self.registers().shared().quarantines().quarantine(&self.control.cell, db).await?.is_some_and(|record| record.active())
                {
                    let acted = self.act(&pool, Some(db), &Act::DropQuarantined { name, db }).await?;
                    return match acted.outcome.outcome()? {
                        Outcome::Done | Outcome::Gone => Ok(Reply::Done),
                        other => Err(unexpected(&other)),
                    };
                }
                match drop_named(self.registers(), self, &pool, &name).await? {
                    Outcome::Done | Outcome::Gone => Ok(Reply::Done),
                    other => Err(unexpected(&other)),
                }
            }
            Request::Fork { parent, child, as_of_micros, tier, window_secs } => {
                crate::deployment_name::validate_deployment_name(&child)?;
                let route = self.control.route_record(&parent).await?.value;
                let tier = tier.unwrap_or(route.tier);
                asked_window(tier, window_secs)?;
                let pool = route.pool;
                let db = self.bound(&pool, &parent).await?;
                let act = Act::Fork { parent, child: child.clone(), tier: Some(tier), as_of_micros, window_secs, at_position: None, db: None };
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
                    crate::deployment_name::validate_deployment_name(keep)?;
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
                let from = self.control.route_record(&name).await?.value.pool;
                if from == to_pool { return Ok(Reply::Done); }
                same_domain(self.registers(), &from, &to_pool).await?;
                let (a, b) = (Remote { plane: self, pool: from }, Remote { plane: self, pool: to_pool });
                self.control.pool_move(&name, &a, &b).await?;
                self.edge.forget(&name);
                Ok(Reply::Done)
            }
            Request::DeclareLoss { name, keepers, terminated, statement, confirmed } => {
                let pool = self.edge.route(&name).await?;
                let claim = LossClaim { keepers, terminated, statement, confirmed };
                match declare_loss(self.registers(), &self.control.cell, self, &pool, &name, &claim).await? {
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
            Request::EditCensusRegister { name, declaration } => {
                let pool = self.edge.route(&name).await?;
                let db = self.bound(&pool, &name).await?;
                match self.act(&pool, db, &Act::EditCensusRegister { name, declaration }).await?.outcome.outcome()? {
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
                crate::deployment_name::validate_deployment_name(&name)?;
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
                let incident = self.registers().shared().quarantines().quarantine(&self.control.cell, db).await?;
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

    async fn push_grant_roots(&self, pool: &Pool, version: u64) {
        let membership = self.edge.membership();
        let Some(view) = membership.pool(pool) else { return };
        let request = peer::Request::RootsRotated { pool: pool.clone(), version };
        let addresses: Vec<_> = view.live_nodes(self.clock.unix_millis())
            .map(|node| node.record.addr.clone())
            .collect();
        let request = &request;
        stream::iter(addresses)
            .map(|address| async move {
                tokio::time::timeout(ROOT_NOTIFY_TIMEOUT, self.dialer.request(&address, request)).await
            })
            .buffer_unordered(ROOT_NOTIFIERS)
            .for_each(|_| async {})
            .await;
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
        if let Err(error) = name_database(self.registers(), &self.control.cell, pool, db, name).await {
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

    /// Sends an act to a pool candidate and follows a writer redirect by its member alias.
    async fn act(&self, pool: &Pool, db: Option<Db>, act: &Act) -> Result<Acted> {
        let database_key = db.map(|db| db.to_string());
        let key = database_key.as_deref().unwrap_or_else(|| act.name());
        let mut targets: Vec<_> = self.edge.pool_candidates(pool.as_str(), key).into_iter().take(CANDIDATES).collect();
        targets.reverse();
        let request = peer::Request::Act(act.clone());
        let mut failure = None;
        let mut hops = 0;
        while let Some(target) = targets.pop() {
            let answer = match self.dialer.request(&target, &request).await {
                Ok((answer, _, answered)) if answered.scope.pool() == pool.as_str() => answer,
                Ok(_) => {
                    failure = Some(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/peer-identity",
                        format!("{target} is not a node of {pool}")));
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
                            Some(writer) => targets.push(writer.record.addr),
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
        | rtdb_value::error::TERMINAL_UNSEALED)
        || refusal.code.as_str() == rtdb_value::error::NOT_HELD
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

/// The control process answers the operator API.
pub struct ControlHandler {
    pub plane: Arc<ControlPlane>,
    pub operator_http2: tokio::sync::mpsc::Sender<Box<dyn Transport>>,
}

#[async_trait::async_trait]
impl Handler for ControlHandler {
    fn operator_http2(&self) -> Option<&tokio::sync::mpsc::Sender<Box<dyn Transport>>> {
        Some(&self.operator_http2)
    }

    async fn handle(&self, peer: Certified, request: peer::Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            peer::Request::ReadFootprintRoot { pool, root_id } => {
                let roots = crate::registers::grant_roots::GrantRootRegisters::new(self.plane.registers().shared().objects());
                match roots.current(&pool).await {
                    Ok(held) => Answer::FootprintRoot(held.and_then(|held| held.value.roots.get(&root_id).cloned())),
                    Err(error) => Answer::refused(&error),
                }
            }
            peer::Request::DisposeRegisters { key } => {
                match self.plane.registers().fire_register_disposal(
                    &self.plane.control.cell, &Pool::new(peer.scope.pool()), &key,
                ).await {
                    Ok(()) => Answer::Done,
                    Err(error) => Answer::refused(&error),
                }
            }
            peer::Request::Admin(request) => {
                tracing::info!(target: "rtdb_multi::control", operator = %peer.node, ?request, "Admin request");
                match self.plane.handle(request).await {
                    Ok(reply) => Answer::Admin(reply),
                    Err(error) => Answer::refused(&error),
                }
            }
            _ => Answer::refused(&Anomaly::new(AnomalyCategory::Unsupported, "rtdb.multi/not-a-node",
                "The control process answers operator requests")),
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
    }
}


/// Records a birth hint once the name binds the database. A reserved fork uses its pool's attachment instead.
pub async fn name_database(registers: &Registers, cell: &Cell, pool: &Pool, db: Db, name: &str) -> Result<()> {
    if registers.names().name(pool, name).await?.and_then(|observed| observed.value.serving()) != Some(db) {
        tracing::debug!(target: "rtdb_multi::lifecycle", %db, name, "The name does not bind the database; named/ is not written");
        return Ok(());
    }
    let records = registers.shared().named_records();
    let mut existing = records.binding(cell, db).await?;
    if existing.is_none() {
        if let PutOutcome::Applied(_) = records.create_named(cell, db, &NamedRecord::new(name)).await? { return Ok(()); }
        existing = records.binding(cell, db).await?;
    }
    if existing.is_some_and(|record| record.name == name) { return Ok(()); }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/named", format!("{db}'s birth record disagrees with {name}'s binding")))
}

pub async fn drop_named(registers: &Registers, acts: &dyn Acts, pool: &Pool, name: &str) -> Result<Outcome> {
    let state = registers.names().name(pool, name).await?.map(|observed| observed.value);
    acts.act(pool, state.as_ref().and_then(NameRecord::serving), &Act::Drop { name: name.to_owned() }).await?.outcome.outcome()
}

/// The operator's evidence for a declared loss, as an admin request carries it (see [`Act::DeclareLost`]).
#[derive(Clone, Debug)]
pub struct LossClaim {
    pub keepers: Vec<String>,
    pub terminated: Vec<String>,
    pub statement: String,
    pub confirmed: bool,
}

/// A declared loss of the database `name` binds in `pool`, driven by the control process, which alone writes `named/`:
/// 1. the node makes `D′` and answers the prefix it shares with `D` (`LossStep::Prepare`), deciding nothing;
/// 2. `D`'s `named/` record keeps the loss `Pending`, and `D′`'s names `D` as the database it succeeds;
/// 3. the node seals `D` lost to `D′` and moves the name (`LossStep::Seal`);
/// 4. the loss is `Decided`, and `D`'s kept fork decision moves to `D′`, which its drop then deletes.
///
/// A crash anywhere leaves a record a reader answers from its current binding, and the declaration retried completes
/// it: a `Pending` loss is prepared and sealed again with the same `D′`, which both steps repeat, and a name already on
/// `D′` finds `D` through `D′`'s record. A loss the seal refuses (`NOT_LOST`, or a `D′` ended first) is forgotten.
pub async fn declare_loss(registers: &Registers, cell: &Cell, acts: &dyn Acts, pool: &Pool, name: &str, claim: &LossClaim) -> Result<(Outcome, Option<ServingScope>)> {
    let act = |successor: Db, step: LossStep| Act::DeclareLost {
        name: name.to_owned(), keepers: claim.keepers.clone(), terminated: claim.terminated.clone(),
        statement: claim.statement.clone(), confirmed: claim.confirmed, successor, step,
    };
    let Some(db) = registers.names().name(pool, name).await?.and_then(|observed| observed.value.serving()) else {
        let acted = acts.act(pool, None, &act(Db(uuid::Uuid::new_v4()), LossStep::Prepare)).await?;
        return Ok((acted.outcome.outcome()?, acted.scope));
    };
    if let Some(lost) = registers.shared().named_records().named(cell, db).await?.and_then(|observed| observed.value.succeeds)
        && registers.shared().named_records().named(cell, lost).await?.and_then(|observed| observed.value.loss)
            .is_some_and(|loss| loss.successor == db && loss.stage == LossStage::Pending)
    {
        let acted = acts.act(pool, Some(db), &Act::ReadServingScope { name: name.to_owned(), db }).await?;
        let scope = acted.require_scope(db)?.clone();
        decide_loss(registers, cell, lost, name).await?;
        return Ok((Outcome::Created { db }, Some(scope)));
    }
    let pending = registers.shared().named_records().named(cell, db).await?.and_then(|observed| observed.value.loss).filter(|loss| loss.stage == LossStage::Pending);
    let successor = pending.map_or_else(|| Db(uuid::Uuid::new_v4()), |loss| loss.successor);
    let prepared = acts.act(pool, Some(db), &act(successor, LossStep::Prepare)).await?;
    match prepared.outcome.outcome()? {
        Outcome::Created { db: made } if made == successor => {}
        other => return Ok((other, None)),
    }
    let surviving = prepared.surviving
        .ok_or_else(|| Anomaly::fault("rtdb.multi/loss-prefix", "A prepared loss answered no surviving prefix"))?;
    let loss = LossRecord { successor, surviving, stage: LossStage::Pending };
    update_named(registers, cell, db, name, |record| record.loss = Some(loss)).await?;
    let access = registers.shared().named_records().binding(cell, db).await?.and_then(|named| named.provisioned)
        .map(|mut provisioned| {
            provisioned.is_fork = false;
            provisioned
        });
    update_named(registers, cell, successor, name, |record| {
        record.succeeds = Some(db);
        record.provisioned.clone_from(&access);
    }).await?;
    let scope = match acts.act(pool, Some(db), &act(successor, LossStep::Seal)).await {
        Ok(acted) => match acted.outcome.outcome()? {
            Outcome::Created { db: sealed } if sealed == successor => acted.require_scope(successor)?.clone(),
            other => return Ok((other, None)),
        },
        // The node ended `D′` and armed its disposal; nothing names it once its record goes.
        Err(error) if error.code == NOT_LOST || error.code == LOSS_SUCCESSOR_ENDED => {
            update_named(registers, cell, db, name, |record| record.loss = None).await?;
            registers.shared().named_records().forget_named(cell, successor).await?;
            return Err(error);
        }
        Err(error) => return Err(error),
    };
    decide_loss(registers, cell, db, name).await?;
    Ok((Outcome::Created { db: successor }, Some(scope)))
}

/// Step 4 of [`declare_loss`]: the loss is `Decided`.
async fn decide_loss(registers: &Registers, cell: &Cell, lost: Db, name: &str) -> Result<()> {
    let Some(record) = registers.shared().named_records().named(cell, lost).await?.map(|observed| observed.value) else { return Ok(()) };
    let Some(loss) = record.loss else { return Ok(()) };
    update_named(registers, cell, lost, name, |record| record.loss = Some(LossRecord { stage: LossStage::Decided, ..loss })).await
}

/// Applies `change` to `db`'s `named/` record, created for `name` when absent, by compare-and-set.
async fn update_named(registers: &Registers, cell: &Cell, db: Db, name: &str, change: impl Fn(&mut NamedRecord)) -> Result<()> {
    for _ in 0..4 {
        let observed = registers.shared().named_records().named(cell, db).await?;
        let mut record = observed.as_ref().map_or_else(|| NamedRecord::new(name), |observed| observed.value.clone());
        change(&mut record);
        if observed.as_ref().is_some_and(|observed| observed.value == record) { return Ok(()); }
        let records = registers.shared().named_records();
        let written = match observed {
            Some(observed) => records.replace_named(cell, db, &observed.tag, &record).await?,
            None => records.create_named(cell, db, &record).await?,
        };
        if let PutOutcome::Applied(_) = written {
            return Ok(());
        }
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/named", format!("{db}'s named record kept changing; retry")))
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
    registers.shared().pool_domains().pool_domain(pool).await?.ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown",
        format!("Pool {pool} has not bound a storage domain: none of its nodes has started")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_terminal_evidence_is_retryable_through_the_lifecycle() {
        use rtdb_value::error::TERMINAL_UNSEALED;

        let missing = Anomaly::new(AnomalyCategory::Unavailable, TERMINAL_UNSEALED, "");
        assert!(retryable(&missing));
    }

    #[tokio::test]
    async fn a_move_between_pools_of_different_storage_domains_is_refused() {
        use rtdb_testkit::memory_store::MemoryStore;
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let (blue, also_blue, green, unstarted) = (Pool::new("blue"), Pool::new("blue2"), Pool::new("green"), Pool::new("idle"));
        registers.shared().pool_domains().bind_pool_domain(&blue, &Domain::new("d1")).await.unwrap();
        registers.shared().pool_domains().bind_pool_domain(&also_blue, &Domain::new("d1")).await.unwrap();
        registers.shared().pool_domains().bind_pool_domain(&green, &Domain::new("d2")).await.unwrap();
        same_domain(&registers, &blue, &also_blue).await.unwrap();
        assert_eq!(same_domain(&registers, &blue, &green).await.unwrap_err().code, "rtdb.multi/move-domain");
        let unknown = same_domain(&registers, &blue, &unstarted).await.unwrap_err();
        assert_eq!((unknown.category, unknown.code.as_str()), (AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown"));
    }

    #[test]
    fn the_tier_caps_match_storage() {
        assert_eq!(Tier::Standard.max_history_window(), rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW);
        assert_eq!(Tier::Standard.default_history_window(), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW);
        assert!(Tier::Free.max_history_window() < rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW);
    }

    #[test]
    fn a_free_create_defaults_to_one_day() {
        use crate::decide::create_window;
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
        use crate::decide::check_history_window;
        assert!(check_history_window(Duration::from_secs(1)).is_ok());
        assert!(check_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW).is_ok());
        assert_eq!(check_history_window(Duration::ZERO).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(check_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW + Duration::from_secs(1)).unwrap_err().code, "rtdb.multi/history-window");
    }
}
