//! The edge and the control plane on the registers (SPEC r4 §4, §5.1, §5.3).
//!
//! Ingress caches `route/<cell>/<name>` and the members it ranked, reads `name/<pool>/<name>` and sends a request to
//! the first ranked candidate. A cache that is stale (a route that moved, a ring missing a member, a writer that moved)
//! costs a redirect, never safety: the node re-reads the head and answers [`Outcome::Redirect`] with the writer's key,
//! or [`Outcome::Elsewhere`] with the pool, and the edge follows it ([`Edge::follow`]).
//!
//! Pool nodes record lifecycle routes. Operators can repair, move or change the tier of a route.

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use rtdb_store::directory::{Cell, Db, FormatVersion, Millis, Pool, Put, Registers, Tagged};
use rtdb_identity::Clock as _;
use rtdb_store::directory::registers::name::NameRecord;
use rtdb_store::directory::registers::route::{RouteRecord, Tier};
use logkeeper_contract::KeyDigest;
use rtdb_types::{Anomaly, AnomalyCategory, Result, lru::Lru};

use super::decide::Outcome;
use super::lifecycle::{CellLifecycle, millis};
use super::membership::Membership;
use super::rank::{Candidate, K};
use rtdb_store::directory::store::Tag;
use super::seam::Fut;

/// A name as the edge resolved it: its pool, its database, and the members to try, best first.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved {
    pub pool: Pool,
    pub db: Db,
    pub candidates: Vec<Candidate>,
}

/// Where a request goes next, after a node answered it.
#[derive(Clone, Debug, PartialEq)]
pub enum Next {
    Answered,
    /// To this member: the writer the head names.
    To(Candidate),
    /// Resolve again: the name moved pools or the route was stale.
    Resolve,
    Gone,
}

const ROUTE_CACHE_ENTRIES: usize = 4_096;

struct Cached<T> {
    value: T,
    at: Millis,
}

/// The edge's caches over the registers.
pub struct Edge {
    clock: &'static dyn rtdb_types::HostClock,
    registers: Registers,
    cell: Cell,
    ttl: Duration,
    format: Option<FormatVersion>,
    routes: Mutex<Lru<String, Cached<Pool>>>,
    rings: Mutex<Rings>,
    membership: Arc<Membership>,
}

/// Each database's ring of candidate writers, as last read.
type Rings = Lru<(Pool, Db), Cached<Ring>>;

#[derive(Clone)]
struct Ring {
    version: Tag,
    candidates: Vec<Candidate>,
}

impl Edge {
    pub fn new(registers: Registers, cell: Cell, ttl: Duration, format: Option<FormatVersion>, clock: &'static dyn rtdb_types::HostClock) -> Self {
        Self { registers, cell, ttl, format, clock, routes: Mutex::new(Lru::new(ROUTE_CACHE_ENTRIES)),
            rings: Mutex::new(Lru::new(ROUTE_CACHE_ENTRIES)), membership: Arc::default() }
    }

    fn fresh<T: Clone>(&self, cached: Option<&mut Cached<T>>, now: Millis) -> Option<T> {
        cached.filter(|cached| now.saturating_sub(cached.at) < millis(self.ttl)).map(|cached| cached.value.clone())
    }

    /// The pool `name` routes to, from the cache or `route/`.
    pub async fn route(&self, name: &str) -> Result<Pool> {
        let now = self.clock.unix_millis();
        if let Some(pool) = self.fresh(self.routes.lock().get_mut(name), now) { return Ok(pool); }
        let Some(route) = self.registers.routes().route(&self.cell, name).await? else {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} has no route")));
        };
        self.routes.lock().insert(name.to_owned(), Cached { value: route.value.pool.clone(), at: now }, 1);
        Ok(route.value.pool)
    }

    /// Resolves `name`: route, then name, then the ranked ring for its database. `Moved` refreshes the route once.
    pub async fn resolve(&self, name: &str) -> Result<Resolved> {
        for _ in 0..2 {
            let pool = self.route(name).await?;
            match self.registers.names().name(&pool, name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { db, .. }) => {
                    let candidates = self.ring(&pool, db);
                    return Ok(Resolved { pool, db, candidates });
                }
                Some(NameRecord::Moved { .. }) => self.forget(name),
                Some(NameRecord::Dropped { .. }) | None => break,
            }
        }
        Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} does not exist")))
    }

    pub fn membership(&self) -> &Arc<Membership> { &self.membership }

    pub async fn refresh_membership(&self) -> Result<()> { self.membership.refresh_all(&self.registers).await }

    /// The ranked members for `db` in the current membership version.
    pub fn ring(&self, pool: &Pool, db: Db) -> Vec<Candidate> {
        let Some(snapshot) = self.membership.pool(pool) else { return Vec::new(); };
        let now = self.clock.unix_millis();
        let key = (pool.clone(), db);
        let cached = self.fresh(self.rings.lock().get_mut(&key), now);
        if let Some(ring) = cached.filter(|ring| ring.version == snapshot.version) {
            return ring.candidates.into_iter().filter(|candidate| candidate.record.is_candidate(now, self.format)).collect();
        }
        let candidates = snapshot.rank(&db.to_string(), now, self.format);
        if !candidates.is_empty() {
            let ring = Ring { version: snapshot.version.clone(), candidates: candidates.clone() };
            self.rings.lock().insert(key, Cached { value: ring, at: now }, 1);
        }
        candidates
    }

    pub fn forget(&self, name: &str) { self.routes.lock().remove(name); }

    pub fn pool_candidates(&self, name: &str) -> Vec<String> {
        self.membership.pool(&Pool::new(name)).into_iter()
            .flat_map(|snapshot| snapshot.rank(name, self.clock.unix_millis(), self.format))
            .map(|candidate| candidate.record.addr).collect()
    }

    /// The member whose writer key is `writer`, through its writer alias: two reads, never a listing of the pool.
    pub async fn writer(&self, pool: &Pool, writer: KeyDigest) -> Result<Option<Candidate>> {
        Ok(self.registers.members().member_by_writer(pool, &writer_digest(writer)).await?.map(|(key, record)| Candidate { key, record }))
    }

    /// Follows a node's answer for `name`, whose database is `db` in `pool`.
    pub async fn follow(&self, name: &str, pool: &Pool, db: Db, outcome: &Outcome) -> Result<Next> {
        match outcome {
            Outcome::Redirect { writer } => match self.writer(pool, *writer).await? {
                Some(candidate) => {
                    // Put the writer first in the cached ring, so the next request goes straight there.
                    let mut rings = self.rings.lock();
                    if let Some(ring) = rings.get_mut(&(pool.clone(), db)) {
                        ring.value.candidates.retain(|other| other.key != candidate.key);
                        ring.value.candidates.insert(0, candidate.clone());
                        ring.value.candidates.truncate(K);
                    }
                    Ok(Next::To(candidate))
                }
                None => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-unlisted",
                    format!("{db}'s writer advertises no member record yet; retry"))),
            },
            Outcome::Elsewhere { .. } => {
                self.forget(name);
                Ok(Next::Resolve)
            }
            Outcome::Gone => Ok(Next::Gone),
            _ => Ok(Next::Answered),
        }
    }
}

/// The member record a node advertises: its writer key is how a redirect finds it.
pub fn writer_digest(key: KeyDigest) -> String { key.iter().map(|byte| format!("{byte:02x}")).collect() }

/// One pool's side of a pool move: the steps a node of that pool runs ([`CellLifecycle`] on the node itself, or the
/// control process's proxy that sends each step to a node of the pool).
pub trait PoolSide: Send + Sync {
    fn pool(&self) -> &Pool;
    /// In `A`: flush as a park does, then `End{root, successor: to}`.
    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome>;
    /// In `B`: adopt the head, bind the name and move the route.
    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome>;
    /// In `A`, after the route moved: `Bound{db} → Moved{to}`.
    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome>;
}

impl PoolSide for CellLifecycle {
    fn pool(&self) -> &Pool { CellLifecycle::pool(self) }

    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> { Box::pin(CellLifecycle::move_out(self, name, to)) }

    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome> {
        Box::pin(CellLifecycle::adopt_routed(self, name, from, db))
    }

    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> { Box::pin(CellLifecycle::mark_moved(self, name, to)) }
}

impl<T: PoolSide + ?Sized> PoolSide for std::sync::Arc<T> {
    fn pool(&self) -> &Pool { (**self).pool() }
    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> { (**self).move_out(name, to) }
    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome> { (**self).adopt_moved(name, from, db) }
    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> { (**self).mark_moved(name, to) }
}

/// The history window of a name, as the control process reaches it through its pool: the window in effect, and setting
/// it on the writer. [`Control::set_tier`] narrows a downgraded name's window through it.
pub trait WindowSide: Send + Sync {
    /// The window `name`'s database keeps; `None` when the name binds nothing (dropped, moved away).
    fn history_window<'a>(&'a self, name: &'a str) -> Fut<'a, Option<Duration>>;
    /// Sets the window on the writer; the node re-checks it against the route's tier.
    fn set_history_window<'a>(&'a self, name: &'a str, window: Duration) -> Fut<'a, Outcome>;
}

impl WindowSide for CellLifecycle {
    fn history_window<'a>(&'a self, name: &'a str) -> Fut<'a, Option<Duration>> {
        Box::pin(async move {
            match CellLifecycle::restore_points(self, name).await? {
                (Outcome::Done, Some(points)) => Ok(Some(Duration::from_secs(points.readable_floor.history_window_secs))),
                (Outcome::Gone | Outcome::Elsewhere { .. }, _) => Ok(None),
                (other, _) => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/history-window-unread",
                    format!("{name}'s window was not read here ({other:?}); retry"))),
            }
        })
    }

    fn set_history_window<'a>(&'a self, name: &'a str, window: Duration) -> Fut<'a, Outcome> {
        Box::pin(CellLifecycle::set_history_window(self, name, window))
    }
}

/// Conditional route operations and cross-pool coordination.
pub struct Control {
    pub registers: Registers,
    pub cell: Cell,
}

impl Control {
    /// Routes a new name to `pool`. Create-only, so two creates of one name race on `route/` too. A route left by a
    /// name dropped in its previous pool can be CASed to `pool`. An unfinished create retains its claim in that pool.
    ///
    /// The route carries `tier`; a retry with the same pool and tier finds its own route and goes on. A route to the
    /// same pool with another tier is rewritten only while the name binds nothing there.
    pub async fn route_new(&self, name: &str, pool: &Pool, tier: Tier) -> Result<()> {
        let taken = |why: &str| Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{name} {why}"))
            .with_context("name", name.to_string().into());
        let wanted = RouteRecord::new(pool.clone(), tier);
        let observed = self.registers.routes().route(&self.cell, name).await?;
        if let Some(route) = &observed {
            if route.value == wanted { return Ok(()); }
            match self.registers.names().name(&route.value.pool, name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { .. } | NameRecord::Moved { .. }) if route.value.pool == *pool => {
                    return Err(taken(format!("is bound in {pool} as {}", route.value.tier).as_str()));
                }
                Some(NameRecord::Bound { .. } | NameRecord::Moved { .. }) => return Err(taken("routes to another pool")),
                None if route.value.pool != *pool => return Err(taken("is being bound in another pool")),
                Some(NameRecord::Dropped { .. }) | None => {}
            }
        }
        match self.registers.routes().put_route(&self.cell, name, observed.as_ref().map(|route| &route.tag), &wanted).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => Err(taken("was routed concurrently")),
        }
    }

    /// The operator's route write: `route → pool`, only once `pool`'s name binds a database. Repairs a route a crashed
    /// pool move or create left behind; never points the edge at a pool that does not serve the name.
    pub async fn route_to(&self, name: &str, pool: &Pool) -> Result<()> {
        if self.registers.names().name(pool, name).await?.and_then(|observed| observed.value.serving()).is_none() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/route", format!("{name} is not bound in {pool}")));
        }
        let observed = self.registers.routes().route(&self.cell, name).await?;
        if observed.as_ref().is_some_and(|route| route.value.pool == *pool) { return Ok(()); }
        // A repaired route keeps the tier it had; a name with no route left is `Standard` until `set_tier` says otherwise.
        let tier = observed.as_ref().map_or_else(Tier::default, |route| route.value.tier);
        match self.registers.routes().put_route(&self.cell, name, observed.as_ref().map(|route| &route.tag), &RouteRecord::new(pool.clone(), tier)).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}'s route moved; retry"))),
        }
    }

    /// Pool move step 5: `route A → B`, only once `B`'s name binds the database (step 4 done).
    pub async fn move_route(&self, name: &str, from: &Pool, to: &Pool) -> Result<()> {
        if self.registers.names().name(to, name).await?.and_then(|observed| observed.value.serving()).is_none() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/move", format!("{name} is not bound in {to} yet")));
        }
        let Some(route) = self.registers.routes().route(&self.cell, name).await? else {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} has no route")));
        };
        if route.value.pool == *to { return Ok(()); }
        if route.value.pool != *from {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move", format!("{name} routes to {}, not {from}", route.value.pool)));
        }
        match self.registers.routes().put_route(&self.cell, name, Some(&route.tag), &RouteRecord::new(to.clone(), route.value.tier)).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}'s route moved; retry"))),
        }
    }

    /// `name`'s route as the register holds it now (never the edge's cache: a tier just changed must bind).
    pub async fn route_record(&self, name: &str) -> Result<Tagged<RouteRecord>> {
        self.registers.routes().route(&self.cell, name).await?
            .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} has no route")))
    }

    /// Sets `name`'s tier (O7): the route first, by CAS, then, when the tier's cap is below 35 days (a downgrade to
    /// `Free`), the window narrowed to that cap if it is wider. An upgrade changes only the route: the window widens
    /// only when the operator sets it. Idempotent: a retry finds the route already rewritten and re-checks the window,
    /// so a downgrade whose narrowing failed is finished by sending it again.
    pub async fn set_tier(&self, name: &str, tier: Tier, side: &(impl WindowSide + ?Sized)) -> Result<Outcome> {
        let route = self.route_record(name).await?;
        if route.value.tier != tier {
            match self.registers.routes().put_route(&self.cell, name, Some(&route.tag), &RouteRecord::new(route.value.pool.clone(), tier)).await? {
                Put::Applied(_) => {}
                Put::Conflict => {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}'s route changed; retry")));
                }
            }
        }
        let cap = tier.max_history_window();
        if cap >= rtdb_fold::meta::MAX_HISTORY_WINDOW { return Ok(Outcome::Done); }
        match side.history_window(name).await? {
            None => Ok(Outcome::Gone),
            Some(window) if window > cap => side.set_history_window(name, cap).await,
            Some(_) => Ok(Outcome::Done),
        }
    }

    /// A pool move end to end (SPEC r4 §3.3): `A` ends the head with its successor, `B` adopts it and binds the name,
    /// the route moves, and `A`'s name becomes `Moved{B}`. Each step is idempotent, so a crashed move is finished by
    /// running it again.
    pub async fn pool_move(&self, name: &str, a: &(impl PoolSide + ?Sized), b: &(impl PoolSide + ?Sized)) -> Result<()> {
        let db = match self.registers.names().name(a.pool(), name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => db,
            Some(NameRecord::Moved { pool }) if pool == *b.pool() => {
                let Some(db) = self.registers.names().name(b.pool(), name).await?.and_then(|observed| observed.value.serving()) else {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/move", format!("{name} is moving")));
                };
                db
            }
            _ => return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} is not bound in {}", a.pool()))),
        };
        match a.move_out(name, b.pool()).await? {
            Outcome::Elsewhere { pool } if pool == *b.pool() => {}
            Outcome::Done => {}
            other => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/move", format!("{name}: the old pool answered {other:?}"))),
        }
        if b.adopt_moved(name, a.pool(), db).await? != Outcome::Done {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/move", format!("{name}: the destination did not adopt the database")));
        }
        a.mark_moved(name, b.pool()).await?;
        Ok(())
    }
}
