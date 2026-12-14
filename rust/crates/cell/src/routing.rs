//! Cell routing for `rtdb-edge` ingress and the control process: a name binding resolves an id and its route,
//! the pool's published [`PoolView`](crate::membership::PoolView) ranks the members to try, and a node's answer says
//! where the request goes next.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::KeyDigest;
use parking_lot::Mutex;
use rtdb_budget::lru::Lru;
use rtdb_effects::WallClock;
use rtdb_store::register::{Cell, Db, Millis, Pool, Tagged};
use rtdb_value::error::{Anomaly, Result};

use crate::decide::Outcome;
use crate::lifecycle::DispatchBudget;
use crate::lifecycle::millis;
use crate::membership::{DispatchQuery, DispatchResolution, HomeWriter, Membership, WriterPeer};
use crate::records::{NameRecord, RouteRecord};
use crate::registers::Registers;

pub use crate::rank::Candidate;


/// A name as the router resolved it: its pool, its database, and the members to try, best first.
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
    To(WriterPeer),
    /// Resolve again: the name moved pools or the route was stale.
    Resolve,
    Gone,
}

const ROUTE_CACHE_ENTRIES: usize = 4_096;

struct Cached<T> {
    value: T,
    at: Millis,
}

/// Cell-wide routing cache for `rtdb-edge` ingress and control routing.
pub struct CellRouter {
    wall: Arc<dyn WallClock>,
    registers: Registers,
    cell: Cell,
    ttl: Duration,
    schemas: Option<rtdb_history::admission::AdmittedSchemas>,
    routes: Mutex<Lru<String, Cached<RouteRecord>>>,
    membership: Arc<Membership>,
}

impl CellRouter {
    pub fn new(
        registers: Registers,
        cell: Cell,
        ttl: Duration,
        schemas: Option<rtdb_history::admission::AdmittedSchemas>,
        wall: Arc<dyn WallClock>,
    ) -> Self {
        Self {
            registers,
            cell,
            ttl,
            schemas,
            wall,
            routes: Mutex::new(Lru::new(ROUTE_CACHE_ENTRIES)),
            membership: Arc::default(),
        }
    }

    fn fresh<T: Clone>(&self, cached: Option<&mut Cached<T>>, now: Millis) -> Option<T> {
        cached
            .filter(|cached| now.saturating_sub(cached.at) < millis(self.ttl))
            .map(|cached| cached.value.clone())
    }

    /// The pool of the database to which the name is bound.
    pub async fn route(&self, name: &str) -> Result<Pool> {
        Ok(self.routed_name(name).await?.pool)
    }

    async fn routed_name(&self, name: &str) -> Result<RouteRecord> {
        let now = crate::wall_millis(self.wall.as_ref());
        if let Some(route) = self.fresh(self.routes.lock().get_mut(name), now) {
            return Ok(route);
        }
        let Some(route) = self.registers.control_records().read_named_route(&self.cell, name).await? else {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route")));
        };
        self.routes
            .lock()
            .insert(name.to_owned(), Cached { value: route.value.clone(), at: now }, 1);
        Ok(route.value)
    }

    /// Resolves `name`: route, then name, then the ranked ring for its database. `Moved` refreshes the route once.
    pub async fn resolve(&self, name: &str) -> Result<Resolved> {
        for _ in 0..2 {
            let route = self.routed_name(name).await?;
            let pool = route.pool;
            match self.registers.control_records().name(&pool, name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { db, .. }) if db == route.database => {
                    let candidates = self.ring(&pool, db);
                    return Ok(Resolved { pool, db, candidates });
                }
                Some(NameRecord::Moved { .. } | NameRecord::Bound { .. }) => self.forget(name),
                Some(NameRecord::Dropped { .. } | NameRecord::Retiring { .. }) | None => break,
            }
        }
        Err(Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} does not exist")))
    }

    pub fn membership(&self) -> &Arc<Membership> {
        &self.membership
    }

    pub fn with_membership(mut self, membership: Arc<Membership>) -> Self {
        self.membership = membership;
        self
    }

    /// The ranked members for `db` in the current membership version.
    pub fn ring(&self, pool: &Pool, db: Db) -> Vec<Candidate> {
        self.ranked_members(pool.as_str(), &db.to_string()).collect()
    }

    pub fn forget(&self, name: &str) {
        self.routes.lock().remove(name);
    }

    /// Ranked members including the registered identity the ingress must authenticate before forwarding a call.
    pub fn ranked_members(&self, name: &str, key: &str) -> impl Iterator<Item = Candidate> {
        self.membership
            .pool(&Pool::new(name))
            .into_iter()
            .flat_map(|snapshot| snapshot.rank(key, crate::wall_millis(self.wall.as_ref()), self.schemas.as_ref()))
    }

    pub(crate) async fn resolve_dispatch(&self, pool: &Pool, key: &str, budget: DispatchBudget) -> DispatchResolution {
        let query = DispatchQuery { cell: &self.cell, pool, key, schemas: self.schemas.as_ref() };
        self.membership.resolve_dispatch(&self.registers, &self.wall, query, budget).await
    }

    /// Reopen a ranked writer's exact advertisement after its advertised address could not be reached.
    pub(crate) async fn changed_dispatch_address(&self, target: &WriterPeer, budget: DispatchBudget) -> Result<Option<WriterPeer>> {
        let pool = target.pool();
        let records = self.registers.control_records();
        let Some(member) = budget.run(records.read_member(pool, target.node())).await.transpose()?.flatten() else {
            return Ok(None);
        };
        let member = member.value;
        let now = crate::wall_millis(self.wall.as_ref());
        if member.writer_key() != Some(target.writer()) || member.addr() == target.addr()
            || !member.is_candidate(now, self.schemas.as_ref())
        {
            return Ok(None);
        }
        Ok(WriterPeer::observed(&self.cell, pool, &member, member.expires_at_millis))
    }

    /// The member whose writer key is `writer`.
    async fn writer(&self, pool: &Pool, writer: KeyDigest, deadline: tokio::time::Instant) -> Result<HomeWriter> {
        if tokio::time::Instant::now() >= deadline { return Ok(HomeWriter::Unknown); }
        let now = crate::wall_millis(self.wall.as_ref());
        if let Some(peer) = self.membership.published_writer_peer(&self.cell, pool, writer, now) {
            return Ok(HomeWriter::Live(peer));
        }
        Membership::resolve_home_writer(
            &self.registers.control_records(), &self.cell, pool, pool, writer, self.wall.as_ref(), deadline,
        ).await
    }

    /// Follows a node's answer for `name`, whose database is `db` in `pool`.
    pub async fn follow(&self, name: &str, pool: &Pool, db: Db, outcome: &Outcome, deadline: tokio::time::Instant) -> Result<Next> {
        match outcome {
            Outcome::Redirect { writer } => match self.writer(pool, *writer, deadline).await? {
                HomeWriter::Live(candidate) => Ok(Next::To(candidate)),
                HomeWriter::Unknown => Err(Anomaly::from_code(crate::errors::WRITER_UNLISTED, format!("{db}'s writer advertises no member record yet; retry"))),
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

/// Conditional route operations and cross-pool coordination.
pub struct RouteControl {
    pub registers: Registers,
    pub cell: Cell,
}

impl RouteControl {
    /// Points `name`'s route at `pool`, which must bind it, and answers the route that names `pool`.
    pub async fn route_to(&self, name: &str, pool: &Pool) -> Result<RouteRecord> {
        let records = self.registers.control_records();
        let Some(db) = records.name(pool, name).await?.and_then(|observed| observed.value.serving()) else {
            return Err(Anomaly::from_code(crate::errors::ROUTE, format!("{name} is not bound in {pool}")));
        };
        records.route_name_to(&self.cell, name, pool, db).await
    }

    pub async fn route_record(&self, name: &str) -> Result<Tagged<RouteRecord>> {
        self.registers.control_records().read_named_route(&self.cell, name).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route"))
        })
    }
}
