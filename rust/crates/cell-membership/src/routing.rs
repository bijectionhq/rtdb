//! Cell routing for `rtdb-edge` ingress and the control process: a name binding resolves an id and its route,
//! the pool's published [`PoolView`](crate::membership::PoolView) ranks the members to try, and a node's answer says
//! where the request goes next.

#[path = "routing_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod routing_step;

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use rtdb_budget::lru::Lru;
use bijection_effects::WallClock;
use rtdb_store::register::{Cell, Db, Millis, Pool, Tagged};
use rtdb_value::error::{Anomaly, Result};

use crate::outcome::Outcome;
use crate::dispatch::DispatchBudget;
use rtdb_cell_records::timing::millis;
use crate::membership::{DispatchQuery, DispatchResolution, HomeWriter, Membership, WriterPeer};
use rtdb_cell_records::records::{NameRecord, RouteRecord};
use rtdb_cell_records::registers::Registers;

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
            .filter(|cached| routing_step::within_ttl(routing_step::cache_age(now, cached.at), millis(self.ttl)))
            .map(|cached| cached.value.clone())
    }

    async fn routed_name(&self, name: &str) -> Result<RouteRecord> {
        if rtdb_effects::buggify!("cell_membership.routing.yield_before_resolve", 100_000) {
            rtdb_effects::yield_now().await;
        }
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if routing_step::read_cache(rtdb_effects::buggify!("cell_membership.routing.bypass_route_cache", 120_000))
            && let Some(route) = self.fresh(self.routes.lock().get_mut(name), now)
        {
            return Ok(route);
        }
        let Some(route) = self.registers.control_records().read_named_route(&self.cell, name).await? else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::UNKNOWN_NAME, format!("{name} has no route")));
        };
        self.routes
            .lock()
            .insert(name.to_owned(), Cached { value: route.value.clone(), at: now }, 1);
        Ok(route.value)
    }

    /// Resolves `name`: route, then name, then the ranked ring for its database. `Moved` refreshes the route once.
    pub async fn resolve(&self, name: &str) -> Result<Resolved> {
        use routing_step::Binding;
        let mut completed = 0;
        while routing_step::can_resolve(completed) {
            let route = self.routed_name(name).await?;
            completed = routing_step::after_lookup(completed);
            let pool = route.pool;
            let db = route.database;
            let observed = self.registers.control_records().name(&pool, name).await?;
            let binding = match observed.map(|record| record.value) {
                Some(NameRecord::Bound { db: bound, .. }) => routing_step::binding(bound.0.as_u128(), db.0.as_u128()),
                Some(NameRecord::Moved { .. }) => routing_step::unbound(true),
                Some(NameRecord::Dropped { .. } | NameRecord::Retiring { .. }) | None => routing_step::unbound(false),
            };
            match binding {
                Binding::Serve => return Ok(Resolved { candidates: self.ring(&pool, db), pool, db }),
                Binding::Refresh => self.forget(name),
                Binding::Stop => break,
            }
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::UNKNOWN_NAME, format!("{name} does not exist")))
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

    fn forget(&self, name: &str) {
        self.routes.lock().remove(name);
    }

    /// Ranked members including the registered identity the ingress must authenticate before forwarding a call.
    pub fn ranked_members(&self, name: &str, key: &str) -> impl Iterator<Item = Candidate> {
        self.membership
            .pool(&Pool::new(name))
            .into_iter()
            .flat_map(|snapshot| snapshot.rank(key, rtdb_cell_records::timing::wall_millis(self.wall.as_ref()), self.schemas.as_ref()))
    }

    pub async fn resolve_dispatch(&self, pool: &Pool, key: &str, budget: &DispatchBudget) -> DispatchResolution {
        let query = DispatchQuery { cell: &self.cell, pool, key, schemas: self.schemas.as_ref() };
        self.membership.resolve_dispatch(&self.registers, &self.wall, query, budget).await
    }

    /// Reopen a ranked writer's exact advertisement after its advertised address could not be reached.
    pub async fn changed_dispatch_address(&self, target: &WriterPeer, budget: &DispatchBudget) -> Result<Option<WriterPeer>> {
        Membership::reopen_writer_address(
            &self.registers.control_records(), target, self.schemas.as_ref(), self.wall.as_ref(), budget,
        ).await
    }

    /// Follows a node's answer for `name`, whose database is `db` in `pool`.
    pub async fn follow(&self, name: &str, pool: &Pool, db: Db, outcome: &Outcome, deadline: &DispatchBudget) -> Result<Next> {
        match outcome {
            Outcome::Redirect { writer } => match self.membership.resolve_local_writer(
                &self.registers.control_records(), &self.cell, pool, *writer, self.wall.as_ref(), deadline,
            ).await? {
                HomeWriter::Live(candidate) => Ok(Next::To(candidate)),
                HomeWriter::Unknown => Err(Anomaly::from_code(rtdb_cell_records::errors::WRITER_UNLISTED, format!("{db}'s writer advertises no member record yet; retry"))),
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
        let serving = records.name(pool, name).await?.and_then(|observed| observed.value.serving());
        let Ok(db) = routing_step::route_target(serving) else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ROUTE, format!("{name} is not bound in {pool}")));
        };
        records.route_name_to(&self.cell, name, pool, db).await
    }

    pub async fn route_record(&self, name: &str) -> Result<Tagged<RouteRecord>> {
        self.registers.control_records().read_named_route(&self.cell, name).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::UNKNOWN_NAME, format!("{name} has no route"))
        })
    }
}
