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
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};

use rtdb_cell_records::outcome::Outcome;
use crate::dispatch::DispatchBudget;
use rtdb_cell_registers::timing::millis;
use crate::membership::{DispatchQuery, DispatchResolution, HomeWriter, Membership, WriterPeer};
use rtdb_cell_registers::records::{NameRecord, RouteRecord};
use rtdb_cell_registers::registers::Registers;

use crate::rank::Candidate;
use rtdb_domain::names::PoolName;

impl rtdb_cell_records::routing::CellRouter for MembershipRouter {
    fn home(&self, database: DatabaseId, told: Option<u64>) -> futures::future::BoxFuture<'_, Result<Option<PoolName>>> {
        Box::pin(async move {
            MembershipRouter::home(self, database, told).await?.map(|pool| PoolName::try_from(pool.as_str().to_owned())).transpose()
        })
    }

    fn home_by_name<'a>(&'a self, name: &'a str) -> futures::future::BoxFuture<'a, Result<Option<PoolName>>> {
        Box::pin(async move {
            let name = rtdb_cell_registers::name::DatabaseName::parse(name)?;
            match self.resolve(name.as_str()).await {
                Ok(resolved) => PoolName::try_from(resolved.pool.as_str().to_owned()).map(Some),
                Err(error) if error.code == rtdb_cell_registers::errors::UNKNOWN_NAME => Ok(None),
                Err(error) => Err(error),
            }
        })
    }

    fn candidates(&self, pool: &str, hint: &str, limit: usize) -> Vec<rtdb_cell_records::routing::Candidate> {
        self.ranked_members(pool, hint).take(limit).map(|member| {
            let record = member.record;
            rtdb_cell_records::routing::Candidate {
                node: record.node.as_str().to_owned(),
                address: record.addr().to_owned(),
                client: record.client().map(str::to_owned),
                writer_key: record.writer_key(),
            }
        }).collect()
    }
}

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
pub struct MembershipRouter {
    wall: Arc<dyn WallClock>,
    registers: Registers,
    cell: Cell,
    ttl: Duration,
    schemas: Option<rtdb_history::admission::AdmittedSchemas>,
    routes: Mutex<Lru<String, Cached<RouteRecord>>>,
    /// The routes that callers asked for by the id of their database.
    homes: Mutex<Lru<Db, Cached<RouteRecord>>>,
    membership: Arc<Membership>,
}

fn observed_binding(observed: Option<NameRecord>, db: Db) -> routing_step::Binding {
    let (bound, moved) = match observed {
        Some(NameRecord::Bound { db, .. }) => (Some(db.0.as_u128()), false),
        Some(NameRecord::Moved { .. }) => (None, true),
        Some(NameRecord::Dropped { .. } | NameRecord::Retiring { .. }) | None => (None, false),
    };
    routing_step::lookup_step(bound, moved, db.0.as_u128())
}

impl MembershipRouter {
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
            homes: Mutex::new(Lru::new(ROUTE_CACHE_ENTRIES)),
            membership: Arc::default(),
        }
    }

    fn fresh<T: Clone>(&self, cached: Option<&mut Cached<T>>, now: Millis) -> Option<T> {
        cached
            .filter(|cached| routing_step::within_ttl(routing_step::cache_age(now, cached.at), millis(self.ttl)))
            .map(|cached| cached.value.clone())
    }

    async fn routed_name(&self, name: &str) -> Result<RouteRecord> {
        if rtdb_buggify::buggify!("cell_membership.routing.yield_before_resolve", 100_000) {
            rtdb_effects::yield_now().await;
        }
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let bypass = rtdb_buggify::buggify!("cell_membership.routing.bypass_route_cache", 120_000);
        if let Some(route) = routing_step::cached_route(bypass, || self.fresh(self.routes.lock().get_mut(name), now)) {
            return Ok(route);
        }
        let Some(route) = self.registers.control_records().read_named_route(&self.cell, name).await? else {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::UNKNOWN_NAME, format!("{name} has no route")));
        };
        self.routes
            .lock()
            .insert(name.to_owned(), Cached { value: route.value.clone(), at: now }, 1);
        Ok(route.value)
    }

    /// The pool that the route of `database` names, or `None` if it has no route. `told` is the route generation that a
    /// node told the caller: a cached route below it is read again.
    pub async fn home(&self, database: DatabaseId, told: Option<u64>) -> Result<Option<Pool>> {
        let database = Db(database.uuid());
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let bypass = rtdb_buggify::buggify!("cell_membership.routing.bypass_home_cache", 120_000);
        if let Some(route) = routing_step::cached_route(bypass, || self.fresh(self.homes.lock().get_mut(&database), now))
            .filter(|route| routing_step::reaches(route.generation.0, told))
        {
            return Ok(Some(route.pool));
        }
        let Some(route) = self.registers.control_records().read_route(&self.cell, database).await? else {
            self.homes.lock().remove(&database);
            return Ok(None);
        };
        let pool = route.value.pool.clone();
        self.homes.lock().insert(database, Cached { value: route.value, at: now }, 1);
        Ok(Some(pool))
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
            let binding = observed_binding(observed.map(|record| record.value), db);
            match binding {
                Binding::Serve => return Ok(Resolved { candidates: self.ring(&pool, db), pool, db }),
                Binding::Refresh => self.forget(name),
                Binding::Stop => break,
            }
        }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::UNKNOWN_NAME, format!("{name} does not exist")))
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
            .flat_map(|snapshot| snapshot.rank(key, rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()), self.schemas.as_ref()))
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
    pub async fn follow(&self, name: &str, pool: &Pool, db: Db, outcome: &Outcome<Db, Pool>, deadline: &DispatchBudget) -> Result<Next> {
        match outcome {
            Outcome::Redirect { writer } => {
                let observed = self.membership.resolve_local_writer(
                    &self.registers.control_records(), &self.cell, pool, *writer, self.wall.as_ref(), deadline,
                ).await?;
                redirect_writer(observed, db)
            }
            Outcome::Elsewhere { .. } => {
                self.forget(name);
                Ok(Next::Resolve)
            }
            Outcome::Gone => Ok(Next::Gone),
            Outcome::Done | Outcome::Created { .. } | Outcome::Writing { .. } => Ok(Next::Answered),
        }
    }
}

fn redirect_writer(observed: HomeWriter, db: Db) -> Result<Next> {
    let writer = match observed {
        HomeWriter::Live(candidate) => Some(candidate),
        HomeWriter::Unknown => None,
    };
    routing_step::redirect(writer, || Anomaly::from_code(
        rtdb_cell_registers::errors::WRITER_UNLISTED, format!("{db}'s writer advertises no member record yet; retry"),
    )).map(Next::To)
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
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ROUTE, format!("{name} is not bound in {pool}")));
        };
        records.route_name_to(&self.cell, name, pool, db).await
    }

    pub async fn route_record(&self, name: &str) -> Result<Tagged<RouteRecord>> {
        self.registers.control_records().read_named_route(&self.cell, name).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::UNKNOWN_NAME, format!("{name} has no route"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_database_is_found_by_its_id_and_a_told_move_passes_over_the_cached_route() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let (cell, first, second) = (Cell::new("c"), Pool::new("pool-a"), Pool::new("pool-b"));
        let router = MembershipRouter::new(registers.clone(), cell.clone(), Duration::from_secs(600), None, rtdb_effects::system::wall());
        let database = DatabaseId([7; 16]);
        let db = Db(database.uuid());
        assert_eq!(router.home(database, None).await.unwrap(), None);

        records.claim_route(&cell, "orders", &first, db, true).await.unwrap();
        assert_eq!(router.home(database, None).await.unwrap(), Some(first.clone()), "an absent route is not remembered");
        records.put_name(&second, "orders", None, &NameRecord::Bound { db, share: None, read_fanout: None }).await.unwrap();
        let moved = records.route_name_to(&cell, "orders", &second, db).await.unwrap();
        assert_eq!(router.home(database, None).await.unwrap(), Some(first));
        let ingress: &dyn rtdb_cell_records::routing::CellRouter = &router;
        assert_eq!(ingress.home_by_name("missing").await.unwrap(), None);
        let home = ingress.home(database, Some(moved.generation.0)).await.unwrap().unwrap();
        assert_eq!(ingress.home_by_name("orders").await.unwrap(), Some(home.clone()));
        assert_eq!(home.as_str(), second.as_str());
        assert_eq!(router.home(database, None).await.unwrap(), Some(second), "the newer route replaced the cached one");
    }
}
