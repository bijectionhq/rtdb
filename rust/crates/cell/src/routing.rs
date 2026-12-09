//! Cell routing for `rtdb-edge` ingress and the control process (Pass C §2, §4): `route/` resolves a name to its pool,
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
use crate::lifecycle::millis;
use crate::membership::{MemberStatus, Membership};
use crate::rank::{Candidate, K};
use crate::records::{NameRecord, RouteRecord};
use crate::registers::Registers;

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

type Rings = Lru<(Pool, Db), Cached<Ring>>;

#[derive(Clone)]
struct Ring {
    version: u64,
    candidates: Vec<Candidate>,
}

/// Cell-wide routing cache for `rtdb-edge` ingress and control routing.
pub struct CellRouter {
    wall: Arc<dyn WallClock>,
    registers: Registers,
    cell: Cell,
    ttl: Duration,
    schemas: Option<rtdb_history::admission::AdmittedSchemas>,
    routes: Mutex<Lru<String, Cached<Pool>>>,
    rings: Mutex<Rings>,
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
            rings: Mutex::new(Lru::new(ROUTE_CACHE_ENTRIES)),
            membership: Arc::default(),
        }
    }

    fn fresh<T: Clone>(&self, cached: Option<&mut Cached<T>>, now: Millis) -> Option<T> {
        cached
            .filter(|cached| now.saturating_sub(cached.at) < millis(self.ttl))
            .map(|cached| cached.value.clone())
    }

    /// The pool `name` routes to, from the cache or `route/`.
    pub async fn route(&self, name: &str) -> Result<Pool> {
        let now = crate::wall_millis(self.wall.as_ref());
        if let Some(pool) = self.fresh(self.routes.lock().get_mut(name), now) {
            return Ok(pool);
        }
        let Some(route) = self.registers.control_records().read_route(&self.cell, name).await? else {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route")));
        };
        self.routes
            .lock()
            .insert(name.to_owned(), Cached { value: route.value.pool.clone(), at: now }, 1);
        Ok(route.value.pool)
    }

    /// Resolves `name`: route, then name, then the ranked ring for its database. `Moved` refreshes the route once.
    pub async fn resolve(&self, name: &str) -> Result<Resolved> {
        for _ in 0..2 {
            let pool = self.route(name).await?;
            match self.registers.control_records().name(&pool, name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { db, .. }) => {
                    let candidates = self.ring(&pool, db);
                    return Ok(Resolved { pool, db, candidates });
                }
                Some(NameRecord::Moved { .. }) => self.forget(name),
                Some(NameRecord::Dropped { .. } | NameRecord::Retiring { .. }) | None => break,
            }
        }
        Err(Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} does not exist")))
    }

    pub fn membership(&self) -> &Arc<Membership> {
        &self.membership
    }

    /// The ranked members for `db` in the current membership version.
    pub fn ring(&self, pool: &Pool, db: Db) -> Vec<Candidate> {
        let Some(snapshot) = self.membership.pool(pool) else {
            return Vec::new();
        };
        let now = crate::wall_millis(self.wall.as_ref());
        let key = (pool.clone(), db);
        let cached = self.fresh(self.rings.lock().get_mut(&key), now);
        if let Some(ring) = cached.filter(|ring| ring.version == snapshot.version) {
            return ring
                .candidates
                .into_iter()
                .filter(|candidate| candidate.record.is_candidate(now, self.schemas.as_ref()))
                .collect();
        }
        let candidates = snapshot.rank(&db.to_string(), now, self.schemas.as_ref());
        if !candidates.is_empty() {
            let ring = Ring { version: snapshot.version, candidates: candidates.clone() };
            self.rings.lock().insert(key, Cached { value: ring, at: now }, 1);
        }
        candidates
    }

    pub fn forget(&self, name: &str) {
        self.routes.lock().remove(name);
    }

    pub fn pool_candidates(&self, name: &str, key: &str) -> Vec<String> {
        self.membership
            .pool(&Pool::new(name))
            .into_iter()
            .flat_map(|snapshot| snapshot.rank(key, crate::wall_millis(self.wall.as_ref()), self.schemas.as_ref()))
            .map(|candidate| candidate.record.addr().to_owned())
            .collect()
    }

    /// The member whose writer key is `writer`.
    pub async fn writer(&self, pool: &Pool, writer: KeyDigest) -> Result<Option<Candidate>> {
        let now = crate::wall_millis(self.wall.as_ref());
        // A writer that joined after the view was published is absent from it: only the register settles it.
        if let Some(view) = self.membership.pool(pool)
            && let MemberStatus::Live(record) = view.by_writer_key(writer, now)
        {
            return Ok(Some(Candidate::of(record)));
        }
        Ok(self
            .registers
            .control_records()
            .member_by_writer(pool, writer, now)
            .await?
            .map(Candidate::of))
    }

    /// Follows a node's answer for `name`, whose database is `db` in `pool`.
    pub async fn follow(&self, name: &str, pool: &Pool, db: Db, outcome: &Outcome) -> Result<Next> {
        match outcome {
            Outcome::Redirect { writer } => match self.writer(pool, *writer).await? {
                Some(candidate) => {
                    let mut rings = self.rings.lock();
                    if let Some(ring) = rings.get_mut(&(pool.clone(), db)) {
                        ring.value.candidates.retain(|other| other.key != candidate.key);
                        ring.value.candidates.insert(0, candidate.clone());
                        ring.value.candidates.truncate(K);
                    }
                    Ok(Next::To(candidate))
                }
                None => Err(Anomaly::from_code(crate::errors::WRITER_UNLISTED, format!("{db}'s writer advertises no member record yet; retry"))),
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
        let observed = records.read_route(&self.cell, name).await?;
        if records
            .name(pool, name)
            .await?
            .and_then(|observed| observed.value.serving())
            .is_none()
        {
            return Err(Anomaly::from_code(crate::errors::ROUTE, format!("{name} is not bound in {pool}")));
        }
        if let Some(route) = observed.as_ref().filter(|route| route.value.pool == *pool) {
            return Ok(route.value.clone());
        }
        records
            .put_route(&self.cell, name, observed.as_ref().map(|route| &route.tag), pool)
            .await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("{name}'s route moved; retry")))
    }

    pub async fn route_record(&self, name: &str) -> Result<Tagged<RouteRecord>> {
        self.registers.control_records().read_route(&self.cell, name).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route"))
        })
    }
}
