//! Passive routing port for `rtdb-edge` (`RoutingPort`, Pass C §2, §4, I05-29).
//!
//! Resolves database names through [`ControlRecords`] routes and [`PoolMembership`] without
//! shadowing `rtdb-edge` or duplicating hex digest helpers.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::KeyDigest;
use parking_lot::Mutex;
use rtdb_budget::lru::Lru;
use rtdb_budget::runtime::HostClock;
use rtdb_store::{
    PutOutcome, Tag,
    directory::{Cell, Db, FormatVersion, Millis, Pool, Tagged},
};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::decide::Outcome;
use crate::lifecycle::{CellLifecycle, millis};
use crate::membership::Membership;
use crate::membership::pool::{MemberStatus, PoolMembership};
use crate::name::DatabaseName;
use crate::rank::{Candidate, K};
use crate::records::{ControlRecords, MemberRecord, NameRecord};
use crate::registers::{
    Registers,
    route::{RouteRecord as LegacyRouteRecord, Tier},
};
use crate::seam::Fut;

/// Canonical lowercase hex formatting of a 32-byte writer key digest (I05-29: one helper).
pub fn writer_key_hex(digest: [u8; 32]) -> String {
    rtdb_value::ordered_hex::hex_bytes(&digest)
}

/// Passive routing facade consumed by `rtdb-edge`.
pub struct RoutingPort {
    clock: &'static dyn HostClock,
    cell: Cell,
    records: ControlRecords,
    membership: Arc<PoolMembership>,
}

impl RoutingPort {
    pub fn new(
        clock: &'static dyn HostClock,
        cell: Cell,
        records: ControlRecords,
        membership: Arc<PoolMembership>,
    ) -> Self {
        Self { clock, cell, records, membership }
    }

    /// Resolves the pool `name` currently routes to.
    pub async fn pool_of(&self, name: &DatabaseName) -> Result<Pool> {
        let key = self.records.route_key(&self.cell, name)?;
        let Some(tagged) = self.records.routes().read(&key).await? else {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb.multi/unknown-name",
                format!("{name} has no route"),
            ));
        };
        Ok(tagged.value.pool)
    }

    /// Ranked placement candidates for `db`, filtered by `required_format`.
    pub fn candidates(&self, db: Db, required_format: Option<u32>) -> Option<Vec<MemberRecord>> {
        let now = crate::wall_millis(self.clock);
        self.membership.candidates(&db.to_string(), now, required_format)
    }

    /// Resolves a redirect writer key through [`PoolMembership`], preserving `Live | Absent | Unknown`.
    pub fn redirect_target(&self, writer_key: [u8; 32]) -> MemberStatus {
        self.membership.by_writer_key(writer_key, crate::wall_millis(self.clock))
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
    version: Tag,
    candidates: Vec<Candidate>,
}

/// Cell-wide routing cache for `rtdb-edge` ingress and control routing.
pub struct CellRouter {
    clock: &'static dyn HostClock,
    registers: Registers,
    cell: Cell,
    ttl: Duration,
    format: Option<FormatVersion>,
    routes: Mutex<Lru<String, Cached<Pool>>>,
    rings: Mutex<Rings>,
    membership: Arc<Membership>,
}

impl CellRouter {
    pub fn new(
        registers: Registers,
        cell: Cell,
        ttl: Duration,
        format: Option<FormatVersion>,
        clock: &'static dyn HostClock,
    ) -> Self {
        Self {
            registers,
            cell,
            ttl,
            format,
            clock,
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
        let now = crate::wall_millis(self.clock);
        if let Some(pool) = self.fresh(self.routes.lock().get_mut(name), now) {
            return Ok(pool);
        }
        let Some(route) = self.registers.routes().route(&self.cell, name).await? else {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb.multi/unknown-name",
                format!("{name} has no route"),
            ));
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
        Err(Anomaly::new(
            AnomalyCategory::NotFound,
            "rtdb.multi/unknown-name",
            format!("{name} does not exist"),
        ))
    }

    pub fn membership(&self) -> &Arc<Membership> {
        &self.membership
    }

    /// The ranked members for `db` in the current membership version.
    pub fn ring(&self, pool: &Pool, db: Db) -> Vec<Candidate> {
        let Some(snapshot) = self.membership.pool(pool) else {
            return Vec::new();
        };
        let now = crate::wall_millis(self.clock);
        let key = (pool.clone(), db);
        let cached = self.fresh(self.rings.lock().get_mut(&key), now);
        if let Some(ring) = cached.filter(|ring| ring.version == snapshot.version) {
            return ring
                .candidates
                .into_iter()
                .filter(|candidate| candidate.record.is_candidate(now, self.format))
                .collect();
        }
        let candidates = snapshot.rank(&db.to_string(), now, self.format);
        if !candidates.is_empty() {
            let ring = Ring { version: snapshot.version.clone(), candidates: candidates.clone() };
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
            .flat_map(|snapshot| snapshot.rank(key, crate::wall_millis(self.clock), self.format))
            .map(|candidate| candidate.record.addr().to_owned())
            .collect()
    }

    /// The member whose writer key is `writer`.
    pub async fn writer(&self, pool: &Pool, writer: KeyDigest) -> Result<Option<Candidate>> {
        let now = crate::wall_millis(self.clock);
        if let Some(view) = self.membership.pool(pool)
            && let Some(candidate) = view.by_writer(writer, now)
        {
            return Ok(Some(candidate.clone()));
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
                None => Err(Anomaly::new(
                    AnomalyCategory::Unavailable,
                    "rtdb.multi/writer-unlisted",
                    format!("{db}'s writer advertises no member record yet; retry"),
                )),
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

/// One pool's side of a pool move.
pub trait PoolSide: Send + Sync {
    fn pool(&self) -> &Pool;
    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome>;
    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome>;
    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome>;
}

impl PoolSide for CellLifecycle {
    fn pool(&self) -> &Pool {
        CellLifecycle::pool(self)
    }
    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> {
        Box::pin(CellLifecycle::move_out(self, name, to))
    }
    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome> {
        Box::pin(CellLifecycle::adopt_moved(self, name, from, db))
    }
    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> {
        Box::pin(CellLifecycle::mark_moved(self, name, to))
    }
}

impl<T: PoolSide + ?Sized> PoolSide for Arc<T> {
    fn pool(&self) -> &Pool {
        (**self).pool()
    }
    fn move_out<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> {
        (**self).move_out(name, to)
    }
    fn adopt_moved<'a>(&'a self, name: &'a str, from: &'a Pool, db: Db) -> Fut<'a, Outcome> {
        (**self).adopt_moved(name, from, db)
    }
    fn mark_moved<'a>(&'a self, name: &'a str, to: &'a Pool) -> Fut<'a, Outcome> {
        (**self).mark_moved(name, to)
    }
}

/// The history window of a name, as the control process reaches it through its pool.
pub trait WindowSide: Send + Sync {
    fn history_window<'a>(&'a self, name: &'a str) -> Fut<'a, Option<Duration>>;
    fn set_history_window<'a>(&'a self, name: &'a str, window: Duration) -> Fut<'a, Outcome>;
}

impl WindowSide for CellLifecycle {
    fn history_window<'a>(&'a self, name: &'a str) -> Fut<'a, Option<Duration>> {
        Box::pin(async move {
            match CellLifecycle::restore_points(self, name).await? {
                (Outcome::Done, Some(points)) => {
                    Ok(Some(Duration::from_secs(points.readable_floor.history_window_secs)))
                }
                (Outcome::Gone | Outcome::Elsewhere { .. }, _) => Ok(None),
                (other, _) => Err(Anomaly::new(
                    AnomalyCategory::Unavailable,
                    "rtdb.multi/history-window-unread",
                    format!("{name}'s window was not read here ({other:?}); retry"),
                )),
            }
        })
    }

    fn set_history_window<'a>(&'a self, name: &'a str, window: Duration) -> Fut<'a, Outcome> {
        Box::pin(CellLifecycle::set_history_window(self, name, window))
    }
}

/// Conditional route operations and cross-pool coordination.
pub struct RouteControl {
    pub registers: Registers,
    pub cell: Cell,
}

impl RouteControl {
    pub async fn route_to(&self, name: &str, pool: &Pool) -> Result<()> {
        let observed = self.registers.routes().route(&self.cell, name).await?;
        if self
            .registers
            .control_records()
            .name(pool, name)
            .await?
            .and_then(|observed| observed.value.serving())
            .is_none()
        {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.multi/route",
                format!("{name} is not bound in {pool}"),
            ));
        }
        if observed.as_ref().is_some_and(|route| route.value.pool == *pool) {
            return Ok(());
        }
        let tier = observed.as_ref().map_or_else(Tier::default, |route| route.value.tier);
        match self
            .registers
            .routes()
            .put_route(
                &self.cell,
                name,
                observed.as_ref().map(|route| &route.tag),
                &LegacyRouteRecord::new(pool.clone(), tier),
            )
            .await?
        {
            PutOutcome::Applied(_) => Ok(()),
            PutOutcome::Conflict => Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.multi/lifecycle-conflict",
                format!("{name}'s route moved; retry"),
            )),
        }
    }

    async fn move_route(&self, name: &str, from: &Pool, to: &Pool, db: Db) -> Result<()> {
        let Some(route) = self.registers.routes().route(&self.cell, name).await? else {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb.multi/unknown-name",
                format!("{name} has no route"),
            ));
        };
        if self
            .registers
            .control_records()
            .name(to, name)
            .await?
            .and_then(|observed| observed.value.serving())
            != Some(db)
        {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.multi/move",
                format!("{name} does not bind {db} in {to}"),
            ));
        }
        if route.value.pool == *to {
            return Ok(());
        }
        if route.value.pool != *from {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.multi/move",
                format!("{name} routes to {}, not {from}", route.value.pool),
            ));
        }
        match self
            .registers
            .routes()
            .put_route(
                &self.cell,
                name,
                Some(&route.tag),
                &LegacyRouteRecord::new(to.clone(), route.value.tier),
            )
            .await?
        {
            PutOutcome::Applied(_) => Ok(()),
            PutOutcome::Conflict => Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.multi/lifecycle-conflict",
                format!("{name}'s route moved; retry"),
            )),
        }
    }

    pub async fn route_record(&self, name: &str) -> Result<Tagged<LegacyRouteRecord>> {
        self.registers.routes().route(&self.cell, name).await?.ok_or_else(|| {
            Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb.multi/unknown-name",
                format!("{name} has no route"),
            )
        })
    }

    pub async fn set_tier(
        &self,
        name: &str,
        tier: Tier,
        side: &(impl WindowSide + ?Sized),
    ) -> Result<Outcome> {
        let route = self.route_record(name).await?;
        if route.value.tier != tier {
            match self
                .registers
                .routes()
                .put_route(
                    &self.cell,
                    name,
                    Some(&route.tag),
                    &LegacyRouteRecord::new(route.value.pool.clone(), tier),
                )
                .await?
            {
                PutOutcome::Applied(_) => {}
                PutOutcome::Conflict => {
                    return Err(Anomaly::new(
                        AnomalyCategory::Conflict,
                        "rtdb.multi/lifecycle-conflict",
                        format!("{name}'s route changed; retry"),
                    ));
                }
            }
        }
        let cap = tier.max_history_window();
        if cap >= rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW {
            return Ok(Outcome::Done);
        }
        match side.history_window(name).await? {
            None => Ok(Outcome::Gone),
            Some(window) if window > cap => side.set_history_window(name, cap).await,
            Some(_) => Ok(Outcome::Done),
        }
    }

    pub async fn pool_move(
        &self,
        name: &str,
        a: &(impl PoolSide + ?Sized),
        b: &(impl PoolSide + ?Sized),
    ) -> Result<()> {
        let db = match self.registers.control_records().name(a.pool(), name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => db,
            Some(NameRecord::Moved { db: moved, pool }) if pool == *b.pool() => {
                let Some(db) = self
                    .registers
                    .control_records()
                    .name(b.pool(), name)
                    .await?
                    .and_then(|observed| observed.value.serving())
                    .filter(|db| *db == moved)
                else {
                    return Err(Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.multi/move",
                        format!("{name} is moving"),
                    ));
                };
                db
            }
            _ => {
                return Err(Anomaly::new(
                    AnomalyCategory::NotFound,
                    "rtdb.multi/unknown-name",
                    format!("{name} is not bound in {}", a.pool()),
                ));
            }
        };
        match a.move_out(name, b.pool()).await? {
            Outcome::Elsewhere { pool } if pool == *b.pool() => {}
            Outcome::Done => {}
            other => {
                return Err(Anomaly::new(
                    AnomalyCategory::Unavailable,
                    "rtdb.multi/move",
                    format!("{name}: the old pool answered {other:?}"),
                ));
            }
        }
        if b.adopt_moved(name, a.pool(), db).await? != Outcome::Done {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.multi/move",
                format!("{name}: the destination did not adopt the database"),
            ));
        }
        self.move_route(name, a.pool(), b.pool(), db).await?;
        a.mark_moved(name, b.pool()).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::{MemberRole, PoolSnapshotRecord, RouteRecord};
    use rtdb_testkit::TestHostClock;
    use rtdb_store::directory::NodeId;
    use rtdb_testkit::memory_store::MemoryStore;
    use uuid::Uuid;

    #[tokio::test]
    async fn routing_port_resolves_routes_and_format_filtered_candidates() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let cell = Cell::new("c1");
        let name = DatabaseName::parse("orders").unwrap();
        let route_key = records.route_key(&cell, &name).unwrap();
        records
            .routes()
            .create(&route_key, &RouteRecord { pool: Pool::new("p1"), generation: Uuid::from_u128(1), claimant: None })
            .await
            .unwrap();

        let membership = Arc::new(PoolMembership::new(60_000));
        let now = crate::wall_millis(&TestHostClock);
        membership.install(PoolSnapshotRecord {
            version: 1,
            updated_at_millis: now,
            refresh_by_millis: now + 30_000,
            members: vec![MemberRecord {
                node: NodeId::new("n1"),
                zone: "z1".into(),
                role: MemberRole::Node {
                    writer_key: [0xab; 32],
                    addr: "10.0.0.1:1".into(),
                    peer_cache: None,
                    cache: None,
                    reads_up_to: 228,
                    draining: false,
                    utilization: 0.0,
                },
                expires_at_millis: now + 30_000,
            }],
        });

        let port = RoutingPort::new(&TestHostClock, cell, records, membership);
        assert_eq!(port.pool_of(&name).await.unwrap(), Pool::new("p1"));
        assert_eq!(port.candidates(Db(Uuid::from_u128(1)), Some(228)).unwrap().len(), 1);
        assert!(port.candidates(Db(Uuid::from_u128(1)), Some(229)).unwrap().is_empty());
        assert!(matches!(port.redirect_target([0xab; 32]), MemberStatus::Live(_)));
        assert_eq!(writer_key_hex([0xab; 32]).len(), 64);
    }
}
