//! The edge and the control plane on the registers (SPEC r4 §4, §5.1, §5.3).
//!
//! Ingress caches `route/<cell>/<name>` and the members it ranked, reads `name/<pool>/<name>` and sends a request to
//! the first ranked candidate. A cache that is stale (a route that moved, a ring missing a member, a writer that moved)
//! costs a redirect, never safety: the node re-reads the head and answers [`Outcome::Redirect`] with the writer's key,
//! or [`Outcome::Elsewhere`] with the pool, and the edge follows it ([`Edge::follow`]).
//!
//! Only the control plane writes `route/` ([`Control`]); ingress holds read grants on `route/`, `name/` and `member/`
//! only.

use std::collections::HashMap;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_directory::{Cell, Db, FormatVersion, MemberRecord, Millis, NameRecord, Pool, Put, Registers, RouteRecord, now_ms};
use rtdb_journal_logkeeper::log::WriterKey;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use super::lifecycle::{CellLifecycle, Outcome, millis};
use super::rank::{self, Candidate, K};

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

struct Cached<T> {
    value: T,
    at: Millis,
}

/// The edge's caches over the registers.
pub struct Edge {
    registers: Registers,
    cell: Cell,
    ttl: Duration,
    format: Option<FormatVersion>,
    routes: Mutex<HashMap<String, Cached<Pool>>>,
    rings: Mutex<HashMap<(Pool, Db), Cached<Vec<Candidate>>>>,
}

impl Edge {
    pub fn new(registers: Registers, cell: Cell, ttl: Duration, format: Option<FormatVersion>) -> Self {
        Self { registers, cell, ttl, format, routes: Mutex::default(), rings: Mutex::default() }
    }

    fn fresh<T: Clone>(&self, cached: Option<&Cached<T>>, now: Millis) -> Option<T> {
        cached.filter(|cached| now.saturating_sub(cached.at) < millis(self.ttl)).map(|cached| cached.value.clone())
    }

    /// The pool `name` routes to, from the cache or `route/`.
    pub async fn route(&self, name: &str) -> Result<Pool> {
        let now = now_ms();
        if let Some(pool) = self.fresh(self.routes.lock().get(name), now) { return Ok(pool); }
        let Some(route) = self.registers.route(&self.cell, name).await? else {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} has no route")));
        };
        self.routes.lock().insert(name.to_owned(), Cached { value: route.value.pool.clone(), at: now });
        Ok(route.value.pool)
    }

    /// Resolves `name`: route, then name, then the ranked ring for its database. `Moved` refreshes the route once.
    pub async fn resolve(&self, name: &str) -> Result<Resolved> {
        for _ in 0..2 {
            let pool = self.route(name).await?;
            match self.registers.name(&pool, name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { db, .. }) => {
                    let candidates = self.ring(&pool, db).await?;
                    return Ok(Resolved { pool, db, candidates });
                }
                Some(NameRecord::Moved { .. }) => self.forget(name),
                Some(NameRecord::Dropped { .. }) | None => break,
            }
        }
        Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} does not exist")))
    }

    /// The ranked members for `db` in `pool`, cached: a stale ring sends a request to a node that redirects it.
    pub async fn ring(&self, pool: &Pool, db: Db) -> Result<Vec<Candidate>> {
        let now = now_ms();
        if let Some(ring) = self.fresh(self.rings.lock().get(&(pool.clone(), db)), now) { return Ok(ring); }
        let ranked = rank::rank(&self.registers, pool, &db.to_string(), K, now, self.format).await?;
        self.rings.lock().insert((pool.clone(), db), Cached { value: ranked.clone(), at: now });
        Ok(ranked)
    }

    pub fn forget(&self, name: &str) { self.routes.lock().remove(name); }

    /// The member whose writer key is `writer`, among `pool`'s members (a full listing: redirects are rare).
    pub async fn writer(&self, pool: &Pool, writer: WriterKey) -> Result<Option<Candidate>> {
        let digest = writer_digest(writer);
        Ok(self.registers.members(pool).await?.into_iter()
            .find(|(_, record)| record.key_digest == digest)
            .map(|(key, record)| Candidate { key, record }))
    }

    /// Follows a node's answer for `name`, whose database is `db` in `pool`.
    pub async fn follow(&self, name: &str, pool: &Pool, db: Db, outcome: &Outcome) -> Result<Next> {
        match outcome {
            Outcome::Redirect { writer } => match self.writer(pool, *writer).await? {
                Some(candidate) => {
                    // Put the writer first in the cached ring, so the next request goes straight there.
                    let mut rings = self.rings.lock();
                    if let Some(ring) = rings.get_mut(&(pool.clone(), db)) {
                        ring.value.retain(|other| other.key != candidate.key);
                        ring.value.insert(0, candidate.clone());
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
pub fn writer_digest(key: WriterKey) -> String { key.0.iter().map(|byte| format!("{byte:02x}")).collect() }

/// Whether `record` advertises the writer `key`.
pub fn advertises(record: &MemberRecord, key: WriterKey) -> bool { record.key_digest == writer_digest(key) }

/// The control plane: the only writer of `route/` (the `control` role).
pub struct Control {
    pub registers: Registers,
    pub cell: Cell,
}

impl Control {
    /// Routes a new name to `pool`: create-only, so two creates of one name race on `route/` too.
    pub async fn route_new(&self, name: &str, pool: &Pool) -> Result<()> {
        match self.registers.route(&self.cell, name).await? {
            Some(route) if route.value.pool == *pool => Ok(()),
            Some(_) => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{name} routes to another pool"))),
            None => match self.registers.put_route(&self.cell, name, None, &RouteRecord { pool: pool.clone() }).await? {
                Put::Applied(_) => Ok(()),
                Put::Conflict => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{name} was routed concurrently"))),
            },
        }
    }

    /// Pool move step 5: `route A → B`, only once `B`'s name binds the database (step 4 done).
    pub async fn move_route(&self, name: &str, from: &Pool, to: &Pool) -> Result<()> {
        if self.registers.name(to, name).await?.and_then(|observed| observed.value.serving()).is_none() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/move", format!("{name} is not bound in {to} yet")));
        }
        let Some(route) = self.registers.route(&self.cell, name).await? else {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} has no route")));
        };
        if route.value.pool == *to { return Ok(()); }
        if route.value.pool != *from {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move", format!("{name} routes to {}, not {from}", route.value.pool)));
        }
        match self.registers.put_route(&self.cell, name, Some(&route.tag), &RouteRecord { pool: to.clone() }).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{name}'s route moved; retry"))),
        }
    }

    /// A pool move end to end (SPEC r4 §3.3): `A` ends the head with its successor, `B` adopts it and binds the name,
    /// the route moves, and `A`'s name becomes `Moved{B}`. Each step is idempotent, so a crashed move is finished by
    /// running it again.
    pub async fn pool_move(&self, name: &str, a: &CellLifecycle, b: &CellLifecycle, depth: u32) -> Result<()> {
        let db = match self.registers.name(a.pool(), name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => db,
            Some(NameRecord::Moved { pool }) if pool == *b.pool() => {
                let Some(db) = self.registers.name(b.pool(), name).await?.and_then(|observed| observed.value.serving()) else {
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
        b.adopt_moved(name, a.pool(), db, depth).await?;
        self.move_route(name, a.pool(), b.pool()).await?;
        a.mark_moved(name, b.pool()).await?;
        Ok(())
    }
}
