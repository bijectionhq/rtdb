//! The name and route transitions every lifecycle act makes (Pass C §3.1): a pool name binds, drops, passes to a
//! declared loss's successor or moves out, and the cell route follows a pool move. Each is idempotent against the
//! record it finds, so a retried act finishes what an earlier attempt began.

use rtdb_store::register::{Cell, Db, Pool};
use rtdb_store::register::CasOutcome;
use rtdb_value::error::{Anomaly, Result};

use super::routes::{Admission, Relocation, RouteState, RouteStep};
use super::{ControlFamily, ControlRecords, NameRecord, ReceiptKey, RouteGeneration, RouteRecord};

/// Whether binding a name also claims its cell route for the binding pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteClaim {
    /// A create, fork or attach: the name routes to this pool, claimed for the bound database.
    Claim,
    /// A pool move's adopt: the route still names the pool the database left until the move moves it.
    Keep,
}

fn name_taken(name: &str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::NAME_TAKEN, format!("{name} is bound to another database"))
        .with_context("name", name.to_string().into())
}

fn move_conflict(name: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::MOVE_CONFLICT, format!("{name} has a different route or move"))
}

impl ControlRecords {
    /// Records that `db` was bound to `name` in `pool`, so disposal finds every name the database held.
    pub async fn index_name(&self, cell: &Cell, db: Db, pool: &Pool, name: &str) -> Result<()> {
        let key = ControlFamily::NameIndex.key(cell.as_str(), &[&db.to_string(), pool.as_str(), name])?;
        let _ = self.name_indexes().create(&key, &()).await?;
        Ok(())
    }

    /// Binds `name` to `db` in `pool`, from absent, `Dropped` or `Moved`; a retry finds it bound. `rtdb/name-taken`
    /// when another database holds it, it is retiring, or another bind won the put.
    pub async fn bind_name(&self, cell: &Cell, pool: &Pool, name: &str, db: Db, route: RouteClaim) -> Result<()> {
        let observed = self.name(pool, name).await?;
        if observed.as_ref().is_some_and(|observed| matches!(observed.value, NameRecord::Retiring { .. })
            || observed.value.serving().is_some_and(|bound| bound != db))
        {
            return Err(name_taken(name));
        }
        self.index_name(cell, db, pool, name).await?;
        if route == RouteClaim::Claim {
            self.claim_route(cell, name, pool, db, observed.is_none()).await?;
        }
        if observed.as_ref().and_then(|observed| observed.value.serving()) != Some(db)
            && self.put_name(pool, name, observed.as_ref(), &NameRecord::bound(db)).await? == CasOutcome::Conflict
            && self.name(pool, name).await?.and_then(|current| current.value.serving()) != Some(db)
        {
            return Err(name_taken(name));
        }
        if route == RouteClaim::Claim {
            self.claim_route(cell, name, pool, db, false).await?;
        }
        Ok(())
    }

    /// Claims `name`'s route for `db` in `pool`; a retry finds it claimed. A route of `pool` that names another
    /// database passes to `db` (that route is gone, and `db`'s is claimed at generation 1) unless the name is
    /// `vacant` in `pool`, where only a crashed claim could have left it. `rtdb/name-taken` when the name routes to
    /// another pool.
    pub async fn claim_route(&self, cell: &Cell, name: &str, pool: &Pool, db: Db, vacant: bool) -> Result<()> {
        if let Some(control) = &self.route_control {
            return control.claim_route(name, db, vacant).await;
        }
        self.transit_route(cell, name, Some(pool), |current| {
            Ok(match current.routed() {
                None => RouteStep::Claim { pool: pool.clone(), database: db },
                Some(route) if route.pool == *pool && route.database == db => RouteStep::Done(()),
                Some(route) if route.pool == *pool && !vacant => RouteStep::Replace { database: db },
                Some(route) => {
                    return Err(Anomaly::from_code(rtdb_writer::errors::NAME_TAKEN, format!("{name} routes to {}", route.pool))
                        .with_context("name", name.to_owned().into()));
                }
            })
        })
        .await
    }

    /// Points a name at an existing pool binding, including a handoff to a different database.
    pub async fn route_name_to(&self, cell: &Cell, name: &str, pool: &Pool, db: Db) -> Result<RouteRecord> {
        self.transit_route(cell, name, None, |current| Ok(match current {
            RouteState::Vacant => RouteStep::Claim { pool: pool.clone(), database: db },
            RouteState::Routed(placed) if placed.route.pool == *pool && placed.route.database == db => {
                RouteStep::Done(placed.route.clone())
            }
            RouteState::Routed(placed) if placed.route.pool == *pool => RouteStep::Replace { database: db },
            RouteState::Routed(placed) => {
                let relocation = if placed.route.database == db { Relocation::DirectoryMove }
                    else { Relocation::DirectoryReplace { successor: db } };
                RouteStep::Reserve { to: pool.clone(), relocation }
            }
            RouteState::Moving { source, to, relocation, admission } if to == pool
                && (source.route.database == db && *relocation == Relocation::DirectoryMove
                    || *relocation == (Relocation::DirectoryReplace { successor: db })) =>
            {
                match admission {
                    Admission::SourceReserved => RouteStep::Admit,
                    Admission::DestinationAdmitted { .. } => RouteStep::Finish,
                    Admission::Published { .. } => return Err(move_conflict(name)),
                }
            }
            _ => return Err(move_conflict(name)),
        })).await
    }

    /// `Bound{db} → Dropped{db}`, if `name` still binds `db` in `pool`.
    pub async fn drop_name(&self, pool: &Pool, name: &str, db: Db) -> Result<()> {
        if let Some(observed) = self.name(pool, name).await?
            && observed.value.serving() == Some(db)
        {
            self.put_name(pool, name, Some(&observed), &NameRecord::Dropped { db }).await?;
        }
        Ok(())
    }

    /// `Bound{lost} → Bound{successor}`: a declared loss's name passes to its successor once the loss is sealed, and
    /// so does its route (the lost database's route is gone; the successor's is claimed in the same pool). A name
    /// that binds anything else is left as it is; a retry finishes the route.
    pub async fn succeed_name(&self, cell: &Cell, pool: &Pool, name: &str, lost: Db, successor: Db) -> Result<()> {
        let observed = self.name(pool, name).await?;
        match observed.as_ref().and_then(|observed| observed.value.serving()) {
            Some(bound) if bound == lost => {
                self.index_name(cell, successor, pool, name).await?;
                self.put_name(pool, name, observed.as_ref(), &NameRecord::bound(successor)).await?;
            }
            Some(bound) if bound == successor => {}
            _ => return Ok(()),
        }
        if let Some(control) = &self.route_control {
            return control.succeed_route(name, lost, successor).await;
        }
        self.succeed_route(cell, pool, name, lost, successor).await
    }

    pub(crate) async fn succeed_route(&self, cell: &Cell, pool: &Pool, name: &str, lost: Db, successor: Db) -> Result<()> {
        self.transit_route(cell, name, Some(pool), |current| {
            Ok(match current.routed() {
                Some(route) if route.pool == *pool && route.database == lost => {
                    RouteStep::Replace { database: successor }
                }
                None => RouteStep::Claim { pool: pool.clone(), database: successor },
                Some(_) => RouteStep::Done(()),
            })
        })
        .await
    }

    /// `Bound{db} → Moved{db, to}` in `pool`, the pool a move left, once the route names `to`.
    pub async fn mark_name_moved(&self, pool: &Pool, name: &str, to: &Pool) -> Result<()> {
        if let Some(observed) = self.name(pool, name).await?
            && let Some(db) = observed.value.serving()
        {
            self.put_name(pool, name, Some(&observed), &NameRecord::Moved { db, pool: to.clone() }).await?;
        }
        Ok(())
    }

    /// Reserves the exact source first, then holds destination admission before the source can seal.
    pub(crate) async fn reserve_route_move(
        &self, cell: &Cell, name: &str, from: &Pool, to: &Pool, db: Db, retry: &ReceiptKey,
    ) -> Result<RouteGeneration> {
        let relocation = Relocation::Lifecycle(retry.clone());
        self.transit_route(cell, name, None, |state| {
            Ok(match state {
                RouteState::Routed(placed) if placed.route.database == db && placed.route.pool == *from => {
                    RouteStep::Reserve { to: to.clone(), relocation: relocation.clone() }
                }
                RouteState::Moving { source, to: reserved, relocation: owner, admission }
                    if source.route.database == db && source.route.pool == *from && reserved == to && *owner == relocation =>
                {
                    match admission {
                        Admission::SourceReserved => RouteStep::Admit,
                        Admission::DestinationAdmitted { .. } => RouteStep::Done(source.route.generation.next()),
                        Admission::Published { destination } => RouteStep::Done(destination.route.generation),
                    }
                }
                _ => return Err(move_conflict(name)),
            })
        }).await
    }

    /// Publishes an admitted move whose keeper result is already durable under its retry key.
    /// The published state still holds the source until its name has been marked moved.
    pub(crate) async fn publish_route_move(
        &self, cell: &Cell, from: &Pool, name: &str, retry: &ReceiptKey,
    ) -> Result<bool> {
        let relocation = Relocation::Lifecycle(retry.clone());
        self.transit_route(cell, name, None, |state| {
            Ok(match state {
                RouteState::Moving { source, relocation: owner, admission, .. } if source.route.pool == *from && *owner == relocation => {
                    match admission {
                        Admission::DestinationAdmitted { .. } => RouteStep::Finish,
                        Admission::Published { .. } => RouteStep::Done(true),
                        Admission::SourceReserved => return Err(move_conflict(name)),
                    }
                }
                // A receipt predates publication, so only this move could have released its own name intent.
                _ => RouteStep::Done(false),
            })
        }).await
    }

    /// Routes an already bound database to another pool without a lifecycle act.
    pub async fn move_route(&self, cell: &Cell, name: &str, from: &Pool, to: &Pool, db: Db) -> Result<RouteRecord> {
        if self.name(to, name).await?.and_then(|observed| observed.value.serving()) != Some(db) {
            return Err(Anomaly::from_code(crate::errors::MOVE_UNBOUND, format!("{name} does not bind {db} in {to}")));
        }
        self.transit_route(cell, name, None, |state| {
            Ok(match state {
                RouteState::Routed(placed) if placed.route.database == db && placed.route.pool == *to => {
                    RouteStep::Done(placed.route.clone())
                }
                RouteState::Routed(placed) if placed.route.database == db && placed.route.pool == *from => {
                    RouteStep::Reserve { to: to.clone(), relocation: Relocation::DirectoryMove }
                }
                RouteState::Moving { source, to: reserved, relocation: Relocation::DirectoryMove, admission }
                    if source.route.database == db && source.route.pool == *from && reserved == to =>
                {
                    match admission {
                        Admission::SourceReserved => RouteStep::Admit,
                        Admission::DestinationAdmitted { .. } => RouteStep::Finish,
                        Admission::Published { .. } => return Err(move_conflict(name)),
                    }
                }
                RouteState::Vacant => {
                    return Err(Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route")));
                }
                _ => return Err(move_conflict(name)),
            })
        }).await
    }

}

/// Where a database that left a pool lives now, read from the cell's route (round 28 G3): never from the source's
/// head or name, which name only the next pool of a chain of moves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Departure {
    /// The route names the pool that binds the database, at its route generation.
    Moved(RouteRecord),
    /// The database ended after it left, or its name binds another database now.
    Gone,
}

impl Departure {
    /// The refusal a request for the departed database answers: `Moved{pool, generation}` or `Gone`.
    pub fn refusal(self) -> Anomaly {
        match self {
            Self::Moved(route) => Anomaly::moved(route.pool.as_str(), route.generation.0),
            Self::Gone => Anomaly::gone("The database ended after it left this pool"),
        }
    }
}

impl ControlRecords {
    /// Where `db`, which no longer lives in `here`, lives now. A route that still names `here` is a move between its
    /// source's end and its route write: refused `MOVE_IN_FLIGHT`, retried shortly.
    pub async fn departure(&self, cell: &Cell, here: &Pool, db: Db) -> Result<Departure> {
        let Some(named) = self.binding(cell, db).await? else { return Ok(Departure::Gone) };
        let Some(route) = self.read_route(cell, &named.name).await? else { return Ok(Departure::Gone) };
        if route.value.pool == *here {
            return Err(Anomaly::from_code(crate::errors::MOVE_IN_FLIGHT, format!("{db} is moving out of {here}; retry")));
        }
        let bound = self.name(&route.value.pool, &named.name).await?.and_then(|observed| observed.value.serving());
        Ok(if bound == Some(db) { Departure::Moved(route.value) } else { Departure::Gone })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use uuid::Uuid;

    use super::*;

    fn records() -> (ControlRecords, Cell, Pool) {
        (ControlRecords::on(rtdb_store::register::RegisterStore::in_memory()), Cell::new("c1"), Pool::new("p1"))
    }

    #[tokio::test]
    async fn a_bind_claims_the_route_indexes_the_name_and_a_retry_finds_it_bound() {
        let (records, cell, pool) = records();
        let db = Db(Uuid::from_u128(1));
        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(db));
        let route = records.read_route(&cell, "orders").await.unwrap().unwrap().value;
        assert_eq!((route.pool, route.database), (pool.clone(), db));
        let index = ControlFamily::NameIndex.key("c1", &[&db.to_string(), "p1", "orders"]).unwrap();
        assert!(records.name_indexes().read(&index).await.unwrap().is_some());

        let other = Db(Uuid::from_u128(2));
        let taken = records.bind_name(&cell, &pool, "orders", other, RouteClaim::Claim).await.unwrap_err();
        assert_eq!(taken.code.name, "rtdb/name-taken");
    }

    #[tokio::test]
    async fn an_adopt_binds_without_claiming_the_route() {
        let (records, cell, pool) = records();
        let db = Db(Uuid::from_u128(3));
        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Keep).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(db));
        assert!(records.read_route(&cell, "orders").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn drop_and_succession_change_only_a_name_that_still_binds_the_database() {
        let (records, cell, pool) = records();
        let (lost, successor, other) = (Db(Uuid::from_u128(4)), Db(Uuid::from_u128(5)), Db(Uuid::from_u128(6)));
        records.bind_name(&cell, &pool, "orders", lost, RouteClaim::Claim).await.unwrap();
        records.drop_name(&pool, "orders", other).await.unwrap();
        records.succeed_name(&cell, &pool, "orders", other, successor).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(lost));

        let lost_route = records.read_route(&cell, "orders").await.unwrap().unwrap().value;
        records.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
        records.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(successor));
        let route = records.read_route(&cell, "orders").await.unwrap().unwrap().value;
        assert_eq!((route.pool.clone(), route.database, route.generation), (pool.clone(), successor, super::super::RouteGeneration::FIRST));
        assert_ne!(route.incarnation, lost_route.incarnation, "the successor's route is a new claim");

        records.drop_name(&pool, "orders", successor).await.unwrap();
        records.drop_name(&pool, "orders", successor).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value, NameRecord::Dropped { db: successor });
    }

    #[tokio::test]
    async fn a_move_routes_to_the_destination_only_once_it_binds_and_then_marks_the_old_name_moved() {
        let (records, cell, from) = records();
        let to = Pool::new("p2");
        let db = Db(Uuid::from_u128(7));
        records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();

        let early = records.move_route(&cell, "orders", &from, &to, db).await.unwrap_err();
        assert_eq!(early.code, crate::errors::MOVE_UNBOUND);
        records.bind_name(&cell, &to, "orders", db, RouteClaim::Keep).await.unwrap();
        let moved = records.move_route(&cell, "orders", &from, &to, db).await.unwrap();
        assert_eq!(records.move_route(&cell, "orders", &from, &to, db).await.unwrap(), moved, "a retry answers the same route");
        assert_eq!(records.read_route(&cell, "orders").await.unwrap().unwrap().value, moved);
        assert_eq!((moved.pool.clone(), moved.generation), (to.clone(), super::super::RouteGeneration(2)));

        records.mark_name_moved(&from, "orders", &to).await.unwrap();
        records.mark_name_moved(&from, "orders", &to).await.unwrap();
        assert_eq!(records.name(&from, "orders").await.unwrap().unwrap().value, NameRecord::Moved { db, pool: to });
    }

    #[tokio::test]
    async fn a_departed_database_is_refused_moved_with_the_route_pool_and_generation_never_the_source_head() {
        let (records, cell, from) = records();
        let (middle, to) = (Pool::new("p2"), Pool::new("p3"));
        let db = Db(Uuid::from_u128(9));
        records.create_named(&cell, db, &crate::records::NamedRecord::new("orders")).await.unwrap();
        records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();

        let in_flight = records.departure(&cell, &from, db).await.unwrap_err();
        assert_eq!(in_flight.code, crate::errors::MOVE_IN_FLIGHT, "the route still names the pool the database left");

        records.bind_name(&cell, &middle, "orders", db, RouteClaim::Keep).await.unwrap();
        records.move_route(&cell, "orders", &from, &middle, db).await.unwrap();
        records.bind_name(&cell, &to, "orders", db, RouteClaim::Keep).await.unwrap();
        let routed = records.move_route(&cell, "orders", &middle, &to, db).await.unwrap();
        let departure = records.departure(&cell, &from, db).await.unwrap();
        assert_eq!(departure, Departure::Moved(routed.clone()), "a stale pool two moves behind learns the current pool");
        let refusal = departure.refusal();
        assert_eq!(refusal.moved_to(), Some(("p3", 3)));
        assert_eq!(routed.generation, crate::records::RouteGeneration(3));

        records.drop_name(&to, "orders", db).await.unwrap();
        assert_eq!(records.departure(&cell, &from, db).await.unwrap(), Departure::Gone, "a database that ended after it left is gone");
    }
}
