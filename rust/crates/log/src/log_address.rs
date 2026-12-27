//! Conversions from RTDB database identities to Logkeeper register addresses.

use logkeeper_contract::{CellId, DbId, DbRef, PoolId, Scope};
use uuid::Uuid;

/// Only RTDB data pools may own a roster or a keeper release.
pub fn data_pool(name: impl Into<String>) -> Option<logkeeper_contract::PoolName> {
    let name = name.into();
    if !rtdb_domain::names::PoolName::accepts(&name) { return None; }
    logkeeper_contract::PoolName::new(name)
}

/// Where `db` lives in `scope`'s cell and pool, as Logkeeper names it.
pub fn db_ref(scope: &Scope, db: Uuid) -> DbRef {
    address(&scope.cell, &scope.pool, db)
}

fn address(cell: &CellId, pool: &PoolId, db: Uuid) -> DbRef {
    DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(db.as_u128()) }
}

/// The RTDB database `db` addresses.
pub fn database(db: &DbRef) -> Uuid {
    Uuid::from_u128(db.db.0)
}

/// The RTDB database a pool move or a declared loss names as its successor.
pub fn successor(to: &(PoolId, DbId)) -> (PoolId, Uuid) {
    (to.0.clone(), Uuid::from_u128(to.1.0))
}

/// Logkeeper's name for a successor RTDB placed in `pool`.
pub fn successor_ref(pool: PoolId, db: Uuid) -> (PoolId, DbId) {
    (pool, DbId(db.as_u128()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_rosters_exclude_service_pools() {
        for name in ["control", "ingress", "keepers"] {
            assert!(data_pool(name).is_none());
        }
        assert_eq!(data_pool("orders").unwrap().as_str(), "orders");
    }

    #[test]
    fn a_database_round_trips_through_its_log_address() {
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let db = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let address = db_ref(&scope, db);
        assert_eq!((address.cell.clone(), address.pool.clone()), (scope.cell.clone(), scope.pool.clone()));
        assert_eq!(database(&address), db);
        assert_eq!(successor(&successor_ref(scope.pool.clone(), db)), (scope.pool, db));
    }
}
