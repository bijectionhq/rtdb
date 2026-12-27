//! Where a database lives, in RTDB's own names: a cell, a storage domain, a data pool and the database's id.
//!
//! Logkeeper names a cluster, a scope, an owner group and a log, and knows none of these. `rtdb_log::log_address` is the
//! one place that turns either naming into the other.

use std::fmt;

use uuid::Uuid;

use crate::names::{CellName, DomainName, PoolName};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement_step;

/// A data pool of a storage domain. It displays as `domain/name`.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolId {
    pub domain: DomainName,
    pub name: PoolName,
}

impl PoolId {
    pub fn new(domain: DomainName, name: PoolName) -> Self { Self { domain, name } }
}

impl fmt::Display for PoolId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { write!(formatter, "{}/{}", self.domain, self.name) }
}

/// A data pool of one cell.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub cell: CellName,
    pub pool: PoolId,
}

impl Scope {
    /// Where `db` lives in this pool.
    pub fn db(&self, db: Uuid) -> DbRef { DbRef { cell: self.cell.clone(), pool: self.pool.clone(), db } }
}

/// One database and the pool it is placed in. A move changes the pool's name and nothing else.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbRef {
    pub cell: CellName,
    pub pool: PoolId,
    pub db: Uuid,
}

impl DbRef {
    /// Whether both name one database, whatever pool of its storage domain each places it in.
    pub fn same_database(&self, other: &Self) -> bool {
        placement_step::is_one_database(
            self.db.as_u128(), other.db.as_u128(), self.cell == other.cell, self.pool.domain == other.pool.domain,
        )
    }

    pub fn scope(&self) -> Scope { Scope { cell: self.cell.clone(), pool: self.pool.clone() } }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placed(cell: &str, domain: &str, pool: &str, db: u128) -> DbRef {
        let name = |text: &str| text.to_owned();
        Scope {
            cell: name(cell).try_into().unwrap(),
            pool: PoolId::new(name(domain).try_into().unwrap(), name(pool).try_into().unwrap()),
        }.db(Uuid::from_u128(db))
    }

    #[test]
    fn a_database_keeps_its_identity_in_every_pool_of_its_storage_domain() {
        let home = placed("c1", "d1", "p1", 7);
        assert!(home.same_database(&placed("c1", "d1", "p2", 7)));
        for other in [placed("c2", "d1", "p1", 7), placed("c1", "d2", "p1", 7), placed("c1", "d1", "p1", 8)] {
            assert!(!home.same_database(&other));
        }
    }

    #[test]
    fn a_pool_displays_its_domain_and_name() {
        let db = placed("c1", "d1", "p1", 7);
        assert_eq!(db.pool.to_string(), "d1/p1");
        assert_eq!(db.scope().db(db.db), db);
    }
}
