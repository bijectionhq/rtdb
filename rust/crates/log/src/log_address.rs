//! The one translation between RTDB's tenancy and Logkeeper's names.
//!
//! | RTDB | Logkeeper |
//! |---|---|
//! | cell | cluster |
//! | storage domain | scope |
//! | data pool | owner group |
//! | database | log |
//!
//! Every RTDB name is a Logkeeper name, so that direction is total. Logkeeper admits longer names in a wider alphabet, so the
//! other direction is checked. No crate above this one names a Logkeeper identity.

use logkeeper_contract::{ClusterId, GroupId, GroupRef, LogId, LogRef, OwnerGroup, ScopeId};
use rtdb_domain::{names::{CellName, DomainName, PoolName}, placement::{DbRef, PoolId, Scope}};
use rtdb_value::error::Result;
use uuid::Uuid;

/// The groups of a storage domain that hold no database. [`PoolName`] refuses both names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServicePool {
    Control,
    Ingress,
}

impl ServicePool {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Ingress => "ingress",
        }
    }
}

#[allow(clippy::expect_used, reason = "A cell name has 1 to 63 bytes, and a cluster name 1 to 255.")]
pub fn cluster(cell: &CellName) -> ClusterId {
    ClusterId::new(cell.as_str()).expect("a cell name is a cluster name")
}

#[allow(clippy::expect_used, reason = "A domain name is 1 to 63 bytes of [a-z0-9-], which is one path segment.")]
pub fn scope_id(domain: &DomainName) -> ScopeId {
    ScopeId::new(domain.as_str()).expect("a domain name is a scope name")
}

#[allow(clippy::expect_used, reason = "A data pool is 1 to 63 bytes of [a-z0-9-] other than `keepers`, the one reserved group.")]
pub fn group_id(pool: &PoolId) -> GroupId {
    GroupId::new(scope_id(&pool.domain), OwnerGroup::new(pool.name.as_str()).expect("a data pool names an owner group"))
}

#[allow(clippy::expect_used, reason = "Neither service name is `keepers`, and both are one path segment.")]
pub fn service_group(domain: &DomainName, pool: ServicePool) -> GroupId {
    GroupId::new(scope_id(domain), OwnerGroup::new(pool.as_str()).expect("a service pool names an owner group"))
}

pub fn group_ref(scope: &Scope) -> GroupRef {
    GroupRef { cluster: cluster(&scope.cell), owner: group_id(&scope.pool) }
}

pub fn log_id(db: Uuid) -> LogId { LogId(db.as_u128()) }

/// Where Logkeeper finds the log of `db`.
pub fn log_ref(db: &DbRef) -> LogRef {
    LogRef { cluster: cluster(&db.cell), owner: group_id(&db.pool), log: log_id(db.db) }
}

pub fn database_id(log: LogId) -> Uuid { Uuid::from_u128(log.0) }

pub fn cell(cluster: &ClusterId) -> Result<CellName> { cluster.as_str().to_owned().try_into() }

pub fn domain(scope: &ScopeId) -> Result<DomainName> { scope.as_str().to_owned().try_into() }

/// The data pool that `group` is. A service group is none.
pub fn pool_id(group: &GroupId) -> Result<PoolId> {
    Ok(PoolId::new(domain(&group.scope)?, PoolName::try_from(group.group.as_str().to_owned())?))
}

pub fn scope(group: &GroupRef) -> Result<Scope> {
    Ok(Scope { cell: cell(&group.cluster)?, pool: pool_id(&group.owner)? })
}

/// The database whose log is `log`.
pub fn database(log: &LogRef) -> Result<DbRef> {
    Ok(DbRef { cell: cell(&log.cluster)?, pool: pool_id(&log.owner)?, db: database_id(log.log) })
}

/// Whether `log` is the log of `db`, whatever pool of its storage domain either one names.
pub fn names(log: &LogRef, db: &DbRef) -> bool { log.same_log(&log_ref(db)) }

#[cfg(test)]
mod tests {
    use super::*;

    fn placed(pool: &str) -> DbRef {
        Scope {
            cell: CellName::try_from("cell-1".to_owned()).unwrap(),
            pool: PoolId::new("d1".to_owned().try_into().unwrap(), pool.to_owned().try_into().unwrap()),
        }.db(Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef))
    }

    #[test]
    fn a_database_round_trips_through_its_log_address() {
        let db = placed("orders");
        let log = log_ref(&db);
        assert_eq!((log.cluster.as_str(), log.owner.to_string().as_str(), log.log.0), ("cell-1", "d1/orders", db.db.as_u128()));
        assert_eq!(database(&log).unwrap(), db);
        assert_eq!(scope(&group_ref(&db.scope())).unwrap(), db.scope());
    }

    #[test]
    fn a_log_names_its_database_in_every_pool_of_the_domain() {
        assert!(names(&log_ref(&placed("orders")), &placed("billing")));
        let other = DbRef { db: Uuid::from_u128(1), ..placed("orders") };
        assert!(!names(&log_ref(&other), &placed("orders")));
    }

    #[test]
    fn the_longest_names_of_rtdb_are_names_of_logkeeper() {
        let long = "a".repeat(63);
        let db = Scope {
            cell: long.clone().try_into().unwrap(),
            pool: PoolId::new(long.clone().try_into().unwrap(), long.try_into().unwrap()),
        }.db(Uuid::nil());
        assert_eq!(database(&log_ref(&db)).unwrap(), db);
    }

    #[test]
    fn a_name_outside_the_grammar_of_rtdb_is_refused() {
        let upper = ClusterId::new("Cell_1").unwrap();
        assert!(cell(&upper).is_err());
        let domain = DomainName::try_from("d1".to_owned()).unwrap();
        for service in [ServicePool::Control, ServicePool::Ingress] {
            assert!(pool_id(&service_group(&domain, service)).is_err());
        }
    }
}
