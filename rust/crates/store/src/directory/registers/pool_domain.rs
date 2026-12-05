//! Pool-domain bindings record the storage domain a pool serves.

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::{cas, component, read};
use crate::directory::{Domain, Pool};
use crate::directory::RegisterObjects;
use crate::{PutOutcome};


/// `domain/<pool>/domain`: the storage domain a pool's nodes serve. Written once, by the pool's first node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolDomainRecord {
    pub domain: Domain,
}

pub struct PoolDomainRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl PoolDomainRegisters<'_> {
    pub fn pool_domain_key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("domain/{pool}/domain"))
    }

    /// The storage domain `pool`'s nodes serve, once one of them has started.
    pub async fn pool_domain(&self, pool: &Pool) -> Result<Option<Domain>> {
        Ok(read::<PoolDomainRecord>(self.store, &Self::pool_domain_key(pool)?).await?.map(|record| record.value.domain))
    }

    /// A node of `pool` binds the pool to the storage domain it serves before it advertises itself. The first node
    /// binds it; a node of another domain is refused `rtdb.directory/pool-domain`, so a pool never spans two.
    pub async fn bind_pool_domain(&self, pool: &Pool, domain: &Domain) -> Result<()> {
        let key = Self::pool_domain_key(pool)?;
        component("domain", domain.as_str())?;
        let bound = match read::<PoolDomainRecord>(self.store, &key).await? {
            Some(bound) => bound.value.domain,
            None => match cas(self.store, &key, None, &PoolDomainRecord { domain: domain.clone() }).await? {
                PutOutcome::Applied(_) => return Ok(()),
                PutOutcome::Conflict => self.pool_domain(pool).await?
                    .ok_or_else(|| crate::directory::outcome_unknown(format!("{key} conflicted and then read as absent")))?,
            },
        };
        if bound == *domain { return Ok(()) }
        Err(Anomaly::incorrect("rtdb.directory/pool-domain", format!("Pool {pool} serves storage domain {bound}, not {domain}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::registers;

    #[tokio::test]
    async fn a_pool_binds_to_the_first_storage_domain_its_nodes_serve() {
        let registers = registers();
        let pool = Pool::new("p");
        assert_eq!(registers.pool_domains().pool_domain(&pool).await.unwrap(), None);
        registers.pool_domains().bind_pool_domain(&pool, &Domain::new("blue")).await.unwrap();
        registers.pool_domains().bind_pool_domain(&pool, &Domain::new("blue")).await.unwrap();
        assert_eq!(registers.pool_domains().pool_domain(&pool).await.unwrap(), Some(Domain::new("blue")));
        let refused = registers.pool_domains().bind_pool_domain(&pool, &Domain::new("green")).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/pool-domain");
        assert_eq!(registers.pool_domains().pool_domain(&pool).await.unwrap(), Some(Domain::new("blue")), "a refused bind leaves the pool's domain");
    }
}
