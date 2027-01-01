//! Control's answer to an operator who asks which databases a pool holds.

#[path = "pool_databases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_databases_step;
use pool_databases_step as step;

use super::*;

/// Which databases a pool holds, as the registers told it. Only `RetireIfEmpty` ends a pool, and it looks again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PoolDatabases {
    /// Every database of this page that the pool's index names, in ascending order. One that just left can still be named.
    /// The next page starts after `next_after`.
    Listed { databases: Vec<Db>, next_after: Option<Db> },
    /// The index names no database, but a node of the pool still has work to do for one.
    Working,
    /// The pool holds no database.
    Empty,
}

impl ControlPlane {
    /// The databases of `pool` after `after`, under a permit to retire that pool. What cannot be read is an error and never
    /// an empty pool.
    pub async fn pool_databases(
        &self, permit: &rtdb_trust::operator::Permit, pool: Pool, after: Option<Db>, limit: u32,
    ) -> Result<PoolDatabases> {
        let pool = rtdb_cell_registers::pool_name::data_pool(pool.as_str())?;
        if permit.operation().target != (rtdb_trust::operator::OperatorTarget::RetirePool { pool: pool.to_string() }) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Expected a permit for this pool"));
        }
        self.advance_operator(permit).await?;
        held(self.desk.records(), self.desk.cell(), &pool, after, limit).await
    }
}

async fn held(records: &ControlRecords, cell: &Cell, pool: &Pool, after: Option<Db>, limit: u32) -> Result<PoolDatabases> {
    let (databases, more) = records.pool_databases_after(cell, pool, after, step::page_size(limit)).await?;
    let none_listed = step::none_listed(after.is_none(), databases.len(), more);
    if !none_listed {
        let next_after = databases.last().copied().filter(|_| more);
        return Ok(PoolDatabases::Listed { databases, next_after });
    }
    let still_needed = records.pool_still_needed(cell, pool).await?.is_some();
    Ok(if step::holds_nothing(none_listed, still_needed) { PoolDatabases::Empty } else { PoolDatabases::Working })
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::records::RouteClaim;

    use super::*;

    #[tokio::test]
    async fn a_pool_is_empty_only_while_no_database_is_assigned_to_it() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, pool) = (Cell::new("c1"), Pool::new("p1"));
        let db = |n| Db(Uuid::from_u128(n));
        let ask = async |after, limit| held(&records, &cell, &pool, after, limit).await.unwrap();
        assert_eq!(ask(None, 0).await, PoolDatabases::Empty);

        for n in [2, 1] {
            records.bind_name(&cell, &pool, &format!("db{n}"), db(n), RouteClaim::Claim).await.unwrap();
        }
        assert_eq!(ask(None, 1).await, PoolDatabases::Listed { databases: vec![db(1)], next_after: Some(db(1)) });
        assert_eq!(ask(Some(db(1)), 1).await, PoolDatabases::Listed { databases: vec![db(2)], next_after: None });
        assert_eq!(ask(Some(db(2)), 1).await, PoolDatabases::Listed { databases: Vec::new(), next_after: None },
            "the end of a listing does not say that the pool is empty");
        assert_eq!(records.retire_route_pool(&cell, &pool).await.unwrap_err().code, rtdb_cell_registers::errors::POOL_NOT_EMPTY);
    }

    #[test]
    fn work_that_is_left_keeps_an_unlisted_pool() {
        assert!(step::holds_nothing(true, false));
        assert!(!step::holds_nothing(true, true));
        assert!(!step::holds_nothing(false, false));
        assert_eq!([0, 1, 1000, 1001].map(step::page_size), [1000, 1, 1000, 1000]);
    }
}
