//! `rtdb members`: one Cell's advertised processes, read pool by pool from Control.

use rtdb_adapter_server::admin::root_admin::OperatorDialer;
use rtdb_cell::admin::{PoolPopulation, Reply, Request};
use rtdb_value::error::{Anomaly, Result};

const SCHEMA: &str = "rtdb/cell-members/v1";

#[derive(serde::Serialize)]
pub(crate) struct CellMembers {
    schema: &'static str,
    cell: String,
    /// Whether the Cell listed the same pools before and after they were read.
    pools_settled: bool,
    pools: Vec<PoolPopulation>,
}

/// A pool that joins meanwhile is not read: the answer then says that the list of pools did not settle.
pub(crate) async fn read(dialer: &OperatorDialer, control: &str) -> Result<CellMembers> {
    let ask = |pool| dialer.request_admin(control, Request::Members { pool });
    let Reply::MemberPools { cell, pools: listed } = ask(None).await? else { return Err(unexpected()) };
    let mut pools = Vec::with_capacity(listed.len());
    for pool in &listed {
        match ask(Some(pool.clone())).await? {
            Reply::Members(population) if population.pool == *pool => pools.push(population),
            _ => return Err(unexpected()),
        }
    }
    let Reply::MemberPools { cell: answering, pools: still } = ask(None).await? else { return Err(unexpected()) };
    if answering != cell {
        return Err(unexpected());
    }
    Ok(CellMembers { schema: SCHEMA, cell, pools_settled: still == listed, pools })
}

fn unexpected() -> Anomaly {
    Anomaly::from_code(crate::errors::OPERATOR, "Control did not answer the question about its members")
}
