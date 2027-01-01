//! `rtdb members`: one Cell's advertised processes, read pool by pool from Control.

use rtdb_deploy::operator::{OperatorDialer, PoolPopulation, Reply, Request};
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
    let ask = |pool| dialer.execute_operator(control, Request::Members { pool });
    let Reply::MemberPools { cell, pools: listed } = ask(None).await? else { return Err(unexpected()) };
    let mut pools = Vec::with_capacity(listed.len());
    for pool in &listed {
        let reply = ask(Some(pool.clone())).await?;
        pools.push(matching_population(reply, |population| population.pool == *pool)?);
    }
    let Reply::MemberPools { cell: answering, pools: still } = ask(None).await? else { return Err(unexpected()) };
    let pools_settled = settlement(answering == cell, still == listed)?;
    Ok(CellMembers { schema: SCHEMA, cell, pools_settled, pools })
}

fn matching_population(reply: Reply, matches: impl FnOnce(&PoolPopulation) -> bool) -> Result<PoolPopulation> {
    let Reply::Members(population) = reply else { return Err(unexpected()) };
    if !rtdb_cli::cli_step::members_pool_matches(matches(&population)) { return Err(unexpected()); }
    Ok(population)
}

fn settlement(same_cell: bool, same_pools: bool) -> Result<bool> {
    use rtdb_cli::cli_step::{MembersSettlement, members_settlement};
    match members_settlement(same_cell, same_pools) {
        MembersSettlement::RejectCellMismatch => Err(unexpected()),
        MembersSettlement::Settled => Ok(true),
        MembersSettlement::Unsettled => Ok(false),
    }
}

fn unexpected() -> Anomaly {
    Anomaly::from_code(rtdb_deploy::errors::OPERATOR, "Control did not answer the question about its members")
}
