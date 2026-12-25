//! Control's side of a pool KEK rotation: it checks the pool, records who ordered what, and asks one node of the pool.

use crate::pool_kek::{PoolKekAnswer, PoolKekRequest};

use super::kek_rotation::{Asked, Ending, Told, asked, ending, replaced_by};
use super::*;

impl ControlPlane {
    /// The newest KEK generation of `pool`, the order that created it, and one that would replace it and is not settled.
    pub(super) async fn read_pool_kek(&self, pool: &Pool, budget: &DispatchBudget) -> Result<Reply> {
        let (cell, records) = (self.desk.cell(), self.desk.records());
        records.log_pool(pool).await?;
        let generation = self.newest_pool_kek(pool, budget).await?;
        let created_by = match replaced_by(generation) {
            Some(replaced) => records.pool_kek_order(cell, pool, replaced).await?,
            None => None,
        };
        // A rotation can end between the two reads, and its order is then settled.
        let unsettled = records.pool_kek_order(cell, pool, generation).await?.filter(|order| order.settled.is_none());
        Ok(Reply::PoolKek { pool: pool.clone(), generation, created_by, unsettled })
    }

    /// Replaces KEK generation `replaces` of `pool`.
    ///
    /// The order is recorded before a node may create the key, so no rotation stands without its order. If a node or
    /// this process ends in between, the order stays unsettled, and a repeat of the request finishes the same rotation.
    /// The generation is read first, so an outdated or a future one leaves no order behind.
    pub(super) async fn rotate_pool_kek(
        &self, operator: &AdminCall, pool: &Pool, replaces: u32, budget: &DispatchBudget,
    ) -> Result<Reply> {
        let (cell, records) = (self.desk.cell(), self.desk.records());
        records.log_pool(pool).await?;
        let newest = self.newest_pool_kek(pool, budget).await?;
        self.require_operator(operator).await?;
        let by = operator.caller.principal();
        match asked(newest, replaces) {
            Asked::Runs => {}
            Asked::Passed => return Ok(self.passed(pool, replaces, newest, by).await?),
            Asked::Ahead => return Err(other_pool_kek(pool, replaces, newest)),
        }
        records.order_pool_kek(cell, pool, replaces, by, self.wall.now().as_millis()).await?;
        Ok(self.run_order(pool, replaces, by, budget).await?)
    }

    /// Has a node run the recorded order to replace `replaces`.
    async fn run_order(&self, pool: &Pool, replaces: u32, by: &str, budget: &DispatchBudget) -> AfterApply<Reply> {
        let told = match self.ask_pool_kek(pool, PoolKekRequest::Replace { from: replaces }, budget).await? {
            PoolKekAnswer::Replaced { by } => Told::Replaced { by },
            PoolKekAnswer::Other { newest } => Told::Other { newest },
            PoolKekAnswer::Newest { .. } => Told::Unasked,
        };
        match ending(told, replaces) {
            Ending::Stands => {
                let order = self.desk.records()
                    .settle_pool_kek(self.desk.cell(), pool, replaces, by, self.wall.now().as_millis()).await?
                    .ok_or_else(unexpected_pool_kek)?;
                Ok(Reply::PoolKekRotated { order })
            }
            Ending::Passed { newest } => self.passed(pool, replaces, newest, by).await,
            Ending::Unknown => Err(unexpected_pool_kek().into()),
        }
    }

    /// The refusal once a rotation later than the one of `replaces` took place. It settles the order to replace `replaces`
    /// if one stands unsettled, for the later rotation proves that it took effect. This request, or an earlier send of it,
    /// can have caused that rotation, so no failure here says that nothing was applied.
    async fn passed(&self, pool: &Pool, replaces: u32, newest: u32, by: &str) -> AfterApply<Reply> {
        self.desk.records().settle_pool_kek(self.desk.cell(), pool, replaces, by, self.wall.now().as_millis()).await?;
        Err(other_pool_kek(pool, replaces, newest).into())
    }

    async fn newest_pool_kek(&self, pool: &Pool, budget: &DispatchBudget) -> Result<u32> {
        match self.ask_pool_kek(pool, PoolKekRequest::Newest, budget).await? {
            PoolKekAnswer::Newest { generation } => Ok(generation),
            PoolKekAnswer::Replaced { .. } | PoolKekAnswer::Other { .. } => Err(unexpected_pool_kek()),
        }
    }

    /// Asks one live node of `pool`, and the next one only if that one gave no answer. Each request can be sent twice.
    async fn ask_pool_kek(&self, pool: &Pool, request: PoolKekRequest, budget: &DispatchBudget) -> Result<PoolKekAnswer> {
        let DispatchResolution::Live(targets) = self.edge.resolve_dispatch(pool, "pool-kek", budget).await else {
            return Err(dispatch_unavailable());
        };
        let request = peer::Request::PoolKek(request);
        let mut failure = None;
        for target in targets.iter().take(CANDIDATES) {
            if budget.expired() { break; }
            match self.dialer.request_writer_peer(target, &request, budget).await {
                Ok(Answer::PoolKek(answer)) => return Ok(answer),
                other => match unanswered(other, unexpected_pool_kek) {
                    (AskNext::End, error) => return Err(error),
                    (AskNext::Another, error) => failure = Some(error),
                },
            }
        }
        Err(none_answered(failure, budget))
    }
}

/// The refusal of a request that names neither the newest generation nor the one just replaced.
fn other_pool_kek(pool: &Pool, replaces: u32, newest: u32) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::POOL_KEK_GENERATION, format!(
        "The newest KEK of pool {pool} is generation {newest}, so generation {replaces} cannot be replaced",
    ))
}

fn unexpected_pool_kek() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::UNEXPECTED_ANSWER, "The node answered another request than the one about its pool's KEK")
}
