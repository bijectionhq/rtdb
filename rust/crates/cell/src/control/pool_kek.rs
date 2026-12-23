//! Control's side of a pool KEK rotation: it checks the pool, records who ordered what, and asks one node of the pool.

use crate::pool_kek::{PoolKekAnswer, PoolKekRequest};

use super::*;

impl ControlPlane {
    /// The newest KEK generation of `pool`, the order that created it, and one that would replace it and is not settled.
    pub(super) async fn read_pool_kek(&self, pool: &Pool, budget: &DispatchBudget) -> Result<Reply> {
        let (cell, records) = (self.desk.cell(), self.desk.records());
        records.log_pool(pool).await?;
        let generation = self.newest_pool_kek(pool, budget).await?;
        let created_by = match generation.checked_sub(1) {
            Some(replaced) => records.pool_kek_order(cell, pool, replaced).await?,
            None => None,
        };
        Ok(Reply::PoolKek {
            pool: pool.clone(), generation, created_by, unsettled: records.pool_kek_order(cell, pool, generation).await?,
        })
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
        if newest != replaces && Some(newest) != replaces.checked_add(1) {
            return Err(self.other_pool_kek(pool, replaces, newest, by).await?);
        }
        records.order_pool_kek(cell, pool, replaces, by, self.wall.now().as_millis()).await?;
        match self.ask_pool_kek(pool, PoolKekRequest::Replace { from: replaces }, budget).await
            .map_err(Anomaly::with_prior_use_unknown)?
        {
            PoolKekAnswer::Replaced { by: successor } if Some(successor) == replaces.checked_add(1) => {
                let order = records.settle_pool_kek(cell, pool, replaces, by, self.wall.now().as_millis()).await
                    .map_err(Anomaly::with_prior_use_unknown)?
                    .ok_or_else(|| unexpected_pool_kek().with_prior_use_unknown())?;
                Ok(Reply::PoolKekRotated { order })
            }
            // Another rotation came between the read and this one.
            PoolKekAnswer::Other { newest } => Err(self.other_pool_kek(pool, replaces, newest, by).await?),
            PoolKekAnswer::Newest { .. } | PoolKekAnswer::Replaced { .. } => Err(unexpected_pool_kek().with_prior_use_unknown()),
        }
    }

    /// The refusal of a request that names another generation than the newest one. A later generation than the named
    /// one proves that an order for the named one took effect, so an order that stood unsettled is settled here.
    async fn other_pool_kek(&self, pool: &Pool, replaces: u32, newest: u32, by: &str) -> Result<Anomaly> {
        if newest > replaces {
            self.desk.records().settle_pool_kek(self.desk.cell(), pool, replaces, by, self.wall.now().as_millis()).await?;
        }
        Ok(Anomaly::from_code(rtdb_cell_records::errors::POOL_KEK_GENERATION, format!(
            "The newest KEK of pool {pool} is generation {newest}, so the request to replace generation {replaces} changed nothing",
        )))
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
            failure = Some(match self.dialer.request_writer_peer(target, &request, budget).await {
                Ok(Answer::PoolKek(answer)) => return Ok(answer),
                Ok(Answer::Refused(refusal)) if matches!(refusal.retry(), Retry::Never) => return Err(refusal),
                Ok(Answer::Refused(refusal)) => refusal,
                Ok(_) => unexpected_pool_kek(),
                Err(error) => error,
            });
        }
        Err(failure.unwrap_or_else(dispatch_unavailable))
    }
}

fn unexpected_pool_kek() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::UNEXPECTED_ANSWER, "The node answered another request than the one about its pool's KEK")
}
