//! Who ordered each rotation of a pool's key-encryption key (KEK), and when it was seen to stand.

use super::{*, kek_order_step::{Exchange, ordered, ordering, settled, successor, telling}};

/// An operator and the time of the request. The time decides nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorRequest {
    pub by: String,
    /// Wall-clock milliseconds.
    pub at: Millis,
}

/// An order to replace one KEK generation of a pool (`ControlFamily::PoolKekOrder`).
///
/// Control writes it before a node may create the successor. The first order of a generation stands, and a repeat by
/// anybody finishes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolKekOrder {
    pub pool: Pool,
    pub replaced: u32,
    pub successor: u32,
    pub ordered: OperatorRequest,
    /// The first request that was told that the successor stands. Without it nobody knows whether it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled: Option<OperatorRequest>,
}

impl ControlRecords {
    fn pool_kek_orders(&self) -> Register<PoolKekOrder> {
        self.store.family(ControlFamily::PoolKekOrder.declaration())
    }

    /// The order to replace generation `replaced` of `pool`, if there was one.
    pub async fn pool_kek_order(&self, cell: &Cell, pool: &Pool, replaced: u32) -> Result<Option<PoolKekOrder>> {
        Ok(self.pool_kek_orders().read(&key(cell, pool, replaced)?).await?.map(|record| record.value))
    }

    /// Records that `by` ordered to replace generation `replaced` of `pool`, or finds the first order of it.
    pub async fn order_pool_kek(&self, cell: &Cell, pool: &Pool, replaced: u32, by: &str, at: Millis) -> Result<PoolKekOrder> {
        let successor = successor(replaced).ok_or_else(|| Anomaly::from_code(
            crate::errors::POOL_KEK_GENERATION, format!("No KEK generation follows {replaced}"),
        ))?;
        let order = PoolKekOrder {
            pool: pool.clone(), replaced, successor, ordered: OperatorRequest { by: by.to_owned(), at }, settled: None,
        };
        let key = key(cell, pool, replaced)?;
        let outcome = self.pool_kek_orders().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            ordering(held.is_some()).map(|()| order.clone())
        }).await?.into_update(&key)?;
        ordered(exchange_result(outcome)).map_err(|()| contended())
    }

    /// Records that `by` was told that the successor of generation `replaced` stands, unless somebody was told before.
    /// `None`: nobody ordered it.
    pub async fn settle_pool_kek(
        &self, cell: &Cell, pool: &Pool, replaced: u32, by: &str, at: Millis,
    ) -> Result<Option<PoolKekOrder>> {
        let key = key(cell, pool, replaced)?;
        let outcome = self.pool_kek_orders().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            telling(held.map(|order| (order, order.settled.is_some()))).map(|order| PoolKekOrder {
                settled: Some(OperatorRequest { by: by.to_owned(), at }), ..order.clone()
            })
        }).await?.into_update(&key)?;
        settled(exchange_result(outcome)).map_err(|()| contended())
    }
}

fn exchange_result(outcome: UpdateOutcome<PoolKekOrder>) -> Exchange<PoolKekOrder> {
    match outcome {
        UpdateOutcome::Applied(record) => Exchange::Applied(record.value),
        UpdateOutcome::Unchanged(current) => Exchange::Kept(current.map(|record| record.value)),
        UpdateOutcome::Contended => Exchange::Contended,
    }
}

fn contended() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::CONTENDED, "The record of a pool KEK order is contended")
}

fn key(cell: &Cell, pool: &Pool, replaced: u32) -> Result<RegisterKey> {
    ControlFamily::PoolKekOrder.key(cell.as_str(), &[pool.as_str(), &replaced.to_string()])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_settlement_can_answer_without_an_order() {
        assert_eq!(ordered::<u8>(Exchange::Kept(None)), Err(()));
        assert_eq!(settled::<u8>(Exchange::Kept(None)), Ok(None));
        assert_eq!(ordered::<u8>(Exchange::Contended), Err(()));
        assert_eq!(settled::<u8>(Exchange::Contended), Err(()));
        assert_eq!(ordered(Exchange::Applied(7)), Ok(7));
        assert_eq!(settled(Exchange::Kept(Some(8))), Ok(Some(8)));
    }

    #[tokio::test]
    async fn the_last_pool_generation_can_be_settled_but_never_replaced() {
        let (records, cell, pool) = (ControlRecords::on(RegisterStore::in_memory()), Cell::new("c1"), Pool::new("p1"));
        let replaced = u32::MAX - 1;
        let ordered = records.order_pool_kek(&cell, &pool, replaced, "first", 9).await.unwrap();
        assert_eq!(ordered.successor, u32::MAX);
        let settled = records.settle_pool_kek(&cell, &pool, replaced, "second", 8).await.unwrap().unwrap();
        assert_eq!(settled.ordered, ordered.ordered);
        assert_eq!(settled.settled, Some(OperatorRequest { by: "second".into(), at: 8 }));
        assert!(records.order_pool_kek(&cell, &pool, u32::MAX, "third", 10).await.is_err());
        assert_eq!(records.pool_kek_order(&cell, &pool, u32::MAX).await.unwrap(), None);
    }

    #[tokio::test]
    async fn the_first_order_of_a_generation_stands_and_the_first_settlement_too() {
        let (records, cell, pool) = (ControlRecords::on(RegisterStore::in_memory()), Cell::new("c1"), Pool::new("p1"));
        assert_eq!(records.settle_pool_kek(&cell, &pool, 0, "a", 1).await.unwrap(), None, "a settlement orders nothing");
        assert_eq!(records.pool_kek_order(&cell, &pool, 0).await.unwrap(), None);

        let first = records.order_pool_kek(&cell, &pool, 0, "a", 1).await.unwrap();
        assert_eq!((first.replaced, first.successor, first.settled.as_ref()), (0, 1, None));
        assert_eq!(records.order_pool_kek(&cell, &pool, 0, "b", 2).await.unwrap(), first);

        let settled = records.settle_pool_kek(&cell, &pool, 0, "b", 3).await.unwrap().unwrap();
        assert_eq!(settled.ordered, first.ordered, "the settlement keeps who ordered it");
        assert_eq!(settled.settled, Some(OperatorRequest { by: "b".into(), at: 3 }));
        assert_eq!(records.settle_pool_kek(&cell, &pool, 0, "c", 4).await.unwrap(), Some(settled.clone()));
        assert_eq!(records.order_pool_kek(&cell, &pool, 0, "c", 5).await.unwrap(), settled);

        // Another generation and another pool have their own orders.
        assert_eq!(records.pool_kek_order(&cell, &pool, 1).await.unwrap(), None);
        assert_eq!(records.pool_kek_order(&cell, &Pool::new("p2"), 0).await.unwrap(), None);
        assert_eq!(records.order_pool_kek(&cell, &pool, u32::MAX, "a", 6).await.unwrap_err().code, crate::errors::POOL_KEK_GENERATION);
    }
}
