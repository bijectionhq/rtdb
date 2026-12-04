//! `dropped/<pool>/<db>`: the legal deadline of a database's drop, written create-only by the pool's node whose act
//! decides the drop, before its seal, whatever asked for the drop. The first recorded drop is the earliest and stands;
//! the database's disposal pages against it, and the lifecycle API answers it until the disposal timer collects it.

use serde::{Deserialize, Serialize};

use super::{Db, cas, component, read};
use crate::directory::Pool;
use crate::directory::store::{ConditionalStore, Put};
use rtdb_types::{Anomaly, Result};

/// The value of `dropped/<pool>/<db>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropRecord {
    /// By when the dropped database's data is unreadable, in microseconds: the lower bound of the keepers' witnessed
    /// time when the drop was admitted, plus the legal erasure bound.
    pub unreadable_by_micros: i64,
}

pub struct DropRegisters<'a> {
    pub(super) store: &'a dyn ConditionalStore,
}

impl DropRegisters<'_> {
    pub fn drop_key(pool: &Pool, db: Db) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("dropped/{pool}/{db}"))
    }

    /// `db`'s recorded drop in `pool`, read now.
    pub async fn dropped(&self, pool: &Pool, db: Db) -> Result<Option<DropRecord>> {
        Ok(read::<DropRecord>(self.store, &Self::drop_key(pool, db)?).await?.map(|record| record.value))
    }

    /// One page of this pool's drop record ids, in key order.
    pub async fn drop_ids(&self, pool: &Pool, after: Option<Db>, limit: usize) -> Result<Vec<Db>> {
        component("pool", pool.as_str())?;
        let prefix = format!("dropped/{pool}/");
        let after = after.map(|db| Self::drop_key(pool, db)).transpose()?;
        self.store.list(&prefix, after.as_deref(), limit).await?.into_iter().map(|key| {
            key.strip_prefix(&prefix).and_then(|id| uuid::Uuid::try_parse(id).ok()).map(Db)
                .ok_or_else(|| Anomaly::incorrect("rtdb.directory/key", format!("Not a drop register key: {key:?}")))
        }).collect()
    }

    /// Records `record` create-only and answers the drop that stands: `record`, or an earlier drop's.
    pub async fn record_drop(&self, pool: &Pool, db: Db, record: &DropRecord) -> Result<DropRecord> {
        let key = Self::drop_key(pool, db)?;
        match cas(self.store, &key, None, record).await? {
            Put::Applied(_) => Ok(*record),
            Put::Conflict => read::<DropRecord>(self.store, &key).await?.map(|recorded| recorded.value)
                .ok_or_else(|| crate::directory::outcome_unknown("A recorded drop vanished; retry")),
        }
    }

    /// The pool's disposal timer forgets this record once the disposal and the retention window are complete.
    pub async fn forget_drop(&self, pool: &Pool, db: Db) -> Result<()> {
        self.store.delete(&Self::drop_key(pool, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn the_first_recorded_drop_stands() {
        let registers = registers();
        let pool = Pool::new("p");
        let first = DropRecord { unreadable_by_micros: 10 };
        assert_eq!(registers.drops().record_drop(&pool, db(1), &first).await.unwrap(), first);
        assert_eq!(registers.drops().record_drop(&pool, db(1), &DropRecord { unreadable_by_micros: 20 }).await.unwrap(), first);
        assert_eq!(registers.drops().dropped(&pool, db(1)).await.unwrap(), Some(first));
        assert_eq!(registers.drops().dropped(&pool, db(2)).await.unwrap(), None);
    }
}
