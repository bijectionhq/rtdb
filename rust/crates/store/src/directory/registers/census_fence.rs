//! Monotone keeper-witnessed census read fence per database.

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::{Db, cas, component, read};
use crate::directory::{Cell, RegisterObjects};

/// `census-fence/<cell>/<db>`: the greatest `as_of_micros` issued by a `LogicalCensus` read of `db`.
/// Every later batch of `db` (including in-flight appends and the first after a wake, Resume or pool move)
/// is timed at or after this fence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CensusFence {
    pub as_of_micros: i64,
}

pub struct CensusFenceRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl CensusFenceRegisters<'_> {
    pub fn census_fence_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("census-fence/{cell}/{db}"))
    }

    pub async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
        Ok(read::<CensusFence>(self.store, &Self::census_fence_key(cell, db)?).await?.map(|tagged| tagged.value.as_of_micros))
    }

    pub async fn forget(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::census_fence_key(cell, db)?).await
    }

    /// Advances `db`'s census read fence to at least `at` by monotone CAS and returns the resulting fence.
    pub async fn advance(&self, cell: &Cell, db: Db, at: i64) -> Result<i64> {
        let key = Self::census_fence_key(cell, db)?;
        for _ in 0..16 {
            let observed = read::<CensusFence>(self.store, &key).await?;
            let next = observed.as_ref().map_or(at, |observed| observed.value.as_of_micros.max(at));
            if observed.as_ref().is_some_and(|observed| observed.value.as_of_micros >= next) {
                return Ok(next);
            }
            if cas(self.store, &key, observed.as_ref().map(|observed| &observed.tag), &CensusFence { as_of_micros: next })
                .await?.applied().is_some()
            {
                return Ok(next);
            }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.directory/census-fence-contended",
            format!("{key} kept changing under its advance")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn a_census_fence_only_moves_forward() {
        let registers = registers();
        let cell = Cell::new("cell");
        assert_eq!(registers.census_fences().read(&cell, db(1)).await.unwrap(), None);
        assert_eq!(registers.census_fences().advance(&cell, db(1), 500).await.unwrap(), 500);
        assert_eq!(registers.census_fences().advance(&cell, db(1), 300).await.unwrap(), 500);
        assert_eq!(registers.census_fences().advance(&cell, db(1), 900).await.unwrap(), 900);
        assert_eq!(registers.census_fences().read(&cell, db(1)).await.unwrap(), Some(900));
        registers.census_fences().forget(&cell, db(1)).await.unwrap();
        assert_eq!(registers.census_fences().read(&cell, db(1)).await.unwrap(), None);
    }
}
