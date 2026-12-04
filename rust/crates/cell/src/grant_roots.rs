use std::{collections::BTreeMap, sync::Arc};

use logkeeper::{Condition, RegisterError, Tag};
use rtdb_log::head_feed::HeadFeed;
use rtdb_store::directory::{Cell, ConditionalStore, Pool, Registers, registers::grant_roots::GrantRootRegisters};
use rtdb_types::{Anomaly, AnomalyCategory, Result, capability::{RootDefinition, RootSet, Rotation}};

pub struct GrantRoots {
    registers: Registers,
    feed: HeadFeed,
}

impl GrantRoots {
    pub fn new(store: Arc<dyn ConditionalStore>) -> Self {
        Self { registers: Registers::new(store.clone()), feed: HeadFeed::new(Arc::new(crate::HeadRegisters(store))) }
    }

    pub async fn replace(&self, pool: &Pool, version: u64, roots: BTreeMap<String, RootDefinition>) -> Result<()> {
        self.change(pool, |current| current.replace(version, roots)).await
    }

    pub async fn rotate(&self, cell: &Cell, pool: &Pool, rotation: &Rotation) -> Result<()> {
        self.change(pool, |current| current.rotate(cell.as_str(), pool.as_str(), rotation)).await
    }

    async fn change(&self, pool: &Pool, next: impl FnOnce(&RootSet) -> Option<RootSet>) -> Result<()> {
        let roots = self.registers.grant_roots();
        let held = roots.current(pool).await?;
        let (value, condition) = held.map_or_else(|| (RootSet::default(), Condition::Absent), |held| {
            (held.value, Condition::Matches(Tag(held.tag.0)))
        });
        let value = next(&value).ok_or_else(|| Anomaly::new(AnomalyCategory::Forbidden,
            "rtdb.cell/grant-root-change", "The requested grant root change is not authorized at the current version"))?;
        let pool_id = crate::pool_id(pool)?;
        self.feed.put_roots(&pool_id, GrantRootRegisters::key(pool)?, GrantRootRegisters::encode(&value)?.into(),
            condition, value.version).await.map_err(|error| {
            let category = match error { RegisterError::Lost => AnomalyCategory::Busy, _ => AnomalyCategory::Unavailable };
            Anomaly::new(category, "rtdb.cell/grant-root-write", format!("{error:?}"))
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::directory::FileStore;
    use rtdb_types::capability::DueSigner;

    #[tokio::test]
    async fn concurrent_admin_updates_publish_only_the_winning_version_to_the_pool_feed() {
        let grants = GrantRoots::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("pool");
        let scope = crate::pool_id(&pool).unwrap();
        let roots = |seed| BTreeMap::from([("root".into(), DueSigner::new(&[seed; 32]).root().definition)]);
        let (one, other) = tokio::join!(grants.replace(&pool, 1, roots(1)), grants.replace(&pool, 1, roots(1)));
        assert_ne!(one.is_ok(), other.is_ok());
        assert_eq!(grants.feed.roots_rotated_after(&scope, 0).await.unwrap(), Some((1, 1)));
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), None);
        let installed = grants.registers.grant_roots().current(&pool).await.unwrap().unwrap().value;
        assert_eq!(installed.version, 1);
        assert!(grants.replace(&pool, 3, roots(3)).await.is_err());
        grants.replace(&pool, 2, BTreeMap::new()).await.unwrap();
        assert_eq!(grants.feed.roots_rotated_after(&scope, 1).await.unwrap(), Some((2, 2)));
        assert!(grants.registers.grant_roots().current(&pool).await.unwrap().unwrap().value.roots.is_empty());
    }
}
