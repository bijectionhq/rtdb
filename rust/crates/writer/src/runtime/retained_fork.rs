//! Retained fork planning from one authenticated parent catalog.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    durable_roots::retained::RegisteredRetainedRoot, head::HeadState, meta::HeadLimits, persisted::history::ForkFrom,
};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_log::DatabaseLog;
use rtdb_store::register::RegisterStore;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::TimedCut, error::{Anomaly, Result}};
use uuid::Uuid;

use super::{AuthenticatedOpening, DatabaseRuntimes};
use crate::{ComposedChild, OwnerPoolResolver};

pub struct RetainedForkSource<'a> {
    pub head: &'a HeadState,
    pub root: RegisteredRetainedRoot,
    pub buffers: &'a Arc<BufferPool>,
    pub from: ForkFrom,
}

pub struct BirthLayoutStorage<'a> {
    pub deadlines: Option<&'a RegisterStore>,
    pub home: HeadState,
    pub log: Option<&'a DatabaseLog>,
    pub owner_pools: Option<&'a dyn OwnerPoolResolver>,
    pub memory: &'a MemoryBudget,
    pub units: &'a UnitStore,
}

#[async_trait]
pub trait RetainedForks: Send + Sync {
    fn places_owners(&self, head: &HeadState) -> bool;
    fn referenced_owners(&self, head: &HeadState) -> Vec<Uuid>;
    async fn listed_cut(&self, source: RetainedForkSource<'_>) -> Result<TimedCut>;
    async fn compose_listed(&self, source: RetainedForkSource<'_>, child: Uuid, limits: HeadLimits) -> Result<ComposedChild>;
    async fn admit_layouts(&self, storage: BirthLayoutStorage<'_>, composed: &ComposedChild, filter: Option<&ForkFilter>) -> Result<()>;
}

impl DatabaseRuntimes {
    pub(crate) fn retained_forks(&self, head: &HeadState) -> Result<Option<&'static dyn RetainedForks>> {
        let opening = AuthenticatedOpening::from_head(head.cut().basis.database_id(), &head.meta);
        let installed = self.select(&opening).and_then(|factory| factory.retained_forks());
        if installed.is_none() && (opening.admits_placed_family() || !head.catalog().shard_roots().is_empty()) {
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "This process has no runtime for the retained placed fork"));
        }
        Ok(installed)
    }
}
