//! Execution services required by aggregates, joins and their spill paths.

use std::sync::Arc;
use async_trait::async_trait;
use rtdb_columnar::{ColumnBatch, PredicateSelection};
use rtdb_storage_encoding::value::Value;
use rtdb_value::error::Result;

use crate::{
    join_filters::JoinProbe, keys::KeyWork, sort::{SortOptions, SortWork},
    spill::{SpillAccess, SpillFile, SpillReader, SpillWriter},
};

#[async_trait]
pub trait AggregateWork: KeyWork + Send + Clone + 'static {
    fn parameter(&self, index: usize) -> Result<Option<&Value>>;
    fn sort_options(&self) -> SortOptions;
    fn sort_work(&self) -> Arc<dyn SortWork>;
    fn spill_access(&self) -> SpillAccess;
    /// The rows of `batch` an aggregate's bound `FILTER` program selects.
    fn filter_selection(&self, batch: &ColumnBatch, filter: &rtdb_eval::Program) -> Result<PredicateSelection>;
    async fn evaluate_constant(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr) -> Result<Value>;

    fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> { rtdb_budget::allocation::AllocationScope::new(self.memory()) }
}

#[async_trait]
pub trait JoinWork: KeyWork + JoinProbe + Send {
    fn join_build_rows(&self) -> i64;
    async fn create_spill(&self) -> Result<SpillWriter>;
    async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader>;
}
