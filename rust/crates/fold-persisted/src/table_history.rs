use async_trait::async_trait;
use rtdb_format::batch::EventBatch;
use crate::snapshot::Snapshot;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{time::{EventHeader, EventOrigin}, error::Result, id::TableRef, coord::Version}, rtdb_budget::memory::MemoryBudget, rtdb_value::position::ReplicaPosition};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub struct HistoryRead<'a> {
    pub snapshot: &'a Snapshot,
    pub storage: &'a Arc<BufferPool>,
    pub memory: &'a Arc<MemoryBudget>,
    pub cancellation: &'a CancellationToken,
    pub table: &'a TableRef,
    pub blocks: &'a [i64],
    pub put_columns: &'a [String],
}

#[derive(Clone, Copy)]
pub enum HistoryRow<'a> {
    Stored {
        batch: &'a EventBatch,
        row: usize,
    },
    Header {
        header: EventHeader,
        origin: Option<EventOrigin>,
        page_row: usize,
    },
}

pub type HistoryVisitor<'a> = dyn FnMut(Version, HistoryRow<'_>) -> Result<()> + Send + 'a;

pub enum HistoryCoverage {
    Native {
        lineage: String,
        through: ReplicaPosition,
    },
}

#[async_trait]
pub trait TableHistorySource: Send + Sync {
    async fn visit_table(
        &self,
        read: HistoryRead<'_>,
        visit: &mut HistoryVisitor<'_>,
    ) -> Result<Option<HistoryCoverage>>;
}
