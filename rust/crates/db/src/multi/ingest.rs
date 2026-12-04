//! A database's external source, ingested by its own writer (`dev/doc/multi-external-sources.md`).
//!
//! The source's binding and cursor are folded with the database, and a batch commits its rows and the cursor it ends at
//! in one record, so a batch is ingested exactly once whatever upstream redelivers: the rows at or above the cursor are
//! the only ones a record takes, and only once that record is appended does the driver acknowledge upstream.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_index::fold_meta::{SourceBinding, SourceCursor, SourcePosition, source_rebound};
use rtdb_tx::transact::{Op, Outcome, Receipt, Row, Transact, ValidTime};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Result, TableRef};
use tokio_util::sync::CancellationToken;

use super::{MultiDatabase, Role, no_writer};

/// One upstream change, at its upstream position.
#[derive(Clone, Debug)]
pub struct IngestRow {
    pub position: SourcePosition,
    pub write: SourceWrite,
}

#[derive(Clone, Debug)]
pub enum SourceWrite {
    Put { table: TableRef, row: Row },
    Delete { table: TableRef, id: EntityId, valid: Option<ValidTime> },
}

/// What a driver read since it last ingested, under the binding made at `bound_at`, through `end`.
#[derive(Clone, Debug)]
pub struct IngestBatch {
    pub bound_at: u64,
    pub rows: Vec<IngestRow>,
    pub end: SourceCursor,
}

/// How a batch was taken.
#[derive(Debug)]
pub enum Ingested {
    /// Its rows above the cursor and its end committed in the record the receipt names; the driver may acknowledge
    /// upstream through `cursor`.
    Committed { receipt: Receipt, cursor: SourceCursor },
    /// The cursor already stood at or past its end: a redelivery, already ingested, which upstream may be acknowledged
    /// through.
    AlreadyIngested { cursor: SourceCursor },
}

/// Where a driver hands its batches: the database's writer, which orders each between its other writes.
#[async_trait]
pub trait IngestPort: Send + Sync {
    async fn ingest(&self, batch: IngestBatch) -> Result<Ingested>;
}

/// Where a binding starts reading: the binding's record, and the cursor its database holds, `None` from upstream's start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceStart {
    pub bound_at: u64,
    pub cursor: Option<SourceCursor>,
}

/// One bound source's reader. It reads upstream from `start`, hands each batch to `port`, and acknowledges upstream only
/// through the cursor the port answers with; it returns when `cancellation` fires.
#[async_trait]
pub trait SourceDriver: Send {
    async fn run(self: Box<Self>, start: SourceStart, port: Arc<dyn IngestPort>, cancellation: CancellationToken) -> Result<()>;
}

/// A source kind: it checks a binding's settings before the binding is folded, opens a driver for a running one, and
/// polls upstream for a parked one, dereferencing its credential from the key home for either.
#[async_trait]
pub trait SourceFactory: Send + Sync {
    fn validate(&self, settings: &[u8]) -> Result<()>;
    async fn open(&self, binding: &SourceBinding) -> Result<Box<dyn SourceDriver>>;
    /// Whether upstream holds anything past `cursor`, `None` for upstream's start, asked of its offsets or high-water
    /// mark alone: it reads no payload.
    async fn upstream_past(&self, binding: &SourceBinding, cursor: Option<&SourceCursor>) -> Result<bool>;
}

/// The source kinds a node runs, by [`SourceBinding::kind`].
pub type SourceFactories = BTreeMap<String, Arc<dyn SourceFactory>>;

pub fn unknown_source_kind(kind: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/source-kind", format!("No source kind {kind} is registered on this node"))
}

fn not_running() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/source-not-running", "The database runs no external source")
}

impl MultiDatabase {
    /// The running source's binding and where it starts reading; `None` when the database runs none.
    pub fn source_start(&self) -> Option<(SourceBinding, SourceStart)> {
        let meta = self.head().meta;
        let binding = meta.running_source()?.clone();
        let start = SourceStart { bound_at: binding.bound_at, cursor: meta.source_cursor().cloned() };
        Some((binding, start))
    }

    /// Binds the database's external source, starting at `cursor`, or from upstream's start when `None`; `retry_key` is
    /// the lifecycle request's. A binding at an explicit cursor still ingests through the erase filter.
    pub async fn bind_source(&mut self, retry_key: &[u8], binding: SourceBinding, cursor: Option<SourceCursor>) -> Result<Receipt> {
        self.refresh().await?;
        if !matches!(self.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        self.transact(&Transact::bind_source(retry_key, binding, cursor)).await
    }

    /// Ingests `batch`: its rows the cursor admits and its end, in one record. Refuses `rtdb/source-not-running` when
    /// the database runs no source, and `rtdb/source-rebound` when the batch was read under a binding since replaced.
    pub async fn ingest(&mut self, batch: IngestBatch) -> Result<Ingested> {
        self.refresh().await?;
        if !matches!(self.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        let meta = self.head().meta;
        let binding = meta.running_source().ok_or_else(not_running)?;
        if binding.bound_at != batch.bound_at {
            return Err(source_rebound());
        }
        let IngestBatch { bound_at, rows, end } = batch;
        let current = meta.source_cursor().cloned();
        let advanced = match &current {
            Some(cursor) => cursor.advanced_by(&end)?,
            None => end.clone(),
        };
        if current.as_ref() == Some(&advanced) {
            return Ok(Ingested::AlreadyIngested { cursor: advanced });
        }
        let mut writes = Vec::with_capacity(rows.len());
        for row in rows {
            if current.as_ref().map_or(Ok(true), |cursor| cursor.admits(row.position))? {
                writes.push(match row.write {
                    SourceWrite::Put { table, row } => Op::Put { table, rows: vec![row], if_absent: false },
                    SourceWrite::Delete { table, id, valid } => Op::Delete { table, ids: vec![id], valid },
                });
            }
        }
        let receipt = self.transact(&Transact::source_ingest(bound_at, writes, end)).await?;
        if let Outcome::Refused { error } = &receipt.outcome {
            return Err(error.clone());
        }
        Ok(Ingested::Committed { receipt, cursor: advanced })
    }
}
