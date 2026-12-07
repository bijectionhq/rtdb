//! The handoff between a database writer and an upstream source driver.

use rtdb_fold_persisted::meta::FoldMetaView;
use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use serde::Serialize;
use rtdb_fold_persisted::meta::FoldMeta;
use rtdb_format::source::{SourceBinding, SourceCursor, SourcePosition};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use crate::transact::Receipt;

/// One upstream change, at its upstream position. The driver stamps the position on what its indexer mapped the change
/// to, so that an indexer is a pure mapping and the cursor stays the driver's.
#[derive(Clone, Debug, Serialize)]
pub struct IngestRow {
    pub position: SourcePosition,
    pub write: SourceWrite,
}

/// A row an indexer maps an upstream change to. Its valid time is when the fact became true or known upstream, never
/// a date the row describes, and never the time RTDB ingests it; an open `valid_to` runs to the end of time. A put's
/// `doc` holds its columns without `_id` or the temporal columns, which it carries apart.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub enum SourceWrite {
    Put { table: TableRef, id: EntityId, doc: StructFields<Value>, valid_from: Timestamp, valid_to: Option<Timestamp> },
    Delete { table: TableRef, id: EntityId, valid_from: Timestamp, valid_to: Option<Timestamp> },
}

/// What a driver read since it last ingested, under the binding made at `bound_at`, through `end`.
#[derive(Clone, Debug, Serialize)]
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

    /// Binds the source bound at `bound_at` again, from upstream's start, and answers where the new binding starts:
    /// what a driver does when it cannot resume a snapshot it lost. `snapshot_until` is the new binding's high-water
    /// mark, as [`SourceFactory::snapshot_until`] reads it.
    async fn restart(&self, bound_at: u64, snapshot_until: Option<SourceCursor>) -> Result<SourceStart>;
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

/// A pool observer acknowledges progress after RTDB has recorded the offset durably.
#[async_trait]
pub trait SourceWatch: Send {
    async fn sample(&mut self, observed: u64) -> Result<u64>;
    async fn acknowledge(&mut self, _observed: u64) -> Result<()> { Ok(()) }
}

/// A source kind checks bindings and opens the writer's ingest driver or the pool's offset observer.
#[async_trait]
pub trait SourceFactory: Send + Sync {
    fn validate(&self, settings: &[u8]) -> Result<()>;
    async fn open(&self, binding: &SourceBinding) -> Result<Box<dyn SourceDriver>>;
    fn watch_key(&self, binding: &SourceBinding) -> Result<String>;
    fn watch_cursor(&self, cursor: Option<&SourceCursor>) -> Result<u64>;
    async fn watch(&self, binding: &SourceBinding, group: &str) -> Result<Box<dyn SourceWatch>>;
    /// Where a binding that reads from upstream's start stops reading a snapshot: a partitioned log's high-water offsets
    /// at bind time; `None` for a source whose positions name their own phase.
    async fn snapshot_until(&self, binding: &SourceBinding) -> Result<Option<SourceCursor>>;
}

/// The source kinds a node runs, by [`SourceBinding::kind`].
pub type SourceFactories = BTreeMap<String, Arc<dyn SourceFactory>>;

pub fn source_not_running() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/source-not-running", "The database runs no external source")
}

pub fn unknown_source_kind(kind: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/source-kind", format!("No source kind {kind} is registered on this node"))
}

impl SourceStart {
    /// The running source's binding and where it starts reading; `None` when the database runs none.
    pub fn running(meta: &FoldMeta) -> Option<(SourceBinding, SourceStart)> {
        let binding = meta.running_source()?.clone();
        let start = SourceStart { bound_at: binding.bound_at, cursor: meta.source_cursor().cloned() };
        Some((binding, start))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::meta::FoldMetaEffect;
    use {rtdb_value::coord::TimedCut as Cut, rtdb_format::source::CredentialRef, rtdb_value::coord::Cut as Basis};

    use super::*;

    #[test]
    fn source_start_carries_the_folded_binding_and_cursor() -> Result<()> {
        let owner = [7; 16];
        let meta = FoldMeta::new(owner).advance(Cut {
            basis: Basis::new(owner, 5),
            system_time: Timestamp(10),
        })?;
        let cursor = SourceCursor::Partitions(BTreeMap::from([(0, 20)]));
        let binding = SourceBinding {
            owner,
            kind: "kafka".into(),
            settings: vec![],
            credential: CredentialRef::new("source")?,
            rewound: false,
            bound_at: 0,
            snapshot_until: None,
        };
        let bound = meta.apply(FoldMetaEffect::BindSource {
            binding,
            cursor: Some(cursor.clone()),
        })?;

        let (binding, start) = SourceStart::running(&bound).unwrap();
        assert_eq!(binding.owner, owner);
        assert_eq!(binding.bound_at, 5);
        assert_eq!(start, SourceStart { bound_at: 5, cursor: Some(cursor) });
        Ok(())
    }
}
