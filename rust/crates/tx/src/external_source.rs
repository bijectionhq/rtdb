//! The handoff between a database writer and an upstream source driver.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_index::fold_meta::{CredentialRef, FoldMeta, SourceBinding, SourceCursor, SourcePosition};
use rtdb_types::{Anomaly, EntityId, Result, StructFields, TableRef, Timestamp, Value};
use tokio_util::sync::CancellationToken;

use crate::transact::Receipt;

/// One upstream change, at its upstream position. The driver stamps the position on what its indexer mapped the change
/// to, so that an indexer is a pure mapping and the cursor stays the driver's.
#[derive(Clone, Debug)]
pub struct IngestRow {
    pub position: SourcePosition,
    pub write: SourceWrite,
}

/// A row an indexer maps an upstream change to. Its valid time is when the fact became true or known upstream, never
/// a date the row describes, and never the time RTDB ingests it; an open `valid_to` runs to the end of time. A put's
/// `doc` holds its columns without `_id` or the temporal columns, which it carries apart.
#[derive(Clone, Debug, PartialEq)]
pub enum SourceWrite {
    Put { table: TableRef, id: EntityId, doc: StructFields<Value>, valid_from: Timestamp, valid_to: Option<Timestamp> },
    Delete { table: TableRef, id: EntityId, valid_from: Timestamp, valid_to: Option<Timestamp> },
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

/// A source's credential, dereferenced from the key home: the connection its kind opens, secret included, encoded by that
/// kind. Zeroed when dropped, and never printed.
pub struct SourceSecret(zeroize::Zeroizing<Vec<u8>>);

impl SourceSecret {
    pub fn new(bytes: Vec<u8>) -> Self { Self(zeroize::Zeroizing::new(bytes)) }

    pub fn expose(&self) -> &[u8] { &self.0 }
}

impl std::fmt::Debug for SourceSecret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("SourceSecret([redacted])") }
}

/// Where a source factory dereferences a binding's [`CredentialRef`]: the storage domain's key home.
#[async_trait]
pub trait SourceCredentials: Send + Sync {
    /// The credential `credential` names; refuses `rtdb/source-credential` when it names no key-home entry.
    async fn dereference(&self, credential: &CredentialRef) -> Result<SourceSecret>;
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
    /// Where a binding that reads from upstream's start stops reading a snapshot: a partitioned log's high-water offsets
    /// at bind time; `None` for a source whose positions name their own phase.
    async fn snapshot_until(&self, binding: &SourceBinding) -> Result<Option<SourceCursor>>;
}

/// The source kinds a node runs, by [`SourceBinding::kind`].
pub type SourceFactories = BTreeMap<String, Arc<dyn SourceFactory>>;

pub fn unknown_source_kind(kind: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/source-kind", format!("No source kind {kind} is registered on this node"))
}

impl SourceStart {
    /// The running source's binding and where it starts reading; `None` when the database runs none.
    pub fn running(meta: &FoldMeta) -> Option<(SourceBinding, SourceStart)> {
        let binding = meta.running_source()?.clone();
        let start = SourceStart { bound_at: binding.bound_at, cursor: meta.source().cursor().cloned() };
        Some((binding, start))
    }
}
