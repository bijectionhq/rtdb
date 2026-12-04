//! A database's external source, ingested by its own writer (`dev/doc/multi-external-sources.md`).
//!
//! The source's binding and cursor are folded with the database, and a batch commits its rows and the cursor it ends at
//! in one record, so a batch is ingested exactly once whatever upstream redelivers: the rows at or above the cursor are
//! the only ones a record takes, and only once that record is appended does the driver acknowledge upstream.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_index::fold_meta::{SourceBinding, SourceCursor, SourcePosition, source_rebound};
use rtdb_tx::transact::{Op, Outcome, Receipt, Row, Transact, ValidTime};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, ErasePredicate, Iid, Result, TableRef};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{MultiDatabase, Role, no_writer};
use crate::domain::erase_ledger::{self, PredicateResolver};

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

/// One erase of the lineage chain that recorded where the source stood when it ran.
struct ReplayErase {
    cursor: SourceCursor,
    removed: BTreeMap<TableRef, BTreeSet<Iid>>,
    /// An erase by predicate's table and predicate, while its key is not yet destroyed.
    predicate: Option<(TableRef, ErasePredicate)>,
}

impl ReplayErase {
    /// Whether the put of `id` into `table`, read at `position`, is a row this erase removed. A position the erase's
    /// cursor cannot order, being of another source kind, counts as read before it, so the filter errs toward keeping
    /// an erased row erased.
    fn removes(&self, position: SourcePosition, table: &TableRef, id: &EntityId, iid: Iid) -> bool {
        if self.cursor.admits(position).unwrap_or(false) {
            return false;
        }
        self.removed.get(table).is_some_and(|iids| iids.contains(&iid))
            || self.predicate.as_ref().is_some_and(|(erased, predicate)| erased == table && predicate.matches(id))
    }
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
        let mut admitted = Vec::with_capacity(rows.len());
        for row in rows {
            if current.as_ref().map_or(Ok(true), |cursor| cursor.admits(row.position))? {
                let replayed = meta.source_replay_below().map_or(Ok(false), |below| below.admits(row.position).map(|above| !above))?;
                admitted.push((row, replayed));
            }
        }
        let erases = match admitted.iter().any(|(_, replayed)| *replayed) {
            true => self.replay_erases().await?,
            false => Vec::new(),
        };
        let head = self.head();
        let mut writes = Vec::with_capacity(admitted.len());
        for (IngestRow { position, write }, replayed) in admitted {
            writes.push(match write {
                SourceWrite::Put { table, row } => {
                    let iid = head.snapshot.iids(&table).of(&row.id);
                    if replayed && erases.iter().any(|erase| erase.removes(position, &table, &row.id, iid)) {
                        continue;
                    }
                    Op::Put { table, rows: vec![row], if_absent: false }
                }
                SourceWrite::Delete { table, id, valid } => Op::Delete { table, ids: vec![id], valid },
            });
        }
        let receipt = self.transact(&Transact::source_ingest(bound_at, writes, end)).await?;
        if let Outcome::Refused { error } = &receipt.outcome {
            return Err(error.clone());
        }
        Ok(Ingested::Committed { receipt, cursor: advanced })
    }

    /// Every erase of the lineage chain's ledgers that recorded a source cursor: what a replay below some of those
    /// cursors filters by, whichever binding reads it and whatever cursor that binding named.
    async fn replay_erases(&self) -> Result<Vec<ReplayErase>> {
        let ancestors = self.head().meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.options.domain_storage.chain_of(self.options.database, ancestors).await?;
        let resolver = self.predicate_resolver();
        let (store, domain) = (self.store.as_ref(), self.options.domain.as_str());
        let mut erases = Vec::new();
        for issuer in chain {
            for position in erase_ledger::listed(store, domain, issuer).await? {
                let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
                let Some(cursor) = entry.source_cursor.clone() else { continue };
                let predicate = match (entry.predicate, &resolver) {
                    (Some(request), Some(resolver)) => match erase_ledger::sealed_predicate(store, domain, issuer, request).await? {
                        Some(sealed) => match resolver.open(issuer, request, &sealed).await? {
                            Some(predicate) => Some((erase_ledger::predicate_table(&entry)?.clone(), predicate)),
                            None => None,
                        },
                        None => None,
                    },
                    _ => None,
                };
                erases.push(ReplayErase { cursor, removed: subjects.tables, predicate });
            }
        }
        Ok(erases)
    }
}
