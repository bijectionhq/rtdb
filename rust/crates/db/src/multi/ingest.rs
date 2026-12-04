//! A database's external source, ingested by its own writer (`dev/doc/multi-external-sources.md`).
//!
//! The source's binding and cursor are folded with the database, and a batch commits its rows and the cursor it ends at
//! in one record, so a batch is ingested exactly once whatever upstream redelivers: the rows at or above the cursor are
//! the only ones a record takes, and only once that record is appended does the driver acknowledge upstream.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_index::fold_meta::{CredentialRef, EraseRef, FoldMeta, Reinstated, SourceBinding, SourceCursor, SourcePhase, SourcePosition, source_rebound};
use rtdb_tx::transact::{Cell, Op, Outcome, Receipt, Row, Transact, ValidTime};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, ErasePredicate, Iid, Interval, Result, StructFields, TableRef, Timestamp, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{MultiDatabase, Role, no_writer};
use crate::domain::erase_ledger::{self, PredicateResolver};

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

impl SourceWrite {
    fn valid(valid_from: Timestamp, valid_to: Option<Timestamp>) -> Result<ValidTime> {
        Ok(ValidTime::Literal(Interval::new(valid_from, valid_to.unwrap_or(Timestamp::MAX))?))
    }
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

/// One erase of the lineage chain, as the ingest filter reads it.
struct LineageErase {
    at: EraseRef,
    /// Where the source stood when the erase ran, `None` when it ran with no source bound.
    cursor: Option<SourceCursor>,
    removed: BTreeMap<TableRef, BTreeMap<Iid, u64>>,
    /// An erase by predicate's table and predicate, while its key is not yet destroyed.
    predicate: Option<(TableRef, ErasePredicate)>,
}

impl LineageErase {
    /// Whether the erase removed the entity `id` of `table`, by key or by predicate. A predicate matches an entity
    /// that did not exist when the erase ran as well, so the filter errs toward keeping a row out.
    fn removed(&self, table: &TableRef, id: &EntityId, iid: Iid) -> bool {
        self.removed.get(table).is_some_and(|iids| iids.contains_key(&iid))
            || self.predicate.as_ref().is_some_and(|(erased, predicate)| erased == table && predicate.matches(id))
    }

    /// Whether a stream-phase put read at `position` was read before the erase ran. A position the erase's cursor
    /// cannot order, being of another source kind, counts as read before it.
    fn precedes(&self, position: SourcePosition) -> bool {
        self.cursor.as_ref().is_some_and(|cursor| !cursor.admits(position).unwrap_or(false))
    }
}

fn not_running() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/source-not-running", "The database runs no external source")
}

impl SourceStart {
    /// The running source's binding and where it starts reading; `None` when the database runs none.
    pub fn running(meta: &FoldMeta) -> Option<(SourceBinding, SourceStart)> {
        let binding = meta.running_source()?.clone();
        let start = SourceStart { bound_at: binding.bound_at, cursor: meta.source().cursor().cloned() };
        Some((binding, start))
    }
}

pub(super) struct SourceIngest<'a> {
    database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub(super) fn source_ingest(&mut self) -> SourceIngest<'_> {
        SourceIngest { database: self }
    }
}

impl SourceIngest<'_> {
    /// Binds the database's external source, starting at `cursor`, or from upstream's start when `None`; `retry_key` is
    /// the lifecycle request's. A binding at an explicit cursor still ingests through the erase filter.
    pub(super) async fn bind_source(&mut self, retry_key: &[u8], binding: SourceBinding, cursor: Option<SourceCursor>) -> Result<Receipt> {
        self.database.refresh().await?;
        if !matches!(self.database.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        self.database.writes().transact(&Transact::bind_source(retry_key, binding, cursor)).await
    }

    /// Stops the database's external source; `retry_key` is the lifecycle request's.
    pub(super) async fn unbind_source(&mut self, retry_key: &[u8]) -> Result<Receipt> {
        self.database.refresh().await?;
        if !matches!(self.database.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        self.database.writes().transact(&Transact::unbind_source(retry_key)).await
    }

    /// Binds the source bound at `bound_at` again from upstream's start, with `snapshot_until` as its high-water mark.
    /// Refuses `rtdb/source-rebound` when another binding has replaced it since.
    pub(super) async fn restart_source(&mut self, bound_at: u64, snapshot_until: Option<SourceCursor>) -> Result<SourceStart> {
        self.database.refresh().await?;
        if !matches!(self.database.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        let running = self.database.head().meta.running_source().ok_or_else(not_running)?.clone();
        if running.bound_at != bound_at {
            return Err(source_rebound());
        }
        let retry_key = [b"rtdb/v1/source-restart\0".as_slice(), &bound_at.to_be_bytes()].concat();
        let receipt = self.database.writes().transact(&Transact::bind_source(&retry_key, SourceBinding { snapshot_until, ..running }, None)).await?;
        if let Outcome::Refused { error } = &receipt.outcome {
            return Err(error.clone());
        }
        Ok(SourceStart::running(&self.database.head().meta).ok_or_else(not_running)?.1)
    }

    /// Ingests `batch`: its rows the cursor admits and its end, in one record. Refuses `rtdb/source-not-running` when
    /// the database runs no source, and `rtdb/source-rebound` when the batch was read under a binding since replaced.
    pub(super) async fn ingest(&mut self, batch: IngestBatch) -> Result<Ingested> {
        self.database.refresh().await?;
        if !matches!(self.database.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        let meta = self.database.head().meta;
        let binding = meta.running_source().ok_or_else(not_running)?;
        if binding.bound_at != batch.bound_at {
            return Err(source_rebound());
        }
        let IngestBatch { bound_at, rows, end } = batch;
        let current = meta.source().cursor().cloned();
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
                let replayed = meta.source().replay_below().map_or(Ok(false), |below| below.admits(row.position).map(|above| !above))?;
                admitted.push((meta.source().phase(row.position), row, replayed));
            }
        }
        let head = self.database.head();
        let erased = self.database.ledger_reads.current();
        let filtered = admitted.iter().any(|(phase, row, replayed)| match &row.write {
            SourceWrite::Put { table, id, .. } => *phase == SourcePhase::Snapshot || *replayed
                || erased.table(table).and_then(|iids| iids.t_e(head.snapshot.iids(table).of(id))).is_some(),
            SourceWrite::Delete { .. } => false,
        });
        let erases = if filtered { self.lineage_erases().await? } else { Vec::new() };
        let mut reinstated: BTreeMap<(TableRef, Iid), BTreeSet<EraseRef>> = BTreeMap::new();
        let mut writes = Vec::with_capacity(admitted.len());
        for (phase, IngestRow { position, write }, replayed) in admitted {
            writes.push(match write {
                SourceWrite::Put { table, id, doc, valid_from, valid_to } => {
                    let iid = head.snapshot.iids(&table).of(&id);
                    let removed_by: Vec<&LineageErase> = erases.iter().filter(|erase| erase.removed(&table, &id, iid)).collect();
                    let key = (table.clone(), iid);
                    let skip = match phase {
                        SourcePhase::Snapshot => removed_by.iter().any(|erase| {
                            !meta.source().reinstated(&table, iid).is_some_and(|held| held.contains(&erase.at))
                                && !reinstated.get(&key).is_some_and(|held| held.contains(&erase.at))
                        }),
                        SourcePhase::Stream => replayed && removed_by.iter().any(|erase| erase.precedes(position)),
                    };
                    if skip {
                        continue;
                    }
                    if phase == SourcePhase::Stream {
                        let held = meta.source().reinstated(&table, iid);
                        let fresh: BTreeSet<EraseRef> = removed_by.iter().map(|erase| erase.at)
                            .filter(|at| !held.is_some_and(|held| held.contains(at))).collect();
                        if !fresh.is_empty() {
                            reinstated.entry(key).or_default().extend(fresh);
                        }
                    }
                    let row = Row {
                        id, valid: Some(SourceWrite::valid(valid_from, valid_to)?), custody_group: None,
                        protected_columns: Vec::new(), custody_payload: None,
                        cells: doc.into_iter().map(|(name, value)| (name, Cell::Value(value))).collect(),
                    };
                    Op::Put { table, rows: vec![row], if_absent: false }
                }
                SourceWrite::Delete { table, id, valid_from, valid_to } =>
                    Op::Delete { table, ids: vec![id], valid: Some(SourceWrite::valid(valid_from, valid_to)?) },
            });
        }
        let reinstated = reinstated.into_iter()
            .map(|((table, iid), erases)| Reinstated { table, iid, erases: erases.into_iter().collect() })
            .collect();
        let receipt = self.database.writes().transact(&Transact::source_ingest(bound_at, writes, end, reinstated)).await?;
        if let Outcome::Refused { error } = &receipt.outcome {
            return Err(error.clone());
        }
        Ok(Ingested::Committed { receipt, cursor: advanced })
    }

    /// Every erase of the lineage chain's ledgers, read from the ledgers themselves rather than the cached erasures, so
    /// that an erase acknowledged before this ingest filters it.
    async fn lineage_erases(&self) -> Result<Vec<LineageErase>> {
        let ancestors = self.database.head().meta.lineage().ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.database.options.domain_storage.chain_of(self.database.options.database, ancestors).await?;
        let resolver = self.database.erasure().predicate_resolver();
        let (store, domain) = (self.database.store.as_ref(), self.database.options.domain.as_str());
        let mut erases = Vec::new();
        for issuer in chain {
            for position in erase_ledger::listed(store, domain, issuer).await? {
                let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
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
                let at = EraseRef { issuer: issuer.into_bytes(), position };
                erases.push(LineageErase { at, cursor: entry.source_cursor.clone(), removed: subjects.tables, predicate });
            }
        }
        Ok(erases)
    }
}
