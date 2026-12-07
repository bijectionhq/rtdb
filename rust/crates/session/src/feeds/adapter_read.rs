//! The adapter's typed read (`dev/architecture/transaction.md`): each query's table read whole at one admitted cut,
//! each row's versions visible there resolved against the table's definition, and the query answered over them.
//!
//! The lineage's erase ledgers apply as they do to every read: an erased version reads as absent. A row whose
//! `_expires` has passed at the cut reads as absent.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::{feeds::{AdapterChanges, AdapterChangesRequest}};
use rtdb_format::event::StoredOperation;
use rtdb_cell::database_handle::read_capture::CapturedHead;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_cell::database_handle::ordered_reads::{OrderedRanges, OrderedSeek};
use rtdb_cell::database_handle::delivery::{AnswerRead, DeliveryGrant};
use rtdb_cell::database_handle::read_files::{DatabaseFiles, ReadBudget};
use rtdb_tx::typed::{cells, model::{Row, TableDef, TableName, held_table}, query::{Answer, Query}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef, TypedRange}, time::Interval, value::Value, coord::Cut as Basis};

/// Where a row's visible version was written: its position in this database's log, or with `database` the ancestor's
/// id and its position in that ancestor's log for a version a fork inherited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterOrigin {
    pub database: Option<[u8; 16]>,
    pub position: u64,
}

pub type AdapterRow = (Row, AdapterOrigin);

/// The work of a read over one table: what a complete scan of it reads, from the catalog, `None` for a table whose
/// reads route through the store's key index; and what the read's seeks decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWork {
    pub scan: Option<AdapterScanWork>,
    pub ordered_pages: u64,
    pub ordered_versions: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterScanWork {
    pub files: u64,
    pub versions: Option<u64>,
}

/// One query's answer, with the definition of the table it read.
#[derive(Clone, Debug, PartialEq)]
pub struct TypedAnswer {
    pub def: TableDef,
    pub answer: Answer<AdapterRow>,
}

/// The answer of each query at one cut, with the census register in force there, and when asked for, the SHA-256 of
/// the stored frame committed at the cut's position (none at position zero, whose anchor is the genesis).
/// `work` is read off the same view as the answers, for each table read.
#[derive(Clone, Debug, PartialEq)]
pub struct AdapterRows {
    pub cut: Cut,
    pub register: rtdb_format::census::CensusRegister,
    pub answers: Vec<TypedAnswer>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_log::writer_seal::WriterSeal>,
    pub work: BTreeMap<TableRef, AdapterWork>,
}

/// The bytes one adapter read may fetch before it refuses `Overloaded`.
pub const ADAPTER_READ_BYTES: u64 = 64 << 20;

pub const UNKNOWN_TABLE: &str = "rtdb/unknown-table";
pub const INVALID_PREDICATE: &str = "rtdb.adapter/invalid-predicate";

/// Answers `queries` at the head, or at the applied position `at` within the history window.
pub async fn read_typed(head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>) -> Result<AdapterRows> {
    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    read_typed_at(head, storage, queries, cut, register).await
}

fn whole() -> Result<TypedRange> {
    TypedRange::between(&EntityId::Binary(Vec::new()), None)
}

pub(crate) async fn read_typed_at(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister,
) -> Result<AdapterRows> {
    let registry = cells::definitions();
    let names: BTreeSet<TableName> = queries.iter().map(|query| query.predicate.table.clone()).collect();
    let mut opened: BTreeSet<TableRef> = names.iter().map(TableName::table_ref).collect();
    opened.insert(registry.clone());
    let captured = OrderedRanges::open(head, storage, cut, &opened).await?;
    let all = whole()?;
    let seek_all = || [OrderedSeek { range: &all, reverse: false, wanted: None }];
    let mut admission = ReadBudget::new(ADAPTER_READ_BYTES)?;
    let definitions = registered(&captured, &mut admission).await?;
    let own = cut.basis.database_id();
    let now = cut.system_time.0;
    let mut rows: BTreeMap<TableName, Vec<AdapterRow>> = BTreeMap::new();
    let mut work = BTreeMap::new();
    for name in &names {
        let def = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let table = name.table_ref();
        let seek = captured.seek(&table, &seek_all(), &mut admission).await?;
        work.insert(table.clone(), AdapterWork {
            scan: seek.scan.map(|(files, versions)| AdapterScanWork { files, versions }),
            ordered_pages: seek.pages,
            ordered_versions: seek.versions,
        });
        let mut table_rows = Vec::new();
        for (id, events) in seek.entries.into_iter().next().unwrap_or_default() {
            let EntityId::Binary(id) = id else { return Err(not_typed(name)) };
            let mut covered = Vec::new();
            for event in captured.history(&table, &events) {
                let stored = match &event.operation {
                    StoredOperation::Put(stored) => Some(stored),
                    StoredOperation::Delete | StoredOperation::Redacted => None,
                    StoredOperation::Erase => break,
                };
                let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
                if let Some(stored) = stored {
                    let origin = match written(stored) {
                        Some(basis) => AdapterOrigin { database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position() },
                        None => AdapterOrigin { database: None, position: captured.written_at(event.system_from).await? },
                    };
                    for (from, to) in cells::uncovered(&covered, lo, hi) {
                        let row = cells::row(def, &id, Interval::from_micros(from, to)?, stored)?;
                        if row.expires.is_none_or(|expires| expires > now) {
                            table_rows.push((row, origin));
                        }
                    }
                }
                cells::cover(&mut covered, lo, hi);
            }
        }
        rows.insert(name.clone(), table_rows);
    }
    let answers = queries.iter().map(|query| {
        let def = &definitions[&query.predicate.table];
        query.check(def).map_err(|message| Anomaly::incorrect(INVALID_PREDICATE, message))?;
        Ok(TypedAnswer { def: def.clone(), answer: query.answer(def, &rows[&query.predicate.table]) })
    }).collect::<Result<Vec<_>>>()?;
    Ok(AdapterRows { cut, register, answers, frame_digest: None, exact_seal: None, work })
}

/// The typed tables defined at the captured cut, with the built-in `sys.held`.
async fn registered(captured: &OrderedRanges<'_>, admission: &mut ReadBudget) -> Result<BTreeMap<TableName, TableDef>> {
    let registry = cells::definitions();
    let all = whole()?;
    let mut definitions = BTreeMap::from([(held_table().table, held_table())]);
    let seek = captured.seek(&registry, &[OrderedSeek { range: &all, reverse: false, wanted: None }], admission).await?;
    for (_, events) in seek.entries.into_iter().next().unwrap_or_default() {
        let Some(version) = captured.visible(&registry, &events) else { continue };
        let StoredOperation::Put(stored) = &version.operation else { continue };
        let def = cells::decode_definition(stored)?;
        definitions.insert(def.table.clone(), def);
    }
    Ok(definitions)
}

/// The definition of `table` at the head, under which the typed change feed reads its rows.
pub async fn read_definition(head: &CapturedHead, storage: &DatabaseFiles, table: &TableName) -> Result<TableDef> {
    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(head, storage, None).await?;
    let captured = OrderedRanges::open(head, storage, cut, &BTreeSet::from([cells::definitions()])).await?;
    let mut admission = ReadBudget::new(ADAPTER_READ_BYTES)?;
    registered(&captured, &mut admission).await?.remove(table).ok_or_else(|| unknown_table(table))
}

/// The basis a version's batch stamped it with: the database and position that wrote it.
pub(super) fn written(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<Basis> {
    match cells.get(rtdb_format::SystemColumn::WrittenBasis.name())? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
        _ => None,
    }
}

pub(crate) fn unknown_table(table: &TableName) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_TABLE, format!("No typed table {table} is defined"))
}

fn not_typed(table: &TableName) -> Anomaly {
    Anomaly::incorrect("rtdb.adapter/not-a-typed-table", format!("The table {table} holds a row whose id is not binary"))
}

/// Evidence requested with a typed read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterReadEvidence {
    None,
    Digest,
    Exact,
}

#[async_trait]
pub trait AdapterReader: Send + Sync {
    /// The adapter's typed queries at the head or at an applied position, with the plaintext view that fences their
    /// delivery.
    async fn adapter_read(
        &self, queries: Vec<Query>, at: Option<u64>, evidence: AdapterReadEvidence, cancellation: &CancellationToken,
    ) -> Result<(AdapterRows, Arc<dyn AdapterReadDelivery>)>;

    /// The typed row changes of the selected tables after a feed cursor, or the marker of the restore the cursor sits
    /// in.
    async fn adapter_changes(&self, request: AdapterChangesRequest, cancellation: &CancellationToken) -> Result<AdapterChanges>;

    /// The definition of a typed table at the head; an undefined table is refused `UNKNOWN_TABLE`.
    async fn adapter_definition(&self, table: &TableName, cancellation: &CancellationToken) -> Result<TableDef>;

    /// Waits until this database applies a position above `observed`, including one applied before the call.
    async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()>;
}

/// The session's custody grant for handing one adapter response frame to the transport.
pub struct AdapterReadGrant(rtdb_cell::database_handle::delivery::DeliveryGrant);

impl AdapterReadGrant {
    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport(&self) -> &rtdb_cell::database_handle::delivery::DeliveryGrant {
        &self.0
    }

    pub fn into_transport(self) -> rtdb_cell::database_handle::delivery::DeliveryGrant {
        self.0
    }
}

impl From<DeliveryGrant> for AdapterReadGrant {
    fn from(delivery: DeliveryGrant) -> Self {
        Self(delivery)
    }
}

/// Acquires custody for one frame from the retained view that admitted the read.
#[async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(&self, cancellation: &CancellationToken) -> Result<AdapterReadGrant>;
}

#[async_trait]
impl AdapterReadDelivery for AnswerRead {
    async fn grant(&self, _: &CancellationToken) -> Result<AdapterReadGrant> {
        self.grant().await.map(AdapterReadGrant::from)
    }
}
