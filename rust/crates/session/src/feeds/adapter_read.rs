//! The adapter's typed read (`dev/architecture/transaction.md`): each query's rows sought at its places alone, at one
//! admitted cut, through the table's key index (a place's rows are one key range) and, for a place family, the table's
//! places index; each row's versions visible there resolved against the table's definition, and the query answered
//! over them. No read scans a table, and nothing outside the queried places decides an answer or the read's estimate.
//! A query naming no place and no family selects every place, which admission grants the writer epoch alone: its
//! table is sought whole, as one key range.
//!
//! A query whose filter requires `_units` to contain a unit ([`index::sought_unit`]) seeks that unit's `units` entries
//! instead, at every place at once, then reads by point the rows they name at its places.
//! Otherwise a query whose filter pins the leading columns of a seekable declared ordered index by equality or
//! membership ([`index::read_seek`]) seeks that index's entries at its places, then reads the rows they name by point.
//! An entry may name a row that no longer holds its values, and every query applies its whole filter, so an answer is
//! the one the place seek gives.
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
use rtdb_tx::typed::{cells, index::{self, Index, ReadSeek}, model::{Defined, Row, TableDef, TableName, held_table}, query::{Answer, Query}};
use rtdb_format::place::{family_of, split_key};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef, TypedRange}, time::Interval, value::Value, coord::Cut as Basis};

/// Where a row's visible version was written: its position in this database's log, or with `database` the ancestor's
/// id and its position in that ancestor's log for a version a fork inherited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterOrigin {
    pub database: Option<[u8; 16]>,
    pub position: u64,
}

pub type AdapterRow = (Row, AdapterOrigin);

/// The work of a read over one table: the pages and versions its seeks at the queried places decoded. Only a query
/// selecting every place reads a table whole, so no other figure counts rows at another place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWork {
    pub ordered_pages: u64,
    pub ordered_versions: u64,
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

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
fn byte_range((lo, hi): index::KeyRange) -> Result<TypedRange> {
    let end = (!hi.is_empty()).then(|| EntityId::Binary(hi));
    TypedRange::between(&EntityId::Binary(lo), end.as_ref())
}

/// Seeks each of `ranges` of `table` in key order.
async fn seek_ranges(
    captured: &OrderedRanges<'_>, table: &TableRef, ranges: Vec<index::KeyRange>, admission: &mut ReadBudget,
) -> Result<rtdb_cell::database_handle::ordered_reads::OrderedHistories> {
    let ranges = ranges.into_iter().map(byte_range).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| OrderedSeek { range, reverse: false, wanted: None }).collect();
    captured.seek(table, &seeks, admission).await
}

pub(crate) async fn read_typed_at(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister,
) -> Result<AdapterRows> {
    let registry = cells::definitions();
    let names: BTreeSet<TableName> = queries.iter().map(|query| query.predicate.table.clone()).collect();
    let mut opened: BTreeSet<TableRef> = names.iter().map(TableName::table_ref).collect();
    opened.extend(queries.iter().filter(|query| !query.predicate.families.is_empty()).map(|query| Index::Places.of(&query.predicate.table)));
    opened.insert(registry.clone());
    let captured = OrderedRanges::open(head, storage, cut, &opened).await?;
    let mut admission = ReadBudget::new(ADAPTER_READ_BYTES)?;
    let definitions = registered(&captured, &mut admission).await?;
    let own = cut.basis.database_id();
    let now = cut.system_time.0;
    let seeks = ordered_seeks(head, storage, cut, queries, &definitions, &mut admission).await?;
    let entry_tables: BTreeSet<TableRef> = seeks.values().flatten().flatten().map(|seek| seek.table.clone()).collect();
    let indexed = if entry_tables.is_empty() { None } else { Some(OrderedRanges::open(head, storage, cut, &entry_tables).await?) };
    let mut rows: BTreeMap<TableName, Vec<AdapterRow>> = BTreeMap::new();
    let mut work = BTreeMap::new();
    for name in &names {
        let defined = definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let table = name.table_ref();
        let selected: Vec<_> = queries.iter().map(|query| &query.predicate).filter(|predicate| predicate.table == *name).collect();
        let families: BTreeSet<Vec<u8>> = selected.iter().flat_map(|predicate| predicate.families.iter().cloned()).collect();
        let mut pages = 0u64;
        let mut versions = 0u64;
        let mut members = BTreeSet::new();
        if !families.is_empty() {
            let ranges = families.iter().map(|family| index::family_entries(family)).collect();
            let found = seek_ranges(&captured, &Index::Places.of(name), ranges, &mut admission).await?;
            (pages, versions) = (found.pages, found.versions);
            for (id, _) in found.entries.into_iter().flatten() {
                let EntityId::Binary(key) = id else { continue };
                if let Some((place, _)) = index::split_ordered_place(&key) && families.contains(family_of(&place)) {
                    members.insert(place);
                }
            }
        }
        // A query no index serves reads every row at its places, or the whole table where it selects every place; one
        // an index serves reads, at the places no such query reads whole, the rows its entries name.
        let mut places = BTreeSet::new();
        let mut every = false;
        let mut entry_ranges: BTreeMap<TableRef, (EntryKey, BTreeSet<index::KeyRange>)> = BTreeMap::new();
        let mut unit_places: Vec<&rtdb_tx::typed::filter::Predicate> = Vec::new();
        let planned = seeks.get(name).map_or(&[][..], Vec::as_slice);
        for (predicate, seek) in selected.iter().zip(planned) {
            let at = predicate.places.iter().cloned()
                .chain(members.iter().filter(|place| predicate.families.contains(family_of(place))).cloned());
            match seek {
                None if predicate.every_place() => every = true,
                None => places.extend(at),
                Some(seek) => {
                    let (_, ranges) = entry_ranges.entry(seek.table.clone()).or_insert_with(|| (seek.key.clone(), BTreeSet::new()));
                    match &seek.key {
                        EntryKey::Ordered { prefixes, .. } => for place in at {
                            ranges.extend(prefixes.iter().filter_map(|prefix| index::ordered_prefix(&place, prefix)));
                        },
                        EntryKey::Units { unit } => {
                            ranges.insert(index::unit_entries(unit));
                            unit_places.push(*predicate);
                        }
                    }
                }
            }
        }
        let read_whole = |place: &[u8]| every || places.contains(place);
        let mut named = BTreeSet::new();
        // A table read whole holds every row an entry could name.
        for (index_table, (key, ranges)) in entry_ranges.into_iter().filter(|_| !every) {
            let Some(indexed) = &indexed else { break };
            let entries = seek_ranges(indexed, &index_table, ranges.into_iter().collect(), &mut admission).await?;
            (pages, versions) = (pages.saturating_add(entries.pages), versions.saturating_add(entries.versions));
            for (id, events) in entries.entries.into_iter().flatten() {
                let EntityId::Binary(entry) = id else { continue };
                if indexed.visible(&index_table, &events).is_none() { continue; }
                let row = match &key {
                    EntryKey::Ordered { arity, .. } => index::ordered_row(&entry, *arity),
                    // A unit's entries span every place: only the rows at a place some unit query selects are read.
                    EntryKey::Units { .. } => index::unit_row(&entry).filter(|row| split_key(row)
                        .is_some_and(|(place, _)| unit_places.iter().any(|predicate| predicate.admits_place(place)))),
                };
                if let Some(row) = row && split_key(&row).is_some_and(|(place, _)| !read_whole(place)) {
                    named.insert(row);
                }
            }
        }
        let row_ranges = if every { vec![index::whole_range()] } else { places.iter().map(|place| index::place_rows(place)).collect() };
        let seek = seek_ranges(&captured, &table, row_ranges, &mut admission).await?;
        let point = seek_ranges(&captured, &table, named.iter().map(|key| index::row_point(key)).collect(), &mut admission).await?;
        work.insert(table.clone(), AdapterWork {
            ordered_pages: pages.saturating_add(seek.pages).saturating_add(point.pages),
            ordered_versions: versions.saturating_add(seek.versions).saturating_add(point.versions),
        });
        let mut table_rows = Vec::new();
        for (id, events) in seek.entries.into_iter().flatten().chain(point.entries.into_iter().flatten()) {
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
                        let row = cells::row(defined, &id, Interval::from_micros(from, to)?, stored)?;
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
        let def = &definitions[&query.predicate.table].def;
        query.check(def).map_err(|message| Anomaly::incorrect(INVALID_PREDICATE, message))?;
        Ok(TypedAnswer { def: def.clone(), answer: query.answer(def, &rows[&query.predicate.table]) })
    }).collect::<Result<Vec<_>>>()?;
    Ok(AdapterRows { cut, register, answers, frame_digest: None, exact_seal: None, work })
}

/// A query's seek through an index: the index's entries table and what is sought in it.
struct IndexSeek {
    table: TableRef,
    key: EntryKey,
}

/// What a query seeks in an index, and so how an entry names its row.
#[derive(Clone)]
enum EntryKey {
    /// The leading values `prefixes` of an ordered index over `arity` columns, at each of the query's places.
    Ordered { arity: usize, prefixes: Vec<Vec<rtdb_tx::typed::model::Value>> },
    /// The `units` entries of `unit`, at every place.
    Units { unit: Vec<u8> },
}

/// How each query of each table is sought, in query order ([`index::predicate_seek`]): `None` at every row of its
/// places (of the table, where it selects every place), through the `units` index for the unit its filter requires, or
/// through the ordered index its filter pins. Only an ordered index marked [`index::SEEKABLE`] at the cut is sought; the
/// markers are read only for the indexes some query could seek.
async fn ordered_seeks(
    head: &CapturedHead, storage: &DatabaseFiles, cut: Cut, queries: &[Query], definitions: &BTreeMap<TableName, Defined>,
    admission: &mut ReadBudget,
) -> Result<BTreeMap<TableName, Vec<Option<IndexSeek>>>> {
    let mut candidates = BTreeSet::new();
    for query in queries {
        let Some(Defined { def, .. }) = definitions.get(&query.predicate.table) else { continue };
        for (name, _) in index::ordered_indexes(def) {
            if let ReadSeek::Ordered { .. } = index::predicate_seek(def, |candidate| candidate == name, &query.predicate) {
                candidates.insert(index::ordered_of(&def.table, name));
            }
        }
    }
    let mut seekable = BTreeSet::new();
    if !candidates.is_empty() {
        let markers = OrderedRanges::open(head, storage, cut, &candidates).await?;
        for table in &candidates {
            let found = seek_ranges(&markers, table, vec![index::seekable_entry()], admission).await?;
            if found.entries.iter().flatten().any(|(_, events)| markers.visible(table, events).is_some()) {
                seekable.insert(table.clone());
            }
        }
    }
    let mut seeks: BTreeMap<TableName, Vec<Option<IndexSeek>>> = BTreeMap::new();
    for query in queries {
        let name = &query.predicate.table;
        let seek = definitions.get(name).and_then(|Defined { def, .. }| {
            match index::predicate_seek(def, |index| seekable.contains(&index::ordered_of(name, index)), &query.predicate) {
                ReadSeek::Places => None,
                ReadSeek::Units { unit } => Some(IndexSeek { table: Index::Units.of(name), key: EntryKey::Units { unit } }),
                ReadSeek::Ordered { index, arity, prefixes } => {
                    Some(IndexSeek { table: index::ordered_of(name, &index), key: EntryKey::Ordered { arity, prefixes } })
                }
            }
        });
        seeks.entry(name.clone()).or_default().push(seek);
    }
    Ok(seeks)
}

/// The typed tables defined at the captured cut, with the built-in `sys.held`.
async fn registered(captured: &OrderedRanges<'_>, admission: &mut ReadBudget) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let all = whole()?;
    let mut definitions = BTreeMap::from([(held_table().table, Defined::fresh(held_table()))]);
    let seek = captured.seek(&registry, &[OrderedSeek { range: &all, reverse: false, wanted: None }], admission).await?;
    for (_, events) in seek.entries.into_iter().next().unwrap_or_default() {
        let Some(version) = captured.visible(&registry, &events) else { continue };
        let StoredOperation::Put(stored) = &version.operation else { continue };
        let defined = cells::decode_definition(stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}

/// The defined `table` at the head, under which the typed change feed reads its rows.
pub async fn read_definition(head: &CapturedHead, storage: &DatabaseFiles, table: &TableName) -> Result<Defined> {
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
    async fn adapter_definition(&self, table: &TableName, cancellation: &CancellationToken) -> Result<Defined>;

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
