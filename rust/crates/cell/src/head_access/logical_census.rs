use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::temporal::time_map;
use rtdb_fold_persisted::{
    HeadState, meta::FoldMetaView, persisted, placed_roots::{ColdImage, ColdRoot}, read, snapshot::hides_stored_event, table_catalog::Admission,
};
use rtdb_format::{
    data::{StoredEvent, StoredOperation}, protected_row::{CUSTODY_PAYLOAD_COLUMN, WRITTEN_BASIS_COLUMN},
    transit::encode_msgpack, transit_cell::document_to_transit,
};
use rtdb_log::scoped_head::HeadObservation;
use rtdb_store::directory::registers::{suspension::{ScopeRef, SuspensionRecord}, terminal::TerminalCut};
use rtdb_value::{id::{EntityId, Iid, TableRef}, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use super::*;

const MAX_TABLES: usize = 1024;
const MAX_EVENTS_PER_TABLE: usize = 1 << 20;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CensusUnknown {
    WriterQuarantined,
    InventoryUnavailable,
    IncompleteCoverage,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CensusMetric {
    Exact(u64),
    Unknown(CensusUnknown),
}

pub struct CensusTable {
    pub table: TableRef,
    pub live_keys: CensusMetric,
    pub key_bytes: CensusMetric,
    pub value_bytes: CensusMetric,
    pub index_bytes: CensusMetric,
}

pub enum CensusContents {
    Tables(Vec<CensusTable>),
    Unknown(CensusUnknown),
}

pub struct CensusAt {
    pub version: u64,
    pub cut: TerminalCut,
    pub contents: CensusContents,
}

pub enum Census {
    At(CensusAt),
    HeadChanged(CensusHead),
}

pub struct CensusHead {
    pub version: u64,
    pub cut: TerminalCut,
    pub held: Option<HeldSuspension>,
}

pub struct HeldSuspension {
    pub scope: ScopeRef,
    pub retry_key: Vec<u8>,
}

impl HeadAccess {
    pub async fn logical_census(
        &self, pool: &str, database: Uuid, expected: u64, inventory: Option<&FootprintInventory>,
    ) -> Result<Census> {
        let db = Db(database);
        let pool = self.logs.of(&Pool::new(pool))?;
        let log = pool.database(database);
        let observed = head_evidence::observe(&pool, db).await?;
        let version = observed.head.version.0;
        if version != expected { return self.changed_census_head(&pool, db, observed).await; }
        if let Some(error) = ended_or_moved(&observed.head.value) { return Err(error); }
        let suspensions = self.registers.shared().suspensions();
        let retired = || async {
            Ok::<_, Anomaly>(suspensions.suspension(&self.cell, db).await?
                .is_some_and(|record| version <= record.value.retired_through()))
        };
        if retired().await? {
            return Err(Anomaly::gone(format!("A resume retired head version {version}")));
        }
        let cut = recorded_cut(&observed);
        let quarantine = self.registers.shared().quarantines();
        let quarantined = || async {
            Ok::<_, Anomaly>(quarantine.quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
        };
        let mut contents = if quarantined().await? {
            CensusContents::Unknown(CensusUnknown::WriterQuarantined)
        } else {
            match inventory {
                Some(inventory) => inventory.census(&log, observed).await
                    .unwrap_or(CensusContents::Unknown(CensusUnknown::InventoryUnavailable)),
                None => CensusContents::Unknown(CensusUnknown::InventoryUnavailable),
            }
        };
        if quarantined().await? {
            contents = CensusContents::Unknown(CensusUnknown::WriterQuarantined);
        }
        let current = head_evidence::observe(&pool, db).await?;
        if current.head.version.0 != version { return self.changed_census_head(&pool, db, current).await; }
        if let Some(error) = ended_or_moved(&current.head.value) { return Err(error); }
        if retired().await? {
            return Err(Anomaly::gone(format!("A resume retired head version {version}")));
        }
        Ok(Census::At(CensusAt { version, cut, contents }))
    }

    async fn changed_census_head(&self, pool: &rtdb_log::PoolLog, db: Db, mut observed: HeadObservation) -> Result<Census> {
        let suspensions = self.registers.shared().suspensions();
        for _ in 0..3 {
            if let Some(error) = ended_or_moved(&observed.head.value) { return Err(error); }
            let version = observed.head.version.0;
            let cut = recorded_cut(&observed);
            let held = match suspensions.suspension(&self.cell, db).await?.map(|record| record.value) {
                Some(SuspensionRecord::Suspended { suspension, verified_through, non_erase_at: None, .. })
                    if suspension.scope.database_id == db && version >= suspension.fence_head_version
                        && cut.position >= suspension.fence.position && cut.position <= verified_through =>
                    Some(HeldSuspension { scope: suspension.scope, retry_key: suspension.retry_key }),
                _ => None,
            };
            observed = head_evidence::observe(pool, db).await?;
            if observed.head.version.0 == version {
                return Ok(Census::HeadChanged(CensusHead { version, cut, held }));
            }
        }
        Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, "rtdb.census/head-changing",
            "The database's recorded head changed while reading its suspension"))
    }
}

fn ended_or_moved(head: &Head) -> Option<Anomaly> {
    match head {
        Head::End { cause: EndCause::Moved { to: (pool, _) }, .. } => Some(
            Anomaly::gone("The database moved to another pool")
                .with_context("cause", "moved".into())
                .with_context("pool", pool.as_str().into()),
        ),
        Head::End { .. } => Some(Anomaly::ended()),
        Head::Cold(_) | Head::Hot { .. } => None,
    }
}

fn recorded_cut(observed: &HeadObservation) -> TerminalCut {
    TerminalCut { position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros }
}

impl FootprintInventory {
    async fn census(&self, log: &DatabaseLog, observed: HeadObservation) -> Result<CensusContents> {
        let position = observed.head.value.recorded().0;
        if let Some(image) = ColdImage::of_cold_head(&observed.head.value)
            && position == 0
            && matches!(image.decode()?, ColdRoot::Empty { lost: None, .. })
        {
            return Ok(CensusContents::Tables(Vec::new()));
        }
        let mut reader = self.0.recorded_reader_at_head(log.clone(), observed.head).await?;
        let head = reader.head();
        let cut = head.cut();
        if head.meta.shard_placement().shards().any(|shard| shard != rtdb_format::log_record::shard::ShardId::HOME)
            || observed.cut.time_micros.is_some_and(|time| time != cut.system_time.0)
        {
            return Ok(CensusContents::Unknown(CensusUnknown::IncompleteCoverage));
        }
        let tables = census_tables(&head)?;
        let mut totals = Vec::with_capacity(tables.len());
        for table in tables {
            totals.push(census_table(&head, &reader.buffers(), &self.0.options().memory, table).await);
        }
        if !reader.confirm_recorded_masks(position).await? {
            return Ok(CensusContents::Unknown(CensusUnknown::IncompleteCoverage));
        }
        Ok(CensusContents::Tables(totals))
    }
}

fn census_tables(head: &HeadState) -> Result<BTreeSet<TableRef>> {
    let cut = head.cut();
    let definitions = &head.meta;
    let mut tables = BTreeSet::new();
    for table in head.catalog.tables().chain(head.snapshot.table_names())
        .chain(definitions.tables(cut.basis).map(|(table, _)| table))
    {
        if table.schema == time_map::SCHEMA || head.catalog.retirement(table).is_some()
            || definitions.definition(table, cut.basis).is_some_and(|definition| definition.dropped)
        {
            continue;
        }
        tables.insert(table.clone());
        if tables.len() > MAX_TABLES { return Err(census_limit()); }
    }
    Ok(tables)
}

async fn census_table(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<MemoryBudget>, table: TableRef,
) -> CensusTable {
    let capture = async {
        let resident = head.make_resident(std::slice::from_ref(&table)).await?;
        read::read(&resident, None, head.cut())
    }.await;
    let (rows, indexes) = match capture {
        Ok(read) => {
            let indexes = index_bytes(&read, &table);
            (row_totals(&read, &table, buffers, memory).await.ok(), indexes.ok())
        }
        Err(_) => (None, None),
    };
    let metric = |number: Option<u64>| number.map_or(CensusMetric::Unknown(CensusUnknown::InventoryUnavailable), CensusMetric::Exact);
    CensusTable {
        table,
        live_keys: metric(rows.map(|rows| rows.live)),
        key_bytes: metric(rows.and_then(|rows| rows.keys)),
        value_bytes: metric(rows.and_then(|rows| rows.values)),
        index_bytes: metric(indexes),
    }
}

fn index_bytes(read: &read::Read, table: &TableRef) -> Result<u64> {
    let Some(entry) = read.table_entry(table) else { return Ok(0); };
    let mut sizes = BTreeMap::new();
    for trie in read.trie_entries(table) {
        for artefact in &trie.artefacts {
            let object = trie.artefact_key(&entry.slug, artefact)?;
            let bytes = u64::try_from(artefact.file_size).ok().filter(|&bytes| bytes > 0).ok_or_else(census_limit)?;
            if sizes.insert(object, bytes).is_some_and(|prior| prior != bytes) { return Err(census_limit()); }
        }
    }
    sizes.into_values().try_fold(0u64, |sum, bytes| sum.checked_add(bytes).ok_or_else(census_limit))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Image {
    Put { key: Option<u64>, value: Option<u64> },
    Absent,
}

type Order = (Timestamp, i128);

#[derive(Default)]
struct KeyState {
    erased: Option<Order>,
    latest: Option<(Order, Image)>,
}

#[derive(Clone, Copy)]
struct RowTotals {
    live: u64,
    keys: Option<u64>,
    values: Option<u64>,
}

async fn row_totals(
    read: &read::Read, table: &TableRef, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<MemoryBudget>,
) -> Result<RowTotals> {
    let time = read.cut().system_time;
    let mut keys = BTreeMap::<Iid, KeyState>::new();
    let mut work = 0;
    let mut admission = Admission::read(memory)?;
    let mut visit = |event: StoredEvent| {
        work += 1;
        if work > MAX_EVENTS_PER_TABLE { return Err(census_limit()); }
        if hides_stored_event(read.lineage_erasures(), table, &event)
            || !matches!(event.operation, StoredOperation::Erase)
                && (event.system_from > time || !event.valid_time.contains(time))
        {
            return Ok(());
        }
        let header = event.header();
        let order = header.precedence();
        if !keys.contains_key(&event.iid) { admission.charge(256)?; }
        let key = keys.entry(event.iid).or_default();
        if matches!(event.operation, StoredOperation::Erase) {
            key.erased = key.erased.max(Some(order));
        } else if key.latest.is_none_or(|(latest, _)| order >= latest) {
            let image = row_image(table, event);
            if key.latest.is_some_and(|(latest, prior)| order == latest && image != prior) {
                return Err(Anomaly::fault("rtdb.census/ambiguous-key", "A key has two images at the same event position"));
            }
            key.latest = Some((order, image));
        }
        Ok(())
    };
    for segment in read.iter_segments(table) {
        for row in segment.ordered_events()? {
            visit(row.source.event()?)?;
        }
    }
    let cancellation = CancellationToken::new();
    if let Some(entry) = read.table_entry(table) {
        for trie in read.trie_entries(table) {
            persisted::visit_full_trie_events(buffers, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() {
                    let event = events.read_event(row)?;
                    if !trie.hides(&event.header()) { visit(event)?; }
                }
                Ok(())
            }).await?;
        }
    }
    let mut totals = RowTotals { live: 0, keys: Some(0), values: Some(0) };
    for state in keys.into_values() {
        if let Some((order, Image::Put { key, value })) = state.latest && Some(order) > state.erased {
            totals.live += 1;
            totals.keys = totals.keys.zip(key).and_then(|(total, bytes)| total.checked_add(bytes));
            totals.values = totals.values.zip(value).and_then(|(total, bytes)| total.checked_add(bytes));
        }
    }
    Ok(totals)
}

fn row_image(table: &TableRef, event: StoredEvent) -> Image {
    let StoredOperation::Put(mut cells) = event.operation else { return Image::Absent; };
    let id = cells.remove("_id").and_then(|id| id.owned_entity_id().ok());
    if *table == rtdb_fold_persisted::meta::store_rows::store_table() {
        let key = match id { Some(EntityId::Binary(bytes)) => Some(bytes.len() as u64), _ => None };
        let value = match cells.get("v") { Some(Value::Binary(bytes)) => Some(bytes.len() as u64), _ => None };
        return Image::Put { key, value };
    }
    let key = event.entity_key.map(|key| key.len() as u64)
        .or_else(|| id.map(|id| (1 + id.handle_parts(&mut [0; 8]).1.len()) as u64));
    let value = if cells.contains_key(CUSTODY_PAYLOAD_COLUMN) {
        None
    } else {
        cells.remove(WRITTEN_BASIS_COLUMN);
        cells.retain(|_, value| !matches!(value, Value::Undefined));
        document_to_transit(&cells).and_then(|document| encode_msgpack(&document)).ok().map(|bytes| bytes.len() as u64)
    };
    Image::Put { key, value }
}

fn census_limit() -> Anomaly {
    Anomaly::incorrect("rtdb.census/incomplete-inventory", "The census could not cover the recorded inventory")
}

#[cfg(test)]
mod tests;
