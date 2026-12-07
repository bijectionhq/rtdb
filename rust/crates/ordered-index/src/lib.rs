#![recursion_limit = "256"]

mod accelerate;
mod checkpoint;
mod correction;
mod domain;
mod effects;
mod ipc;
mod key;
mod lane;
mod maintenance;
mod pack;
pub mod plugin;
mod postings;
mod projection;
mod references;
mod replay_coverage;
mod seek;
mod tree;
mod usage;

use std::{collections::BTreeMap, future::Future, mem::size_of, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_columnar::ArrowCell;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{Catalog, ColumnId, Field, QualifiedTable, Relation, Scan, TemporalFilter};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use rtdb_value::instant_text::Instant;
use rtdb_value::error::AnomalyKind;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

pub use accelerate::OrderedIndexAccelerator;
pub use effects::{
    CacheSynchronization, DecodeScheduler, DecodeWork, ExclusiveState, ExclusiveValue,
    MemoLoad, MemoSlot, MemoValue, OrderedIndexRuntime,
};
use effects::{Exclusive, Memo};
pub use tree::DecodedPage;
pub use lane::OrderedIndexArtefacts;
pub use maintenance::OrderedIndexMaintenance;
pub use plugin::{DESCRIPTOR as ORDERED_DESCRIPTOR, ORDERED_FORMAT, ORDERED_KIND, ordered_index_plugin};
pub use usage::Inventory;

const LEAF_LAYOUT_VERSION: u8 = 11;
const PAGE_LAYOUT_VERSION: u8 = 15;
const CATALOG: (&str, &str) = ("xt", "ordered_indexes");

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Definition {
    name: String,
    table: TableRef,
    columns: Vec<String>,
    version: i64,
}

impl Definition {
    /// The artefact id its packs are recorded under: a digest of the definition and the page layout, never its name.
    fn artefact_id(&self) -> Result<rtdb_columnar::object_keys::ArtefactId> {
        let mut digest = Sha256::new();
        serde_json::to_writer(
            &mut digest,
            &(
                &self.table.schema,
                &self.table.table,
                &self.name,
                &self.columns,
                self.version,
                PAGE_LAYOUT_VERSION,
            ),
        )
        .map_err(format_error)?;
        let digest = hex::encode(&digest.finalize()[..16]);
        Ok(rtdb_columnar::object_keys::ArtefactId::built_in(format!("oi{PAGE_LAYOUT_VERSION}h{digest}")))
    }

    fn payload_bytes_for(&self, table: &TableRef) -> Result<usize> {
        definition_payload_bytes(
            &self.name, &table.schema, &table.table,
            self.columns.iter().map(|column| Ok(column.as_str())),
        )
    }
}

struct DefinitionSet {
    rows: Vec<Definition>,
    reservation: Arc<MemoryReservation>,
}

impl DefinitionSet {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { rows: Vec::new(), reservation: memory.reserve(256)? })
    }

    fn iter(&self) -> std::slice::Iter<'_, Definition> {
        self.rows.iter()
    }

    fn push_row(&mut self, batch: &RecordBatch, row: usize) -> Result<()> {
        let cell = |column: usize| Some(ArrowCell {
            field: batch.schema_ref().fields().get(column)?.as_ref(),
            array: batch.columns().get(column)?.as_ref(),
            row,
        });
        let text = |column| cell(column).ok_or_else(definition_text_error).and_then(definition_text);
        let columns = || cell(3).and_then(ArrowCell::list)
            .ok_or_else(|| format_error("Expected index columns"));
        let version = cell(4).and_then(ArrowCell::int64)
            .ok_or_else(|| format_error("Expected an index version"))?;
        let (name, schema, table) = (text(0)?, text(1)?, text(2)?);
        let bytes = definition_payload_bytes(name, schema, table, columns()?.map(definition_text))?;
        self.reserve_row(bytes)?;
        let columns = columns()?;
        let mut names = Vec::with_capacity(columns.len());
        for cell in columns {
            names.push(definition_text(cell)?.to_owned());
        }
        self.rows.push(Definition {
            name: name.to_owned(),
            table: TableRef::new(schema, table),
            columns: names,
            version,
        });
        Ok(())
    }


    fn reserve_row(&mut self, bytes: usize) -> Result<()> {
        let capacity = self.rows.capacity();
        let lease = Arc::get_mut(&mut self.reservation).expect("The catalog builder owns its reservation");
        let retained = lease.bytes().checked_add(bytes).ok_or_else(definition_allocation_overflow)?;
        if self.rows.len() == capacity {
            let next = capacity.checked_mul(2).ok_or_else(definition_allocation_overflow)?.max(1);
            let allocation = next.checked_mul(size_of::<Definition>()).ok_or_else(definition_allocation_overflow)?;
            lease.grow_to(retained.checked_add(allocation).ok_or_else(definition_allocation_overflow)?)?;
            self.rows.try_reserve_exact(next - capacity).map_err(format_error)?;
            lease.shrink_to(lease.bytes() - capacity * size_of::<Definition>())?;
        } else {
            lease.grow_to(retained)?;
        }
        Ok(())
    }
}

fn definition_payload_bytes<'a>(
    name: &str, schema: &str, table: &str,
    mut columns: impl ExactSizeIterator<Item = Result<&'a str>>,
) -> Result<usize> {
    let bytes = columns.len().checked_mul(size_of::<String>())
        .and_then(|bytes| bytes.checked_add(name.len()))
        .and_then(|bytes| bytes.checked_add(schema.len()))
        .and_then(|bytes| bytes.checked_add(table.len()))
        .ok_or_else(definition_allocation_overflow)?;
    columns.try_fold(bytes, |bytes, column| {
        bytes.checked_add(column?.len()).ok_or_else(definition_allocation_overflow)
    })
}

fn definition_text(cell: ArrowCell<'_>) -> Result<&str> {
    cell.utf8().ok_or_else(definition_text_error)
}

fn definition_text_error() -> Anomaly {
    format_error("Expected an index name or column")
}

fn definition_allocation_overflow() -> Anomaly {
    Anomaly::incorrect("rtdb/allocation-overflow", "Ordered index definitions exceed addressable memory").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded)
}

type DefinitionEntry = Arc<Memo<DefinitionSet>>;

struct DefinitionCache {
    caches: &'static dyn CacheSynchronization,
    tables: Exclusive<BTreeMap<(String, Instant, usize), DefinitionEntry>>,
}

impl DefinitionCache {
    fn new(caches: &'static dyn CacheSynchronization) -> Self {
        Self { caches, tables: Exclusive::new(caches, BTreeMap::new()) }
    }

    async fn get_or_load(
        &self, database: &str, now: Instant, budget: &Arc<MemoryBudget>,
        cancellation: &CancellationToken,
        load: impl Future<Output = Result<DefinitionSet>> + Send,
    ) -> Result<Option<Arc<DefinitionSet>>> {
        let entry = self.tables.with(|tables| {
            let key = (database.to_owned(), now, Arc::as_ptr(budget) as usize);
            if !tables.contains_key(&key) && tables.len() >= 4 {
                tables.pop_first();
            }
            Arc::clone(tables.entry(key).or_insert_with(|| Arc::new(Memo::new(self.caches))))
        });
        let loaded = entry.get_or_try_init(load);
        match cancellation.run_until_cancelled(loaded).await.ok_or_else(maintenance::cancelled)? {
            Ok(definitions) => Ok(Some(definitions)),
            Err(error) if error.is(AnomalyKind::ResourceExhausted) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// The definitions in force in `read`, a read of one partition, as of `now` in valid time.
async fn definitions(
    database: &str, read: &DatabaseSnapshot, memory: &Arc<MemoryBudget>,
    now: Instant, cancellation: &CancellationToken, caches: &'static dyn CacheSynchronization,
) -> Result<Option<Arc<DefinitionSet>>> {
    let [snapshot] = read.partitions() else {
        return Err(format_error("Ordered index definitions are read from one partition"));
    };
    if !snapshot.contains_table(&TableRef::new(CATALOG.0, CATALOG.1)) {
        return Ok(None);
    }
    if cancellation.is_cancelled() { return Err(maintenance::cancelled()); }
    if let Some(budget) = memory.snapshot_budget() {
        let cache = snapshot.memo(|| DefinitionCache::new(caches));
        let load = load_definitions(database, read, memory, budget, now, cancellation);
        if let Some(definitions) = cache.get_or_load(database, now, budget, cancellation, load).await? {
            return Ok(Some(definitions));
        }
    }
    let load = load_definitions(database, read, memory, memory, now, cancellation);
    let definitions = cancellation.run_until_cancelled(load).await.ok_or_else(maintenance::cancelled)??;
    Ok(Some(Arc::new(definitions)))
}

async fn load_definitions(
    database: &str,
    read: &DatabaseSnapshot,
    memory: &Arc<MemoryBudget>,
    definition_budget: &Arc<MemoryBudget>,
    now: Instant,
    cancellation: &CancellationToken,
) -> Result<DefinitionSet> {
    let mut definitions = DefinitionSet::new(definition_budget)?;
    let name = QualifiedTable {
        database: database.to_owned(),
        table: TableRef::new(CATALOG.0, CATALOG.1),
    };
    let catalog = CatalogSnapshot::new(
        database,
        BTreeMap::from([(
            database.to_string(),
            read.clone(),
        )]),
        false,
    )?;
    let context = QueryContext::new(
        catalog,
        Arc::clone(memory),
        now,
        "UTC",
        QueryOptions::default(),
        cancellation,
    )?;
    let table = context.catalog.table(&name)?
        .ok_or_else(|| format_error("The ordered index catalog is absent at the captured basis"))?;
    let columns = ["_id", "schema_name", "table_name", "columns", "version"]
        .into_iter().enumerate().map(|(id, name)| Field {
            id: ColumnId(id as u32),
            name: name.to_owned(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: table.scan_column_type(name),
        }).collect();
    let scan = Relation::scan(Scan {
        table, columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
        clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(),
        nullness: Default::default(),
    })?;
    let cursor = PreparedQuery::new_in(Arc::new(scan), memory)?
        .execute_columns(context, Vec::new()).await?;
    read_definitions(cursor, &mut definitions).await?;
    Ok(definitions)
}


async fn read_definitions(mut cursor: rtdb_query::QueryCursor, definitions: &mut DefinitionSet) -> Result<()> {
    let start = definitions.rows.len();
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            definitions.push_row(batch, row)?;
        }
    }
    definitions.rows[start..].sort_unstable();
    Ok(())
}

fn format_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/format", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{logical::LogicalType, value::Value};

    fn definition_batch() -> Result<RecordBatch> {
        let cells = [
            ("_id", [Value::Utf8("by_key".into()), Value::Utf8("bad_columns".into()), Value::I64(0)]),
            ("schema_name", std::array::from_fn(|_| Value::Utf8("public".into()))),
            ("table_name", std::array::from_fn(|_| Value::Utf8("events".into()))),
            ("columns", [
                Value::list(vec![Value::Utf8("key".into()), Value::Utf8("_id".into())]),
                Value::list(vec![Value::Utf8("other".into()), Value::Null]),
                Value::list(vec![Value::Utf8("_id".into())]),
            ]),
            ("version", [Value::I64(12), Value::I64(13), Value::I32(14)]),
        ];
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (name, values) in cells {
            let ty = LogicalType::join_all(&values.each_ref().map(Value::logical_type));
            fields.push(rtdb_columnar::to_field(name, &ty)?);
            columns.push(rtdb_columnar::build_array(&ty, &values)?);
        }
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).map_err(format_error)
    }

    #[test]
    fn ordered_definition_admits_text_and_i64_from_selected_union_legs() -> Result<()> {
        let batch = definition_batch()?;
        let memory = MemoryBudget::new(4096);
        let mut definitions = DefinitionSet::new(&memory)?;
        definitions.push_row(&batch, 0)?;
        assert_eq!(
            definitions.rows.as_slice(),
            &[Definition {
                name: "by_key".into(),
                table: TableRef::new("public", "events"),
                columns: vec!["key".into(), "_id".into()],
                version: 12,
            }],
        );
        assert!(definitions.push_row(&batch, 1).is_err());
        assert!(definitions.push_row(&batch, 2).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn ordered_definition_caller_retains_reservation_after_memo_eviction() -> Result<()> {
        let batch = definition_batch()?;
        let memory = MemoryBudget::new(4096);
        let caches = crate::effects::test::RUNTIME.caches;
        let cache = DefinitionCache::new(caches);
        let cancellation = CancellationToken::new();
        let load = || async {
            let mut definitions = DefinitionSet::new(&memory)?;
            definitions.push_row(&batch, 0)?;
            Ok(definitions)
        };
        let caller = cache.get_or_load("database", rtdb_value::timestamp::Timestamp(0).into(), &memory, &cancellation, load())
            .await?.unwrap();
        let charged = memory.used_bytes();
        for micros in 1..=4 {
            let now = rtdb_value::timestamp::Timestamp(micros).into();
            assert!(cache.get_or_load("database", now, &memory, &cancellation, load()).await?.is_some());
        }
        assert_eq!(memory.used_bytes(), 5 * charged);
        assert!(caller.rows[0].columns.iter().map(String::as_str).eq(["key", "_id"]));
        drop(caller);
        assert_eq!(memory.used_bytes(), 4 * charged);
        drop(cache);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn exhausted_ordered_definition_memo_does_not_publish_unfunded_rows() -> Result<()> {
        let batch = definition_batch()?;
        let memory = MemoryBudget::new(4096);
        let occupied = memory.reserve(memory.limit_bytes() - 256)?;
        let caches = crate::effects::test::RUNTIME.caches;
        let cache = DefinitionCache::new(caches);
        let cancellation = CancellationToken::new();
        let now = rtdb_value::timestamp::Timestamp(0).into();
        let load = || async {
            let mut definitions = DefinitionSet::new(&memory)?;
            definitions.push_row(&batch, 0)?;
            Ok(definitions)
        };
        assert!(cache.get_or_load("database", now, &memory, &cancellation, load()).await?.is_none());
        assert_eq!(memory.used_bytes(), occupied.bytes());
        drop(occupied);
        let caller = cache.get_or_load("database", now, &memory, &cancellation, load()).await?.unwrap();
        assert_eq!(caller.rows[0].name, "by_key");
        assert_eq!(memory.used_bytes(), caller.reservation.bytes());
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_definition_loads_share_one_funded_result() -> Result<()> {
        let memory = MemoryBudget::new(4096);
        let caches = crate::effects::test::RUNTIME.caches;
        let cache = DefinitionCache::new(caches);
        let cancellation = CancellationToken::new();
        let now = rtdb_value::timestamp::Timestamp(0).into();
        let first = cache.get_or_load("database", now, &memory, &cancellation, async {
            tokio::task::yield_now().await;
            DefinitionSet::new(&memory)
        });
        let second = cache.get_or_load("database", now, &memory, &cancellation, async {
            Err(Anomaly::fault("test/duplicate-load", "Concurrent load initialized the same memo"))
        });
        let (first, second) = tokio::join!(biased; first, second);
        let first = first?.unwrap();
        assert!(Arc::ptr_eq(&first, &second?.unwrap()));
        assert_eq!(memory.used_bytes(), first.reservation.bytes());
        Ok(())
    }

    #[test]
    fn the_artefact_id_changes_with_the_page_layout_and_names_no_index() -> Result<()> {
        let definition = Definition {
            name: "path / \\ \" é".into(),
            table: TableRef::new("quoted\n", "表"),
            columns: vec!["key".into(), "_id".into()],
            version: 12345,
        };
        let id = definition.artefact_id()?;
        assert_eq!(id.ordinal, rtdb_columnar::object_keys::BUILT_IN_ARTEFACT_ORDINAL);
        assert!(id.encoding.starts_with(&format!("oi{PAGE_LAYOUT_VERSION}h")));
        assert!(!id.encoding.contains("path") && !id.encoding.contains("key"));
        let other = Definition { version: 12346, ..definition.clone() };
        assert_ne!(other.artefact_id()?, id);
        Ok(())
    }
}
