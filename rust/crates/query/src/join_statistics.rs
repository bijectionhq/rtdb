#[path = "join_statistics_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_statistics_step;
use join_statistics_step as step;

use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::QualifiedTable;
use rtdb_plan::TableStatistics;
use rtdb_value::error::{Anomaly, Result};

use crate::CatalogSnapshot;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnknownEstimate {
    MissingDatabase,
    MissingTable,
    NoSketches,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Estimate {
    Known(u64),
    Unknown(UnknownEstimate),
}

impl Estimate {
    fn into_option(self) -> Option<u64> {
        match self {
            Self::Known(value) => Some(value),
            Self::Unknown(_) => None,
        }
    }
}

#[derive(Default)]
pub(crate) struct JoinStatistics {
    source: Option<crate::context::DatabaseSnapshotIdentity>,
    counts: BTreeMap<QualifiedTable, Estimate>,
    distinct: BTreeMap<QualifiedTable, BTreeMap<String, Estimate>>,
}

impl JoinStatistics {
    pub(crate) fn into_recorded(self) -> Option<Arc<Self>> {
        step::recorded(self.counts.len(), self.distinct.len()).then(|| Arc::new(self))
    }

    pub(crate) fn matches(&self, catalog: &CatalogSnapshot) -> Result<bool> {
        if self.source.as_ref().is_some_and(|source| source.matches(catalog)) { return Ok(true); }
        for (table, count) in &self.counts {
            if table_rows_estimate(catalog, table)? != *count {
                return Ok(false);
            }
        }
        for (table, columns) in &self.distinct {
            let checked = self.counts.get(table).copied();
            for (column, values) in columns {
                if table_distinct_estimate(catalog, table, column, checked)? != *values {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

pub(crate) struct RecordStatistics<'a> {
    pub(crate) catalog: &'a CatalogSnapshot,
    pub(crate) counts: &'a mut JoinStatistics,
    pub(crate) reservation: &'a mut MemoryReservation,
}

impl TableStatistics for RecordStatistics<'_> {
    fn row_count(&mut self, table: &QualifiedTable) -> Result<Option<u64>> {
        if let Some(count) = self.counts.counts.get(table) {
            return Ok(count.into_option());
        }
        self.reserve(table, "")?;
        let count = table_rows_estimate(self.catalog, table)?;
        self.counts.counts.insert(table.clone(), count);
        Ok(count.into_option())
    }

    fn distinct_values(&mut self, table: &QualifiedTable, column: &str) -> Result<Option<u64>> {
        if let Some(values) = self.counts.distinct.get(table).and_then(|columns| columns.get(column)) {
            return Ok(values.into_option());
        }
        self.reserve(table, column)?;
        let rows = self.counts.counts.get(table).copied();
        let values = table_distinct_estimate(self.catalog, table, column, rows)?;
        let name = column.to_owned();
        if let Some(columns) = self.counts.distinct.get_mut(table) {
            columns.insert(name, values);
        } else {
            self.counts.distinct.insert(table.clone(), BTreeMap::from([(name, values)]));
        }
        Ok(values.into_option())
    }
}

impl RecordStatistics<'_> {
    fn reserve(&mut self, table: &QualifiedTable, column: &str) -> Result<()> {
        self.counts.source.get_or_insert_with(|| self.catalog.database_snapshot_identity());
        let bytes = rtdb_storage_encoding::byte_sum::ByteSum::of(self.reservation.bytes())
            .plus(1024)
            .plus(table.database.len())
            .plus(table.table.schema.len())
            .plus(table.table.table.len())
            .plus(column.len())
            .bytes_or(|| crate::invalid(crate::errors::PLAN_SIZE, "Join statistics size exceeds addressable memory"))?;
        self.reservation.cover(bytes)
    }
}

/// The distinct values of `column` across the partitions' column sketches, at most the table's rows.
/// A missing table or sketch leaves the estimate unknown.
/// Decode or count corruption still refuses the plan.
fn table_distinct_estimate(
    catalog: &CatalogSnapshot, table: &QualifiedTable, column: &str, checked_rows: Option<Estimate>,
) -> Result<Estimate> {
    let Ok(database) = catalog.database(&table.database) else {
        return Ok(Estimate::Unknown(UnknownEstimate::MissingDatabase));
    };
    let mut combined: Option<Cow<'_, [u8]>> = None;
    for partition in database.snapshots() {
        let flushed = partition.table_catalog().metadata(&table.table).map(|meta| meta.row_count);
        if !step::needs_sketch(flushed) { continue; }
        let Some(sketch) = partition.column_sketches(&table.table).and_then(|sketches| sketches.get(column)) else {
            return Ok(Estimate::Unknown(UnknownEstimate::NoSketches));
        };
        combined = Some(match combined {
            Some(held) => Cow::Owned(rtdb_storage_encoding::hll::combine_hll_registers(&held, sketch)?),
            None => Cow::Borrowed(sketch.as_slice()),
        });
    }
    finish_distinct(combined, || match checked_rows {
        Some(count) => Ok(count),
        None => table_rows_estimate(catalog, table),
    })
}

fn finish_distinct(combined: Option<Cow<'_, [u8]>>, rows: impl FnOnce() -> Result<Estimate>) -> Result<Estimate> {
    let Some(combined) = combined else {
        return Ok(Estimate::Unknown(UnknownEstimate::NoSketches));
    };
    let estimate = rtdb_storage_encoding::hll::Hll::from_bytes(combined.into_owned())?.estimate();
    let Estimate::Known(rows) = rows()? else {
        return Ok(Estimate::Unknown(UnknownEstimate::MissingTable));
    };
    Ok(Estimate::Known(step::distinct_count(estimate.round() as u64, rows)))
}

/// Each partition's flushed rows, from its table catalog, and its live rows; a partition that holds none of the table's
/// rows counts as none, and only a table no partition knows is unknown.
pub(crate) fn table_rows_estimate(catalog: &CatalogSnapshot, table: &QualifiedTable) -> Result<Estimate> {
    let Ok(database) = catalog.database(&table.database) else {
        return Ok(Estimate::Unknown(UnknownEstimate::MissingDatabase));
    };
    let partitions = database.snapshots().map(|partition| {
        let flushed = partition.table_catalog().metadata(&table.table).map(|meta| meta.row_count);
        let live = partition.iter_segments(&table.table).map(|segment| i64::from(segment.row_count())).sum::<i64>();
        (flushed, live)
    });
    partition_rows(partitions)
}

pub(crate) fn table_rows(catalog: &CatalogSnapshot, table: &QualifiedTable) -> Option<u64> {
    table_rows_estimate(catalog, table).ok().and_then(Estimate::into_option)
}

/// The rows of a table from each partition's flushed rows, if its catalog knows the table, and its live rows.
fn partition_rows(partitions: impl IntoIterator<Item = (Option<i64>, i64)>) -> Result<Estimate> {
    let mut known = false;
    let mut rows = 0u64;
    for (flushed, live) in partitions {
        known = step::has_table(known, flushed, live);
        let flushed = step::row_count(step::flushed_rows(flushed))
            .ok_or_else(|| Anomaly::from_code(crate::errors::CORRUPT_STATISTICS, "Partition flushed row count is negative"))?;
        let live = step::row_count(live)
            .ok_or_else(|| Anomaly::from_code(crate::errors::CORRUPT_STATISTICS, "Partition live row count is negative"))?;
        rows = step::add_partition(rows, flushed, live)
            .ok_or_else(|| Anomaly::from_code(crate::errors::CORRUPT_STATISTICS, "Partition row count overflow"))?;
    }
    Ok(if known { Estimate::Known(rows) } else { Estimate::Unknown(UnknownEstimate::MissingTable) })
}

#[test]
fn a_plan_recognizes_unchanged_databases_without_pinning_or_accepting_a_replacement() {
    use rtdb_storage_encoding::{id::TableRef, ordered::StructFields, position::{TransactionKey, TxId}, value::Value};
    use rtdb_value::{time::Interval, timestamp::Timestamp};

    let database = crate::context::MemoryDatabase::default();
    let snapshot = || database.snapshot(rtdb_effects::system::monotonic());
    let mut catalog = CatalogSnapshot::new("db", BTreeMap::from([("db".into(), snapshot())])).unwrap();
    let storage = Arc::downgrade(&catalog.database("db").unwrap().storage);
    let table = QualifiedTable { database: "db".into(), table: TableRef::new("public", "t") };
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut charge = memory.reserve(0).unwrap();
    let mut counts = JoinStatistics::default();
    let mut source = RecordStatistics { catalog: &catalog, counts: &mut counts, reservation: Arc::get_mut(&mut charge).unwrap() };
    assert_eq!(source.row_count(&table).unwrap(), None);
    let recorded = counts.into_recorded().unwrap();
    let identity = recorded.source.as_ref().unwrap();
    let same = catalog.clone();
    assert!(same.shares_database_snapshots(&catalog));
    assert!(identity.matches(&same));
    assert!(recorded.matches(&same).unwrap());
    drop(same);
    database.put(
        TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) }, table.table.clone(),
        StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL, &memory,
    );
    *catalog.database_mut("db").unwrap() = snapshot();
    assert!(!identity.matches(&catalog));
    assert!(storage.upgrade().is_none());
    assert!(!recorded.matches(&catalog).unwrap());
}

#[test]
fn each_table_column_is_charged_once_and_missing_sources_still_invalidate_reuse() {
    let catalog = |name: &str| {
        let pool = Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let database = crate::DatabaseSnapshot::without_partitions(pool, crate::open_source);
        CatalogSnapshot::new(name, BTreeMap::from([(name.to_owned(), database)])).unwrap()
    };
    let first = catalog("db");
    let table = QualifiedTable { database: "db".into(), table: rtdb_storage_encoding::id::TableRef::new("public", "t") };
    let mut counts = JoinStatistics::default();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut charge = memory.reserve(0).unwrap();
    let mut source = RecordStatistics { catalog: &first, counts: &mut counts, reservation: Arc::get_mut(&mut charge).unwrap() };
    for column in ["a", "b"] {
        assert_eq!(source.distinct_values(&table, column).unwrap(), None);
        let paid = source.reservation.bytes();
        assert_eq!(source.distinct_values(&table, column).unwrap(), None);
        assert_eq!(source.reservation.bytes(), paid);
    }
    assert_eq!(counts.distinct[&table].len(), 2);
    assert!(counts.matches(&catalog("db")).unwrap());
    assert!(!counts.matches(&catalog("other")).unwrap());
}

#[test]
fn borrowed_and_combined_sketches_validate_before_counting_rows() {
    assert_eq!(finish_distinct(None, || panic!()).unwrap(), Estimate::Unknown(UnknownEstimate::NoSketches));
    assert!(finish_distinct(Some(Cow::Borrowed(&[0, 0])), || panic!()).is_err());
    let registers = [1_i32, 1, 0, 0].into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
    for sketch in [Cow::Borrowed(registers.as_slice()), Cow::Owned(registers.clone())] {
        assert_eq!(finish_distinct(Some(sketch), || Ok(Estimate::Known(2))).unwrap(), Estimate::Known(2));
    }
}

#[test]
fn an_empty_partition_adds_no_rows_rather_than_hiding_the_others() {
    assert_eq!(partition_rows([(Some(40), 2), (None, 0)]).unwrap(), Estimate::Known(42));
    assert_eq!(partition_rows([(None, 0), (None, 5)]).unwrap(), Estimate::Known(5));
    assert_eq!(partition_rows([(None, 0), (None, 0)]).unwrap(), Estimate::Unknown(UnknownEstimate::MissingTable));
    assert_eq!(partition_rows([]).unwrap(), Estimate::Unknown(UnknownEstimate::MissingTable));
    assert_eq!(partition_rows([(None, 0), (Some(0), 0)]).unwrap(), Estimate::Known(0));
    assert!(partition_rows([(Some(-1), 0)]).is_err(), "corrupt negative row counts propagate instead of returning Unknown");
}

impl crate::operators::join_filters::JoinProbe for crate::QueryContext {
    fn table_rows(&self, table: &QualifiedTable) -> Option<u64> {
        table_rows(&self.catalog, table)
    }

    fn table_iids(&self, table: &QualifiedTable) -> Option<rtdb_storage_encoding::id::TableIids> {
        self.catalog.database(&table.database).ok()?.iids(&table.table).ok()
    }

    fn page_seed(&self, table: Option<&QualifiedTable>) -> Option<rtdb_storage_encoding::id::StatsSeed> {
        let name = table.map_or(&self.catalog.default_database, |table| &table.database);
        let database = self.catalog.database(name).ok()?;
        if let Some(table) = table && !database.snapshots().any(|partition| {
            let current = partition.trie_catalog().has_current_tries(&table.table);
            step::page_source(current, !current && partition.cold_archive(&table.table).is_some())
        }) {
            return None;
        }
        database.stats_seed().ok()
    }
}
