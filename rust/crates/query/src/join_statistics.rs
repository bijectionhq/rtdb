#[path = "join_statistics_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_statistics_step;
use join_statistics_step as step;

use std::{collections::BTreeMap, sync::Arc};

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
    counts: BTreeMap<QualifiedTable, Estimate>,
    distinct: BTreeMap<(QualifiedTable, String), Estimate>,
}

impl JoinStatistics {
    pub(crate) fn into_recorded(self) -> Option<Arc<Self>> {
        step::recorded(self.counts.len(), self.distinct.len()).then(|| Arc::new(self))
    }

    pub(crate) fn matches(&self, catalog: &CatalogSnapshot) -> Result<bool> {
        for (table, count) in &self.counts {
            if table_rows_estimate(catalog, table)? != *count {
                return Ok(false);
            }
        }
        for ((table, column), values) in &self.distinct {
            if table_distinct_estimate(catalog, table, column)? != *values {
                return Ok(false);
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
        let key = (table.clone(), column.to_owned());
        if let Some(values) = self.counts.distinct.get(&key) {
            return Ok(values.into_option());
        }
        self.reserve(table, column)?;
        let values = table_distinct_estimate(self.catalog, table, column)?;
        self.counts.distinct.insert(key, values);
        Ok(values.into_option())
    }
}

impl RecordStatistics<'_> {
    fn reserve(&mut self, table: &QualifiedTable, column: &str) -> Result<()> {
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
/// Returns `Estimate::Unknown` where the database/table is absent or a partition holding flushed rows has no sketch;
/// propagates decode or count corruption errors instead of swallowing them.
fn table_distinct_estimate(catalog: &CatalogSnapshot, table: &QualifiedTable, column: &str) -> Result<Estimate> {
    let Ok(database) = catalog.database(&table.database) else {
        return Ok(Estimate::Unknown(UnknownEstimate::MissingDatabase));
    };
    let mut combined: Option<Vec<u8>> = None;
    for partition in database.snapshots() {
        let flushed = partition.table_catalog().metadata(&table.table).map(|meta| meta.row_count);
        if !step::needs_sketch(flushed) { continue; }
        let Some(sketch) = partition.column_sketches(&table.table).and_then(|sketches| sketches.get(column)) else {
            return Ok(Estimate::Unknown(UnknownEstimate::NoSketches));
        };
        combined = Some(match combined {
            Some(held) => rtdb_storage_encoding::hll::combine_hll_registers(&held, sketch)?,
            None => sketch.to_vec(),
        });
    }
    finish_distinct(catalog, table, combined)
}

fn finish_distinct(catalog: &CatalogSnapshot, table: &QualifiedTable, combined: Option<Vec<u8>>) -> Result<Estimate> {
    let Some(combined) = combined else {
        return Ok(Estimate::Unknown(UnknownEstimate::NoSketches));
    };
    let estimate = rtdb_storage_encoding::hll::Hll::from_bytes(combined)?.estimate();
    let Estimate::Known(rows) = table_rows_estimate(catalog, table)? else {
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
