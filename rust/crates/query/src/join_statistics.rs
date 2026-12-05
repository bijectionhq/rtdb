use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::QualifiedTable;
use rtdb_plan::TableStatistics;
use rtdb_value::error::Result;

use crate::CatalogSnapshot;

#[derive(Default)]
pub(crate) struct JoinStatistics {
    counts: BTreeMap<QualifiedTable, Option<u64>>,
    distinct: BTreeMap<(QualifiedTable, String), Option<u64>>,
}

impl JoinStatistics {
    pub(crate) fn into_recorded(self) -> Option<Arc<Self>> {
        (!self.counts.is_empty() || !self.distinct.is_empty()).then(|| Arc::new(self))
    }

    pub(crate) fn matches(&self, catalog: &CatalogSnapshot) -> bool {
        self.counts.iter().all(|(table, count)| table_rows(catalog, table) == *count)
            && self.distinct.iter().all(|((table, column), values)| table_distinct(catalog, table, column) == *values)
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
            return Ok(*count);
        }
        self.reserve(table, "")?;
        let count = table_rows(self.catalog, table);
        self.counts.counts.insert(table.clone(), count);
        Ok(count)
    }

    fn distinct_values(&mut self, table: &QualifiedTable, column: &str) -> Result<Option<u64>> {
        let key = (table.clone(), column.to_owned());
        if let Some(values) = self.counts.distinct.get(&key) {
            return Ok(*values);
        }
        self.reserve(table, column)?;
        let values = table_distinct(self.catalog, table, column);
        self.counts.distinct.insert(key, values);
        Ok(values)
    }
}

impl RecordStatistics<'_> {
    fn reserve(&mut self, table: &QualifiedTable, column: &str) -> Result<()> {
        let bytes = self.reservation.bytes().checked_add(1024)
            .and_then(|bytes| bytes.checked_add(table.database.len()))
            .and_then(|bytes| bytes.checked_add(table.table.schema.len()))
            .and_then(|bytes| bytes.checked_add(table.table.table.len()))
            .and_then(|bytes| bytes.checked_add(column.len()))
            .ok_or_else(|| crate::invalid("plan-size", "Join statistics size exceeds addressable memory"))?;
        self.reservation.grow_to(bytes)
    }
}

/// The distinct values of `column` across the partitions' column sketches, at most the table's rows. `None` where a
/// partition holding flushed rows of the table has no sketch of the column, as after an erase, which drops them, or
/// reads none, as under an erase another database of its lineage issued.
/// Live rows are not sketched, so this counts the flushed rows' values.
fn table_distinct(catalog: &CatalogSnapshot, table: &QualifiedTable, column: &str) -> Option<u64> {
    let mut combined: Option<Vec<u8>> = None;
    for partition in catalog.database(&table.database).ok()?.partitions() {
        let Some(meta) = partition.table_catalog().metadata(&table.table) else { continue };
        if meta.row_count == 0 { continue; }
        let sketch = partition.column_sketches(&table.table)?.get(column)?;
        combined = Some(match combined {
            Some(held) => rtdb_format::catalog::entry::combine_hll_registers(&held, sketch).ok()?,
            None => sketch.clone(),
        });
    }
    let estimate = rtdb_format::hll::Hll::from_bytes(combined?).ok()?.estimate();
    let rows = table_rows(catalog, table)?;
    Some((estimate.round() as u64).clamp(1, rows.max(1)))
}

/// Each partition's flushed rows, from its table catalog, and its live rows; a partition that holds none of the table's
/// rows counts as none, and only a table no partition knows is unknown.
pub(crate) fn table_rows(catalog: &CatalogSnapshot, table: &QualifiedTable) -> Option<u64> {
    let partitions = catalog.database(&table.database).ok()?.partitions().iter().map(|partition| {
        let flushed = partition.table_catalog().metadata(&table.table).map(|meta| meta.row_count);
        let live = partition.iter_segments(&table.table).map(|segment| i64::from(segment.row_count())).sum::<i64>();
        (flushed, live)
    });
    partition_rows(partitions)
}

/// The rows of a table from each partition's flushed rows, if its catalog knows the table, and its live rows.
fn partition_rows(partitions: impl IntoIterator<Item = (Option<i64>, i64)>) -> Option<u64> {
    let mut known = false;
    let mut rows = 0u64;
    for (flushed, live) in partitions {
        known |= flushed.is_some() || live != 0;
        rows = rows.checked_add(u64::try_from(flushed.unwrap_or(0)).ok()?)?.checked_add(u64::try_from(live).ok()?)?;
    }
    known.then_some(rows)
}

#[test]
fn an_empty_partition_adds_no_rows_rather_than_hiding_the_others() {
    assert_eq!(partition_rows([(Some(40), 2), (None, 0)]), Some(42));
    assert_eq!(partition_rows([(None, 0), (None, 5)]), Some(5));
    assert_eq!(partition_rows([(None, 0), (None, 0)]), None, "no partition knows the table");
    assert_eq!(partition_rows([]), None);
    assert_eq!(partition_rows([(None, 0), (Some(0), 0)]), Some(0));
}

impl rtdb_query_operators::join_filters::JoinProbe for crate::QueryContext {
    fn default_database(&self) -> &str { &self.catalog.default_database }

    fn table_rows(&self, table: &QualifiedTable) -> Option<u64> {
        table_rows(&self.catalog, table)
    }

    fn table_iids(&self, table: &QualifiedTable) -> Option<rtdb_keys::lineage::TableIids> {
        self.catalog.database(&table.database).ok()?.iids(&table.table).ok()
    }

    fn stats_seed(&self, database: &str) -> Option<rtdb_value::id::StatsSeed> {
        self.catalog.database(database).ok()?.stats_seed().ok()
    }
}
