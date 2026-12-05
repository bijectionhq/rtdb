use rtdb_query_columnar::gather::{GatherCustody, gather_rows};
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_types::MemoryBudget;
use rtdb_plan::{ColumnId, Field, QualifiedTable, Scan, StoredAccess, TableScan};
use rtdb_types::{Anomaly, Result, TableRef, Value, rtdb_v1::LabelScope};

use {rtdb_query_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch}, crate::context::Execution};
use rtdb_plan::ScanCounts;

/// Label visibility (π_L) as a scan option: a row version of a governed table is visible iff its label is one the scope reads.
#[derive(Clone, Debug)]
pub struct LabelFilter {
    database: String,
    read: BTreeSet<Vec<u8>>,
    columns: BTreeMap<TableRef, String>,
}

impl LabelFilter {
    pub fn new(database: impl Into<String>, scope: &LabelScope, governed: impl IntoIterator<Item = (TableRef, String)>) -> Self {
        Self {
            database: database.into(),
            read: scope.read.clone(),
            columns: governed.into_iter().collect(),
        }
    }

    /// The label column of `table`, where the filter governs it.
    pub(crate) fn column(&self, table: &QualifiedTable) -> Option<&str> {
        if table.database != self.database { return None; }
        self.columns.get(&table.table).map(String::as_str)
    }

    pub fn admits(&self, label: &Value) -> bool {
        match label {
            Value::Binary(label) | Value::FixedSizeBinary(label) if !label.is_empty() => self.read.contains(label),
            _ => false,
        }
    }
}

/// Opens `scan` over a governed table, its label column read alongside the scan's own and dropped once the filter has used it.
pub(crate) async fn open(
    scan: &Scan, access: StoredAccess, column: &str, filter: Arc<LabelFilter>, execution: Execution,
    pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>,
) -> Result<BoxBatchCursor> {
    if access.fallback() == TableScan::RankedText {
        return Err(Anomaly::unsupported("rtdb/label-scope-ranked", "A ranked scan of a label-governed table is not supported"));
    }
    if scan.table.columns.get(column).is_none() {
        return Ok(rtdb_query_columnar::single_batch(None, Arc::clone(&execution.context)));
    }
    let width = scan.columns.len();
    let mut scoped = scan.clone();
    let label_at = match scoped.columns.iter().position(|field| field.name == column) {
        Some(position) => position,
        None => {
            let id = scoped.columns.iter().map(|field| field.id.0).max().unwrap_or(0).checked_add(1)
                .ok_or_else(|| crate::invalid("scan-column", "Column identifier space is exhausted"))?;
            scoped.columns.push(Field { id: ColumnId(id), name: column.into(), qualifier: None, qualified_only: false,
                unnamed: true, data_type: scan.table.scan_column_type(column) });
            width
        }
    };
    let memory = Arc::clone(&execution.context.memory);
    let input = crate::scan::ScanCursor::open(access, scoped, execution, pushdowns).await?;
    Ok(Box::new(LabelScoped { input: Box::new(input), label_at, width, filter, memory }))
}

struct LabelScoped {
    input: BoxBatchCursor,
    label_at: usize,
    width: usize,
    filter: Arc<LabelFilter>,
    memory: Arc<MemoryBudget>,
}

#[async_trait]
impl BatchCursor for LabelScoped {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        while let Some(batch) = self.input.next_batch().await? {
            let _rows = self.memory.reserve(batch.len.saturating_mul(16).saturating_add(256))?;
            let mut rows = Vec::with_capacity(batch.len);
            for row in 0..batch.len {
                if self.filter.admits(&batch.columns[self.label_at].value(row)?) { rows.push((0, row)); }
            }
            if rows.is_empty() { continue; }
            if rows.len() == batch.len && batch.columns.len() == self.width { return Ok(Some(batch)); }
            let positions: Vec<usize> = (0..self.width).collect();
            return gather_rows(std::slice::from_ref(&batch), &rows, &positions, GatherCustody::Compact, &self.memory).map(Some);
        }
        Ok(None)
    }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) { self.input.trace_attributes(span) }

    fn scan_counts(&self) -> Option<ScanCounts> { self.input.scan_counts() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_nonempty_label_in_the_read_scope_is_visible() {
        let scope = LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::new() };
        let filter = LabelFilter::new("db", &scope, [(TableRef::new("public", "items"), "label".into())]);
        assert!(filter.admits(&Value::Binary(vec![1])));
        assert!(filter.admits(&Value::FixedSizeBinary(vec![1])));
        assert!(!filter.admits(&Value::Binary(vec![2])));
        assert!(!filter.admits(&Value::Binary(vec![])));
        assert!(!filter.admits(&Value::Null));
        let governed = QualifiedTable { database: "db".into(), table: TableRef::new("public", "items") };
        assert_eq!(filter.column(&governed), Some("label"));
        assert_eq!(filter.column(&QualifiedTable { database: "other".into(), ..governed.clone() }), None);
        assert_eq!(filter.column(&QualifiedTable { table: TableRef::new("public", "open"), ..governed }), None);
    }
}
