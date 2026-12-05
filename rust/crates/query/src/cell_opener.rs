use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_types::MemoryBudget;
use rtdb_plan::{ColumnId, Expr, Field, QualifiedTable, Scan, Schema};
use rtdb_format::CUSTODY_GROUP_COLUMN;
use rtdb_types::{Anomaly, Result, Value};

use {rtdb_query_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch}, crate::context::Execution, crate::label_scope::LabelFilter};
use rtdb_plan::ScanCounts;

/// One row version of a governed table as a [`CellOpener`] reads it.
pub struct OpenRow<'a> {
    pub table: &'a QualifiedTable,
    /// The names of the row's cells, in order: the scan's own columns, then the ones [`CellOpener::governs`] asked for.
    pub columns: &'a [String],
}

/// A row version once its protected cells are opened.
pub enum Opened {
    /// The row's cells in the order they were given, each protected cell decrypted.
    Cells(Vec<Value>),
    /// The row's custody group is revoked, so the version reads as absent and the scan drops it.
    Erased,
}

/// Opens the protected cells of a governed table's row versions before the scan yields them.
/// The opener charges the read admission for what it decrypts.
#[async_trait]
pub trait CellOpener: Send + Sync {
    /// The columns, beyond those a scan of `table` projects, that its rows need to be opened; `None` where the opener does
    /// not govern `table`.
    fn governs(&self, table: &QualifiedTable) -> Option<Vec<String>>;

    async fn open(&self, row: OpenRow<'_>, cells: Vec<Value>) -> Result<Opened>;
}

/// Drops each protected row version whose custody group its read revoked, and hands the rest to the opener governing
/// the table, if any: the revoked groups include those an ancestor revoked that this database's fold still holds live,
/// whose rows no opener can explain, so they never reach one.
struct RevokedCustody {
    revoked: BTreeSet<[u8; 16]>,
    governing: Option<Arc<dyn CellOpener>>,
}

#[async_trait]
impl CellOpener for RevokedCustody {
    fn governs(&self, table: &QualifiedTable) -> Option<Vec<String>> {
        let mut needed = self.governing.as_ref().and_then(|opener| opener.governs(table)).unwrap_or_default();
        if !needed.iter().any(|column| column == CUSTODY_GROUP_COLUMN) { needed.push(CUSTODY_GROUP_COLUMN.to_owned()); }
        Some(needed)
    }

    async fn open(&self, row: OpenRow<'_>, cells: Vec<Value>) -> Result<Opened> {
        let group = row.columns.iter().position(|name| name == CUSTODY_GROUP_COLUMN).and_then(|index| cells.get(index));
        let revoked = match group {
            Some(Value::Binary(group) | Value::FixedSizeBinary(group)) =>
                <[u8; 16]>::try_from(group.as_slice()).is_ok_and(|group| self.revoked.contains(&group)),
            _ => false,
        };
        match &self.governing {
            _ if revoked => Ok(Opened::Erased),
            Some(opener) => opener.open(row, cells).await,
            None => Ok(Opened::Cells(cells)),
        }
    }
}

/// The opener a scan of `table` applies: `governing`, the one the query installed where it governs `table`, behind a
/// filter of the custody groups a read of the table's database revoked, where the table holds protected versions.
pub(crate) fn revoked_custody(
    catalog: &crate::CatalogSnapshot, table: &QualifiedTable, governing: Option<Arc<dyn CellOpener>>,
) -> Option<(Vec<String>, Arc<dyn CellOpener>)> {
    let governing = governing.filter(|opener| opener.governs(table).is_some());
    let revoked: BTreeSet<[u8; 16]> = catalog.database(&table.database).ok().into_iter()
        .flat_map(|database| database.partitions().iter())
        .filter(|snapshot| snapshot.column_names(&table.table).contains(CUSTODY_GROUP_COLUMN))
        .flat_map(|snapshot| snapshot.lineage_erasures().revoked_groups().iter().copied())
        .collect();
    let opener: Arc<dyn CellOpener> = match governing {
        Some(governing) if revoked.is_empty() => governing,
        None if revoked.is_empty() => return None,
        governing => Arc::new(RevokedCustody { revoked, governing }),
    };
    Some((opener.governs(table)?, opener))
}

/// Columns a governed table never seals: the IID and the bitemporal coordinates.
const UNSEALED: [&str; 5] = ["_iid", "_system_from", "_system_to", "_valid_from", "_valid_to"];

/// Opens `scan` over a governed table: the columns `opener` needs are read alongside the scan's own, every row version
/// passes through `opener`, and the extra columns are dropped once it has used them.
/// Only predicates over unsealed columns, or over the columns the opener needs, reach the scan, which prunes by them
/// and drops the rows they reject before opening; the operator's filter applies every predicate to the opened rows. An ordered top-k is not taken from the scan, so the sort above it sees
/// every opened row.
pub(crate) async fn open(
    scan: &Scan, access: rtdb_plan::StoredAccess, needed: Vec<String>, opener: Arc<dyn CellOpener>, labels: Option<(String, Arc<LabelFilter>)>, execution: Execution,
) -> Result<BoxBatchCursor> {
    if scan.top_k.is_some() || !scan.matches.is_empty() || scan.predicates.iter().any(has_match) {
        return Err(Anomaly::unsupported("rtdb/custody-scan-match",
            "MATCH cannot search a custody-sealed table: its search index holds no plaintext of sealed cells"));
    }
    let width = scan.columns.len();
    let mut source = scan.clone();
    source.ordered_top_k = None;
    let unsealed = source.columns.iter()
        .filter(|field| UNSEALED.contains(&field.name.as_str()) || needed.contains(&field.name))
        .map(|field| field.id).collect::<std::collections::BTreeSet<_>>();
    source.predicates.retain(|predicate| predicate.referenced_columns().is_subset(&unsealed));
    for name in needed {
        if source.columns.iter().any(|field| field.name == name) { continue; }
        let id = source.columns.iter().map(|field| field.id.0).max().unwrap_or(0).checked_add(1)
            .ok_or_else(|| crate::invalid("scan-column", "Column identifier space is exhausted"))?;
        let data_type = scan.table.scan_column_type(&name);
        source.columns.push(Field { id: ColumnId(id), name, qualifier: None, qualified_only: false, unnamed: true, data_type });
    }
    let columns = source.columns.iter().map(|field| field.name.clone()).collect();
    let narrowing = rtdb_query_operators::Predicates::conjunction(Arc::new(Schema::new(source.columns.clone())?), &source.predicates);
    let access = rtdb_plan::StoredAccess::Direct(access.fallback());
    let input: BoxBatchCursor = match labels {
        Some((column, filter)) => crate::label_scope::open(&source, access, &column, filter, execution.clone(), None).await?,
        None => Box::new(crate::scan::ScanCursor::open(access, source, execution.clone(), None).await?),
    };
    let input = match narrowing {
        Some(predicates) => Box::new(rtdb_query_operators::expressions::BatchFilter::admitted(input, &predicates, execution.expressions())),
        None => input,
    };
    let memory = Arc::clone(&execution.context.memory);
    Ok(Box::new(Opening { input, opener, table: scan.table.name.clone(), columns, width, memory, execution }))
}

struct Opening {
    input: BoxBatchCursor,
    opener: Arc<dyn CellOpener>,
    table: QualifiedTable,
    columns: Vec<String>,
    width: usize,
    memory: Arc<MemoryBudget>,
    execution: Execution,
}

#[async_trait]
impl BatchCursor for Opening {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        while let Some(batch) = self.input.next_batch().await? {
            self.execution.context.check_cancelled()?;
            let cells = batch.len.checked_mul(self.columns.len()).and_then(|cells| cells.checked_mul(size_of::<Value>()))
                .ok_or_else(|| crate::invalid("column-size", "An opened page's cell count overflows"))?;
            let _scratch = self.memory.reserve(cells)?;
            let mut opened: Vec<Vec<Value>> = (0..self.width).map(|_| Vec::with_capacity(batch.len)).collect();
            let mut rows = 0;
            for row in 0..batch.len {
                let values = batch.columns.iter().map(|column| column.value(row)).collect::<Result<Vec<_>>>()?;
                match self.opener.open(OpenRow { table: &self.table, columns: &self.columns }, values).await? {
                    Opened::Erased => {}
                    Opened::Cells(values) if values.len() == self.columns.len() => {
                        for (column, value) in opened.iter_mut().zip(values) { column.push(value); }
                        rows += 1;
                    }
                    Opened::Cells(_) => return Err(Anomaly::fault("rtdb/custody-open-width",
                        "The cell opener returned a different number of cells than it was given")),
                }
            }
            if rows == 0 { continue; }
            let columns = opened.into_iter().map(Column::Values).collect();
            return ColumnBatch::settled(columns, rows, self.memory.reserve(256)?).map(Some);
        }
        Ok(None)
    }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) { self.input.trace_attributes(span) }

    fn scan_counts(&self) -> Option<ScanCounts> { self.input.scan_counts() }
}

fn has_match(predicate: &Expr) -> bool {
    let mut found = false;
    predicate.visit(&mut |expression| { if let Expr::Call { name, .. } = expression { found |= name.eq_ignore_ascii_case("match"); } });
    found
}
