//! Tables that another system keeps, such as the snapshots of a lakehouse format, read by this engine's own operators.
//!
//! A source gives a fixed Arrow schema and scans of Arrow batches. The registry places it at `catalog.schema.table` for one
//! database, and `catalog` stands where a database name stands. The engine plans, joins, filters and aggregates its rows
//! as it does stored rows. They have no history: they are read when the statement runs, at no cut of the database, and
//! neither a claim nor an erase of the database covers them.

use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field as ArrowField, SchemaRef};
use async_trait::async_trait;
use parking_lot::RwLock;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch};
use rtdb_plan::{BinaryOp, Expr, QualifiedTable, Scan, Schema, TableBinding};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{id::TableRef, logical::LogicalType, ordered::StructFields, value::Value}};

use crate::{execution::Execution, invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod external_step;
use external_step as step;
pub use external_step::ExternalComparison;

/// A table that another system keeps.
#[async_trait]
pub trait ExternalTableSource: Send + Sync {
    /// The columns of the table. They are read once, when the table is registered.
    fn schema(&self) -> SchemaRef;

    /// Starts one read of the table and names the partitions that hold it. Every batch of one read shows the same rows of
    /// the table, whatever is written to it meanwhile.
    async fn scan(&self, request: ExternalScan) -> Result<Vec<Box<dyn ExternalPartition>>>;
}

/// One partition of a started read.
#[async_trait]
pub trait ExternalPartition: Send {
    /// The next batch, which holds the columns of [`ExternalScan::columns`] in that order, or `None` after the last one.
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>>;
}

/// What a statement asks of a source.
#[derive(Clone, Debug, PartialEq)]
pub struct ExternalScan {
    /// The columns that the statement reads. An empty list asks for the number of rows alone.
    pub columns: Vec<String>,
    /// Conditions that every row of the answer meets. A source may leave out rows that fail one, and may ignore them all:
    /// the engine tests each row again.
    pub filters: Vec<ExternalFilter>,
    /// The number of rows that the engine prefers in a batch.
    pub batch_rows: usize,
}

/// `column comparison value`, as the engine compares them. A row where the column is null fails it, and `value` is never
/// null. A source that compares values of these two types in another way must ignore the filter.
#[derive(Clone, Debug, PartialEq)]
pub struct ExternalFilter {
    pub column: String,
    pub comparison: ExternalComparison,
    pub value: Value,
}

fn comparison_of(op: BinaryOp) -> Option<ExternalComparison> {
    match op {
        BinaryOp::Eq => Some(ExternalComparison::Equal),
        BinaryOp::Lt => Some(ExternalComparison::Less),
        BinaryOp::LtEq => Some(ExternalComparison::LessOrEqual),
        BinaryOp::Gt => Some(ExternalComparison::Greater),
        BinaryOp::GtEq => Some(ExternalComparison::GreaterOrEqual),
        _ => None,
    }
}

/// The place of an external table: the database whose statements see it, and its name there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExternalTableName {
    pub database: String,
    pub catalog: String,
    pub table: TableRef,
}

struct ExternalTable {
    columns: StructFields<LogicalType>,
    schema: SchemaRef,
    source: Arc<dyn ExternalTableSource>,
}

/// The external tables that the statements of one database see, by catalog. It never changes, so a statement that holds it
/// binds and reads the same sources.
#[derive(Clone, Default)]
pub struct ExternalCatalogs(BTreeMap<String, BTreeMap<TableRef, Arc<ExternalTable>>>);

impl ExternalCatalogs {
    pub(crate) fn names(&self) -> impl Iterator<Item = &String> { self.0.keys() }

    pub(crate) fn holds(&self, catalog: &str) -> bool { self.0.contains_key(catalog) }

    pub(crate) fn binding(&self, catalog: &str, table: &TableRef) -> Option<TableBinding> {
        let found = self.0.get(catalog)?.get(table)?;
        Some(TableBinding::external(QualifiedTable { database: catalog.to_owned(), table: table.clone() }, found.columns.clone()))
    }

    pub(crate) fn bindings(&self, catalog: &str) -> Vec<TableBinding> {
        self.0.get(catalog).into_iter().flat_map(BTreeMap::keys).filter_map(|table| self.binding(catalog, table)).collect()
    }

    fn table(&self, name: &QualifiedTable) -> Option<&Arc<ExternalTable>> { self.0.get(&name.database)?.get(&name.table) }
}

/// The external tables of a node. A table that is registered or removed is seen by the statements that start afterwards.
#[derive(Default)]
pub struct ExternalTables(RwLock<BTreeMap<String, Arc<ExternalCatalogs>>>);

impl ExternalTables {
    pub fn empty() -> Self { Self::default() }

    /// Registers `source` at `name`. Refuses a name that is taken, a catalog with the name of its database, and a schema
    /// that a statement cannot read.
    pub fn register(&self, name: ExternalTableName, source: Arc<dyn ExternalTableSource>) -> Result<()> {
        if name.catalog == name.database {
            return Err(invalid(crate::errors::EXTERNAL_TABLE, format!("The external catalog '{}' has the name of its database", name.catalog)));
        }
        let schema = source.schema();
        let table = Arc::new(ExternalTable { columns: readable_columns(&schema)?, schema, source });
        let mut databases = self.0.write();
        let catalogs = Arc::make_mut(databases.entry(name.database).or_default());
        let tables = catalogs.0.entry(name.catalog.clone()).or_default();
        if tables.contains_key(&name.table) {
            return Err(invalid(crate::errors::EXTERNAL_TABLE,
                format!("The external table {}.{}.{} is registered already", name.catalog, name.table.schema, name.table.table)));
        }
        tables.insert(name.table, table);
        Ok(())
    }

    /// Removes the table at `name` and says whether there was one. A statement that already runs reads it to its end.
    pub fn remove(&self, name: &ExternalTableName) -> bool {
        let mut databases = self.0.write();
        let Some(catalogs) = databases.get_mut(&name.database).map(Arc::make_mut) else { return false };
        let Some(tables) = catalogs.0.get_mut(&name.catalog) else { return false };
        let removed = tables.remove(&name.table).is_some();
        if tables.is_empty() { catalogs.0.remove(&name.catalog); }
        removed
    }

    /// The tables that a statement of `database` sees from now to its end.
    pub fn seen_by(&self, database: &str) -> Arc<ExternalCatalogs> {
        self.0.read().get(database).cloned().unwrap_or_default()
    }
}

fn readable_columns(schema: &SchemaRef) -> Result<StructFields<LogicalType>> {
    let mut columns = StructFields::new();
    for field in schema.fields() {
        if rtdb_schema_vocab::SystemColumn::is_reserved_name(field.name()) {
            return Err(invalid(crate::errors::EXTERNAL_TABLE, format!("The external column '{}' has the name of a system column", field.name())));
        }
        if columns.insert(field.name().clone(), rtdb_columnar::from_field(field)?).is_some() {
            return Err(invalid(crate::errors::EXTERNAL_TABLE, format!("The external table has two columns '{}'", field.name())));
        }
    }
    Ok(columns)
}

/// A column of the scan: a place in the batches of the source, or a name that the table does not have, which reads null.
enum Output { Read(usize), Absent(Arc<ArrowField>) }

/// The rows of an external table in the columns of its scan. The caller tests the scan's predicates.
pub(crate) struct ExternalCursor {
    partitions: std::vec::IntoIter<Box<dyn ExternalPartition>>,
    current: Option<Box<dyn ExternalPartition>>,
    /// The fields that the source declared for the columns it was asked for.
    declared: Vec<Arc<ArrowField>>,
    output: Vec<Output>,
    execution: Execution,
}

/// Starts the read of `scan`, whose table is external.
pub(crate) async fn open_external_scan(scan: &Scan, schema: &Schema, execution: Execution) -> Result<BoxBatchCursor> {
    let table = execution.context.catalog.external_table(&scan.table.name)?;
    let mut declared = Vec::new();
    let mut columns = Vec::new();
    let output = scan.columns.iter().map(|column| match table.schema.column_with_name(&column.name) {
        Some((place, _)) => {
            declared.extend(table.schema.fields().get(place).cloned());
            columns.push(column.name.clone());
            Output::Read(columns.len() - 1)
        }
        None => Output::Absent(Arc::new(ArrowField::new(&column.name, DataType::Null, true))),
    }).collect();
    let filters = offered_filters(scan, schema, &execution).await?;
    let request = ExternalScan { columns, filters, batch_rows: execution.context.options.batch_rows };
    let partitions = table.source.scan(request).await?.into_iter();
    Ok(Box::new(ExternalCursor { partitions, current: None, declared, output, execution }))
}

/// The conditions of `scan` that compare one of its columns with a constant of the statement.
async fn offered_filters(scan: &Scan, schema: &Schema, execution: &Execution) -> Result<Vec<ExternalFilter>> {
    let mut filters = Vec::new();
    let mut pending: Vec<&Expr> = scan.predicates.iter().rev().collect();
    while let Some(predicate) = pending.pop() {
        let Expr::Binary { op, left, right } = predicate else { continue };
        if *op == BinaryOp::And { pending.extend([right.as_ref(), left.as_ref()]); continue; }
        let Some((column, comparison, constant)) = compared(scan, schema, *op, left, right) else { continue };
        let scope = execution.scope()?;
        let value = execution.evaluate(&scope, constant, &Schema::default(), &[]).await?;
        if !step::is_offered(matches!(value, Value::Null), matches!(value, Value::Undefined)) { continue; }
        filters.push(ExternalFilter { column, comparison, value });
    }
    Ok(filters)
}

/// The column of the table that `left op right` compares with a constant, how it compares, and the constant.
fn compared<'a>(
    scan: &Scan, schema: &Schema, op: BinaryOp, left: &'a Expr, right: &'a Expr,
) -> Option<(String, ExternalComparison, &'a Expr)> {
    let comparison = comparison_of(op)?;
    let (column, constant, constant_first) = match (left, right) {
        (Expr::Column { id, .. }, constant @ (Expr::Literal(_) | Expr::Parameter { .. })) => (id, constant, false),
        (constant @ (Expr::Literal(_) | Expr::Parameter { .. }), Expr::Column { id, .. }) => (id, constant, true),
        _ => return None,
    };
    let column = schema.fields().get(schema.position(*column)?)?;
    if !scan.table.columns.contains_key(&column.name) { return None; }
    Some((column.name.clone(), step::oriented(comparison, constant_first), constant))
}

impl ExternalCursor {
    async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            self.execution.context.check_cancelled()?;
            if self.current.is_none() { self.current = self.partitions.next(); }
            let Some(partition) = self.current.as_mut() else { return Ok(None) };
            let given = partition.next_batch().await?;
            match step::after_batch(given.as_ref().map(RecordBatch::num_rows)) {
                step::Pull::Give => return Ok(given),
                step::Pull::Again => rtdb_effects::consume_budget().await,
                step::Pull::NextPartition => self.current = None,
            }
        }
    }

    /// Refuses a batch that does not have the columns, types and nulls that its source declared.
    fn check(&self, batch: &RecordBatch) -> Result<()> {
        if batch.num_columns() != self.declared.len() { return Err(undeclared("its number of columns")); }
        for (declared, (given, array)) in self.declared.iter().zip(batch.schema_ref().fields().iter().zip(batch.columns())) {
            let nulls = if declared.is_nullable() { 0 } else { array.logical_null_count() };
            if !step::is_declared(
                given.name() == declared.name(), given.data_type() == declared.data_type(), given.metadata() == declared.metadata(),
                declared.is_nullable(), nulls,
            ) { return Err(undeclared(declared.name())); }
        }
        rtdb_columnar::validate_client_columns(&self.declared.iter().cloned().collect::<arrow_schema::Fields>(), batch.columns())
    }

    fn page(&self, batch: &RecordBatch) -> Result<ColumnBatch> {
        self.check(batch)?;
        let rows = batch.num_rows();
        let bytes = rtdb_storage_encoding::byte_sum::ByteSum::of(batch.get_array_memory_size())
            .plus(256)
            .with(rtdb_storage_encoding::byte_sum::ByteSum::of(self.output.len()).times(size_of::<Column>() + 256))
            .bytes_or(too_large)?;
        let reservation = self.execution.context.memory.reserve(bytes)?;
        let columns = self.output.iter().map(|output| Ok(match output {
            Output::Read(place) => {
                let (Some(array), Some(field)) = (batch.columns().get(*place), self.declared.get(*place)) else {
                    return Err(undeclared("its number of columns"));
                };
                Column::borrow_plain_arrow(array, field)
            }
            Output::Absent(field) => Column::borrow_plain_arrow(&arrow_array::new_null_array(&DataType::Null, rows), field),
        })).collect::<Result<Vec<_>>>()?;
        Ok(ColumnBatch::sharing(columns, rows, reservation))
    }
}

#[async_trait]
impl BatchCursor for ExternalCursor {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.next_record_batch().await?.map(|batch| self.page(&batch)).transpose()
    }
}

fn undeclared(what: &str) -> Anomaly {
    invalid(crate::errors::EXTERNAL_BATCH, format!("A batch of an external table differs from the declared schema: {what}"))
}

fn too_large() -> Anomaly {
    invalid(crate::errors::EXTERNAL_BATCH, "A batch of an external table exceeds addressable memory")
}

impl crate::CatalogSnapshot {
    fn external_table(&self, name: &QualifiedTable) -> Result<Arc<ExternalTable>> {
        self.externals().and_then(|externals| externals.table(name)).cloned()
            .ok_or_else(|| invalid(crate::errors::MISSING_TABLE, format!("No external table {}.{}.{}", name.database, name.table.schema, name.table.table)))
    }
}
