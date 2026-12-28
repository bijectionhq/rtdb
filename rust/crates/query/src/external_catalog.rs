//! Passive external table registry and catalog snapshot below `context` and `external` execution.

use std::{collections::BTreeMap, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use parking_lot::RwLock;
use rtdb_plan::{QualifiedTable, TableBinding};
use rtdb_storage_encoding::{id::TableRef, logical::LogicalType, ordered::StructFields, value::Value};
use rtdb_value::error::Result;

use crate::external_step::ExternalComparison;
use crate::invalid;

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

/// The place of an external table: the database whose statements see it, and its name there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExternalTableName {
    pub database: String,
    pub catalog: String,
    pub table: TableRef,
}

pub(crate) struct ExternalTable {
    pub(crate) columns: StructFields<LogicalType>,
    pub(crate) schema: SchemaRef,
    pub(crate) source: Arc<dyn ExternalTableSource>,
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

    pub(crate) fn table(&self, name: &QualifiedTable) -> Option<&Arc<ExternalTable>> {
        self.0.get(&name.database)?.get(&name.table)
    }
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
