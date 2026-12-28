//! Passive external table registry and catalog snapshot below `context` and `external` execution.

use std::{collections::BTreeMap, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use parking_lot::RwLock;
use rtdb_plan::{QualifiedTable, TableBinding};
use rtdb_storage_encoding::{id::TableRef, logical::LogicalType, ordered::StructFields, value::Value};
use rtdb_value::error::Result;

use crate::external_step::{self as step, Admission, ExternalComparison, Removal};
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
        let schema = source.schema();
        let columns = readable_columns(&schema);
        let mut databases = self.0.write();
        let taken = databases.get(&name.database).and_then(|catalogs| catalogs.0.get(&name.catalog))
            .is_some_and(|tables| tables.contains_key(&name.table));
        match step::admitted(name.catalog == name.database, columns, taken) {
            Admission::Reserved => Err(invalid(crate::errors::EXTERNAL_TABLE,
                format!("The external catalog '{}' has the name of its database", name.catalog))),
            Admission::Unreadable(error) => Err(error),
            Admission::Taken => Err(invalid(crate::errors::EXTERNAL_TABLE,
                format!("The external table {}.{}.{} is registered already", name.catalog, name.table.schema, name.table.table))),
            Admission::Admitted(columns) => {
                Arc::make_mut(databases.entry(name.database).or_default()).0.entry(name.catalog).or_default()
                    .insert(name.table, Arc::new(ExternalTable { columns, schema, source }));
                Ok(())
            }
        }
    }

    /// Removes the table at `name` and says whether there was one. A statement that already runs reads it to its end.
    pub fn remove(&self, name: &ExternalTableName) -> bool {
        let mut databases = self.0.write();
        let Some(catalogs) = databases.get_mut(&name.database) else { return false };
        let (held, found) = catalogs.0.get(&name.catalog)
            .map_or((0, false), |tables| (tables.len(), tables.contains_key(&name.table)));
        match step::removal(held, found) {
            Removal::Nothing => false,
            Removal::Table => Arc::make_mut(catalogs).0.get_mut(&name.catalog)
                .is_some_and(|tables| tables.remove(&name.table).is_some()),
            Removal::Catalog => Arc::make_mut(catalogs).0.remove(&name.catalog).is_some(),
        }
    }

    /// The tables that a statement of `database` sees from now to its end.
    pub fn seen_by(&self, database: &str) -> Arc<ExternalCatalogs> {
        self.0.read().get(database).cloned().unwrap_or_default()
    }
}

fn readable_columns(schema: &SchemaRef) -> Result<StructFields<LogicalType>> {
    let mut columns = StructFields::new();
    for field in schema.fields() {
        let reserved = rtdb_schema_vocab::SystemColumn::is_reserved_name(field.name());
        match step::admitted(reserved, rtdb_columnar::from_field(field), columns.contains_key(field.name())) {
            Admission::Reserved => return Err(invalid(crate::errors::EXTERNAL_TABLE,
                format!("The external column '{}' has the name of a system column", field.name()))),
            Admission::Unreadable(error) => return Err(error),
            Admission::Taken => return Err(invalid(crate::errors::EXTERNAL_TABLE,
                format!("The external table has two columns '{}'", field.name()))),
            Admission::Admitted(ty) => { columns.insert(field.name().clone(), ty); }
        }
    }
    Ok(columns)
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    struct Declares(Vec<&'static str>);

    #[async_trait]
    impl ExternalTableSource for Declares {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(self.0.iter().map(|name| Field::new(*name, DataType::Int64, false)).collect::<Vec<_>>()))
        }

        async fn scan(&self, _: ExternalScan) -> Result<Vec<Box<dyn ExternalPartition>>> { Ok(Vec::new()) }
    }

    fn named(catalog: &str, table: &str) -> ExternalTableName {
        ExternalTableName { database: "db".into(), catalog: catalog.into(), table: TableRef::new("shop", table) }
    }

    #[test]
    fn a_refused_registration_leaves_no_catalog() {
        let tables = ExternalTables::empty();
        for (name, columns) in [
            (named("db", "prices"), vec!["sku"]),
            (named("lake", "prices"), vec!["sku", "_valid_from"]),
            (named("lake", "prices"), vec!["sku", "sku"]),
        ] {
            let error = tables.register(name, Arc::new(Declares(columns))).unwrap_err();
            assert_eq!(error.code, crate::errors::EXTERNAL_TABLE);
        }
        assert_eq!(tables.seen_by("db").names().count(), 0);
    }

    #[test]
    fn a_catalog_leaves_with_its_last_table_and_a_held_registry_keeps_it() {
        let tables = ExternalTables::empty();
        for table in ["prices", "stock"] {
            tables.register(named("lake", table), Arc::new(Declares(vec!["sku"]))).unwrap();
        }
        let held = tables.seen_by("db");
        assert!(!tables.remove(&named("lake", "absent")));
        assert!(tables.remove(&named("lake", "prices")));
        assert!(!tables.remove(&named("lake", "prices")));
        assert_eq!(tables.seen_by("db").bindings("lake").len(), 1);
        assert!(tables.remove(&named("lake", "stock")));
        assert!(!tables.seen_by("db").holds("lake"));
        assert_eq!(held.bindings("lake").len(), 2);
    }
}
