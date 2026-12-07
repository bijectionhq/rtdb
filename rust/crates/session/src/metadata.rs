//! Passive session port for driver metadata (`DriverMetadata`, Pass N §3.1, I09-20, I09-60).
//!
//! Supplies driver info, catalogs, schemas, and tables from one catalog snapshot, rendered by
//! Flight SQL and the native ABI without duplicating metadata logic in frontends.

use std::collections::BTreeSet;

use rtdb_plan::{Catalog, TableSource};
use rtdb_query::CatalogSnapshot;
use rtdb_value::error::Result;

/// Static driver/server metadata values shared across Flight SQL and ABI frontends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriverInfo {
    pub server_name: &'static str,
    pub server_version: &'static str,
    pub sql_version: &'static str,
    pub read_only: bool,
    pub identifier_quote: &'static str,
    pub supports_transactions: bool,
    pub supports_ddl: bool,
}

impl Default for DriverInfo {
    fn default() -> Self {
        Self {
            server_name: "RTDB",
            server_version: env!("CARGO_PKG_VERSION"),
            sql_version: "2011",
            read_only: false,
            identifier_quote: "\"",
            supports_transactions: true,
            supports_ddl: true,
        }
    }
}

/// One table entry returned by [`DriverMetadata::tables`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMetadata {
    pub catalog: String,
    pub schema: String,
    pub table: String,
    pub table_type: &'static str,
}

/// Passive driver metadata view over one captured [`CatalogSnapshot`].
pub struct DriverMetadata<'a> {
    catalog: &'a CatalogSnapshot,
    info: DriverInfo,
}

impl<'a> DriverMetadata<'a> {
    pub fn new(catalog: &'a CatalogSnapshot) -> Self {
        Self {
            catalog,
            info: DriverInfo::default(),
        }
    }

    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.info.read_only = read_only;
        self
    }

    pub fn info(&self) -> &DriverInfo {
        &self.info
    }

    pub fn catalogs(&self) -> Vec<String> {
        self.catalog.database_names().map(str::to_owned).collect()
    }

    pub fn schemas(&self, catalog_filter: Option<&str>) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        for db in self.catalog.database_names() {
            if catalog_filter.is_some_and(|filter| filter != db) {
                continue;
            }
            let schemas: BTreeSet<String> = self
                .catalog
                .tables(db)?
                .into_iter()
                .map(|table| table.name.table.schema)
                .collect();
            for schema in schemas {
                out.push((db.to_owned(), schema));
            }
        }
        Ok(out)
    }

    pub fn tables(
        &self,
        catalog_filter: Option<&str>,
        schema_filter: Option<&str>,
        table_filter: Option<&str>,
    ) -> Result<Vec<TableMetadata>> {
        let mut out = Vec::new();
        for db in self.catalog.database_names() {
            if catalog_filter.is_some_and(|filter| filter != db) {
                continue;
            }
            for table in self.catalog.tables(db)? {
                if schema_filter.is_some_and(|filter| filter != table.name.table.schema) {
                    continue;
                }
                if table_filter.is_some_and(|filter| filter != table.name.table.table) {
                    continue;
                }
                let table_type = match table.source() {
                    TableSource::Stored => "TABLE",
                    TableSource::Virtual(_) => "SYSTEM TABLE",
                };
                out.push(TableMetadata {
                    catalog: db.to_owned(),
                    schema: table.name.table.schema.clone(),
                    table: table.name.table.table.clone(),
                    table_type,
                });
            }
        }
        Ok(out)
    }
}
