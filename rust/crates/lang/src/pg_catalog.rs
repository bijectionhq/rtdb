//! Relation-catalog lookup port (`PgCatalogLookup`) and adapter to [`crate::CatalogNamePort`].

#[path = "pg_catalog_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pg_catalog_step;
use pg_catalog_step as step;

use rtdb_budget::allocation::AllocationScope;
use rtdb_storage_encoding::hash::ValueHash;
use {rtdb_value::{error::{Anomaly, Result}, errors::OVERFLOW_ERROR}, rtdb_storage_encoding::id::TableRef};

#[cfg(feature = "eval")]
use crate::{CatalogNamePort, SchemaName};

/// The OID of an owner, a routine or a database, derived from its name by `ValueHash`. A schema has its own
/// (`rtdb_catalog::TableCatalog::schema_oid`).
pub fn name_oid(name: &str) -> i32 {
    ValueHash::catalog_oid(&[name])
}

/// Routines exposed by the system `pg_catalog.pg_proc` relation.
pub const PROCEDURES: &[&str] = &["array_in"];

/// Persisted table OIDs take precedence; system tables derive from `ValueHash`.
pub fn table_oid(allocated: Option<i32>, table: &TableRef) -> i32 {
    allocated.unwrap_or_else(|| ValueHash::catalog_oid(&[&table.schema, &table.table]))
}

#[cfg(feature = "eval")]
/// Visits relation identities from the captured evaluation catalog.
/// Reserve enumeration scratch in `allocation` before creating it; borrowed names last only through `visit`.
pub trait PgCatalogLookup: Send + Sync {
    fn relations(
        &self,
        allocation: &AllocationScope,
        visit: &mut dyn FnMut(i32, &TableRef) -> Result<()>,
    ) -> Result<()>;

    fn relation_name(&self, oid: i32, allocation: &AllocationScope) -> Result<Option<String>> {
        let mut name = None;
        self.relations(allocation, &mut |candidate, table| {
            if step::same_oid(candidate, oid) {
                name = Some(format_relation_name(table, allocation)?);
            }
            Ok(())
        })?;
        Ok(name)
    }

    fn relation_oid(
        &self,
        schema: Option<&str>,
        table: &str,
        allocation: &AllocationScope,
    ) -> Result<Option<i32>> {
        let mut explicit = None;
        let mut public = None;
        let mut system = None;
        self.relations(allocation, &mut |oid, relation| {
            if relation.table == table {
                if step::explicit_hit(schema.map(|name| name == relation.schema)) {
                    explicit = Some(oid);
                } else if step::implicit_hit(schema.is_some(), relation.schema == "pg_catalog") {
                    system = Some(oid);
                } else if step::implicit_hit(schema.is_some(), relation.schema == "public") {
                    public = Some(oid);
                }
            }
            Ok(())
        })?;
        Ok(step::prefer(explicit, step::prefer(system, public)))
    }

    /// Whether this connection may write the relation `oid`, or `None` where the catalog shows no such relation.
    fn writes_relation(&self, oid: i32) -> Result<Option<bool>>;

    /// Whether this connection may write tables of `schema`, or `None` where the catalog shows no such schema.
    fn writes_schema(&self, schema: SchemaName<'_>) -> Result<Option<bool>>;
}

pub fn format_relation_name(table: &TableRef, allocation: &AllocationScope) -> Result<String> {
    let bytes = step::relation_bytes(table.schema.len(), table.table.len())
        .ok_or_else(|| {
            Anomaly::from_code(OVERFLOW_ERROR, "Relation name size overflow")
        })?;
    allocation.reserve(bytes)?;
    Ok(if step::needs_schema(table.schema == "pg_catalog", table.schema == "public") {
        format!("{}.{}", table.schema, table.table)
    } else {
        table.table.clone()
    })
}

#[cfg(feature = "eval")]
/// Adapts an optional [`PgCatalogLookup`] + [`AllocationScope`] into [`CatalogNamePort`].
pub struct CatalogNamesAdapter<'a> {
    pub catalog: Option<&'a dyn PgCatalogLookup>,
    pub scope: &'a AllocationScope,
}

#[cfg(feature = "eval")]
impl CatalogNamePort for CatalogNamesAdapter<'_> {
    fn resolve_regclass(&self, name: &str, search_path: &[String]) -> Result<Option<i32>> {
        let Some(catalog) = self.catalog else {
            return Ok(None);
        };
        if let Some((schema, table)) = name.split_once('.') {
            return catalog.relation_oid(Some(schema), table, self.scope);
        }
        for schema in search_path {
            let found = catalog.relation_oid(Some(schema), name, self.scope)?;
            if step::path_hit(found) {
                return Ok(found);
            }
        }
        catalog.relation_oid(None, name, self.scope)
    }

    fn resolve_regproc(&self, name: &str, _search_path: &[String]) -> Result<Option<i32>> {
        let (schema, name) = name.split_once('.').unwrap_or(("pg_catalog", name));
        Ok(step::procedure_known(schema == "pg_catalog", PROCEDURES.contains(&name)).then(|| name_oid(name)))
    }

    fn format_regclass(&self, oid: i32) -> Result<Option<String>> {
        let Some(catalog) = self.catalog else {
            return Ok(None);
        };
        catalog.relation_name(oid, self.scope)
    }

    fn format_regproc(&self, oid: i32) -> Result<Option<String>> {
        let name = PROCEDURES.iter().copied().find(|name| step::same_oid(name_oid(name), oid));
        if let Some(name) = name {
            self.scope.reserve(name.len())?;
        }
        Ok(name.map(str::to_owned))
    }

    fn writes_relation(&self, oid: i32) -> Result<Option<bool>> {
        self.catalog.map_or(Ok(None), |catalog| catalog.writes_relation(oid))
    }

    fn writes_schema(&self, schema: SchemaName<'_>) -> Result<Option<bool>> {
        self.catalog.map_or(Ok(None), |catalog| catalog.writes_schema(schema))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_oids_preserve_their_values_and_prefer_an_allocated_table_oid() {
        let table = TableRef::new("pg_catalog", "pg_class");
        assert_eq!(table_oid(Some(42), &table), 42);
        assert_eq!(table_oid(None, &table), 653_411_726);
        assert_eq!(name_oid("rtdb"), 1_529_305_405);
    }
}
