//! Relation-catalog lookup port (`PgCatalogLookup`) and adapter to [`crate::CatalogNamePort`].

use rtdb_budget::allocation::AllocationScope;
use rtdb_value::{
    error::{Anomaly, Result},
    id::TableRef,
};

use crate::CatalogNamePort;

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
            if candidate == oid {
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
                match schema {
                    Some(schema) if schema == relation.schema => explicit = Some(oid),
                    None if relation.schema == "pg_catalog" => system = Some(oid),
                    None if relation.schema == "public" => public = Some(oid),
                    _ => (),
                }
            }
            Ok(())
        })?;
        Ok(explicit.or(system).or(public))
    }
}

pub fn format_relation_name(table: &TableRef, allocation: &AllocationScope) -> Result<String> {
    let bytes = table
        .schema
        .len()
        .checked_add(table.table.len())
        .and_then(|bytes| bytes.checked_add(256))
        .ok_or_else(|| {
            Anomaly::incorrect("xtdb.expression/overflow-error", "Relation name size overflow")
        })?;
    allocation.reserve(bytes)?;
    Ok(if matches!(table.schema.as_str(), "public" | "pg_catalog") {
        table.table.clone()
    } else {
        format!("{}.{}", table.schema, table.table)
    })
}

/// Adapts an optional [`PgCatalogLookup`] + [`AllocationScope`] into [`CatalogNamePort`].
pub struct CatalogNamesAdapter<'a> {
    pub catalog: Option<&'a dyn PgCatalogLookup>,
    pub scope: &'a AllocationScope,
}

impl CatalogNamePort for CatalogNamesAdapter<'_> {
    fn resolve_regclass(&self, name: &str, search_path: &[String]) -> Result<Option<i32>> {
        let Some(catalog) = self.catalog else {
            return Ok(None);
        };
        if let Some((schema, table)) = name.split_once('.') {
            return catalog.relation_oid(Some(schema), table, self.scope);
        }
        for schema in search_path {
            if let Some(oid) = catalog.relation_oid(Some(schema), name, self.scope)? {
                return Ok(Some(oid));
            }
        }
        catalog.relation_oid(None, name, self.scope)
    }

    fn resolve_regproc(&self, _name: &str, _search_path: &[String]) -> Result<Option<i32>> {
        Ok(None)
    }

    fn format_regclass(&self, oid: i32) -> Result<Option<String>> {
        let Some(catalog) = self.catalog else {
            return Ok(None);
        };
        catalog.relation_name(oid, self.scope)
    }

    fn format_regproc(&self, _oid: i32) -> Result<Option<String>> {
        Ok(None)
    }
}
